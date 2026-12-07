from flask import Flask, render_template, request, redirect, session
import pymysql
import pymongo
import json

app = Flask(__name__)
app.secret_key = 'super_secret_key_for_demo'

# ================= 数据库配置 =================

def get_mysql_conn():
    return pymysql.connect(
        host='localhost', user='root', password='123456', 
        database='employee_db', autocommit=False, 
        cursorclass=pymysql.cursors.DictCursor
    )

def get_mongo_col():
    client = pymongo.MongoClient("mongodb://localhost:27017/")
    db = client["employee_mongo"]
    return db["employees"]

# ================= 核心逻辑：同步到 Mongo =================
def sync_to_mongo():
    print(">>> 开始执行 Outbox 同步任务...")
    conn = get_mysql_conn()
    mongo_col = get_mongo_col()
    try:
        with conn.cursor() as cursor:
            # 查待处理的事件
            cursor.execute("SELECT * FROM outbox WHERE status = 'PENDING'")
            events = cursor.fetchall()
            
            for event in events:
                payload = json.loads(event['payload']) if isinstance(event['payload'], str) else event['payload']
                # 核心考点：幂等 Upsert。以 MySQL 的 id 作为 MongoDB 的 _id
                mongo_col.update_one(
                    {"_id": payload["id"]}, 
                    {"$set": payload}, 
                    upsert=True
                )
                # 标记为已完成
                cursor.execute("UPDATE outbox SET status = 'DONE' WHERE id = %s", (event['id'],))
            conn.commit()
    except Exception as e:
        print(f"同步失败: {e}")
        conn.rollback()
    finally:
        conn.close()
    print(">>> 同步任务结束")

# ================= 路由 =================
@app.route('/login', methods=['GET', 'POST'])
def login():
    if request.method == 'POST':
        session['name'] = request.form['name']
        return redirect('/')
    return render_template('login.html')

@app.route('/')
def index():
    if 'name' not in session:
        return redirect('/login')
    
    # 核心考点：读请求走 MongoDB（派生库）
    mongo_col = get_mongo_col()
    employees = list(mongo_col.find({}))
    return render_template('index.html', employees=employees, current_user=session['name'])

@app.route('/add_employee', methods=['POST'])
def add_employee():
    name = request.form['name']
    dept = request.form['department']
    pos = request.form['position']
    
    conn = get_mysql_conn()
    try:
        with conn.cursor() as cursor:
            # 1. 写入权威库 (MySQL)
            sql = "INSERT INTO employees (name, department, position) VALUES (%s, %s, %s)"
            cursor.execute(sql, (name, dept, pos))
            emp_id = cursor.lastrowid
            
            # 2. 写入 Outbox 表 (同一个本地事务中)
            payload = {"id": emp_id, "name": name, "department": dept, "position": pos}
            outbox_sql = "INSERT INTO outbox (event_type, payload, status) VALUES (%s, %s, %s)"
            cursor.execute(outbox_sql, ('CREATE_EMPLOYEE', json.dumps(payload), 'PENDING'))
            
        # 3. 提交事务 (保证员工和事件同时落库)
        conn.commit()
    except Exception as e:
        conn.rollback()
        return f"添加失败: {e}"
    finally:
        conn.close()
        
    # 4. 立即触发一次同步（实际生产中是后台 Worker，这里为了演示直接同步）
    sync_to_mongo()
    return redirect('/')

if __name__ == '__main__':
    # 启动前先同步一次，防止有遗留未处理的事件
    sync_to_mongo()
    app.run(debug=True, port=5000)