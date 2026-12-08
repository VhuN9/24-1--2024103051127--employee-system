from flask import Flask, render_template, request, redirect, session, url_for
import pymysql
import pymongo
import json
import math
import os
import time
from decimal import Decimal, InvalidOperation
from pathlib import Path

# =============================================================================
# 架构说明（MySQL 权威库 + MongoDB 派生库 + Outbox 模式）：
#   1. 所有写操作（新增 / 改薪 / 软删除）只写 MySQL，并把事件写入 outbox 表，
#      业务数据与事件在同一个本地事务中提交，保证不丢事件；
#   2. sync_to_mongo() 读取 outbox 中 status='PENDING' 的事件，
#      按事件类型同步到 MongoDB（文档库支持 skills 这样的弹性字段）；
#   3. 列表、部门统计等读操作直接走 MongoDB（读写分离）；
#   4. /reconcile 提供两库对账，校验员工总数与薪资总和是否一致。
# =============================================================================

app = Flask(__name__)
# session 用于保存登录用户名；生产环境请通过环境变量 FLASK_SECRET_KEY 覆盖默认值
app.secret_key = os.environ.get('FLASK_SECRET_KEY', 'super_secret_key_for_demo')

PER_PAGE = 20  # F1：列表每页展示条数


# ================= 配置加载 =================

def load_env_file():
    """从项目根目录的 .env 读取配置，写入环境变量（不覆盖已存在的变量）。

    这样数据库口令等敏感信息就不需要硬编码在源码里，符合实训的敏感信息要求。
    .env 已被 .gitignore 忽略；仓库中只提交 .env.example 作为模板。
    """
    env_path = Path(__file__).resolve().parent.parent / '.env'
    if not env_path.exists():
        return
    for line in env_path.read_text(encoding='utf-8').splitlines():
        line = line.strip()
        if not line or line.startswith('#') or '=' not in line:
            continue
        key, value = line.split('=', 1)
        os.environ.setdefault(key.strip(), value.strip())


load_env_file()


# ================= 数据库配置 =================

def get_mysql_conn():
    """创建并返回一个 MySQL 连接（权威业务库）。

    说明：
      - 连接参数全部来自 .env / 环境变量，避免把口令写死在代码里；
      - autocommit=False：关闭自动提交，由调用方显式 commit/rollback，
        这样才能把「业务写入」和「写 outbox 事件」放在同一个事务里；
      - cursorclass=DictCursor：查询结果以字典形式返回，方便按键名取值。
    """
    return pymysql.connect(
        host=os.environ.get('MYSQL_HOST', 'localhost'),
        port=int(os.environ.get('MYSQL_PORT', '3306')),
        user=os.environ.get('MYSQL_USER', 'root'),
        password=os.environ.get('MYSQL_PASSWORD', ''),
        database=os.environ.get('MYSQL_DATABASE', 'employee_db'),
        autocommit=False,
        cursorclass=pymysql.cursors.DictCursor,
    )


def get_mongo_col():
    """创建并返回 MongoDB 中存放员工文档的集合对象。

    PyMongo 的连接是惰性的（首次操作时才真正建立连接），
    因此这里创建客户端不会立即报错，适合在每次请求中按需调用。
    连接串与库名来自 .env / 环境变量。
    """
    client = pymongo.MongoClient(os.environ.get('MONGODB_URI', 'mongodb://localhost:27017/'))
    db = client[os.environ.get('MONGODB_DB', 'employee_mongo')]   # 数据库：employee_mongo
    return db["employees"]                                       # 集合：employees


def redirect_to_list(department='', page=1):
    """返回列表页，并尽量保留当前的部门筛选与页码。

    只有非空 / 非首页参数才会拼进 URL，避免出现 ?department=&page=1 这种噪音。
    """
    params = {}
    if department:
        params['department'] = department
    try:
        page = int(page)
    except (TypeError, ValueError):
        page = 1
    if page > 1:
        params['page'] = page
    return redirect(url_for('index', **params))


# ================= 核心逻辑：Outbox 同步到 Mongo =================
def sync_to_mongo():
    """Outbox 同步任务：把 MySQL 中待处理的事件搬运到 MongoDB。

    流程：
      1. 查询 outbox 表中所有 status='PENDING' 的事件；
      2. 按 event_type 分别处理：
           CREATE_EMPLOYEE —— 幂等 upsert 完整员工文档（skills 已是数组）；
           UPDATE_SALARY   —— 更新对应文档的 salary 字段；
           DELETE_EMPLOYEE —— 给对应文档打上 is_deleted=1（软删除，不删文档）；
           RESTORE_EMPLOYEE—— 把对应文档的 is_deleted 恢复为 0；
      3. 同步成功后把该事件标记为 'DONE'，并统一提交事务；
      4. 任一步骤异常则整体回滚，事件保持 PENDING，等待下次重试。
    """
    print(">>> 开始执行 Outbox 同步任务...")
    conn = get_mysql_conn()              # 同步过程使用的 MySQL 连接（同一事务）
    mongo_col = get_mongo_col()          # 目标 MongoDB 集合
    try:
        with conn.cursor() as cursor:
            # 查待处理的事件（只捞 PENDING，已 DONE 的事件不会被重复处理）
            cursor.execute("SELECT * FROM outbox WHERE status = 'PENDING'")
            events = cursor.fetchall()
            
            for event in events:
                # payload 在库中可能是 JSON 字符串，解析成字典后再使用
                payload = json.loads(event['payload']) if isinstance(event['payload'], str) else event['payload']
                event_type = event['event_type']

                # ------------------------------------------------------------------
                # 按事件类型分发到不同的 Mongo 操作
                # ------------------------------------------------------------------
                # 关键点：所有同步操作都是幂等的（idempotent），
                # 即同一个事件重复执行不会产生副作用。这样即便同步任务
                # 在中途挂掉、被多次重跑，也不会把两库搞乱。
                #   DELETE_EMPLOYEE —— $set is_deleted=1，无则不动（不新建文档）；
                #   UPDATE_SALARY   —— $set salary=新值，覆盖即可；
                #   CREATE_EMPLOYEE —— $set 整个 payload + upsert=True，
                #                     已存在的文档会被覆盖更新，不存在就插入。
                #                     这里以 MySQL 自增 id 作为 MongoDB _id，
                #                     保证两库「同一员工」的文档主键一一对应。
                # ------------------------------------------------------------------
                if event_type == 'DELETE_EMPLOYEE':
                    # 软删除：只更新标记位，不物理删除文档（文档不存在时也不新建）
                    mongo_col.update_one(
                        {"_id": payload["id"]},
                        {"$set": {"is_deleted": 1}}
                    )
                elif event_type == 'RESTORE_EMPLOYEE':
                    # 恢复：把删除标记改回 0，文档本身一直保留在派生库中
                    mongo_col.update_one(
                        {"_id": payload["id"]},
                        {"$set": {"is_deleted": 0}}
                    )
                elif event_type == 'UPDATE_SALARY':
                    # 改薪：同步最新薪资到派生库，供列表与部门统计使用
                    mongo_col.update_one(
                        {"_id": payload["id"]},
                        {"$set": {"salary": payload["salary"]}}
                    )
                else:
                    # 核心考点：幂等 Upsert。以 MySQL 的 id 作为 MongoDB 的 _id
                    # 已存在则更新字段（$set），不存在则插入（upsert=True），
                    # 因此同一事件重复执行也不会产生重复文档。
                    mongo_col.update_one(
                        {"_id": payload["id"]}, 
                        {"$set": payload}, 
                        upsert=True
                    )
                # 标记为已完成：该事件此后不会再被本任务查询到
                cursor.execute("UPDATE outbox SET status = 'DONE' WHERE id = %s", (event['id'],))
            # ------------------------------------------------------------------
            # 所有事件都同步成功后再统一提交 —— 事务边界
            # ------------------------------------------------------------------
            # Mongo 的写入本身不参与 MySQL 事务，我们能保证的是：
            #   1) 只有当 Mongo 写入成功后，才把 outbox 里的 status 改成 DONE；
            #   2) 如果 Mongo 写入抛异常，下面的 except 会 rollback，
            #      于是 outbox 行仍是 PENDING，下次任务还会捞到它再做一遍。
            # 这就是 Outbox 模式「至少一次」语义 + 幂等操作 = 最终一致 的由来。
            # ------------------------------------------------------------------
            conn.commit()
    except Exception as e:
        # ------------------------------------------------------------------
        # 异常回滚：事件保持 PENDING，等待下次重试
        # ------------------------------------------------------------------
        # 注意：MongoDB 的写入不是事务性的，可能已经成功了几条，
        # 但因为我们的操作都是幂等的（$set / update_one + upsert），
        # 就算下次再跑一遍，MongoDB 端也不会出问题。
        # MySQL 这边 rollback 后，outbox 的 PENDING 记录原封不动，
        # 下次 sync_to_mongo() 启动就会继续捞起它们。
        # ------------------------------------------------------------------
        print(f"同步失败: {e}")
        conn.rollback()
    finally:
        # 无论成功或失败都释放数据库连接
        conn.close()
    print(">>> 同步任务结束")


# ================= 路由 =================
@app.route('/login', methods=['GET', 'POST'])
def login():
    """登录页路由。

    GET：渲染登录表单；
    POST：从表单取姓名写入 session，然后跳转到首页；
          不校验密码，仅用于演示「登录后可见员工列表」的会话控制。
    """
    if request.method == 'POST':
        # 将姓名存入 session，后续路由通过 session['name'] 判断是否已登录
        session['name'] = request.form['name']
        return redirect('/')
    return render_template('login.html')


@app.route('/')
def index():
    """首页：员工列表（F1 分页 + 部门筛选 + 工号排序）与部门统计（F6）。

    1. 未登录时重定向到登录页；
    2. 读请求走 MongoDB（派生库），只查 is_deleted != 1 的文档（F5 软删除）；
    3. 支持按 department 查询参数筛选、按 emp_no 升序排序，每页 PER_PAGE 条；
    4. 部门统计使用 MongoDB 聚合管道，直接算出人数、平均薪资、最高薪资。
    """
    if 'name' not in session:
        return redirect('/login')

    department = request.args.get('department', '').strip()
    page = request.args.get('page', 1, type=int)
    if page < 1:
        page = 1

    mongo_col = get_mongo_col()

    # -----------------------------------------------------------------------
    # F1 分页 + 部门筛选 + 工号排序
    # -----------------------------------------------------------------------
    # 读请求走 MongoDB（派生库），体现读写分离。
    # 1) query 里先放 is_deleted != 1 —— 这是 F5 软删除的关键过滤，
    #    被软删除的文档 MongoDB 里仍存在，只是带上 is_deleted=1 标记，
    #    查询时统一过滤掉；
    # 2) 如果 URL 上带了 department 参数（下拉框选中后 GET ?department=xx），
    #    就拼进 query，实现按部门筛选；
    # 3) 先 count_documents 拿到当前筛选下的总条数，算出总页数，
    #    如果客户端传来的 page 超过总页数，就强制拉回最后一页（防御性兜底）；
    # 4) find(query).sort("emp_no", 1).skip().limit() —— 按工号升序、
    #    跳过前 (page-1)*PER_PAGE 条、取 PER_PAGE 条，就是标准的深分页查询。
    #    这里用 MongoDB 原生游标链，所有计算都在数据库侧完成，
    #    Python 端只拿到一页的文档量，内存开销稳定。
    # -----------------------------------------------------------------------
    query = {"is_deleted": {"$ne": 1}}
    if department:
        query["department"] = department

    total = mongo_col.count_documents(query)                       # 当前筛选下的总条数
    total_pages = max(1, math.ceil(total / PER_PAGE))              # 总页数（至少 1 页）
    if page > total_pages:
        page = total_pages
    employees = list(
        mongo_col.find(query)
        .sort("emp_no", 1)                                         # 按工号升序
        .skip((page - 1) * PER_PAGE)
        .limit(PER_PAGE)
    )

    # -----------------------------------------------------------------------
    # F6 部门统计 —— MongoDB 聚合管道
    # -----------------------------------------------------------------------
    # 读派生库的聚合管道一次性算出「每个部门的人数 / 平均 / 最高 / 最低薪资」，
    # 避免把全部文档拉回 Python 再遍历计算（数据量大时会爆内存）。
    # 管道各阶段含义：
    #   $match    —— 先过滤掉 is_deleted=1 的软删除文档，只算活跃员工；
    #   $group    —— 按 department 分组（_id 就是部门名），每组聚合出：
    #                  $sum:1    → 该部门人数；
    #                  $avg      → 该部门平均薪资；
    #                  $max      → 该部门最高薪资；
    #                  $min      → 该部门最低薪资（F6 要求）；
    #   $sort     —— 按人数降序排列，人数相同再按部门名升序（F6 要求）。
    # -----------------------------------------------------------------------
    dept_stats = list(mongo_col.aggregate([
        {"$match": {"is_deleted": {"$ne": 1}}},
        {"$group": {
            "_id": "$department",
            "count": {"$sum": 1},
            "avg_salary": {"$avg": "$salary"},
            "max_salary": {"$max": "$salary"},
            "min_salary": {"$min": "$salary"},
        }},
        {"$sort": {"count": -1, "_id": 1}},
    ]))

    # 部门下拉框的候选值（来自派生库中未删除的数据）
    departments = sorted(mongo_col.distinct("department", {"is_deleted": {"$ne": 1}}))

    return render_template(
        'index.html',
        employees=employees,
        dept_stats=dept_stats,
        departments=departments,
        department=department,
        page=page,
        total_pages=total_pages,
        total=total,
        per_page=PER_PAGE,
        current_user=session['name'],
    )


@app.route('/add_employee', methods=['POST'])
def add_employee():
    """新增员工路由（写请求走 MySQL 权威库）。

    处理要点：
      1. 工号 emp_no 由系统自动生成：EMP + 毫秒时间戳；
      2. 薪资必填且不能为负，存入 MySQL 的 salary 字段；
      3. 技能输入为逗号分隔文本（支持中英文逗号），解析成列表后
         只写入 outbox payload 与 MongoDB 文档（MySQL 不建技能列），
         以此体现文档库的弹性字段；
      4. 员工记录与 CREATE_EMPLOYEE 事件在同一事务内提交，再立即同步。
    """
    if 'name' not in session:
        return redirect('/login')

    # -----------------------------------------------------------------------
    # 字段提取与参数校验
    # -----------------------------------------------------------------------
    # 基础字段：姓名 / 部门 / 职位，来自表单 POST，前端已做 required，
    # 服务端仍然 strip() 去掉首尾空格，避免 " 张三 " 这类脏数据入库。
    name = request.form['name'].strip()
    dept = request.form['department'].strip()
    pos = request.form['position'].strip()

    # -----------------------------------------------------------------------
    # 薪资参数校验：必填、可解析为 Decimal、且不能为负数
    # 用 Decimal 而不是 float，是为了避免 0.1 + 0.2 != 0.3 这类浮点精度问题，
    # 与 MySQL 的 DECIMAL 类型对应，后续 salary_history 留痕和对账都依赖这一点。
    # -----------------------------------------------------------------------
    try:
        salary = Decimal(request.form['salary'].strip())
    except (KeyError, InvalidOperation):
        return "薪资格式不正确", 400
    if salary < 0:
        return "薪资不能为负数", 400

    # -----------------------------------------------------------------------
    # 技能字段（MongoDB 弹性字段的体现）：
    #   前端输入是一行逗号分隔的纯文本（"Python, MySQL, 沟通"），
    #   这里同时替换中文逗号 "，"，然后按逗号 split，过滤掉首尾空项，
    #   最终得到 Python list。这个 list 只会被写进 outbox payload 并同步到
    #   MongoDB 文档中，MySQL 的 employees 表根本没有 skills 这一列。
    # -----------------------------------------------------------------------
    skills_raw = request.form.get('skills', '')
    skills = [s.strip() for s in skills_raw.replace('，', ',').split(',') if s.strip()]

    # -----------------------------------------------------------------------
    # 工号自动生成规则：
    #   emp_no = "EMP" + 当前毫秒时间戳
    #   示例：EMP1796615449123
    #   为什么用毫秒而不是秒：一秒内可能有多个并发请求同时触发新增，
    #   毫秒精度能保证单次启动周期内的唯一性；
    #   时间戳单调递增，也便于前端按工号排序（F1）。
    #   MySQL 层还有 UNIQUE KEY uk_emp_no 做兜底，万一撞了会抛异常并回滚事务。
    # -----------------------------------------------------------------------
    emp_no = f"EMP{int(time.time() * 1000)}"

    conn = get_mysql_conn()
    try:
        with conn.cursor() as cursor:
            # 1. 写入权威库 (MySQL)：技能不进 MySQL，其余字段落库
            sql = ("INSERT INTO employees (emp_no, name, department, position, salary) "
                   "VALUES (%s, %s, %s, %s, %s)")
            cursor.execute(sql, (emp_no, name, dept, pos, salary))
            emp_id = cursor.lastrowid      # 获取刚插入记录的自增主键
            
            # 2. 写入 Outbox 表 (同一个本地事务中)
            # payload 同时携带 MySQL 字段和 skills 数组，供 MongoDB 构造文档
            payload = {
                "id": emp_id,
                "emp_no": emp_no,
                "name": name,
                "department": dept,
                "position": pos,
                "salary": float(salary),
                "skills": skills,
                "is_deleted": 0,
            }
            outbox_sql = "INSERT INTO outbox (event_type, payload, status) VALUES (%s, %s, %s)"
            cursor.execute(outbox_sql, ('CREATE_EMPLOYEE', json.dumps(payload), 'PENDING'))
            
        # 3. 提交事务 (保证员工和事件同时落库)
        conn.commit()
    except Exception as e:
        # 任一步失败：回滚事务，员工与事件都不会残留，避免两库数据不一致
        conn.rollback()
        return f"添加失败: {e}"
    finally:
        # 释放数据库连接
        conn.close()
        
    # 4. 立即触发一次同步（实际生产中是后台 Worker，这里为了演示直接同步）
    sync_to_mongo()
    return redirect('/')


@app.route('/update_salary/<int:emp_id>', methods=['POST'])
def update_salary(emp_id):
    """F4：修改薪资并留痕。

    在一个本地事务内完成：
      1. 读取修改前薪资（只允许操作未删除的员工）；
      2. 更新 employees.salary；
      3. 向 salary_history 插入一条记录（修改前薪资 / 修改后薪资 / 时间）；
      4. 向 outbox 写入 UPDATE_SALARY 事件；
    提交后同步到 MongoDB，随后回到列表页（保留筛选与页码）。
    """
    if 'name' not in session:
        return redirect('/login')

    department = request.form.get('department', '').strip()
    page = request.form.get('page', '1')

    # 校验新薪资
    try:
        new_salary = Decimal(request.form['new_salary'].strip())
    except (KeyError, InvalidOperation):
        return "薪资格式不正确", 400
    if new_salary < 0:
        return "薪资不能为负数", 400

    conn = get_mysql_conn()
    try:
        with conn.cursor() as cursor:
            # -----------------------------------------------------------------------
            # 读取修改前薪资，加行锁防并发
            # -----------------------------------------------------------------------
            # FOR UPDATE 会给这条 employee 记录加上排他锁，
            # 其他并发事务在此期间读到的是旧薪资，必须等本事务提交后才能继续修改。
            # 这保证了 salary_history 表里 old_salary 字段总是真正的「修改前值」，
            # 不会出现两个请求互相覆盖、导致留痕链条断开的情况。
            # 同时加 is_deleted = 0 条件 —— 软删除的员工不允许再改薪。
            # -----------------------------------------------------------------------
            cursor.execute(
                "SELECT emp_no, salary FROM employees WHERE id = %s AND is_deleted = 0 FOR UPDATE",
                (emp_id,)
            )
            row = cursor.fetchone()
            if not row:
                return "员工不存在或已删除"

            old_salary = row['salary']
            if old_salary == new_salary:
                # 薪资未变化：不产生留痕和同步事件
                return redirect_to_list(department, page)

            # 1. 更新权威库薪资
            cursor.execute("UPDATE employees SET salary = %s WHERE id = %s", (new_salary, emp_id))

            # -----------------------------------------------------------------------
            # F4 薪资变更留痕 —— 写入 salary_history
            # -----------------------------------------------------------------------
            # 每次改薪都 INSERT 一条新记录（永远不 UPDATE / DELETE），
            # 实现 append-only 的变更历史。emp_no 做快照保存是为了防止以后
            # 员工工号被修改（虽然本 demo 不允许）仍能追溯到当时的工号；
            # changed_at 由 MySQL 的 DEFAULT CURRENT_TIMESTAMP 自动填当前时间。
            # -----------------------------------------------------------------------
            history_sql = ("INSERT INTO salary_history (emp_id, emp_no, old_salary, new_salary) "
                           "VALUES (%s, %s, %s, %s)")
            cursor.execute(history_sql, (emp_id, row['emp_no'], old_salary, new_salary))

            # -----------------------------------------------------------------------
            # 同一事务内写 Outbox 事件 —— 这是两库一致性的保证
            #   业务写（UPDATE employees + INSERT salary_history）和
            #   事件写（INSERT outbox）同属一个本地事务，
            #   要么一起成功，要么一起回滚。
            # -----------------------------------------------------------------------
            payload = {"id": emp_id, "emp_no": row['emp_no'], "salary": float(new_salary)}
            outbox_sql = "INSERT INTO outbox (event_type, payload, status) VALUES (%s, %s, %s)"
            cursor.execute(outbox_sql, ('UPDATE_SALARY', json.dumps(payload), 'PENDING'))

        conn.commit()
    except Exception as e:
        conn.rollback()
        return f"修改失败: {e}"
    finally:
        conn.close()

    # 4. 同步到 MongoDB
    sync_to_mongo()
    return redirect_to_list(department, page)


@app.route('/delete_employee/<int:emp_id>', methods=['POST'])
def delete_employee(emp_id):
    """F5：软删除员工。

    不物理删除任何数据：
      1. 把 MySQL employees 表中该员工的 is_deleted 置为 1；
      2. 同一事务内写入 DELETE_EMPLOYEE 事件；
      3. 提交后同步，把 MongoDB 文档也标记为 is_deleted=1；
    列表查询已过滤 is_deleted=1，因此被软删除的员工不再展示。
    """
    if 'name' not in session:
        return redirect('/login')

    department = request.form.get('department', '').strip()
    page = request.form.get('page', '1')

    conn = get_mysql_conn()
    try:
        with conn.cursor() as cursor:
            # -----------------------------------------------------------------------
            # F5 软删除：把 is_deleted 置 1，不物理删除任何行
            # -----------------------------------------------------------------------
            # 为什么软删除：
            #   1) 业务上常需要「回收站」或审计留痕，物理删了就找不回来；
            #   2) 两库架构下如果物理删了，MongoDB 那边也得同步删除，
            #      一旦中间某步失败就会出现两库数据不一致；
            #   3) 软删除只用 UPDATE，和写 Outbox 事件在一个事务里提交，
            #      最天然、最安全。
            # 列表查询时统一用 is_deleted != 1 过滤，
            # 被软删除的记录立刻「消失」在用户视野外。
            # -----------------------------------------------------------------------
            cursor.execute("UPDATE employees SET is_deleted = 1 WHERE id = %s", (emp_id,))

            # 同一事务内写 outbox，payload 只需携带 id 与删除标记
            payload = {"id": emp_id, "is_deleted": 1}
            outbox_sql = "INSERT INTO outbox (event_type, payload, status) VALUES (%s, %s, %s)"
            cursor.execute(outbox_sql, ('DELETE_EMPLOYEE', json.dumps(payload), 'PENDING'))
        conn.commit()
    except Exception as e:
        conn.rollback()
        return f"删除失败: {e}"
    finally:
        conn.close()

    # 3. 同步到 MongoDB
    sync_to_mongo()
    return redirect_to_list(department, page)


@app.route('/recycle')
def recycle():
    """F5：回收站。

    软删除的员工不会真正消失，只是 is_deleted=1。
    这里从派生库单独查出这些文档，提供「恢复」入口，
    既满足「删除后列表消失、数据仍保留」，又满足「可恢复」。
    """
    if 'name' not in session:
        return redirect('/login')

    mongo_col = get_mongo_col()
    employees = list(mongo_col.find({"is_deleted": 1}).sort("emp_no", 1))
    return render_template('recycle.html', employees=employees, current_user=session['name'])


@app.route('/restore_employee/<int:emp_id>', methods=['POST'])
def restore_employee(emp_id):
    """F5：恢复员工（软删除的反向操作）。

    与删除完全对称：
      1. 把 MySQL employees 表中该员工的 is_deleted 改回 0；
      2. 同一事务内写入 RESTORE_EMPLOYEE 事件；
      3. 提交后同步，把 MongoDB 文档的 is_deleted 也恢复为 0。
    恢复后该员工会重新出现在员工列表中。
    """
    if 'name' not in session:
        return redirect('/login')

    conn = get_mysql_conn()
    try:
        with conn.cursor() as cursor:
            # 1. 权威库恢复：标记位改回 0
            cursor.execute("UPDATE employees SET is_deleted = 0 WHERE id = %s", (emp_id,))

            # 2. 同一事务内写 outbox 事件
            payload = {"id": emp_id, "is_deleted": 0}
            outbox_sql = "INSERT INTO outbox (event_type, payload, status) VALUES (%s, %s, %s)"
            cursor.execute(outbox_sql, ('RESTORE_EMPLOYEE', json.dumps(payload), 'PENDING'))
        conn.commit()
    except Exception as e:
        conn.rollback()
        return f"恢复失败: {e}"
    finally:
        conn.close()

    # 3. 同步到 MongoDB
    sync_to_mongo()
    return redirect('/recycle')


@app.route('/reconcile')
def reconcile():
    """F7：两库对账。

    对比 MySQL（权威库）与 MongoDB（派生库）中「未删除」员工：
      - 员工总数、薪资总和是否一致；
      - 逐条比对差异：MongoDB 缺失、MySQL 缺失、薪资不一致、状态不一致；
    差异清单会渲染到页面；无差异则显示对账成功。
    """
    if 'name' not in session:
        return redirect('/login')

    # ---- MySQL 权威库：明细与汇总 ----
    # 注意：明细查询不能带 is_deleted=0 过滤，否则「一边删了、一边没删」
    # 的状态差异就永远发现不了；总数/薪资总和仍只统计未删除员工。
    conn = get_mysql_conn()
    try:
        with conn.cursor() as cursor:
            cursor.execute(
                "SELECT id, emp_no, name, salary, is_deleted FROM employees"
            )
            mysql_all = cursor.fetchall()
    finally:
        conn.close()

    mysql_map = {row['id']: row for row in mysql_all}
    mysql_active = [row for row in mysql_all if row['is_deleted'] == 0]
    mysql_count = len(mysql_active)
    mysql_total = sum((row['salary'] for row in mysql_active), Decimal('0'))

    # ---- MongoDB 派生库：总人数、薪资总和（聚合管道）、全量明细 ----
    mongo_col = get_mongo_col()
    # 明细同样不做删除过滤，用于比对两库的 is_deleted 状态
    mongo_all = list(mongo_col.find(
        {},
        {"emp_no": 1, "name": 1, "salary": 1, "is_deleted": 1}
    ))
    mongo_map = {doc['_id']: doc for doc in mongo_all}

    agg = list(mongo_col.aggregate([
        {"$match": {"is_deleted": {"$ne": 1}}},
        {"$group": {
            "_id": None,
            "count": {"$sum": 1},
            "total_salary": {"$sum": "$salary"},
        }},
    ]))
    mongo_count = agg[0]['count'] if agg else 0
    mongo_total = Decimal(str(round(agg[0]['total_salary'], 2))) if agg else Decimal('0')

    # ---- 逐条比对，生成差异清单（含状态差异） ----
    diffs = []
    for emp_id, row in mysql_map.items():
        doc = mongo_map.get(emp_id)
        if doc is None:
            diffs.append({
                "type": "MongoDB 缺失",
                "emp_no": row['emp_no'],
                "name": row['name'],
                "mysql_salary": row['salary'],
                "mongo_salary": None,
                "mysql_status": "已删除" if row['is_deleted'] else "正常",
                "mongo_status": "-",
            })
            continue

        mongo_salary = Decimal(str(round(doc.get('salary') or 0, 2)))
        if row['salary'] != mongo_salary:
            diffs.append({
                "type": "薪资不一致",
                "emp_no": row['emp_no'],
                "name": row['name'],
                "mysql_salary": row['salary'],
                "mongo_salary": mongo_salary,
                "mysql_status": "已删除" if row['is_deleted'] else "正常",
                "mongo_status": "已删除" if doc.get('is_deleted') else "正常",
            })

        # 状态差异：MySQL 的 is_deleted 与 MongoDB 的 is_deleted 不等
        mysql_deleted = 1 if row['is_deleted'] else 0
        mongo_deleted = 1 if doc.get('is_deleted') else 0
        if mysql_deleted != mongo_deleted:
            diffs.append({
                "type": "状态不一致",
                "emp_no": row['emp_no'],
                "name": row['name'],
                "mysql_salary": row['salary'],
                "mongo_salary": mongo_salary,
                "mysql_status": "已删除" if mysql_deleted else "正常",
                "mongo_status": "已删除" if mongo_deleted else "正常",
            })

    for emp_id, doc in mongo_map.items():
        if emp_id not in mysql_map:
            diffs.append({
                "type": "MySQL 缺失",
                "emp_no": doc.get('emp_no') or '-',
                "name": doc.get('name') or '-',
                "mysql_salary": None,
                "mongo_salary": Decimal(str(round(doc.get('salary') or 0, 2))),
                "mysql_status": "-",
                "mongo_status": "已删除" if doc.get('is_deleted') else "正常",
            })

    consistent = (
        mysql_count == mongo_count
        and mysql_total == mongo_total
        and not diffs
    )

    return render_template(
        'reconcile.html',
        current_user=session['name'],
        consistent=consistent,
        diffs=diffs,
        mysql_count=mysql_count,
        mongo_count=mongo_count,
        mysql_total=mysql_total,
        mongo_total=mongo_total,
    )


if __name__ == '__main__':
    # 启动前先同步一次，防止有遗留未处理的事件
    sync_to_mongo()
    # debug=True：开发模式，代码改动后自动重载；端口 5000
    app.run(debug=True, port=5000)
