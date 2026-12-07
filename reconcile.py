import pymysql
import pymongo

def get_mysql_conn():
    return pymysql.connect(host='localhost', user='root', password='123456', database='employee_db', cursorclass=pymysql.cursors.DictCursor)

def get_mongo_col():
    client = pymongo.MongoClient("mongodb://localhost:27017/")
    return client["employee_mongo"]["employees"]

if __name__ == '__main__':
    conn = get_mysql_conn()
    mongo_col = get_mongo_col()
    
    with conn.cursor() as cursor:
        cursor.execute("SELECT COUNT(*) as count FROM employees")
        mysql_count = cursor.fetchone()['count']
    conn.close()
    
    mongo_count = mongo_col.count_documents({})
    
    print("="*30)
    print(f"MySQL 权威库员工数: {mysql_count}")
    print(f"MongoDB 派生库员工数: {mongo_count}")
    print(f"对账差异 (Diff): {abs(mysql_count - mongo_count)}")
    print("="*30)