"""批量造数脚本：直接 SQL 向 MySQL 的 employees + outbox 表循环插入 N 条测试数据。

不走 Flask API，用 executemany 批量 INSERT 提高吞吐；
employees 与 outbox 按批次在同一个事务里提交，保证符合 Outbox 模式。

默认造 10000 条，部门固定 '测试部'，outbox 的 event_type 统一 'CREATE_EMPLOYEE'，
status 先写 PENDING，脚本末尾再触发一次 sync_to_mongo() 把数据同步到 MongoDB。

用法：
    python mock_data.py                  # 默认 10000 条
    python mock_data.py 500              # 或指定条数
    python mock_data.py --clear          # 先清空再造数
"""
import sys
import json
import time
import random
import pymysql

# ---------------------------------------------------------------------------
# 配置
# ---------------------------------------------------------------------------
DB_CONFIG = dict(
    host="localhost",
    user="root",
    password="123456",
    database="employee_db",
    autocommit=False,
    cursorclass=pymysql.cursors.DictCursor,
)
BATCH_SIZE = 1000          # 每批 insert 条数 + 事务提交一次
DEFAULT_COUNT = 10000      # 默认造数量
DEPARTMENT = "测试部"
POSITIONS = ["工程师", "架构师", "测试", "PM", "运营", "数据分析师", "前端", "后端"]
SKILLS_POOL = [
    ["Python", "MySQL"], ["Java", "Redis"], ["Go", "K8s"],
    ["SQL", "Excel"], ["沟通"], ["产品", "Axure"],
    ["TypeScript", "React"], ["MongoDB", "ElasticSearch"],
]


def generate_row(seq: int):
    """生成一条员工数据 + 对应的 outbox payload。"""
    emp_no = f"EMP{1700000000000 + seq:013d}"   # 确保唯一，不和历史冲突
    name = f"测试员工_{seq:06d}"
    position = random.choice(POSITIONS)
    salary = round(random.uniform(5000, 30000), 2)
    skills = random.choice(SKILLS_POOL)
    payload = {
        "emp_no": emp_no,
        "name": name,
        "department": DEPARTMENT,
        "position": position,
        "salary": salary,
        "skills": skills,
        "is_deleted": 0,
    }
    return (emp_no, name, DEPARTMENT, position, salary), payload


def clear_old(conn):
    """清空上一次造数留下的 employees / outbox 数据（部门=测试部）。"""
    with conn.cursor() as cur:
        cur.execute(
            "DELETE FROM outbox "
            "WHERE JSON_UNQUOTE(JSON_EXTRACT(payload,'$.department')) = %s",
            (DEPARTMENT,),
        )
        print(f"  清空 outbox 旧数据: {cur.rowcount}")
        cur.execute("DELETE FROM employees WHERE department = %s", (DEPARTMENT,))
        print(f"  清空 employees 旧数据: {cur.rowcount}")
    conn.commit()


def run(count: int, clear_first: bool):
    print(f"目标: 插入 {count} 条测试数据 (department='{DEPARTMENT}')")
    print(f"批次: 每 {BATCH_SIZE} 条一个事务")

    conn = pymysql.connect(**DB_CONFIG)

    if clear_first:
        print("==> 先清空旧数据")
        clear_old(conn)

    # 取当前最大 id，后面 outbox payload 用自增主键
    with conn.cursor() as cur:
        cur.execute("SELECT COALESCE(MAX(id), 0) AS mid FROM employees")
        start_id = cur.fetchone()["mid"] + 1

    emp_sql = (
        "INSERT INTO employees (emp_no, name, department, position, salary) "
        "VALUES (%s, %s, %s, %s, %s)"
    )
    outbox_sql = (
        "INSERT INTO outbox (event_type, payload, status) VALUES (%s, %s, %s)"
    )

    t0 = time.perf_counter()
    done = 0

    with conn.cursor() as cur:
        for batch_start in range(0, count, BATCH_SIZE):
            batch_end = min(batch_start + BATCH_SIZE, count)
            emp_batch, emp_nos = [], []

            for seq in range(batch_start, batch_end):
                values, _ = generate_row(seq)
                emp_batch.append(values)
                emp_nos.append(values[0])   # emp_no 用于后续回查自增 id

            # 1. 批量写 employees，自增 id 由 DB 生成
            cur.executemany(emp_sql, emp_batch)
            conn.commit()

            # 2. 回查刚插入的 id（和 emp_no 一一对应）
            in_placeholders = ",".join(["%s"] * len(emp_nos))
            cur.execute(
                f"SELECT id, emp_no FROM employees WHERE emp_no IN ({in_placeholders})",
                emp_nos,
            )
            id_map = {row["emp_no"]: row["id"] for row in cur.fetchall()}

            # 3. 组装 outbox payload（补上 DB 生成的 id），再批量写 outbox
            obx_batch = []
            for seq in range(batch_start, batch_end):
                _, payload = generate_row(seq)
                payload["id"] = id_map[payload["emp_no"]]
                obx_batch.append(
                    ("CREATE_EMPLOYEE", json.dumps(payload, ensure_ascii=False), "PENDING")
                )
            cur.executemany(outbox_sql, obx_batch)
            conn.commit()

            done += (batch_end - batch_start)
            elapsed = (time.perf_counter() - t0) * 1000.0
            print(f"  [{done:>6}/{count}] 已插入, 批次耗时 {elapsed:.0f} ms")

    total_ms = (time.perf_counter() - t0) * 1000.0
    print("-" * 50)
    print(f"employees id 范围: {start_id} ~ {start_id + count - 1}")
    print(f"总耗时: {total_ms:.0f} ms ({total_ms / 1000:.1f} s)")
    print(f"平均每条: {total_ms / count:.2f} ms")
    conn.close()

    # ------------------------------------------------------------------
    # 触发一次 Outbox 同步，把刚造的数据也灌进 MongoDB
    # （复用 app.py 里的 sync_to_mongo 函数）
    # ------------------------------------------------------------------
    print()
    print("==> 触发 Outbox 同步至 MongoDB")
    import sys
    sys.path.insert(0, __import__("os").path.dirname(__file__))
    from app import sync_to_mongo
    sync_to_mongo()
    print("完成。")


if __name__ == "__main__":
    clear_first = False
    count = DEFAULT_COUNT

    args = [a for a in sys.argv[1:] if a]
    for a in args:
        if a == "--clear":
            clear_first = True
        elif a.isdigit():
            count = int(a)
        else:
            print(f"未知参数: {a}")
            sys.exit(1)

    run(count, clear_first)
