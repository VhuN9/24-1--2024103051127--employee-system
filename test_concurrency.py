"""并发压测脚本：用 10 个线程同时 POST /add_employee，
记录每次请求耗时，最后打印总请求数 / 成功数 / 失败数 / P95。

仅使用 Python 标准库（concurrent.futures + urllib + http.cookiejar）。
用法：python test_concurrency.py
"""
import time
import concurrent.futures
import urllib.parse
import urllib.request
import urllib.error
import http.cookiejar


BASE_URL = "http://127.0.0.1:5000"
N_WORKERS = 10               # 并发线程数
DEPARTMENT = "测试部"         # 部门固定为"测试部"
POSITION_POOL = ["工程师", "架构师", "测试", "PM", "运营", "数据"]


# ---------------------------------------------------------------------------
# worker：每个线程独立持有 CookieJar，先登录拿 session，再提交新增请求
# ---------------------------------------------------------------------------
def worker(task_id: int):
    cj = http.cookiejar.CookieJar()
    opener = urllib.request.build_opener(
        urllib.request.HTTPCookieProcessor(cj),
    )
    tag = f"T{task_id}-{int(time.time()*1000)}"
    position = POSITION_POOL[task_id % len(POSITION_POOL)]

    # 1. 登录（add_employee 路由要求 session['name'] 存在）
    try:
        login_body = urllib.parse.urlencode({"name": f"压测用户{task_id}"}).encode()
        opener.open(f"{BASE_URL}/login", data=login_body, timeout=5)
    except (urllib.error.URLError, TimeoutError) as e:
        return {"id": task_id, "ok": False, "ms": 0.0,
                "error": f"登录异常: {e.reason if hasattr(e,'reason') else e}"}

    # 2. 提交新增
    payload = {
        "name": f"压测员工-{tag}",
        "department": DEPARTMENT,
        "position": position,
        "salary": f"{6000 + task_id * 100:.2f}",
        "skills": "Python, 并发压测",
    }
    body = urllib.parse.urlencode(payload).encode()

    t0 = time.perf_counter()
    try:
        opener.open(f"{BASE_URL}/add_employee", data=body, timeout=15)
        ms = (time.perf_counter() - t0) * 1000.0
        return {"id": task_id, "ok": True, "ms": ms}
    except urllib.error.HTTPError as e:
        ms = (time.perf_counter() - t0) * 1000.0
        msg = ""
        try:
            msg = e.read().decode("utf-8", errors="replace")[:120]
        except Exception:
            pass
        return {"id": task_id, "ok": False, "ms": ms,
                "error": f"HTTP {e.code}: {msg}"}
    except (urllib.error.URLError, TimeoutError) as e:
        ms = (time.perf_counter() - t0) * 1000.0
        reason = e.reason if hasattr(e, "reason") else e
        return {"id": task_id, "ok": False, "ms": ms,
                "error": f"网络异常: {reason}"}


# ---------------------------------------------------------------------------
# 主流程
# ---------------------------------------------------------------------------
def main():
    print(f"目标  : POST {BASE_URL}/add_employee")
    print(f"并发  : {N_WORKERS} 线程，部门固定 '{DEPARTMENT}'")
    print("-" * 64)

    results = []
    wall_start = time.perf_counter()

    with concurrent.futures.ThreadPoolExecutor(max_workers=N_WORKERS) as pool:
        futures = {pool.submit(worker, i): i for i in range(N_WORKERS)}
        for fut in concurrent.futures.as_completed(futures):
            r = fut.result()
            results.append(r)
            flag = " OK " if r["ok"] else "FAIL"
            ms = f"{r['ms']:7.1f} ms" if r["ms"] > 0 else "   0.0 ms"
            tail = "" if r["ok"] else f" — {r['error']}"
            print(f"[{flag}] task {r['id']:02d}  {ms}{tail}")

    wall_ms = (time.perf_counter() - wall_start) * 1000.0

    total = len(results)
    success = sum(1 for r in results if r["ok"])
    fail = total - success
    ok_times = sorted(r["ms"] for r in results if r["ok"] and r["ms"] > 0)

    if ok_times:
        avg = sum(ok_times) / len(ok_times)
        p95 = ok_times[max(0, int(len(ok_times) * 0.95) - 1)]
        fastest, slowest = ok_times[0], ok_times[-1]
    else:
        avg = p95 = fastest = slowest = 0.0

    print("-" * 64)
    print("汇总：")
    print(f"  总请求数        : {total}")
    print(f"  成功数          : {success}")
    print(f"  失败数          : {fail}")
    if total:
        print(f"  成功率          : {success / total * 100:.1f}%")
    print(f"  平均响应时间    : {avg:.1f} ms")
    print(f"  P95 响应时间    : {p95:.1f} ms")
    print(f"  最快 / 最慢     : {fastest:.1f} ms / {slowest:.1f} ms")
    print(f"  总墙钟耗时      : {wall_ms:.1f} ms")

    if fail:
        unique_errs = sorted({r["error"] for r in results if not r["ok"]})
        print()
        print("失败原因（去重）：")
        for e in unique_errs:
            print(f"  · {e}")

    if success:
        print()
        print(f"压测数据已落库 (department='{DEPARTMENT}')。")
        print("清理 SQL：")
        print(f"  DELETE FROM outbox  WHERE JSON_UNQUOTE(JSON_EXTRACT(payload,'$.department'))='{DEPARTMENT}';")
        print(f"  DELETE FROM employees WHERE department='{DEPARTMENT}';")


if __name__ == "__main__":
    main()
