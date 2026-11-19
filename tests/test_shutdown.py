#!/usr/bin/env python3
"""连接池优雅关停的定向测试（进程内，直连临时 PostgreSQL）。

覆盖：
1. 查询超时后清理尚未结束就 close()：关停等待清理完成，连接全部关闭，
   cleaning/opened 收敛，不再补开连接；
2. 清理预算耗尽时关停接管：取消清理任务、关闭连接、计数收敛；
3. 有排队请求时关停：排队者得到 PoolClosedError，waiting 收敛；
4. 并发 close()：只收敛一次，不重复关闭/不报错；
5. 关停期间不得再打开新连接；
6. 关停后 acquire() 一律 PoolClosedError；
7. close() 自身被取消后可重试补齐；
8. 借出验证途中被取消：连接归还，槽位不泄漏；
9. 关停后重新 start() 的新池查询照常可用；
10. 原有借还、排队超时、脏连接回收行为不变。
"""

from __future__ import annotations

import asyncio
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

from pool import AcquireTimeoutError, AsyncPool, PoolClosedError, PoolConfig  # noqa: E402

DSN = dict(host=os.environ.get("PGHOST", "127.0.0.1"),
           port=int(os.environ.get("PGPORT", "5432")),
           dbname=os.environ.get("PGDATABASE", "demo"),
           user=os.environ.get("PGUSER", "app"),
           password=os.environ.get("PGPASSWORD", "app"))

failures: list[str] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    print(f"[{'PASS' if cond else 'FAIL'}] {name}"
          + (f"  -- {detail}" if detail and not cond else ""))
    if not cond:
        failures.append(name)


def make_pool(size=2, **kw) -> AsyncPool:
    return AsyncPool(PoolConfig(size=size, dsn=DSN, **kw))


async def slow(conn, seconds: float):
    async with conn.cursor() as cur:
        await cur.execute("SELECT pg_sleep(%s)", (seconds,))
        await cur.fetchall()


async def t_close_waits_for_cleanup():
    """清理进行中（查询收尾需要数秒）时 close()：必须等清理完成，
    而不是直接取消清理任务、留下半开连接。"""
    pool = make_pool(size=2, cleanup_timeout=10, drain_grace=10,
                     shutdown_timeout=20)
    await pool.start()
    conn = await pool.acquire(None)
    # 模拟“仍在收尾”的查询任务：清理会等待它结束。
    pending = asyncio.create_task(asyncio.sleep(3))
    await pool.release(conn, dirty=True, pending=pending)
    await asyncio.sleep(0.2)  # 让清理任务真正开始
    s = await pool.stats()
    check("cleanup: cleaning == 1 before close", s["cleaning"] == 1, str(s))
    t0 = time.monotonic()
    await pool.close()
    dt = time.monotonic() - t0
    s = await pool.stats()
    check("cleanup: close finished", True, f"{dt:.2f}s")
    check("cleanup: close waited for cleanup, not abrupt", dt > 1.0,
          f"{dt:.2f}s")
    check("cleanup: cleanup task completed", pending.done(), str(pending))
    # 清理确实执行过（发送了服务端取消并验证会话），只是关停时不再复用
    check("cleanup: sanitize actually ran", s["counters"]["server_cancels"] >= 1,
          str(s))
    check("cleanup: no replacement connection opened",
          s["counters"]["replaced"] == 0, str(s))
    check("cleanup: cleaning == 0", s["cleaning"] == 0, str(s))
    check("cleanup: in_use == 0", s["in_use"] == 0, str(s))
    check("cleanup: idle == 0", s["idle"] == 0, str(s))
    check("cleanup: waiting == 0", s["waiting"] == 0, str(s))
    check("cleanup: opened_connections == 0", s["opened_connections"] == 0,
          str(s))
    check("cleanup: close within budget", dt < 20, f"{dt:.2f}s")
    try:
        await pool.acquire(0.1)
    except PoolClosedError:
        check("cleanup: acquire after close rejected", True)
    else:
        check("cleanup: acquire after close rejected", False)


async def t_close_takes_over_stuck_cleanup():
    """清理一直无法完成（查询不理会取消 / drain_grace 很长）时，
    shutdown_timeout 到点后关停接管：取消任务并关闭连接。"""
    pool = make_pool(size=2, cleanup_timeout=60, drain_grace=60,
                     shutdown_timeout=0.5)
    await pool.start()
    conn = await pool.acquire(None)
    query = asyncio.create_task(slow(conn, 30))
    await asyncio.sleep(0.5)
    await pool.release(conn, dirty=True, pending=query)
    s = await pool.stats()
    check("takeover: cleaning == 1 before close", s["cleaning"] == 1, str(s))
    t0 = time.monotonic()
    await pool.close()
    dt = time.monotonic() - t0
    s = await pool.stats()
    check("takeover: close bounded", dt < 10, f"{dt:.2f}s")
    check("takeover: cleaning == 0", s["cleaning"] == 0, str(s))
    check("takeover: opened_connections == 0", s["opened_connections"] == 0,
          str(s))
    check("takeover: idle == 0", s["idle"] == 0, str(s))
    check("takeover: query task finished", query.done(), str(query))


async def t_close_with_waiters():
    pool = make_pool(size=1, shutdown_timeout=5)
    await pool.start()
    conn = await pool.acquire(None)
    waiters = [asyncio.create_task(pool.acquire(30)) for _ in range(3)]
    await asyncio.sleep(0.2)
    s = await pool.stats()
    check("waiters: waiting == 3", s["waiting"] == 3, str(s))
    await pool.release(conn, dirty=False)
    await pool.close()
    results = await asyncio.gather(*waiters, return_exceptions=True)
    closed = sum(isinstance(r, PoolClosedError) for r in results)
    check("waiters: all got PoolClosedError", closed == 3, str(results))
    s = await pool.stats()
    check("waiters: waiting == 0", s["waiting"] == 0, str(s))
    check("waiters: opened == 0", s["opened_connections"] == 0, str(s))


async def t_concurrent_close():
    pool = make_pool(size=2, shutdown_timeout=5)
    await pool.start()
    c = await pool.acquire(None)
    q = asyncio.create_task(slow(c, 30))
    await asyncio.sleep(0.4)
    await pool.release(c, dirty=True, pending=q)
    await asyncio.gather(*[pool.close() for _ in range(5)])
    s = await pool.stats()
    check("concurrent: cleaning == 0", s["cleaning"] == 0, str(s))
    check("concurrent: opened == 0", s["opened_connections"] == 0, str(s))
    check("concurrent: closed flag", s["closed"] is True, str(s))
    await pool.close()  # 幂等
    check("concurrent: repeated close ok", True)


async def t_no_new_connections_during_shutdown():
    """关停开始后，清理流程不得补开新连接。"""
    pool = make_pool(size=2, shutdown_timeout=5, connect_timeout=1)
    await pool.start()
    await pool.close()
    opened_before = (await pool.stats())["opened_connections"]
    check("no-open: opened == 0", opened_before == 0, str(opened_before))
    try:
        await pool.acquire(1)
    except PoolClosedError:
        pass
    else:
        check("no-open: acquire rejected", False)
    s = await pool.stats()
    check("no-open: still opened == 0", s["opened_connections"] == 0, str(s))


async def t_close_cancelled_is_retryable():
    """close() 自身被取消（如进程收到超时）后，再次调用能补齐关停。"""
    pool = make_pool(size=2, cleanup_timeout=60, drain_grace=60,
                     shutdown_timeout=30)
    await pool.start()
    conn = await pool.acquire(None)
    q = asyncio.create_task(slow(conn, 30))
    await asyncio.sleep(0.5)
    await pool.release(conn, dirty=True, pending=q)
    closer = asyncio.create_task(pool.close())
    await asyncio.sleep(0.2)
    closer.cancel()
    try:
        await closer
    except asyncio.CancelledError:
        pass
    await pool.close()
    s = await pool.stats()
    check("retry-close: cleaned", s["cleaning"] == 0
          and s["opened_connections"] == 0 and s["idle"] == 0, str(s))


async def t_restart_works():
    """关停后重新 start() 一套新池，查询照常可用。"""
    pool = make_pool(size=2)
    await pool.start()
    conn = await pool.acquire(None)
    async with conn.cursor() as cur:
        await cur.execute("SELECT 1")
        row = await cur.fetchone()
    check("restart: first pool query", tuple(row) == (1,), str(row))
    await pool.release(conn, dirty=False)
    await pool.close()
    pool2 = make_pool(size=2)
    await pool2.start()
    conn = await pool2.acquire(None)
    async with conn.cursor() as cur:
        await cur.execute("SELECT 2")
        row = await cur.fetchone()
    check("restart: second pool query", tuple(row) == (2,), str(row))
    await pool2.release(conn, dirty=False)
    await pool2.close()
    s = await pool2.stats()
    check("restart: second pool closed", s["opened_connections"] == 0, str(s))


async def t_normal_behavior_preserved():
    """正常借还、排队超时、脏连接回收都仍然可用。"""
    pool = make_pool(size=2)
    await pool.start()
    conn = await pool.acquire(1)
    async with conn.cursor() as cur:
        await cur.execute("SELECT 42")
        row = await cur.fetchone()
    check("normal: query works", tuple(row) == (42,), str(row))
    await pool.release(conn, dirty=False)
    # 占满 + acquire 超时
    c1 = await pool.acquire(1)
    c2 = await pool.acquire(1)
    try:
        await pool.acquire(0.3)
    except AcquireTimeoutError:
        check("normal: acquire timeout still works", True)
    else:
        check("normal: acquire timeout still works", False)
    # 脏连接（超时）后回收，后续可用
    q = asyncio.create_task(slow(c1, 30))
    await asyncio.sleep(0.3)
    await pool.release(c1, dirty=True, pending=q)
    await pool.release(c2, dirty=False)
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        s = await pool.stats()
        if s["cleaning"] == 0:
            break
        await asyncio.sleep(0.1)
    s = await pool.stats()
    check("normal: dirty connection recycled/replaced",
          s["cleaning"] == 0 and s["idle"] + s["in_use"] == 2, str(s))
    c3 = await pool.acquire(1)
    async with c3.cursor() as cur:
        await cur.execute("SELECT 7")
        row = await cur.fetchone()
    check("normal: query after cleanup", tuple(row) == (7,), str(row))
    await pool.release(c3, dirty=False)
    s = await pool.stats()
    check("normal: opened == size", s["opened_connections"] == 2, str(s))
    await pool.close()
    s = await pool.stats()
    check("normal: closed clean", s["opened_connections"] == 0
          and s["idle"] == 0 and s["in_use"] == 0 and s["cleaning"] == 0,
          str(s))


async def t_cancel_during_checkout_verify():
    """借出后、验证途中被取消：连接必须归还，不能卡在 in_use。"""
    pool = make_pool(size=2, checkout_verify_after=0)
    await pool.start()
    started = asyncio.Event()
    orig = pool._verify_checkout

    async def slow_verify(conn, idle_since):
        started.set()
        await asyncio.Event().wait()  # 卡在验证中，等待被取消
        return await orig(conn, idle_since)

    pool._verify_checkout = slow_verify
    acquire = asyncio.create_task(pool.acquire(None))
    await asyncio.wait_for(started.wait(), 5)
    acquire.cancel()
    try:
        await acquire
    except asyncio.CancelledError:
        pass
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        s = await pool.stats()
        if s["cleaning"] == 0 and s["in_use"] == 0:
            break
        await asyncio.sleep(0.05)
    s = await pool.stats()
    check("checkout-cancel: in_use == 0", s["in_use"] == 0, str(s))
    check("checkout-cancel: cleaning == 0", s["cleaning"] == 0, str(s))
    check("checkout-cancel: slots intact",
          s["idle"] + s["in_use"] + s["cleaning"] == 2, str(s))
    await pool.close()
    s = await pool.stats()
    check("checkout-cancel: closed clean", s["opened_connections"] == 0, str(s))


async def main() -> int:
    await t_normal_behavior_preserved()
    await t_close_waits_for_cleanup()
    await t_close_takes_over_stuck_cleanup()
    await t_close_with_waiters()
    await t_concurrent_close()
    await t_no_new_connections_during_shutdown()
    await t_close_cancelled_is_retryable()
    await t_cancel_during_checkout_verify()
    await t_restart_works()
    print()
    if failures:
        print(f"{len(failures)} FAILURE(S): {failures}")
        return 1
    print("ALL SHUTDOWN TESTS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
