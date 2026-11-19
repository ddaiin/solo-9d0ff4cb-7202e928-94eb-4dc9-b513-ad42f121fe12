"""一个语义显式的异步 PostgreSQL 连接池。

设计目标（详见 README）：

- 固定数量的“槽位”：每条连接始终属于且只属于一个槽位
  （idle / in_use / cleaning 三态之一），因此打开的连接数永远不会
  超过池上限；
- 可能仍在执行查询的连接（客户端超时、断开）或发生过 SQL 错误的
  连接，在确认会话状态已清理之前绝不会被再次借出；无法确认的一律
  关闭并更换新连接；
- 排队中的请求不占用连接名额，被取消后立即离开等待队列；
- 关停是优雅且可收敛的：先拒绝新请求并唤醒排队者，等待正在进行的
  脏连接清理完成；超过关停预算仍未完成时，取消并接管这些清理，
  关闭池内每一条连接（包括仍被借出的连接），期间不再补开新连接。
"""

from __future__ import annotations

import asyncio
import inspect
import logging
import time
from dataclasses import dataclass

import psycopg
from psycopg.pq import TransactionStatus

logger = logging.getLogger("pool")


class AcquireTimeoutError(Exception):
    """在请求的超时时间内没有可用连接。"""


class PoolClosedError(Exception):
    """连接池已关闭。"""


def _consume_task_exception(task: asyncio.Task) -> None:
    """取回被我们有意放弃的任务的异常，避免事件循环告警。"""
    if task.cancelled():
        return
    try:
        task.exception()
    except Exception:
        pass


@dataclass
class PoolConfig:
    dsn: dict
    size: int = 4
    connect_timeout: float = 5.0
    startup_retries: int = 60      # 启动时等待数据库就绪的重试次数
    retry_interval: float = 1.0
    cleanup_timeout: float = 10.0  # 清理单条连接的总预算
    drain_grace: float = 5.0       # 等待被取消的查询收尾的时间
    close_timeout: float = 3.0
    shutdown_timeout: float = 15.0  # close() 等待清理/归还的总预算，超时即接管
    # 空闲超过该秒数的连接，借出前先用 SELECT 1 验证活性
    # （防止数据库重启后把已死的空闲连接借给请求）；None 表示从不验证
    checkout_verify_after: float | None = 10.0
    checkout_verify_timeout: float = 3.0


class AsyncPool:
    def __init__(self, config: PoolConfig):
        self.cfg = config
        self._cond = asyncio.Condition()
        # 空闲连接及其进入空闲的时刻（monotonic），用于借出前活性验证
        self._idle: list[tuple[psycopg.AsyncConnection, float]] = []
        self._in_use = 0    # 已借给请求
        self._cleaning = 0  # 正在清理/更换（不可借出）
        self._waiting = 0   # 正在 acquire() 中排队的请求数

        # 显式登记所有已打开/已借出的连接，关停时据此做到“一条不落”。
        self._open_conns: set[psycopg.AsyncConnection] = set()
        self._borrowed: set[psycopg.AsyncConnection] = set()

        self._closed = False
        self._bg: set[asyncio.Task] = set()
        self._cleanup_tasks: set[asyncio.Task] = set()
        # close() 可被并发调用：串行执行，最终状态只收敛一次。
        self._close_lock = asyncio.Lock()
        self._close_done = asyncio.Event()

        self.counters: dict[str, int] = {
            "acquired": 0,           # 成功借出次数
            "acquire_timeouts": 0,   # 等连接超时次数
            "queue_cancelled": 0,    # 排队中客户端取消次数
            "released_clean": 0,     # 干净归还次数
            "recycled": 0,           # 脏连接清理后复用次数
            "replaced": 0,           # 脏连接废弃并更换次数
            "server_cancels": 0,     # 发送的服务端取消次数
            "query_timeouts": 0,     # 查询执行超时次数
            "client_disconnects": 0,  # 查询期间客户端断开次数
            "sql_errors": 0,         # SQL 报错次数
        }

    # ------------------------------------------------------------ 生命周期

    async def start(self) -> None:
        if self._closed:
            raise PoolClosedError("pool is closed")
        try:
            for _ in range(self.cfg.size):
                conn = await self._connect_with_retry(self.cfg.startup_retries)
                self._idle.append((conn, time.monotonic()))
        except BaseException:
            # 启动失败或被取消时不要留下半开的连接。
            for conn, _ in self._idle:
                await self._close_quietly(conn)
            self._idle.clear()
            raise
        async with self._cond:
            self._cond.notify_all()
        logger.info("pool started with %d connections", len(self._idle))

    async def close(self) -> None:
        """优雅关停连接池。可重复/并发调用。

        步骤：
        1. 标记关闭并唤醒所有排队者（它们立即收到 PoolClosedError）；
        2. 在 shutdown_timeout 预算内等待正在进行的清理任务完成、借出的
           连接归还、排队者退出；
        3. 预算耗尽则取消未完成的清理任务并接管——由关停流程关闭连接；
        4. 关闭空闲、借出及仍登记在册的所有连接，计数收敛到关闭状态；
        5. 关停开始后不再创建任何新连接（_connect 会拒绝）。
        """
        async with self._close_lock:
            if self._close_done.is_set():
                return
            # 只有完整跑完才标记 done；若本轮被取消/异常，后续调用会再次
            # 进入关停流程并补齐剩余步骤（关停流程本身是幂等的）。
            await self._close_impl()
            self._close_done.set()

    async def _close_impl(self) -> None:
        async with self._cond:
            self._closed = True
            # 关停时不再补开连接：空闲槽位直接作废，借出/清理中的由下面
            # 的等待或接管路径关闭。之后 acquire 一律被拒绝。
            self._cond.notify_all()
        logger.info("pool closing: %s", await self.stats())

        deadline = time.monotonic() + self.cfg.shutdown_timeout
        async with self._cond:
            while True:
                pending_cleanup = any(
                    not t.done() for t in self._cleanup_tasks)
                done = (self._waiting == 0 and self._in_use == 0
                        and self._cleaning == 0 and not pending_cleanup)
                if done:
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    logger.warning(
                        "shutdown budget exhausted; taking over: "
                        "waiting=%d in_use=%d cleaning=%d",
                        self._waiting, self._in_use, self._cleaning)
                    break
                try:
                    await asyncio.wait_for(self._cond.wait(), remaining)
                except asyncio.TimeoutError:
                    break

        # 接管：取消尚在执行的清理任务（以及演示用的后台任务）。清理任务
        # 的 finally 会关闭其连接并归还 cleaning 计数；即使它再次失败，
        # 下面的“关闭所有登记连接”也会兜底。
        async with self._cond:
            leftovers_tasks = [
                t for t in self._bg
                if t is not asyncio.current_task() and not t.done()
            ]
        for task in leftovers_tasks:
            task.cancel()
        if leftovers_tasks:
            await asyncio.gather(*leftovers_tasks, return_exceptions=True)

        # 再给被唤醒的排队者一个调度机会，让 _waiting / 归还路径收敛，
        # 然后取走空闲与借出连接。此后 acquire 在锁内看到 _closed 会拒绝，
        # 不会再有新的借出。
        await self._wait_waiters_gone(1.0)

        async with self._cond:
            idle, self._idle = self._idle, []
            borrowed = list(self._borrowed)
            self._borrowed.clear()
            self._in_use = 0
            self._cleaning = 0
            self._cond.notify_all()

        for conn, _ in idle:
            await self._close_quietly(conn)
        for conn in borrowed:
            await self._close_quietly(conn)

        # 兜底：关闭登记表中仍存活的所有连接（例如归还竞态中漏掉的）。
        for _ in range(3):
            async with self._cond:
                remaining = list(self._open_conns)
            if not remaining:
                break
            for conn in remaining:
                await self._close_quietly(conn)

        async with self._cond:
            self._idle.clear()
            self._borrowed.clear()
            self._in_use = 0
            self._cleaning = 0
            self._cond.notify_all()
        logger.info("pool closed: %s", await self.stats())

    async def _wait_waiters_gone(self, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        async with self._cond:
            while self._waiting > 0:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                try:
                    await asyncio.wait_for(self._cond.wait(), remaining)
                except asyncio.TimeoutError:
                    break

    # -------------------------------------------------------- 借出 / 归还

    async def acquire(self, timeout: float | None) -> psycopg.AsyncConnection:
        """从池中取一条连接。

        在 `timeout` 秒内没有可用连接则抛出 AcquireTimeoutError
        （None 表示无限等待）。排队中的协程被取消时，其队列名额立即
        释放——排队请求从不持有连接名额。

        借出前如发现连接已死，或空闲时间过长且 SELECT 1 验证失败，
        则将其转入清理/更换并继续等下一条，不会把坏连接交给调用方。
        池关闭后（或关闭过程中）抛 PoolClosedError。
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            conn, idle_since = await self._take_idle(deadline)
            try:
                if await self._verify_checkout(conn, idle_since):
                    return conn
            except BaseException:
                # 借出途中被取消（如排队后客户端断开）：连接已计入 in_use，
                # 必须归还，不能让它随取消一起“消失”。release 自身先完成
                # 状态转移，因此 shield 保证不会卡住计数。
                async with self._cond:
                    still_borrowed = conn in self._borrowed
                if still_borrowed:
                    await asyncio.shield(self.release(conn, dirty=True))
                raise
            # 验证失败：连接已按脏连接送清理/更换，在剩余预算内重试
            if deadline is not None and time.monotonic() >= deadline:
                self.counters["acquire_timeouts"] += 1
                raise AcquireTimeoutError(
                    f"no connection available within {timeout}s")

    async def _take_idle(
        self, deadline: float | None
    ) -> tuple[psycopg.AsyncConnection, float]:
        async with self._cond:
            self._waiting += 1
            try:
                while True:
                    if self._closed:
                        raise PoolClosedError("pool is closed")
                    if self._idle:
                        conn, idle_since = self._idle.pop()
                        self._in_use += 1
                        self._borrowed.add(conn)
                        self.counters["acquired"] += 1
                        self._cond.notify_all()
                        return conn, idle_since
                    if deadline is None:
                        await self._cond.wait()
                        continue
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        self.counters["acquire_timeouts"] += 1
                        raise AcquireTimeoutError("no connection available")
                    try:
                        await asyncio.wait_for(self._cond.wait(), remaining)
                    except asyncio.TimeoutError:
                        self.counters["acquire_timeouts"] += 1
                        raise AcquireTimeoutError(
                            "no connection available") from None
            finally:
                self._waiting -= 1
                self._cond.notify_all()

    async def _verify_checkout(self, conn, idle_since: float) -> bool:
        """借出前的最后把关。本地状态免费检查总是做；空闲太久的连接
        额外做一次 SELECT 1 活性验证。"""
        if not self._looks_clean(conn):
            await self.release(conn, dirty=True)
            return False
        after = self.cfg.checkout_verify_after
        if after is None or time.monotonic() - idle_since < after:
            return True
        try:
            async with conn.cursor() as cur:
                await asyncio.wait_for(
                    cur.execute("SELECT 1"), self.cfg.checkout_verify_timeout)
        except Exception:
            logger.info("checkout verify failed; recycling connection")
            await self.release(conn, dirty=True)
            return False
        if self._looks_clean(conn):
            return True
        await self.release(conn, dirty=True)
        return False

    async def release(
        self,
        conn: psycopg.AsyncConnection,
        *,
        dirty: bool,
        pending: asyncio.Task | None = None,
    ) -> None:
        """归还 acquire() 借出的连接。

        干净的连接直接回到空闲队列；脏连接（查询超时 / 客户端断开 /
        SQL 报错）转入后台清理，只有在会话状态被验证干净后才可再次
        借出，无法验证的关闭并更换。本函数不会在清理上阻塞调用方。

        若池已进入关停：干净连接直接关闭；脏连接由关停流程接管，
        不再启动后台清理、也不再补开连接。
        """
        if pending is not None:
            pending.add_done_callback(_consume_task_exception)

        clean = not dirty and self._looks_clean(conn)
        spawn_cleanup = False
        close_now = False
        async with self._cond:
            borrowed = conn in self._borrowed
            if borrowed:
                self._borrowed.discard(conn)
                self._in_use -= 1
            if clean and borrowed and not self._closed:
                self._idle.append((conn, time.monotonic()))
                self.counters["released_clean"] += 1
                self._cond.notify_all()
                return
            if clean and not borrowed and not self._closed:
                # 重复归还的干净连接：不改变池状态，也不关闭（它仍在池中）。
                self._cond.notify_all()
                return
            if (not clean and borrowed and not self._closed
                    and conn in self._open_conns):
                self._cleaning += 1
                spawn_cleanup = True
            else:
                close_now = True
            self._cond.notify_all()

        if spawn_cleanup:
            self._spawn_cleanup(conn, pending)
        elif close_now:
            # 关停接管（或重复归还的脏连接）：不再走清理预算，直接关闭。
            # 关闭连接会由服务端终止仍在执行的查询；同时取消客户端侧任务。
            if pending is not None and not pending.done():
                pending.cancel()
            await self._close_quietly(conn)

    # ------------------------------------------------------------ 内部实现

    def _looks_clean(self, conn: psycopg.AsyncConnection) -> bool:
        try:
            return (
                not conn.closed
                and not getattr(conn, "broken", False)
                and conn.info.transaction_status == TransactionStatus.IDLE
            )
        except Exception:
            return False

    def spawn(self, coro) -> asyncio.Task:
        """在池的后台任务集中运行一个协程（供清理与演示任务使用）。"""
        task = asyncio.create_task(coro)
        self._bg.add(task)
        task.add_done_callback(self._bg.discard)
        task.add_done_callback(_consume_task_exception)
        return task

    def _spawn_cleanup(self, conn, pending) -> asyncio.Task:
        task = asyncio.create_task(self._recycle(conn, pending))
        self._cleanup_tasks.add(task)
        self._bg.add(task)
        task.add_done_callback(self._bg.discard)
        task.add_done_callback(self._cleanup_tasks.discard)
        task.add_done_callback(_consume_task_exception)
        return task

    async def _recycle(self, conn, pending) -> None:
        task = asyncio.current_task()
        reusable = None
        conn_closed = False
        try:
            try:
                ok = await self._sanitize(conn, pending)
            except asyncio.CancelledError:
                raise
            except Exception:
                logger.exception("sanitize crashed")
                ok = False

            if ok and not self._closed:
                reusable = conn
                self.counters["recycled"] += 1
                logger.info("dirty connection cleaned and reused")
            else:
                await self._close_quietly(conn)
                conn_closed = True
                if ok:
                    # 已清理干净，但池正在关停：不再复用，也不再补开。
                    logger.info("dirty connection cleaned; closing on shutdown")
                elif not self._closed:
                    self.counters["replaced"] += 1
                    logger.info("connection discarded; opening a replacement")
                    try:
                        reusable = await self._connect_with_retry(0)  # 0 = 一直重试
                    except PoolClosedError:
                        reusable = None
        except asyncio.CancelledError:
            # 关停接管：连接由 finally 关闭、计数由 finally 收敛，然后
            # 正常返回（不向外抛），避免清理任务以“被取消”收场而让状态
            # 停在旧值。
            logger.info("cleanup interrupted by shutdown; closing connection")
        finally:
            try:
                if reusable is None and not conn_closed:
                    # 被取消（关停接管）或异常退出：确保连接一定被关闭。
                    # shield：即使再次被取消，也等关闭完成再收尾。
                    await asyncio.shield(self._close_quietly(conn))
            finally:
                queued = await self._finish_cleanup(task, reusable)
        if reusable is not None and not queued:
            # 清理成功时池已经进入关停：不回空闲队列，也不补开新连接，
            # 直接在关停流程之外关闭（在锁外执行，避免阻塞其他协程）。
            await self._close_quietly(reusable)

    async def _finish_cleanup(self, task: asyncio.Task, reusable) -> bool:
        """收敛 cleaning / 清理任务登记；对重复取消保持健壮。

        返回 True 表示 reusable 已交给空闲队列（所有权已转移）。
        """
        while True:
            try:
                async with self._cond:
                    self._cleaning -= 1
                    self._cleanup_tasks.discard(task)
                    queued = reusable is not None and not self._closed
                    if queued:
                        self._idle.append((reusable, time.monotonic()))
                    self._cond.notify_all()
                return queued
            except asyncio.CancelledError:
                continue

    async def _sanitize(self, conn, pending) -> bool:
        """确认连接的会话状态已清理才返回 True。"""
        if conn.closed or getattr(conn, "broken", False):
            return False
        try:
            return await asyncio.wait_for(
                self._sanitize_inner(conn, pending), self.cfg.cleanup_timeout
            )
        except Exception:
            logger.warning("sanitize failed", exc_info=True)
            return False

    async def _sanitize_inner(self, conn, pending) -> bool:
        # 1) 查询可能仍在服务端执行：发送服务端取消，并等待客户端侧的
        #    查询任务观察到取消结果。
        still_running = pending is not None and not pending.done()
        if still_running or conn.info.transaction_status == TransactionStatus.ACTIVE:
            await self._server_cancel(conn)
        if still_running:
            try:
                await asyncio.wait_for(asyncio.shield(pending), self.cfg.drain_grace)
            except Exception:
                pass
            if not pending.done():
                return False  # 查询不肯结束 -> 无法信任该会话
        # 2) 回滚任何遗留 / 失败的事务。
        status = conn.info.transaction_status
        if status in (TransactionStatus.INTRANS, TransactionStatus.INERROR):
            await conn.rollback()
        # 3) 验证会话可用且处于空闲。
        async with conn.cursor() as cur:
            await cur.execute("SELECT 1")
            row = await cur.fetchone()
        return (
            row is not None
            and tuple(row) == (1,)
            and conn.info.transaction_status == TransactionStatus.IDLE
        )

    async def _server_cancel(self, conn) -> None:
        try:
            result = conn.cancel()
            if inspect.isawaitable(result):  # 兼容不同 psycopg 版本
                await result
            self.counters["server_cancels"] += 1
        except Exception:
            logger.warning("server-side cancel failed", exc_info=True)

    async def _close_quietly(self, conn) -> None:
        """关闭连接并从登记表移除；重复关闭是安全的。"""
        if conn not in self._open_conns:
            # 已由别处关闭，或从未登记（连接创建后立刻被关停拒绝）。
            try:
                if not conn.closed:
                    await asyncio.wait_for(
                        conn.close(), self.cfg.close_timeout)
            except Exception:
                logger.warning("error while closing connection", exc_info=True)
            return
        try:
            await asyncio.wait_for(conn.close(), self.cfg.close_timeout)
        except Exception:
            logger.warning("error while closing connection", exc_info=True)
        finally:
            self._open_conns.discard(conn)

    async def _connect(self) -> psycopg.AsyncConnection:
        if self._closed:
            raise PoolClosedError("pool is closed")
        conn = await psycopg.AsyncConnection.connect(
            **self.cfg.dsn,
            autocommit=True,
            application_name="ro-api",
            connect_timeout=int(self.cfg.connect_timeout),
            # 会话级只读：本 API 是只读查询服务
            options="-c default_transaction_read_only=on",
        )
        if self._closed:
            # 连接建立期间池开始关停：不得把新连接纳入池中。
            try:
                await asyncio.wait_for(conn.close(), self.cfg.close_timeout)
            except Exception:
                logger.warning(
                    "error closing connection opened during shutdown",
                    exc_info=True)
            raise PoolClosedError("pool closed during connect")
        self._open_conns.add(conn)
        return conn

    async def _connect_with_retry(self, retries: int) -> psycopg.AsyncConnection:
        """retries <= 0 表示一直重试；关停开始后立即放弃。"""
        attempt = 0
        while True:
            if self._closed:
                raise PoolClosedError("pool is closed")
            try:
                return await self._connect()
            except PoolClosedError:
                raise
            except Exception:
                attempt += 1
                if 0 < retries <= attempt:
                    raise
                logger.warning("connect failed (attempt %d), retrying", attempt)
                await asyncio.sleep(self.cfg.retry_interval)

    # ------------------------------------------------------------ 指标

    async def stats(self) -> dict:
        async with self._cond:
            return {
                "size": self.cfg.size,
                "idle": len(self._idle),
                "in_use": self._in_use,
                "cleaning": self._cleaning,
                "waiting": self._waiting,
                "opened_connections": len(self._open_conns),
                "closed": self._closed,
                "counters": dict(self.counters),
            }
