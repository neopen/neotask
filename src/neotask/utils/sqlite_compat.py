"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: sqlite_compat.py
@Description: SQLite 异步连接兼容助手 - 把 aiosqlite 连接绑定到专用事件循环，
             避免 TaskPool 内部 loop 与调用方 loop 共用同一连接时报跨 loop 错误。
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/10/29
"""

from __future__ import annotations

import asyncio
import math
import threading
from pathlib import Path
from typing import Any, Awaitable, Callable, Dict, Iterable, List, Optional, Tuple, Union, cast

import aiosqlite

from neotask.utils.dedicated_loop import DedicatedLoopError, get_shared_loop, run_on_loop

# 数据库路径类型（与 aiosqlite.connect 保持一致）
DatabasePath = Union[str, Path]

#: 连接级默认 PRAGMA。
#: - ``busy_timeout`` 必须最先设置：并发建连时后续 PRAGMA（尤其切 WAL）可能
#:   需要等锁，需要 busy handler 生效而不是立刻抛 ``database is locked``；
#: - ``journal_mode=WAL``：允许读写并发，避免写事务阻塞读取；
#: - ``synchronous=NORMAL``：WAL 下不再每次提交都 fsync，写入吞吐提升一个量级。
DEFAULT_PRAGMAS: Tuple[str, ...] = (
    "PRAGMA busy_timeout=30000",
    "PRAGMA journal_mode=WAL",
    "PRAGMA synchronous=NORMAL",
)


def _is_readonly_sql(sql: str) -> bool:
    """判断语句是否只读（只读语句走读连接）。"""
    head = sql.lstrip()[:6].upper()
    return head == "SELECT" or sql.lstrip()[:4].upper() == "WITH"


class _GroupTransactionItem:
    """组提交批次中的一笔 ``run_transaction`` 调用。"""

    __slots__ = ("exception", "factory", "future", "result")

    def __init__(self, factory: Callable[[aiosqlite.Connection], Awaitable[Any]]) -> None:
        self.factory = factory
        self.future: Optional[asyncio.Future] = None
        self.result: Any = None
        self.exception: Optional[BaseException] = None


class LoopBoundCursor:
    """代理 ``aiosqlite.Cursor``。

    **所有**语句都返回已缓冲游标：结果行 / ``description`` / ``rowcount``
    在 :meth:`LoopBoundSQLiteConnection.execute` 内一次取完并关闭底层语句，
    此后 ``fetch*`` 只读取内存副本。原因有两条：

    - 读语句：SQLite 的读快照在语句存活期间固定，若 ``execute`` 与 ``fetch``
      分两次投递，其它协程在此期间发起的 SELECT 会复用同一条读连接上尚未
      结束的旧快照，读到写入提交前的陈旧数据（跨实例状态判定会因此误判）；
    - 写语句（如 ``DELETE ... RETURNING``）：语句存活期间连接仍处于事务中，
      若此时其它协程的写触发 ``commit()``，SQLite 会直接报
      ``cannot commit transaction - SQL statements in progress``。
    """

    def __init__(
            self,
            owner: "LoopBoundSQLiteConnection",
            cursor: Optional[Any] = None,
            *,
            rows: Optional[List[Any]] = None,
            description: Any = None,
            rowcount: int = -1,
            lastrowid: Any = None,
    ) -> None:
        self._owner = owner
        self._cursor: Any = cursor
        # 已缓冲模式：语句在 execute 内一次性取完结果并关闭游标
        self._rows = rows
        self._pos = 0
        self._description = description
        self._rowcount = rowcount
        self._lastrowid = lastrowid

    async def fetchone(self) -> Optional[Any]:
        if self._rows is not None:
            if self._pos >= len(self._rows):
                return None
            row = self._rows[self._pos]
            self._pos += 1
            return row
        return await self._owner._dispatch(self._cursor.fetchone)

    async def fetchmany(self, size: Optional[int] = None) -> Iterable[Any]:
        if self._rows is not None:
            # 与 sqlite3 默认行为一致：不传 size 时取 arraysize（默认 1）行
            count = 1 if size is None else max(0, size)
            chunk = self._rows[self._pos:self._pos + count]
            self._pos += len(chunk)
            return chunk
        if size is None:
            return await self._owner._dispatch(self._cursor.fetchmany)
        return await self._owner._dispatch(lambda: self._cursor.fetchmany(size))

    async def fetchall(self) -> Iterable[Any]:
        if self._rows is not None:
            chunk = self._rows[self._pos:]
            self._pos = len(self._rows)
            return chunk
        return await self._owner._dispatch(self._cursor.fetchall)

    async def close(self) -> None:
        if self._rows is not None:
            self._rows = []
            self._pos = 0
            return
        await self._owner._dispatch(self._cursor.close)

    @property
    def description(self) -> Any:
        """列描述信息（供 ``dict(zip(...))`` 使用）"""
        if self._rows is not None:
            return self._description
        return self._cursor.description

    @property
    def rowcount(self) -> int:
        """受影响的行数"""
        if self._rows is not None:
            return self._rowcount
        return self._cursor.rowcount

    @property
    def lastrowid(self) -> Optional[int]:
        """最后插入行的 ID"""
        if self._rows is not None:
            return cast(Optional[int], self._lastrowid)
        return self._cursor.lastrowid

    async def __aenter__(self) -> "LoopBoundCursor":
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self.close()


class LoopBoundSQLiteConnection:
    """绑定到专用事件循环的 ``aiosqlite.Connection`` 代理。

    用法与 ``aiosqlite.Connection`` 基本一致：

    >>> conn = create_connection("tasks.db")
    >>> cursor = await conn.execute("SELECT 1")
    >>> row = await cursor.fetchone()
    >>> await conn.commit()
    >>> await conn.close()

    背景：``aiosqlite`` 的每次调用都会在“当前 loop”上创建 Future 并由后台线程回填，
    连接对象本身在旧版本 / 部分使用方式下会与创建它的 loop 耦合。NeoTask 中
    ``TaskPool`` 内部守护 loop 与调用方 loop 并存，因此把所有 SQL 操作统一投递到
    共享专用 loop，彻底消除跨 loop 访问。
    """

    def __init__(
            self,
            database: DatabasePath,
            *,
            row_factory: Optional[Callable[..., Any]] = None,
            pragmas: Optional[Iterable[str]] = None,
            **connect_kwargs: Any,
    ) -> None:
        self._database = database
        self._row_factory = row_factory
        self._pragmas = tuple(DEFAULT_PRAGMAS if pragmas is None else pragmas)
        self._connect_kwargs = connect_kwargs
        # 自动提交模式（isolation_level=None）下 commit() 在 SQLite 层是空操作。
        # 记在连接上，commit() 直接返回，省掉一次跨 loop 派发（约 0.2ms/次）。
        # 未显式给出 isolation_level 时按 aiosqlite 默认（隐式事务）处理，
        # 保证直接构造代理的调用方仍能正常提交。
        self._autocommit = connect_kwargs.get("isolation_level", "") is None
        # 调用方是否通过本代理显式执行过 BEGIN：自动提交模式下只有这种情况
        # 的 commit() 才有实际内容，其余可直接 no-op（省一次跨 loop 派发）。
        self._explicit_transaction = False
        # 读写分离：同一进程内用两条连接。
        # - 写连接只执行 INSERT/UPDATE/DELETE，永远不会持有读事务，写操作直接
        #   申请写锁，遇到其它进程持锁时由 busy_timeout 正常排队等待；
        # - 读连接只执行 SELECT，WAL 下读不阻塞写。
        # 若读写共用一条连接，某个 SELECT 游标未关闭期间（读事务仍在），随后的
        # 写会走「读转写升级」路径，此时 SQLite 不调用 busy handler，立刻抛
        # database is locked，多进程并发下会造成任务状态写入失败。
        self._write_conn: Optional[aiosqlite.Connection] = None
        self._read_conn: Optional[aiosqlite.Connection] = None
        self._bound_loop: Optional[asyncio.AbstractEventLoop] = None
        # 建连串行锁：在专用 loop 内惰性创建，避免并发协程重复建连与 PRAGMA 竞争
        self._connect_lock: Optional[asyncio.Lock] = None
        # 写串行锁：在专用 loop 内惰性创建。所有写操作（含批量事务）共用一把锁，
        # 杜绝多个协程的 BEGIN/COMMIT 在同一写连接上交错（见 executemany_transaction）。
        self._write_lock: Optional[asyncio.Lock] = None
        # 读串行锁：把「执行 + 取完 + 关闭」合成一个不可分割的读语句。SQLite 的
        # 读快照在语句存活期间固定，两条并发 SELECT 若在连接上交错，后发起的一条
        # 会复用前一条的旧快照，读到写入提交前的数据。
        self._read_lock: Optional[asyncio.Lock] = None
        # 组提交（group commit，v1.14 C4b）：默认关闭；开启后把并发
        # run_transaction 调用合并进同一个 BEGIN IMMEDIATE / COMMIT；任一条
        # 失败时整批回滚并按序逐条重放，隔离失败并保持逐事务提交语义。
        self._group_commit_enabled = False
        self._group_commit_max_batch = 16
        self._group_commit_window_ms = 1.0
        self._gc_queue: List[_GroupTransactionItem] = []
        self._gc_wakeup: Optional[asyncio.Event] = None
        self._gc_flusher: Optional[asyncio.Task] = None
        self._gc_loop: Optional[asyncio.AbstractEventLoop] = None
        self._gc_stats: Dict[str, int] = {
            "batches": 0,
            "transactions": 0,
            "rollbacks": 0,
            "commit_failures": 0,
        }

    def configure_group_commit(
            self,
            *,
            enabled: Optional[bool] = None,
            max_batch: Optional[int] = None,
            window_ms: Optional[float] = None,
    ) -> None:
        """配置 SQLite 组提交（默认关闭；参数非法时抛 ``ValueError``）。"""
        if max_batch is not None:
            if (
                    isinstance(max_batch, bool)
                    or not isinstance(max_batch, int)
                    or max_batch < 1
            ):
                raise ValueError("group_commit max_batch must be a positive integer")
        if window_ms is not None:
            if (
                    isinstance(window_ms, bool)
                    or not isinstance(window_ms, (int, float))
                    or not math.isfinite(float(window_ms))
                    or float(window_ms) < 0
            ):
                raise ValueError("group_commit window_ms must be a non-negative finite number")
        if enabled is not None:
            self._group_commit_enabled = bool(enabled)
        if max_batch is not None:
            self._group_commit_max_batch = max_batch
        if window_ms is not None:
            self._group_commit_window_ms = float(window_ms)

    def _reset_group_state(self) -> None:
        """丢弃绑定旧 loop 的组提交队列与 flusher（在连接关闭/loop 重建时调用）。"""
        self._gc_queue = []
        self._gc_wakeup = None
        self._gc_flusher = None
        self._gc_loop = None

    def _connect_lock_on_loop(self) -> asyncio.Lock:
        """返回建连串行锁，必要时创建（必须在专用 loop 内调用）。"""
        if self._connect_lock is None:
            self._connect_lock = asyncio.Lock()
        return self._connect_lock

    def _write_lock_on_loop(self) -> asyncio.Lock:
        """返回写串行锁，必要时创建（必须在专用 loop 内调用）。

        锁绑定到专用 loop：所有写命令都投递到该 loop 执行，单线程内用 asyncio.Lock
        即可把并发写串行化。loop 重建时随连接一起丢弃（见 _run / close）。
        """
        if self._write_lock is None:
            self._write_lock = asyncio.Lock()
        return self._write_lock

    def _read_lock_on_loop(self) -> asyncio.Lock:
        """返回读串行锁，必要时创建（必须在专用 loop 内调用）。"""
        if self._read_lock is None:
            self._read_lock = asyncio.Lock()
        return self._read_lock

    @property
    def closed(self) -> bool:
        """底层连接是否已关闭。"""
        return self._write_conn is None and self._read_conn is None

    async def _ensure_connection(self, readonly: bool = False) -> aiosqlite.Connection:
        """在专用 loop 内惰性建立读/写连接。

        ``aiosqlite.connect`` 是异步的，多个并发命令可能同时走到这里；建立完成后
        再检查一次，若已有其它协程先完成建连，则关闭本次多出来的连接，避免出现
        多条连接同时写同一个库文件。
        """
        attr = "_read_conn" if readonly else "_write_conn"
        existing = getattr(self, attr)
        if existing is not None:
            return existing
        async with self._connect_lock_on_loop():
            existing = getattr(self, attr)
            if existing is not None:
                return existing
            conn = await aiosqlite.connect(self._database, **self._connect_kwargs)
            try:
                if self._row_factory is not None:
                    conn.row_factory = self._row_factory
                # 连接建立后立即应用 PRAGMA（必须在任何业务读写之前），全部完成
                # 后才发布到实例属性。若提前发布，并发协程会用未初始化的连接
                # 开启事务，随后 PRAGMA synchronous 报「Safety level may not be
                # changed inside a transaction」。
                # PRAGMA 会返回结果行，游标必须显式关闭：未关闭的语句会一直持有
                # 读事务，后续写会被当作「读转写升级」而绕过 busy_timeout。
                for pragma in self._pragmas:
                    pragma_cursor = await conn.execute(pragma)
                    await pragma_cursor.close()
                await conn.commit()
            except BaseException:
                try:
                    await conn.close()
                except Exception:
                    pass
                raise
            setattr(self, attr, conn)
            return conn

    async def _run(
            self,
            factory: Callable[[aiosqlite.Connection], Awaitable[Any]],
            readonly: bool = False,
    ) -> Any:
        """把 ``factory(conn)`` 投递到专用 loop 执行。"""
        for attempt in range(2):
            loop = get_shared_loop()

            # 专用 loop 被重建时，旧连接绑定在已关闭的 loop 上，不能继续复用；
            # 丢弃后在新的 loop 中重新建连（与 Redis 代理保持一致的防御逻辑）。
            if (self._write_conn is not None or self._read_conn is not None) \
                    and self._bound_loop is not loop:
                self._write_conn = None
                self._read_conn = None
                # 旧锁绑定在已关闭的 loop 上，随连接一起丢弃，在新 loop 重建
                self._connect_lock = None
                self._write_lock = None
                self._read_lock = None
                self._reset_group_state()
            self._bound_loop = loop

            async def _runner() -> Any:
                conn = await self._ensure_connection(readonly)
                return await factory(conn)

            try:
                return await run_on_loop(_runner, loop=loop)
            except DedicatedLoopError as exc:
                # 协程尚未开始执行时命令无副作用，换新 loop 重试一次
                if exc.started or attempt == 1:
                    raise
        raise AssertionError("unreachable")

    async def _dispatch(self, fn: Callable[[], Awaitable[Any]]) -> Any:
        """在连接所属的专用 loop 中执行一个零参协程工厂（供 Cursor 代理复用）"""
        loop = self._bound_loop
        if loop is None or loop.is_closed() or not loop.is_running():
            # 原 loop 已不可用（被重建/关闭），回退到当前共享 loop
            loop = get_shared_loop()
        return await run_on_loop(fn, loop=loop)

    async def execute(self, sql: str, parameters: Optional[Iterable[Any]] = None) -> LoopBoundCursor:
        """执行 SQL 并返回 loop 安全的（已缓冲）游标代理。

        SELECT / WITH 走只读连接，其余语句走写连接（见 ``__init__`` 注释）。

        两类语句都在锁内把「执行 → 取完 → 关闭」一次完成：

        - 只读：快照在语句开始时固定，若中途让出给其它协程，它们随后发起的
          SELECT 会复用本语句尚未结束的旧快照，读到已提交写入之前的陈旧数据；
        - 写：``DELETE ... RETURNING`` 之类返回行的语句在语句存活期间会让连接
          停留在事务中，若让出锁后其它协程触发 ``commit()``，SQLite 会报
          ``cannot commit transaction - SQL statements in progress``。
        """
        readonly = _is_readonly_sql(sql)
        if not readonly and sql.lstrip()[:5].upper() == "BEGIN":
            self._explicit_transaction = True

        async def _factory(conn: aiosqlite.Connection) -> LoopBoundCursor:
            async def _exec() -> Any:
                if parameters is None:
                    return await conn.execute(sql)
                return await conn.execute(sql, parameters)

            lock = self._read_lock_on_loop() if readonly else self._write_lock_on_loop()
            async with lock:
                cursor = await _exec()
                try:
                    rows = await cursor.fetchall()
                    description = cursor.description
                    rowcount = cursor.rowcount if not readonly else -1
                    lastrowid = cursor.lastrowid if not readonly else None
                finally:
                    await cursor.close()
            return LoopBoundCursor(
                self,
                rows=list(rows),
                description=description,
                rowcount=rowcount,
                lastrowid=lastrowid,
            )

        return await self._run(_factory, readonly=readonly)

    async def executemany(
            self,
            sql: str,
            parameters: Iterable[Iterable[Any]],
    ) -> LoopBoundCursor:
        """批量执行 SQL（持写串行锁，返回已缓冲游标）。"""

        async def _factory(conn: aiosqlite.Connection) -> LoopBoundCursor:
            async with self._write_lock_on_loop():
                cursor = await conn.executemany(sql, parameters)
                try:
                    rowcount = cursor.rowcount
                finally:
                    await cursor.close()
            return LoopBoundCursor(self, rows=[], rowcount=rowcount)

        return await self._run(_factory)

    async def executemany_transaction(
            self,
            sql: str,
            parameters: Iterable[Iterable[Any]],
    ) -> None:
        """单事务批量写入：``BEGIN IMMEDIATE → executemany → 关闭游标 → COMMIT``。

        整个事务作为**一次**投递在专用 loop 内执行，并全程持有写串行锁：
        其它协程的写（单条 execute / commit / 另一个批量事务）无法落入本事务
        窗口，从根本上消除共享连接上的两类竞态——
        ``cannot start a transaction within a transaction``（并发 BEGIN）与
        ``cannot commit transaction - SQL statements in progress``（COMMIT 时
        另有活跃语句）。任意一条失败整批回滚。

        注意：事务内部直接使用底层 ``conn``，不能再调用本代理的 execute/commit
        等加锁方法，否则会对非重入锁二次加锁而死锁。
        """

        async def _factory(conn: aiosqlite.Connection) -> None:
            async with self._write_lock_on_loop():
                try:
                    begin_cursor = await conn.execute("BEGIN IMMEDIATE")
                    await begin_cursor.close()
                    cursor = await conn.executemany(sql, parameters)
                    await cursor.close()
                    await conn.commit()
                except BaseException:
                    await conn.rollback()
                    raise

        await self._run(_factory)

    async def statements_transaction(
            self,
            items: Iterable[Tuple[str, Iterable[Any]]],
    ) -> None:
        """多语句单事务：``BEGIN IMMEDIATE → 逐条 execute → COMMIT``。

        与 :meth:`executemany_transaction` 的区别是每条语句可以不同
        （如「写 checkpoint 分表 + 更新任务标记」）。原子性约定与实现纪律相同：

        - 整个事务作为**一次**投递在专用 loop 内执行，并全程持有写串行锁；
        - 事务体内直接使用底层 ``conn``，不得回调本代理的 execute/commit
          等加锁方法，否则会对非重入锁二次加锁而死锁；
        - 任一语句失败整体 ``rollback`` 并原样抛出。

        空列表视为 no-op。
        """
        statements = list(items)
        if not statements:
            return

        async def _factory(conn: aiosqlite.Connection) -> None:
            async with self._write_lock_on_loop():
                try:
                    begin_cursor = await conn.execute("BEGIN IMMEDIATE")
                    await begin_cursor.close()
                    for sql, parameters in statements:
                        cursor = await conn.execute(sql, parameters)
                        await cursor.close()
                    await conn.commit()
                except BaseException:
                    await conn.rollback()
                    raise

        await self._run(_factory)

    async def run_transaction(
            self,
            factory: Callable[[aiosqlite.Connection], Awaitable[Any]],
    ) -> Any:
        """在单事务内执行 ``factory(conn)`` 并返回其结果。

        与 :meth:`statements_transaction` 相同：``BEGIN IMMEDIATE → factory →
        COMMIT``，整个事务一次投递并持有写串行锁，失败整体回滚。区别是事务
        体可以读取查询结果（如容量校验），用于把「查一次 + 写一次」合并成一次
        跨 loop 往返。

        启用组提交（:meth:`configure_group_commit`）后，并发调用会被合并到同一
        个 ``BEGIN IMMEDIATE / COMMIT`` 中；批次内任一条失败时整批回滚并按原顺序
        逐条重放，成功项各自提交、失败项各自回滚，等价于逐事务提交语义；每条调用
        都在所在批次提交完成后才返回。事务体内直接使用底层 ``conn``，不得回调本代理
        的 execute/commit 等加锁方法，否则会二次加锁而死锁。
        """
        if self._group_commit_enabled:
            async def _grouped(conn: aiosqlite.Connection) -> Any:
                return await self._enqueue_group_transaction(factory)

            return await self._run(_grouped)

        async def _factory(conn: aiosqlite.Connection) -> Any:
            async with self._write_lock_on_loop():
                try:
                    begin_cursor = await conn.execute("BEGIN IMMEDIATE")
                    await begin_cursor.close()
                    result = await factory(conn)
                    await conn.commit()
                    return result
                except BaseException:
                    await conn.rollback()
                    raise

        return await self._run(_factory)

    async def _enqueue_group_transaction(
            self,
            factory: Callable[[aiosqlite.Connection], Awaitable[Any]],
    ) -> Any:
        """把一笔事务放进当前 loop 的组提交队列，等待批次提交结果。"""
        loop = asyncio.get_running_loop()
        if self._gc_loop is not loop:
            self._reset_group_state()
            self._gc_loop = loop
        if self._gc_wakeup is None:
            self._gc_wakeup = asyncio.Event()
        item = _GroupTransactionItem(factory)
        future = loop.create_future()
        item.future = future
        self._gc_queue.append(item)
        self._gc_wakeup.set()
        if self._gc_flusher is None or self._gc_flusher.done():
            self._gc_flusher = loop.create_task(self._gc_flusher_main(loop))
        return await future

    async def _gc_flusher_main(self, loop: asyncio.AbstractEventLoop) -> None:
        """组提交协调循环：按批大小或合并窗口收集事务并一次提交。"""
        try:
            while True:
                wakeup = self._gc_wakeup
                if wakeup is None:
                    wakeup = asyncio.Event()
                    self._gc_wakeup = wakeup
                if not self._gc_queue:
                    wakeup.clear()
                    await wakeup.wait()
                    continue
                max_batch = self._group_commit_max_batch
                window_ms = self._group_commit_window_ms
                if window_ms > 0 and len(self._gc_queue) < max_batch:
                    deadline = loop.time() + window_ms / 1000.0
                    wakeup.clear()
                    while len(self._gc_queue) < max_batch:
                        remaining = deadline - loop.time()
                        if remaining <= 0:
                            break
                        try:
                            await asyncio.wait_for(wakeup.wait(), timeout=remaining)
                        except asyncio.TimeoutError:
                            break
                        wakeup.clear()
                batch = self._gc_queue[:max_batch]
                if not batch:
                    continue
                del self._gc_queue[:len(batch)]
                try:
                    conn = await self._ensure_connection(readonly=False)
                    async with self._write_lock_on_loop():
                        await self._execute_group_batch(conn, batch)
                except asyncio.CancelledError as exc:
                    for item in batch:
                        self._resolve_group_item(item, exc=exc)
                    raise
                except BaseException as exc:
                    for item in batch:
                        self._resolve_group_item(item, exc=exc)
                    continue
        except asyncio.CancelledError:
            self._fail_pending_group(RuntimeError("SQLite connection closed"))
            raise
        except BaseException as exc:
            self._fail_pending_group(exc)
            raise

    def _fail_pending_group(self, exc: BaseException) -> None:
        pending = self._gc_queue
        self._gc_queue = []
        for item in pending:
            self._resolve_group_item(item, exc=exc)

    def _resolve_group_item(
            self,
            item: _GroupTransactionItem,
            *,
            result: Any = None,
            exc: Optional[BaseException] = None,
    ) -> None:
        future = item.future
        if future is None or future.done():
            return
        item.future = None
        if exc is not None:
            future.set_exception(exc)
        else:
            future.set_result(result)

    async def _begin_immediate(self, conn: aiosqlite.Connection) -> None:
        cursor = await conn.execute("BEGIN IMMEDIATE")
        await cursor.close()

    async def _rollback_quietly(self, conn: aiosqlite.Connection) -> None:
        try:
            await conn.rollback()
        except BaseException:
            pass

    async def _run_single_transaction(
            self,
            conn: aiosqlite.Connection,
            item: _GroupTransactionItem,
    ) -> None:
        try:
            await self._begin_immediate(conn)
            result = await item.factory(conn)
            await conn.commit()
        except BaseException as exc:
            await self._rollback_quietly(conn)
            if not isinstance(exc, asyncio.CancelledError):
                self._gc_stats["rollbacks"] += 1
            self._resolve_group_item(item, exc=exc)
            if isinstance(exc, asyncio.CancelledError):
                raise
            return
        self._resolve_group_item(item, result=result)

    async def _replay_group_batch_individually(
            self,
            conn: aiosqlite.Connection,
            batch: List[_GroupTransactionItem],
    ) -> None:
        """整批回滚后按原顺序逐条重放，复现逐事务提交语义并隔离失败。"""
        for item in batch:
            try:
                await self._begin_immediate(conn)
                item.result = await item.factory(conn)
                await conn.commit()
            except asyncio.CancelledError as exc:
                await self._rollback_quietly(conn)
                item.exception = exc
                for pending in batch:
                    if pending is item:
                        continue
                    if pending.future is not None and not pending.future.done():
                        pending.exception = exc
                self._resolve_all_group_items(batch)
                raise
            except BaseException as exc:
                await self._rollback_quietly(conn)
                item.exception = exc
                self._gc_stats["rollbacks"] += 1
        self._resolve_all_group_items(batch)

    def _resolve_all_group_items(
            self, batch: List[_GroupTransactionItem]
    ) -> None:
        for item in batch:
            if item.exception is not None:
                self._resolve_group_item(item, exc=item.exception)
            else:
                self._resolve_group_item(item, result=item.result)

    async def _execute_group_batch(
            self,
            conn: aiosqlite.Connection,
            batch: List[_GroupTransactionItem],
    ) -> None:
        """组提交执行：无失败时一个事务统一提交；失败时整批回滚并逐条重放。

        事务体内不做逐条 SAVEPOINT（每条 SAVEPOINT/RELEASE 都是一次 SQLite
        命令往返，在并发批次里会抵消合并收益）。任一条事务体抛错时先整体回滚，
        再按原顺序逐条重放：成功项各自提交、失败项各自回滚，等价于逐事务提交
        的可见性与失败隔离。事务体内应只做数据库操作，避免依赖 Python 副作用
        的不可重放逻辑。
        """
        self._gc_stats["batches"] += 1
        self._gc_stats["transactions"] += len(batch)
        if len(batch) == 1:
            await self._run_single_transaction(conn, batch[0])
            return

        try:
            await self._begin_immediate(conn)
        except BaseException as exc:
            self._gc_stats["commit_failures"] += 1
            for item in batch:
                self._resolve_group_item(item, exc=exc)
            if isinstance(exc, asyncio.CancelledError):
                raise
            return

        failure: Optional[BaseException] = None
        try:
            for item in batch:
                item.result = await item.factory(conn)
        except BaseException as exc:
            failure = exc

        if failure is None:
            try:
                await conn.commit()
            except BaseException as exc:
                await self._rollback_quietly(conn)
                self._gc_stats["commit_failures"] += 1
                for item in batch:
                    self._resolve_group_item(item, exc=exc)
                if isinstance(exc, asyncio.CancelledError):
                    raise
                return
            self._resolve_all_group_items(batch)
            return

        await self._rollback_quietly(conn)
        if isinstance(failure, asyncio.CancelledError):
            for item in batch:
                self._resolve_group_item(item, exc=failure)
            raise failure
        await self._replay_group_batch_individually(conn, batch)

    async def executescript(self, sql_script: str) -> LoopBoundCursor:
        """执行 SQL 脚本（持写串行锁，执行完立即关闭底层语句）。"""

        async def _factory(conn: aiosqlite.Connection) -> LoopBoundCursor:
            async with self._write_lock_on_loop():
                cursor = await conn.executescript(sql_script)
                try:
                    rowcount = cursor.rowcount
                finally:
                    await cursor.close()
            return LoopBoundCursor(self, rows=[], rowcount=rowcount)

        return await self._run(_factory)

    async def commit(self) -> None:
        """提交事务（自动提交模式下为安全 no-op，仅作用于写连接）。

        自动提交模式下每条语句自成事务，没有显式 BEGIN 时 commit 无内容可提交。
        ``in_transaction`` 的判定必须在专用 loop 内、写串行锁内完成：锁外读取
        到的状态可能属于其它协程正在执行的事务，据此发起 COMMIT 会提交别人的
        半成品事务，或在语句仍活跃时触发
        ``cannot commit transaction - SQL statements in progress``。
        """

        if self._write_conn is None:
            return
        # 自动提交且未显式 BEGIN：每条语句自成事务，commit 无内容可提交
        if self._autocommit and not self._explicit_transaction:
            return

        async def _factory(conn: aiosqlite.Connection) -> None:
            async with self._write_lock_on_loop():
                self._explicit_transaction = False
                if self._autocommit and not conn.in_transaction:
                    return
                await conn.commit()

        await self._run(_factory)

    async def rollback(self) -> None:
        """回滚事务（仅作用于写连接，持写串行锁）。"""
        self._explicit_transaction = False

        async def _factory(conn: aiosqlite.Connection) -> None:
            async with self._write_lock_on_loop():
                await conn.rollback()

        if self._write_conn is not None:
            await self._run(_factory)

    async def close(self) -> None:
        """关闭读/写连接（在专用 loop 中执行）。

        关闭后代理仍可再次使用：下次操作会自动重新建连。
        """
        write_conn, read_conn = self._write_conn, self._read_conn
        loop = self._bound_loop
        gc_loop = self._gc_loop
        gc_flusher = self._gc_flusher
        gc_pending = self._gc_queue
        self._write_conn = None
        self._read_conn = None
        self._bound_loop = None
        self._connect_lock = None
        self._write_lock = None
        self._read_lock = None
        self._explicit_transaction = False
        self._reset_group_state()

        # loop 已不可用时直接放弃：守护线程退出后连接随之释放
        if loop is None or loop.is_closed() or not loop.is_running():
            return

        if gc_loop is not None and gc_loop.is_running() and not gc_loop.is_closed():
            async def _stop_group_commit() -> None:
                for item in gc_pending:
                    self._resolve_group_item(
                        item, exc=RuntimeError("SQLite connection closed")
                    )
                if gc_flusher is not None and not gc_flusher.done():
                    gc_flusher.cancel()

            try:
                await run_on_loop(_stop_group_commit, loop=gc_loop)
            except Exception:
                pass

        for conn in (write_conn, read_conn):
            if conn is None:
                continue

            async def _close_connection(target=conn) -> None:
                await target.close()

            try:
                await run_on_loop(_close_connection, loop=loop)
            except DedicatedLoopError:
                # loop 已退出：连接随 aiosqlite 线程释放，不阻塞停机
                break

    async def __aenter__(self) -> "LoopBoundSQLiteConnection":

        async def _factory(conn: aiosqlite.Connection) -> "LoopBoundSQLiteConnection":
            return self

        return await self._run(_factory)

    async def __aexit__(self, exc_type, exc_val, exc_tb) -> None:
        await self.close()


def create_connection(
        database: DatabasePath,
        *,
        row_factory: Optional[Callable[..., Any]] = None,
        pragmas: Optional[Iterable[str]] = None,
        **connect_kwargs: Any,
) -> LoopBoundSQLiteConnection:
    """创建跨事件循环安全的异步 SQLite 连接代理。

    Args:
        database: 数据库文件路径（``str`` 或 ``Path``）。
        row_factory: 行工厂（如 ``aiosqlite.Row``），连接建立后自动设置。
        pragmas: 建连后执行的 PRAGMA，默认使用 :data:`DEFAULT_PRAGMAS`。
        **connect_kwargs: 透传给 ``sqlite3.connect`` 的参数（如 ``timeout``）。
    """
    # 使用自动提交模式（isolation_level=None）：每条语句各自成事务。
    # 多个协程共享同一条连接时，若使用隐式事务，一个协程的 commit() 可能落在
    # 另一个协程的语句执行中间，触发 "cannot commit transaction - SQL statements
    # in progress"；自动提交彻底消除了这种跨协程事务边界竞争。
    connect_kwargs.setdefault("isolation_level", None)
    return LoopBoundSQLiteConnection(
        database,
        row_factory=row_factory,
        pragmas=pragmas,
        **connect_kwargs,
    )


#: 同进程内按数据库路径共享的连接与引用计数。
_SHARED_CONNECTIONS: Dict[str, LoopBoundSQLiteConnection] = {}
_SHARED_REFS: Dict[str, int] = {}
_SHARED_LOCK = threading.Lock()


def _connection_key(database: DatabasePath) -> str:
    """把数据库路径归一化，作为共享连接的键。"""
    return str(Path(database).expanduser().resolve())


def acquire_shared_connection(
        database: DatabasePath,
        *,
        row_factory: Optional[Callable[..., Any]] = None,
        pragmas: Optional[Iterable[str]] = None,
        **connect_kwargs: Any,
) -> LoopBoundSQLiteConnection:
    """获取（必要时创建）同路径的共享连接，引用计数 +1。

    TaskRepository / QueueRepository / PeriodicStore 访问同一个库文件时共用一条
    连接，避免多个连接互抢写锁而出现 ``database is locked``，同时让并发写入
    自然合并到更少的提交批次。
    """
    key = _connection_key(database)
    with _SHARED_LOCK:
        conn = _SHARED_CONNECTIONS.get(key)
        if conn is None:
            conn = create_connection(
                database,
                row_factory=row_factory,
                pragmas=pragmas,
                **connect_kwargs,
            )
            _SHARED_CONNECTIONS[key] = conn
        _SHARED_REFS[key] = _SHARED_REFS.get(key, 0) + 1
        return conn


async def release_shared_connection(connection: LoopBoundSQLiteConnection) -> None:
    """释放共享连接，引用计数归零时真正关闭。

    非共享连接（由 :func:`create_connection` 直接创建）同样会被关闭，方便调用方
    统一使用。
    """
    should_close = True
    with _SHARED_LOCK:
        for key, candidate in _SHARED_CONNECTIONS.items():
            if candidate is connection:
                refs = _SHARED_REFS[key] - 1
                if refs > 0:
                    _SHARED_REFS[key] = refs
                    should_close = False
                else:
                    _SHARED_CONNECTIONS.pop(key, None)
                    _SHARED_REFS.pop(key, None)
                break

    if should_close:
        await connection.close()
