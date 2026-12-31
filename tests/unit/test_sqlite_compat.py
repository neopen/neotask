"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_sqlite_compat.py
@Description: sqlite_compat 跨事件循环连接回归测试 - 防止 aiosqlite 连接与单一 loop 耦合。
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/10/29
"""

import asyncio
import threading

import pytest

from neotask.utils.sqlite_compat import create_connection


def _use_connection_in_standalone_loop(conn) -> None:
    """在一个全新的（非测试）事件循环中建表并写入数据。"""

    async def _run() -> None:
        await conn.execute("CREATE TABLE IF NOT EXISTS kv (k TEXT PRIMARY KEY, v TEXT)")
        await conn.execute("INSERT OR REPLACE INTO kv VALUES (?, ?)", ("k", "from-loop-a"))
        await conn.commit()

    asyncio.run(_run())


@pytest.mark.asyncio
async def test_connection_reusable_across_event_loops(tmp_path):
    """同一连接先在独立 loop 中建连，再回到测试 loop 使用，不应报跨 loop 错误。"""
    conn = create_connection(str(tmp_path / "crossloop.db"))
    try:
        # 模拟 TaskPool 内部守护 loop：连接在另一个 loop 中首次使用
        await asyncio.get_running_loop().run_in_executor(
            None, _use_connection_in_standalone_loop, conn
        )

        # 切回当前测试 loop，继续使用同一个连接
        cursor = await conn.execute("SELECT v FROM kv WHERE k = ?", ("k",))
        row = await cursor.fetchone()
        assert row[0] == "from-loop-a"

        cursor = await conn.execute("SELECT k FROM kv")
        assert [r[0] for r in await cursor.fetchall()] == ["k"]

        cursor = await conn.execute("DELETE FROM kv WHERE k = ?", ("k",))
        assert cursor.rowcount == 1
        await conn.commit()

        # 关闭后再次使用应自动重建连接
        await conn.close()
        cursor = await conn.execute("SELECT COUNT(*) FROM kv")
        assert (await cursor.fetchone())[0] == 0
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_concurrent_read_does_not_reuse_stale_snapshot(tmp_path):
    """并发 SELECT 不得复用另一条未结束语句的旧快照

    SQLite 的读快照在语句存活期间固定：若 SELECT 执行后游标未取完/关闭，
    同一读连接上随后发起的另一个 SELECT 会读到该语句开始时的旧数据。
    读语句话必须在一次投递内完成「执行 + 取完 + 关闭」，否则跨实例状态
    判定会把已提交的 RUNNING/WAITING 读成 PENDING。
    """
    conn = create_connection(str(tmp_path / "snapshot.db"))
    try:
        await conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
        await conn.execute("INSERT INTO t (id, v) VALUES (1, ?)", ("old",))
        await conn.commit()

        # 第一个读只执行、不取行（快照此刻固定）
        first = await conn.execute("SELECT v FROM t WHERE id = 1")

        # 期间提交新值
        await conn.execute("UPDATE t SET v = ? WHERE id = 1", ("new",))
        await conn.commit()

        # 后发起的读必须看到新值，而不是复用第一个读的旧快照
        second = await conn.execute("SELECT v FROM t WHERE id = 1")
        assert (await second.fetchone())[0] == "new"
        assert (await first.fetchone())[0] == "old"
    finally:
        await conn.close()


def _init_repository_in_standalone_loop(repo) -> None:
    asyncio.run(repo._ensure_init())


@pytest.mark.asyncio
async def test_task_repository_across_event_loops(tmp_path):
    """SQLiteTaskRepository 在后台 loop 初始化后，可在调用方 loop 正常读写。"""
    from neotask.models.task import Task, TaskPriority
    from neotask.storage.sqlite import SQLiteTaskRepository

    repo = SQLiteTaskRepository(str(tmp_path / "tasks.db"))
    try:
        await asyncio.get_running_loop().run_in_executor(
            None, _init_repository_in_standalone_loop, repo
        )

        task = Task(task_id="cross-loop-1", data={"x": 1}, priority=TaskPriority.NORMAL)
        await repo.save(task)

        retrieved = await repo.get("cross-loop-1")
        assert retrieved is not None
        assert retrieved.task_id == "cross-loop-1"

        await repo.delete("cross-loop-1")
        assert await repo.get("cross-loop-1") is None
    finally:
        await repo.close()


def _init_periodic_store_in_standalone_loop(store) -> None:
    asyncio.run(store._ensure_init())


@pytest.mark.asyncio
async def test_periodic_store_across_event_loops(tmp_path):
    """SQLitePeriodicStore 同样支持跨 loop 读写。"""
    from neotask.storage.periodic import SQLitePeriodicStore

    store = SQLitePeriodicStore(str(tmp_path / "periodic.db"))
    try:
        await asyncio.get_running_loop().run_in_executor(
            None, _init_periodic_store_in_standalone_loop, store
        )

        await store.save_task("periodic-1", {"task_id": "periodic-1", "cron": "* * * * *"})
        loaded = await store.load_task("periodic-1")
        assert loaded is not None
        assert loaded["cron"] == "* * * * *"

        await store.save_execution("exec-1", {"task_id": "periodic-1", "status": "success"})
        executions = await store.load_executions("periodic-1")
        assert len(executions) == 1

        await store.delete_task("periodic-1")
        assert await store.load_task("periodic-1") is None
    finally:
        await store.close()


async def _count_commits(conn, calls) -> None:
    """把底层写连接的 commit 替换为计数版本"""
    write_conn = conn._write_conn
    assert write_conn is not None
    original = write_conn.commit

    async def counting_commit() -> None:
        calls.append(1)
        await original()

    write_conn.commit = counting_commit


@pytest.mark.asyncio
async def test_commit_skipped_in_autocommit_mode(tmp_path):
    """自动提交模式下 commit() 不再派发到底层连接（每条语句已自成事务）"""
    conn = create_connection(str(tmp_path / "autocommit.db"))
    try:
        await conn.execute("CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT)")
        await conn.execute("INSERT INTO kv VALUES (?, ?)", ("k", "v"))

        calls = []
        await _count_commits(conn, calls)
        await conn.commit()
        assert calls == []

        # 数据已落盘：commit 被跳过不影响可见性
        cursor = await conn.execute("SELECT v FROM kv WHERE k = ?", ("k",))
        assert (await cursor.fetchone())[0] == "v"
        await cursor.close()
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_commit_dispatched_when_not_autocommit(tmp_path):
    """显式隔离级别下 commit() 仍然生效，不能被短路掉"""
    conn = create_connection(str(tmp_path / "deferred.db"), isolation_level="DEFERRED")
    try:
        await conn.execute("CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT)")

        calls = []
        await _count_commits(conn, calls)
        await conn.commit()
        assert calls == [1]
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_commit_dispatched_after_manual_begin(tmp_path):
    """自动提交模式下手动 BEGIN 开启的事务仍需 commit 落地"""
    conn = create_connection(str(tmp_path / "manual-txn.db"))
    try:
        await conn.execute("CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT)")
        await conn.execute("BEGIN")
        await conn.execute("INSERT INTO kv VALUES (?, ?)", ("k", "v"))

        calls = []
        await _count_commits(conn, calls)
        await conn.commit()
        assert calls == [1]

        cursor = await conn.execute("SELECT v FROM kv WHERE k = ?", ("k",))
        assert (await cursor.fetchone())[0] == "v"
        await cursor.close()
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_returning_cursor_is_drained_before_concurrent_commit(tmp_path):
    """DELETE ... RETURNING 的语句必须在 commit 前收尾，否则共享连接报事务冲突"""
    conn = create_connection(str(tmp_path / "returning-commit.db"))
    try:
        await conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY)")
        await conn.execute("INSERT INTO t VALUES (1)")
        await conn.execute("BEGIN")

        cursor = await conn.execute("DELETE FROM t WHERE id = 1 RETURNING id")
        # 不先 fetch：实现必须在 execute 内取完并关闭底层游标，commit 才能进行
        await conn.commit()
        assert await cursor.fetchall() == [(1,)]

        result = await conn.execute("SELECT COUNT(*) FROM t")
        assert (await result.fetchone())[0] == 0
        await result.close()
    finally:
        await conn.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["run", "statements", "executemany"])
async def test_cancelled_begin_rolls_back_without_poisoning_connection(tmp_path, mode):
    """BEGIN 已执行后协程被取消，必须回滚，否则连接后续事务全部失败。

    事务的 BEGIN 与游标关闭必须落在 try 内：若取消恰好命中 BEGIN 的 await，
    未回滚的开放事务会让下一次 run_transaction 报
    ``cannot start a transaction within a transaction``。
    """
    conn = create_connection(str(tmp_path / f"cancel-begin-{mode}.db"))
    try:
        await conn.execute("CREATE TABLE t (x INTEGER)")
        raw = conn._write_conn
        assert raw is not None
        original_execute = raw.execute
        begun = threading.Event()

        async def delayed_begin(sql, *args, **kwargs):
            result = await original_execute(sql, *args, **kwargs)
            if isinstance(sql, str) and sql.lstrip().upper().startswith("BEGIN"):
                begun.set()
                await asyncio.sleep(30)
            return result

        raw.execute = delayed_begin

        async def body(db):
            await db.execute("INSERT INTO t (x) VALUES (1)")
            return 1

        if mode == "run":
            async def op():
                return await conn.run_transaction(body)
        elif mode == "statements":
            async def op():
                await conn.statements_transaction(
                    [("INSERT INTO t (x) VALUES (1)", ())]
                )
                return 1
        else:
            async def op():
                await conn.executemany_transaction(
                    "INSERT INTO t (x) VALUES (?)", ((1,),)
                )
                return 1

        task = asyncio.create_task(op())
        # 等 BEGIN 真正执行（跨专用 loop 线程），再取消：命中 begin 后的窗口
        await asyncio.to_thread(begun.wait, 5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        raw.execute = original_execute
        # 连接未被污染：下一次事务应正常提交
        assert await op() == 1
        cursor = await conn.execute("SELECT COUNT(*) FROM t")
        assert (await cursor.fetchone())[0] == 1
        await cursor.close()
    finally:
        await conn.close()
