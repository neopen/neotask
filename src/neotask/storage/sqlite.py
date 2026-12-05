"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: sqlite.py
@Description: SQLite storage implementation.
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/3/27 23:55
"""

import json
import sqlite3
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple

from neotask.models.task import Task, TaskPriority, TaskStatus
from neotask.common.exceptions import TaskAlreadyExistsError
from neotask.core.signal import SIGNAL_DATA_KEY
from neotask.storage.base import (
    CheckpointRecord,
    CheckpointRepository,
    TaskRepository,
    QueueRepository,
    merge_cost_detail,
    new_cost_summary,
    waiting_timeout_at,
)
from neotask.utils import sqlite_compat

#: DELETE ... RETURNING 自 SQLite 3.35 起支持；多进程下用它把「取任务 + 出队」
#: 合并成一条原子语句，避免两个进程 SELECT 到同一批任务后重复执行。
_HAS_DELETE_RETURNING = sqlite3.sqlite_version_info >= (3, 35, 0)

#: tasks 表允许按字段更新的列
_TASK_COLUMNS = {
    "data", "status", "priority", "node_id", "retry_count", "ttl",
    "created_at", "started_at", "completed_at", "result", "error",
    "progress", "progress_message", "failure_reason",
    "checkpoint_version", "parent_task_id", "estimated_cost",
    "cost_tracking", "queue_wait_ms", "duration_ms", "restore_pending",
    "task_group",
}

#: v1.1.0 起新增的任务列：老库文件在启动期按此表自动补列。
#: 仅限“新增列 + 有默认值 + 不搬运数据”，跨后端搬迁仍走 scripts/migrate_*.py。
_NEW_TASK_COLUMNS = (
    ("failure_reason", "TEXT"),
    ("checkpoint_version", "INTEGER NOT NULL DEFAULT 0"),
    ("parent_task_id", "TEXT"),
    ("estimated_cost", "REAL NOT NULL DEFAULT 0.0"),
    ("cost_tracking", "TEXT"),
    ("queue_wait_ms", "REAL"),
    ("duration_ms", "REAL"),
    # v1.3.0：WAITING 任务的到期时刻，供超时扫描走索引；非等待任务为 NULL
    ("signal_timeout_at", "REAL"),
    ("restore_pending", "INTEGER NOT NULL DEFAULT 1"),
    # v1.5.0：业务分组，仅用于进程内分组限流
    ("task_group", "TEXT"),
)

#: 队列表结构与索引：任务仓储的「创建 + 入队」单事务快路径也要用到，
#: 由两个仓储共用同一份 DDL，避免各自维护容易出现漂移。
_QUEUE_SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS queue (
        task_id TEXT PRIMARY KEY,
        priority INTEGER NOT NULL,
        created_at TEXT NOT NULL,
        execute_at REAL
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_queue_order
    ON queue (priority ASC, created_at ASC)
    """,
)


async def _ensure_queue_schema(conn: Any) -> None:
    """确保队列表与出队索引存在（幂等，共享连接上只需成功一次）"""
    for statement in _QUEUE_SCHEMA_STATEMENTS:
        cursor = await conn.execute(statement)
        await cursor.close()
    cursor = await conn.execute("PRAGMA table_info(queue)")
    try:
        columns = {row[1] for row in await cursor.fetchall()}
    finally:
        await cursor.close()
    if "execute_at" not in columns:
        try:
            await conn.execute("ALTER TABLE queue ADD COLUMN execute_at REAL")
        except sqlite3.OperationalError as exc:
            if "duplicate column name" not in str(exc).lower():
                raise
        await conn.commit()


def _serialize_field(name: str, value: Any) -> Any:
    """把任务字段转换成 SQLite 可绑定的值"""
    if name == "status":
        return value.value if isinstance(value, TaskStatus) else value
    if name == "priority":
        return value.value if isinstance(value, TaskPriority) else value
    if name in ("created_at", "started_at", "completed_at"):
        if isinstance(value, datetime):
            return value.isoformat()
        return value
    if name == "data":
        return json.dumps(value) if value is not None else "{}"
    if name == "result":
        return json.dumps(value) if value is not None else None
    if name == "cost_tracking":
        return json.dumps(value) if value else None
    return value


def _row_to_task(row: Dict[str, Any]) -> Task:
    """tasks 表的一行还原成 Task

    ``get`` / 条件查询 / ``list`` 三条读取路径共用：新增列只需在这里登记一次，
    避免多处手工映射漏字段。老库尚未补列时由 ``.get`` 兜默认值。
    """
    return Task.from_dict({
        "task_id": row["task_id"],
        "data": row["data"],
        "status": row["status"],
        "priority": row["priority"],
        "node_id": row["node_id"],
        "retry_count": row["retry_count"],
        "ttl": row.get("ttl", 3600),
        "created_at": row["created_at"],
        "started_at": row["started_at"],
        "completed_at": row["completed_at"],
        "result": row["result"],
        "error": row["error"],
        "progress": row.get("progress", 0.0),
        "progress_message": row.get("progress_message", ""),
        "failure_reason": row.get("failure_reason"),
        "task_group": row.get("task_group"),
        "checkpoint_version": row.get("checkpoint_version", 0),
        "parent_task_id": row.get("parent_task_id"),
        "estimated_cost": row.get("estimated_cost", 0.0),
        "cost_tracking": row.get("cost_tracking"),
        "queue_wait_ms": row.get("queue_wait_ms"),
        "duration_ms": row.get("duration_ms"),
        "restore_pending": row.get("restore_pending", 1),
    })


class SQLiteTaskRepository(TaskRepository):
    """SQLite-based task repository."""

    #: 任务数据落盘，重启后可恢复
    is_persistent = True

    def __init__(
            self,
            db_path: Optional[str] = None,
            *,
            pragmas: Optional[Iterable[str]] = None,
    ):
        self.db_path = Path(db_path or "/data/tasks.db")
        self._pragmas = pragmas

        # 自动创建所有缺失的父目录（如 data 文件夹）
        # parents=True 表示如果父目录不存在一并创建
        # exist_ok=True 表示如果文件夹已存在则不报错
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = None
        self._initialized = False

    async def _ensure_init(self) -> None:
        """Ensure database is initialized.

        多个协程（如池启动阶段的队列恢复与首个 submit）可能并发进入；不能仅凭
        ``_conn`` 非空就跳过建表，否则后到者会在建表完成前执行查询。
        """
        if self._initialized:
            return
        if self._conn is None:
            # loop 安全连接：所有 SQL 操作统一在专用事件循环执行；
            # 同路径的任务/队列仓储共用一条连接，避免互抢写锁
            self._conn = sqlite_compat.acquire_shared_connection(
                self.db_path,
                pragmas=self._pragmas,
            )
        conn = self._conn
        await self._init_db(conn)
        if self._conn is conn:
            self._initialized = True

    async def ensure_ready(self) -> None:
        """启动期建表并补齐新增列（1.0.x 老库升级）"""
        await self._ensure_init()

    async def _init_db(self, conn) -> None:
        """Initialize database tables asynchronously."""
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS tasks (
                task_id TEXT PRIMARY KEY,
                data TEXT NOT NULL,
                status TEXT NOT NULL,
                priority INTEGER NOT NULL,
                node_id TEXT NOT NULL,
                retry_count INTEGER NOT NULL,
                ttl INTEGER DEFAULT 3600,
                created_at TEXT NOT NULL,
                started_at TEXT,
                completed_at TEXT,
                result TEXT,
                error TEXT,
                progress REAL DEFAULT 0.0,
                progress_message TEXT DEFAULT ''
            )
        """)
        # v1.1.0 起的新列不写进上面的 CREATE TABLE，统一由 _add_missing_columns 补齐：
        # 新建库当场 ALTER 一次，1.0.x 老库同样走这条路，新列只在一处声明。
        await self._add_missing_columns(conn)
        # 等待超时扫描只取到期行：部分索引让查询在万级等待任务下仍是范围查找
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_tasks_waiting_timeout "
            f"ON tasks(signal_timeout_at) WHERE status = '{TaskStatus.WAITING.value}'"
        )
        await self._backfill_signal_timeouts(conn)
        await conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_tasks_status 
            ON tasks(status)
        """)
        await conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_tasks_priority 
            ON tasks(priority)
        """)
        # task_id 为主键，无需额外索引；created_at 用于按时间范围统计/清理
        await conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_tasks_created_at
            ON tasks(created_at)
        """)
        # 父子查询路径：get_children() 按 parent_task_id 过滤
        await conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_tasks_parent
            ON tasks(parent_task_id)
        """)
        # 「创建 + 入队」单事务快路径会写 queue 表，这里顺带保证其结构存在
        await _ensure_queue_schema(conn)
        await conn.commit()

    async def _add_missing_columns(self, conn) -> None:
        """启动期为已存在的 ``tasks`` 表补齐新增列（只加列，不搬运数据）

        1.0.x 的老库文件缺列时逐条 ``ALTER TABLE ADD COLUMN``；新列默认值由
        SQLite 在读取时给出，无需回填。列名来自模块常量而非外部输入，
        因此拼接 DDL 不存在注入面。
        """
        cursor = await conn.execute("PRAGMA table_info(tasks)")
        try:
            rows = await cursor.fetchall()
        finally:
            await cursor.close()

        present = {row[1] for row in rows}
        for name, column_type in _NEW_TASK_COLUMNS:
            if name in present:
                continue
            try:
                await conn.execute(f"ALTER TABLE tasks ADD COLUMN {name} {column_type}")
            except sqlite3.OperationalError as exc:
                # 启动期并发（同库多仓储 / 多进程同时打开老库）：另一方可先补列，
                # 此时本次 ALTER 必然报重复列，忽略即可；其它错误照常抛出。
                if "duplicate column name" not in str(exc).lower():
                    raise

    async def _backfill_signal_timeouts(self, conn) -> None:
        """为升级前已处于 WAITING 的任务补 ``signal_timeout_at``

        v1.3.0 的等待超时只存在于 ``data`` JSON 里；补列后不回溯的话，升级
        前挂起的任务不会被超时扫描命中。只在 ``signal_timeout_at IS NULL``
        的等待任务上执行，补完后是空操作。
        """
        cursor = await conn.execute(
            "SELECT task_id, data FROM tasks "
            "WHERE status = ? AND signal_timeout_at IS NULL",
            (TaskStatus.WAITING.value,),
        )
        try:
            rows = await cursor.fetchall()
        finally:
            await cursor.close()

        updates = []
        for task_id, raw in rows:
            try:
                data = json.loads(raw) if isinstance(raw, str) else raw
            except (ValueError, TypeError):
                continue
            if not isinstance(data, dict):
                continue
            entry = data.get(SIGNAL_DATA_KEY)
            if not isinstance(entry, dict):
                continue
            timeout_at = entry.get("timeout_at")
            if timeout_at is None:
                continue
            try:
                updates.append((float(timeout_at), task_id))
            except (TypeError, ValueError):
                continue

        if updates:
            await conn.executemany(
                "UPDATE tasks SET signal_timeout_at = ? WHERE task_id = ?",
                updates,
            )

    @staticmethod
    def _task_values(task: Task) -> tuple:
        """任务行的绑定参数（与 INSERT 列顺序一致）"""
        return (
            task.task_id,
            json.dumps(task.data),
            task.status.value,
            task.priority.value,
            task.node_id,
            task.retry_count,
            getattr(task, 'ttl', 3600),
            task.created_at.isoformat(),
            task.started_at.isoformat() if task.started_at else None,
            task.completed_at.isoformat() if task.completed_at else None,
            json.dumps(task.result) if task.result is not None else None,
            task.error,
            getattr(task, 'progress', 0.0),
            getattr(task, 'progress_message', ''),
            getattr(task, 'failure_reason', None),
            getattr(task, 'checkpoint_version', 0),
            getattr(task, 'parent_task_id', None),
            getattr(task, 'estimated_cost', 0.0),
            json.dumps(task.cost_tracking) if task.cost_tracking else None,
            getattr(task, 'queue_wait_ms', None),
            getattr(task, 'duration_ms', None),
            waiting_timeout_at(task),
            int(task.restore_pending),
            getattr(task, 'group', None),
        )

    @staticmethod
    def _append_timeout_column(
            task: Task, columns: list, params: list
    ) -> None:
        """status/data 一起写时同步等待超时列

        超时只在 ``data.__signal__.timeout_at`` 里变化，部分字段写入
        （进度、重试计数等）不会影响索引，跳过以免每次写都重算 JSON。
        """
        if "status" not in columns and "data" not in columns:
            return
        columns.append("signal_timeout_at")
        params.append(waiting_timeout_at(task))

    async def save(self, task: Task) -> None:
        await self._ensure_init()
        await self._conn.execute("""
            INSERT OR REPLACE INTO tasks 
            (task_id, data, status, priority, node_id, retry_count, ttl,
             created_at, started_at, completed_at, result, error, progress, progress_message,
             failure_reason, checkpoint_version, parent_task_id, estimated_cost,
             cost_tracking, queue_wait_ms, duration_ms, signal_timeout_at,
             restore_pending, task_group)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, self._task_values(task))
        await self._conn.commit()

    async def save_if_absent(self, task: Task) -> bool:
        """插入新任务；主键已存在则跳过（单条语句完成查重 + 写入）"""
        await self._ensure_init()
        cursor = await self._conn.execute("""
            INSERT OR IGNORE INTO tasks 
            (task_id, data, status, priority, node_id, retry_count, ttl,
             created_at, started_at, completed_at, result, error, progress, progress_message,
             failure_reason, checkpoint_version, parent_task_id, estimated_cost,
             cost_tracking, queue_wait_ms, duration_ms, signal_timeout_at,
             restore_pending, task_group)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        """, self._task_values(task))
        inserted = cursor.rowcount > 0
        await cursor.close()
        await self._conn.commit()
        return inserted

    async def save_if_absent_and_enqueue(
            self, task: Task, max_size: int
    ) -> Optional[bool]:
        """单事务完成「查重 → 写任务 → 容量校验 → 入队」

        提交快路径把原先的「INSERT 任务 → SELECT COUNT(*) → INSERT 队列」三次
        跨 loop 往返合并为一次事务：容量计数与两次写入在同一事务内完成，队列
        满时任务仍已落库（与 Redis 原子脚本语义一致），由调用方标记失败。

        Returns:
            True: 创建并入队成功
            False: 队列已满（任务已写入存储）
            None: 不会返回（该后端支持合并）

        Raises:
            TaskAlreadyExistsError: ``task_id`` 已存在
        """
        await self._ensure_init()
        queued_at = datetime.now().isoformat()
        conn = self._conn
        assert conn is not None

        async def _transaction(db) -> Optional[bool]:
            cursor = await db.execute(
                """
                INSERT OR IGNORE INTO tasks
                (task_id, data, status, priority, node_id, retry_count, ttl,
                 created_at, started_at, completed_at, result, error, progress, progress_message,
                 failure_reason, checkpoint_version, parent_task_id, estimated_cost,
                 cost_tracking, queue_wait_ms, duration_ms, signal_timeout_at,
                 restore_pending, task_group)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                self._task_values(task),
            )
            inserted = cursor.rowcount > 0
            await cursor.close()
            if not inserted:
                return None

            cursor = await db.execute("SELECT COUNT(*) FROM queue")
            try:
                row = await cursor.fetchone()
            finally:
                await cursor.close()
            if row is not None and int(row[0]) >= max_size:
                cursor = await db.execute(
                    "UPDATE tasks SET restore_pending = 0 WHERE task_id = ?",
                    (task.task_id,),
                )
                await cursor.close()
                return False

            cursor = await db.execute(
                "UPDATE tasks SET restore_pending = 1 WHERE task_id = ?",
                (task.task_id,),
            )
            await cursor.close()
            cursor = await db.execute(
                "INSERT OR REPLACE INTO queue (task_id, priority, created_at) VALUES (?, ?, ?)",
                (task.task_id, task.priority.value, queued_at),
            )
            await cursor.close()
            return True

        outcome = await conn.run_transaction(_transaction)
        if outcome is None:
            raise TaskAlreadyExistsError(task.task_id)
        return outcome

    async def save_batch_if_absent_and_enqueue(
            self,
            tasks: List[Task],
            max_size: int,
            all_or_nothing: bool = True,
    ) -> Tuple[List[str], List[bool]]:
        """单事务完成批量查重、任务写入、容量校验与入队。"""
        if not tasks:
            return [], []
        await self._ensure_init()
        now = datetime.now().isoformat()
        conn: Any = self._conn

        async def _transaction(db) -> Tuple[List[str], List[bool]]:
            saved: List[Task] = []
            for task in tasks:
                cursor = await db.execute(
                    """
                    INSERT OR IGNORE INTO tasks
                    (task_id, data, status, priority, node_id, retry_count, ttl,
                     created_at, started_at, completed_at, result, error,
                     progress, progress_message, failure_reason, checkpoint_version,
                     parent_task_id, estimated_cost, cost_tracking, queue_wait_ms,
                     duration_ms, signal_timeout_at, restore_pending, task_group)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?,
                            ?, ?, ?, ?, ?, ?, ?)
                    """,
                    self._task_values(task),
                )
                inserted = cursor.rowcount > 0
                await cursor.close()
                if inserted:
                    saved.append(task)

            saved_ids = [task.task_id for task in saved]
            results = [False] * len(saved)
            if not saved:
                return saved_ids, results

            cursor = await db.execute("SELECT COUNT(*) FROM queue")
            row = await cursor.fetchone()
            await cursor.close()
            current_size = int(row[0]) if row else 0
            existing_ids: set = set()
            for start in range(0, len(saved_ids), 900):
                chunk = saved_ids[start:start + 900]
                placeholders = ",".join("?" * len(chunk))
                cursor = await db.execute(
                    f"SELECT task_id FROM queue WHERE task_id IN ({placeholders})",
                    chunk,
                )
                rows = await cursor.fetchall()
                await cursor.close()
                existing_ids.update(row[0] for row in rows)
            if all_or_nothing and current_size + len(saved) - len(existing_ids) > max_size:
                return saved_ids, results

            size = current_size
            for index, task in enumerate(saved):
                present = task.task_id in existing_ids
                if not present and size >= max_size:
                    continue
                size += 0 if present else 1
                cursor = await db.execute(
                    "UPDATE tasks SET restore_pending = 1 WHERE task_id = ?",
                    (task.task_id,),
                )
                await cursor.close()
                cursor = await db.execute(
                    "INSERT OR REPLACE INTO queue "
                    "(task_id, priority, created_at) VALUES (?, ?, ?)",
                    (task.task_id, task.priority.value, now),
                )
                await cursor.close()
                results[index] = True
            return saved_ids, results

        saved_ids, results = await conn.run_transaction(_transaction)
        return list(saved_ids), [bool(value) for value in results]

    async def mark_restorable_and_enqueue(
            self,
            task_id: str,
            priority: int,
            delay: float = 0,
            max_size: Optional[int] = None,
    ) -> bool:
        """单事务更新恢复标记并入队，失败时不改变任务或队列。"""
        await self._ensure_init()
        now = datetime.now().isoformat()
        execute_at = time.time() + delay if delay > 0 else None

        async def _transaction(db) -> bool:
            cursor = await db.execute(
                "SELECT 1 FROM tasks WHERE task_id = ? AND status = ?",
                (task_id, TaskStatus.PENDING.value),
            )
            pending = await cursor.fetchone()
            await cursor.close()
            if pending is None:
                return False

            cursor = await db.execute(
                "SELECT 1 FROM queue WHERE task_id = ?", (task_id,)
            )
            present = await cursor.fetchone()
            await cursor.close()
            if present is None and max_size is not None:
                cursor = await db.execute("SELECT COUNT(*) FROM queue")
                row = await cursor.fetchone()
                await cursor.close()
                if row is not None and int(row[0]) >= max_size:
                    return False

            cursor = await db.execute(
                "UPDATE tasks SET restore_pending = 1 WHERE task_id = ?",
                (task_id,),
            )
            await cursor.close()
            if present:
                return True

            cursor = await db.execute(
                "INSERT OR REPLACE INTO queue "
                "(task_id, priority, created_at, execute_at) VALUES (?, ?, ?, ?)",
                (task_id, priority, now, execute_at),
            )
            await cursor.close()
            return True

        conn: Any = self._conn
        return bool(await conn.run_transaction(_transaction))

    async def save_batch(self, tasks: List[Task]) -> List[str]:
        """批量保存任务：单事务逐条 ``INSERT OR IGNORE`` 并按 rowcount 返回。

        预查会让并发同 ID 插入虚报成功；批内重复 ID 也会重复返回。
        """
        if not tasks:
            return []

        await self._ensure_init()
        params = [self._task_values(task) for task in tasks]

        async def _transaction(db) -> List[str]:
            saved = []
            for values in params:
                cursor = await db.execute("""
                    INSERT OR IGNORE INTO tasks
                    (task_id, data, status, priority, node_id, retry_count, ttl,
                     created_at, started_at, completed_at, result, error, progress, progress_message,
                     failure_reason, checkpoint_version, parent_task_id, estimated_cost,
                     cost_tracking, queue_wait_ms, duration_ms, signal_timeout_at,
                     restore_pending, task_group)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """, values)
                inserted = cursor.rowcount > 0
                await cursor.close()
                if inserted:
                    saved.append(values[0])
            return saved

        conn: Any = self._conn
        return list(await conn.run_transaction(_transaction))

    async def save_fields(self, task: Task, fields: Iterable[str]) -> bool:
        """只更新指定字段，避免高频状态变更重写整行（含 data/result JSON）"""
        await self._ensure_init()

        columns = [name for name in fields if name in _TASK_COLUMNS]
        if not columns:
            return False

        params = [
            _serialize_field(name, getattr(task, name, None))
            for name in columns
        ]
        self._append_timeout_column(task, columns, params)
        params.append(task.task_id)

        cursor = await self._conn.execute(
            f"UPDATE tasks SET {', '.join(f'{name} = ?' for name in columns)} "
            "WHERE task_id = ?",
            params
        )
        await self._conn.commit()
        return cursor.rowcount > 0

    async def save_fields_if_status(
            self, task: Task, fields: Iterable[str], expected
    ) -> bool:
        """状态 CAS：``UPDATE ... WHERE task_id = ? AND status = ?``

        状态比较与写入由同一条 UPDATE 完成，跨进程并发时数据库保证只有一个
        执行者能匹配到旧状态；整条语句放在写事务里执行，避免共享连接上
        其它写入插入到语句与提交之间。
        """
        await self._ensure_init()

        columns = [name for name in fields if name in _TASK_COLUMNS]
        if not columns:
            return False

        params = [
            _serialize_field(name, getattr(task, name, None))
            for name in columns
        ]
        self._append_timeout_column(task, columns, params)
        params.extend([task.task_id, self._status_value(expected)])

        async def _cas(db) -> bool:
            cursor = await db.execute(
                f"UPDATE tasks SET {', '.join(f'{name} = ?' for name in columns)} "
                "WHERE task_id = ? AND status = ?",
                params,
            )
            changed = cursor.rowcount
            await cursor.close()
            return bool(changed > 0)

        conn: Any = self._conn
        return bool(await conn.run_transaction(_cas))

    async def update_progress(
            self,
            task_id: str,
            progress: float,
            message: str = ""
    ) -> bool:
        """单条 UPDATE 更新进度，仅对未结束任务生效"""
        await self._ensure_init()
        cursor = await self._conn.execute(
            "UPDATE tasks SET progress = ?, progress_message = ? "
            "WHERE task_id = ? AND status NOT IN (?, ?, ?)",
            (
                progress,
                message,
                task_id,
                TaskStatus.SUCCESS.value,
                TaskStatus.FAILED.value,
                TaskStatus.CANCELLED.value,
            )
        )
        await self._conn.commit()
        return cursor.rowcount > 0

    async def update_progress_batch(
            self,
            updates: Dict[str, Tuple[float, str]],
    ) -> int:
        """单事务批量更新进度，减少提交次数"""
        if not updates:
            return 0
        await self._ensure_init()

        params = [
            (
                progress,
                message,
                task_id,
                TaskStatus.SUCCESS.value,
                TaskStatus.FAILED.value,
                TaskStatus.CANCELLED.value,
            )
            for task_id, (progress, message) in updates.items()
        ]
        cursor = await self._conn.executemany(
            "UPDATE tasks SET progress = ?, progress_message = ? "
            "WHERE task_id = ? AND status NOT IN (?, ?, ?)",
            params
        )
        await self._conn.commit()
        return len(params) if cursor.rowcount < 0 else cursor.rowcount

    async def get(self, task_id: str) -> Optional[Task]:
        await self._ensure_init()
        cursor = await self._conn.execute(
            "SELECT * FROM tasks WHERE task_id = ?",
            (task_id,)
        )
        try:
            row = await cursor.fetchone()
            columns = [desc[0] for desc in cursor.description]
        finally:
            # 必须关闭游标：未耗尽的 SELECT 会持有读事务，随后的写入会被
            # SQLite 当作「读转写升级」，在 WAL 下直接返回 database is locked
            # 且不经过 busy_timeout 等待。
            await cursor.close()

        if not row:
            return None

        return _row_to_task(dict(zip(columns, row)))

    async def delete(self, task_id: str) -> None:
        await self._ensure_init()
        await self._conn.execute("DELETE FROM tasks WHERE task_id = ?", (task_id,))
        await self._conn.commit()

    async def delete_batch(self, task_ids: List[str]) -> int:
        """批量删除任务"""
        if not task_ids:
            return 0

        await self._ensure_init()
        placeholders = ",".join("?" * len(task_ids))
        cursor = await self._conn.execute(
            f"DELETE FROM tasks WHERE task_id IN ({placeholders})",
            task_ids
        )
        await self._conn.commit()
        return cursor.rowcount

    async def list_by_status(self, status: TaskStatus, limit: int = 100, offset: int = 0) -> List[Task]:
        if limit <= 0:
            return []
        await self._ensure_init()
        cursor = await self._conn.execute(
            "SELECT * FROM tasks WHERE status = ? "
            "ORDER BY created_at DESC, task_id ASC LIMIT ? OFFSET ?",
            (status.value, limit, offset)
        )
        try:
            rows = await cursor.fetchall()
            columns = [desc[0] for desc in cursor.description]
        finally:
            await cursor.close()

        tasks = []
        for row in rows:
            tasks.append(_row_to_task(dict(zip(columns, row))))

        return tasks

    async def list_recent(self, limit: int = 100, offset: int = 0) -> List[Task]:
        if limit <= 0:
            return []
        await self._ensure_init()
        assert self._conn is not None
        cursor = await self._conn.execute(
            "SELECT * FROM tasks ORDER BY created_at DESC, task_id ASC LIMIT ? OFFSET ?",
            (limit, offset)
        )
        try:
            rows = await cursor.fetchall()
            columns = [desc[0] for desc in cursor.description]
        finally:
            await cursor.close()
        return [_row_to_task(dict(zip(columns, row))) for row in rows]

    async def count_by_status(self, status: TaskStatus) -> int:
        await self._ensure_init()
        cursor = await self._conn.execute(
            "SELECT COUNT(*) FROM tasks WHERE status = ?",
            (status.value,)
        )
        try:
            row = await cursor.fetchone()
        finally:
            await cursor.close()
        return int(row[0]) if row else 0

    async def list_expired_waiting(
            self,
            now: Optional[float] = None,
            limit: int = 1000,
            offset: int = 0,
    ) -> List[Task]:
        """等待超时任务：单条查询只取到期行，不再解码全部等待任务"""
        await self._ensure_init()
        current = time.time() if now is None else now
        conn: Any = self._conn
        cursor = await conn.execute(
            "SELECT * FROM tasks WHERE status = ? AND signal_timeout_at IS NOT NULL "
            "AND signal_timeout_at <= ? "
            "ORDER BY signal_timeout_at, task_id LIMIT ? OFFSET ?",
            (TaskStatus.WAITING.value, current, limit, offset),
        )
        try:
            rows = await cursor.fetchall()
            columns = [desc[0] for desc in cursor.description]
        finally:
            await cursor.close()
        return [
            _row_to_task(dict(zip(columns, row)))
            for row in rows
        ]

    async def oldest_pending_created_at(self) -> Optional[datetime]:
        """最早 PENDING 任务的创建时间（走 status 过滤的最小值查询）"""
        await self._ensure_init()
        conn: Any = self._conn
        cursor = await conn.execute(
            "SELECT MIN(created_at) FROM tasks WHERE status = ?",
            (TaskStatus.PENDING.value,)
        )
        try:
            row = await cursor.fetchone()
        finally:
            await cursor.close()
        if not row or not row[0]:
            return None
        try:
            return datetime.fromisoformat(row[0])
        except (ValueError, TypeError):
            return None

    async def list_by_parent(
            self, parent_task_id: str, limit: int = 100, offset: int = 0
    ) -> List[Task]:
        """走 ``idx_tasks_parent`` 索引按创建时间列出子任务"""
        await self._ensure_init()
        # 存量实现里 _conn 的类型标注为 None，这里用局部变量避开同类告警
        conn: Any = self._conn
        cursor = await conn.execute(
            "SELECT * FROM tasks WHERE parent_task_id = ? "
            "ORDER BY created_at ASC LIMIT ? OFFSET ?",
            (parent_task_id, limit, offset)
        )
        try:
            rows = await cursor.fetchall()
            columns = [desc[0] for desc in cursor.description]
        finally:
            await cursor.close()
        return [
            _row_to_task(dict(zip(columns, row)))
            for row in rows
        ]

    async def cost_summary(self, task_ids=None) -> Dict[str, Any]:
        """成本聚合：金额与计数下推 SQL，明细 JSON 在 Python 侧累加"""
        if task_ids is not None:
            # 指定任务列表时复用基类（按主键逐条读取，无需全表扫描）
            return await super().cost_summary(task_ids)

        await self._ensure_init()
        conn: Any = self._conn
        cursor = await conn.execute(
            "SELECT COUNT(*), "
            "COALESCE(SUM(estimated_cost), 0), "
            "SUM(CASE WHEN estimated_cost <> 0 "
            "OR (cost_tracking IS NOT NULL AND cost_tracking <> '') "
            "THEN 1 ELSE 0 END) "
            "FROM tasks"
        )
        try:
            row = await cursor.fetchone()
        finally:
            await cursor.close()

        summary = new_cost_summary()
        if row:
            summary["task_count"] = int(row[0] or 0)
            summary["tasks_with_cost"] = int(row[2] or 0)
            summary["estimated_cost"] = float(row[1] or 0.0)

        cursor = await conn.execute(
            "SELECT cost_tracking FROM tasks "
            "WHERE cost_tracking IS NOT NULL AND cost_tracking <> ''"
        )
        try:
            rows = await cursor.fetchall()
        finally:
            await cursor.close()

        for (raw,) in rows:
            try:
                detail = json.loads(raw)
            except (ValueError, TypeError):
                continue
            if isinstance(detail, dict):
                merge_cost_detail(summary, detail)
        return summary

    async def update_status(self, task_id: str, status: TaskStatus, **kwargs) -> bool:
        await self._ensure_init()

        # 构建单条 UPDATE，不做额外 EXISTS 查询
        updates = ["status = ?"]
        params: List[Any] = [status.value]

        for key, value in kwargs.items():
            if key in _TASK_COLUMNS:
                updates.append(f"{key} = ?")
                params.append(_serialize_field(key, value))

        updates.append(
            "signal_timeout_at = CASE WHEN ? = ? THEN CAST(json_extract("
            "CASE WHEN ? = 1 THEN ? ELSE data END, '$.\"__signal__\".timeout_at'"
            ") AS REAL) ELSE NULL END"
        )
        has_data_update = int("data" in kwargs)
        data_json = _serialize_field("data", kwargs.get("data")) if has_data_update else ""
        params.extend([
            status.value,
            TaskStatus.WAITING.value,
            has_data_update,
            data_json,
        ])

        params.append(task_id)

        cursor = await self._conn.execute(
            f"UPDATE tasks SET {', '.join(updates)} WHERE task_id = ?",
            params
        )
        await self._conn.commit()
        return cursor.rowcount > 0

    async def update_status_batch(
            self,
            updates: List[Tuple[str, TaskStatus, dict]]
    ) -> int:
        """批量更新任务状态

        Args:
            updates: 更新列表，每个元素为 (task_id, status, kwargs)

        Returns:
            成功更新的数量
        """
        if not updates:
            return 0

        await self._ensure_init()
        success_count = 0

        for task_id, status, kwargs in updates:
            try:
                result = await self.update_status(task_id, status, **kwargs)
                if result:
                    success_count += 1
            except Exception:
                continue

        return success_count

    async def exists(self, task_id: str) -> bool:
        await self._ensure_init()
        cursor = await self._conn.execute(
            "SELECT 1 FROM tasks WHERE task_id = ? LIMIT 1",
            (task_id,)
        )
        try:
            row = await cursor.fetchone()
        finally:
            await cursor.close()
        return row is not None

    async def close(self) -> None:
        """Close database connection."""
        conn = self._conn
        self._conn = None
        self._initialized = False
        if conn is not None:
            await sqlite_compat.release_shared_connection(conn)

    async def list(self) -> List[Task]:
        """List all tasks."""
        await self._ensure_init()
        cursor = await self._conn.execute("SELECT * FROM tasks")
        try:
            rows = await cursor.fetchall()
            columns = [desc[0] for desc in cursor.description]
        finally:
            await cursor.close()

        tasks = []
        for row in rows:
            tasks.append(_row_to_task(dict(zip(columns, row))))

        return tasks


class SQLiteQueueRepository(QueueRepository):
    """SQLite-based priority queue repository."""

    #: 队列落盘，重启后未执行的任务仍在队列中
    is_persistent = True
    supports_persistent_delayed = True

    def __init__(
            self,
            db_path: Optional[str] = None,
            *,
            pragmas: Optional[Iterable[str]] = None,
    ):
        self.db_path = Path(db_path or "tasks.db")
        self._pragmas = pragmas
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = None
        self._initialized = False

    async def _ensure_init(self) -> None:
        """Ensure database is initialized."""
        if self._initialized:
            return
        if self._conn is None:
            # 与任务仓储共用同一条连接，避免两连接互抢写锁
            self._conn = sqlite_compat.acquire_shared_connection(
                self.db_path,
                pragmas=self._pragmas,
            )
        conn = self._conn
        await self._init_db(conn)
        if self._conn is conn:
            self._initialized = True


    async def _init_db(self, conn) -> None:
        """Initialize database tables."""
        # 出队查询为 ORDER BY priority ASC, created_at ASC LIMIT ?，
        # 复合索引让取队首走索引有序扫描，避免每次出队全表扫描 + 排序
        await _ensure_queue_schema(conn)
        await conn.commit()

    async def push(self, task_id: str, priority: int, delay: float = 0) -> None:
        await self._ensure_init()
        import time
        from datetime import datetime
        await self._conn.execute(
            "INSERT OR REPLACE INTO queue (task_id, priority, created_at, execute_at) "
            "VALUES (?, ?, ?, ?)",
            (task_id, priority, datetime.now().isoformat(),
             time.time() + delay if delay > 0 else None),
        )
        await self._conn.commit()

    async def push_with_capacity(
            self, task_id: str, priority: int, delay: float, max_size: int
    ) -> bool:
        await self._ensure_init()
        now = datetime.now().isoformat()
        execute_at = time.time() + delay if delay > 0 else None

        async def _transaction(db) -> bool:
            cursor = await db.execute("DELETE FROM queue WHERE task_id = ?", (task_id,))
            removed = cursor.rowcount > 0
            await cursor.close()
            cursor = await db.execute("SELECT COUNT(*) FROM queue")
            row = await cursor.fetchone()
            await cursor.close()
            if not removed and row is not None and int(row[0]) >= max_size:
                return False
            cursor = await db.execute(
                "INSERT INTO queue (task_id, priority, created_at, execute_at) "
                "VALUES (?, ?, ?, ?)",
                (task_id, priority, now, execute_at),
            )
            await cursor.close()
            return True

        conn: Any = self._conn
        return bool(await conn.run_transaction(_transaction))

    async def push_batch_with_capacity(
            self, items: List[Tuple[str, int, float]], max_size: int
    ) -> List[bool]:
        if not items:
            return []
        await self._ensure_init()
        now = datetime.now().isoformat()
        now_ts = time.time()
        results: List[bool] = []

        async def _transaction(db) -> List[bool]:
            nonlocal results
            results = []
            for task_id, priority, delay in items:
                cursor = await db.execute(
                    "DELETE FROM queue WHERE task_id = ?", (task_id,)
                )
                removed = cursor.rowcount > 0
                await cursor.close()
                cursor = await db.execute("SELECT COUNT(*) FROM queue")
                row = await cursor.fetchone()
                await cursor.close()
                if not removed and row is not None and int(row[0]) >= max_size:
                    results.append(False)
                    continue
                cursor = await db.execute(
                    "INSERT INTO queue (task_id, priority, created_at, execute_at) "
                    "VALUES (?, ?, ?, ?)",
                    (
                        task_id,
                        priority,
                        now,
                        now_ts + delay if delay > 0 else None,
                    ),
                )
                await cursor.close()
                results.append(True)
            return results

        conn: Any = self._conn
        return list(await conn.run_transaction(_transaction))

    async def push_batch_all_or_nothing(
            self, items: List[Tuple[str, int, float]], max_size: int
    ) -> bool:
        """在同一写事务内校验整批容量，拒绝时不写入任何队列项。"""
        if not items:
            return True
        await self._ensure_init()
        now = datetime.now().isoformat()
        now_ts = time.time()
        unique_ids = list(dict.fromkeys(task_id for task_id, _, _ in items))

        async def _transaction(db) -> bool:
            cursor = await db.execute("SELECT COUNT(*) FROM queue")
            row = await cursor.fetchone()
            await cursor.close()
            current_size = int(row[0]) if row else 0
            existing = 0
            for start in range(0, len(unique_ids), 900):
                chunk = unique_ids[start:start + 900]
                placeholders = ",".join("?" * len(chunk))
                cursor = await db.execute(
                    f"SELECT COUNT(*) FROM queue WHERE task_id IN ({placeholders})",
                    chunk,
                )
                row = await cursor.fetchone()
                await cursor.close()
                existing += int(row[0]) if row else 0
            if current_size + len(unique_ids) - existing > max_size:
                return False

            for task_id, priority, delay in items:
                cursor = await db.execute(
                    "DELETE FROM queue WHERE task_id = ?", (task_id,)
                )
                await cursor.close()
                cursor = await db.execute(
                    "INSERT INTO queue (task_id, priority, created_at, execute_at) "
                    "VALUES (?, ?, ?, ?)",
                    (
                        task_id,
                        priority,
                        now,
                        now_ts + delay if delay > 0 else None,
                    ),
                )
                await cursor.close()
            return True

        conn: Any = self._conn
        return bool(await conn.run_transaction(_transaction))

    async def push_batch(self, items: List[Tuple[str, int]]) -> int:
        """批量入队：一次 ``executemany`` + 单事务提交"""
        if not items:
            return 0

        await self._ensure_init()
        from datetime import datetime
        now = datetime.now().isoformat()
        params = [(task_id, priority, now) for task_id, priority in items]

        # 单事务写入：整批原子提交，避免队列里出现半批任务；写锁串行化避免竞态
        await self._conn.executemany_transaction(
            "INSERT OR REPLACE INTO queue (task_id, priority, created_at) VALUES (?, ?, ?)",
            params
        )
        return len(items)

    async def pop(self, count: int = 1) -> List[str]:
        if count <= 0:
            return []
        await self._ensure_init()

        if _HAS_DELETE_RETURNING:
            # 单条语句完成「按优先级取任务 + 删除」，跨进程原子，不会重复认领
            cursor = await self._conn.execute(
                "DELETE FROM queue WHERE task_id IN ("
                "SELECT task_id FROM queue "
                "WHERE execute_at IS NULL OR execute_at <= ? "
                "ORDER BY CASE WHEN execute_at IS NULL THEN 0 ELSE 1 END, "
                "priority ASC, COALESCE(execute_at, created_at) ASC LIMIT ?"
                ") RETURNING task_id",
                (time.time(), count)
            )
            try:
                rows = await cursor.fetchall()
            finally:
                await cursor.close()
            await self._conn.commit()
            return [row[0] for row in rows]

        # 旧版 SQLite：无 RETURNING，SELECT + DELETE 非原子（仅单进程安全）
        cursor = await self._conn.execute(
            "SELECT task_id FROM queue "
            "WHERE execute_at IS NULL OR execute_at <= ? "
            "ORDER BY CASE WHEN execute_at IS NULL THEN 0 ELSE 1 END, "
            "priority ASC, COALESCE(execute_at, created_at) ASC LIMIT ?",
            (time.time(), count)
        )
        try:
            rows = await cursor.fetchall()
        finally:
            await cursor.close()
        task_ids = [row[0] for row in rows]

        if task_ids:
            placeholders = ",".join("?" * len(task_ids))
            await self._conn.execute(
                f"DELETE FROM queue WHERE task_id IN ({placeholders})",
                task_ids
            )
            await self._conn.commit()

        return task_ids

    async def remove(self, task_id: str) -> bool:
        await self._ensure_init()
        cursor = await self._conn.execute(
            "DELETE FROM queue WHERE task_id = ?",
            (task_id,)
        )
        await self._conn.commit()
        return cursor.rowcount > 0

    async def size(self) -> int:
        await self._ensure_init()
        cursor = await self._conn.execute("SELECT COUNT(*) FROM queue")
        try:
            row = await cursor.fetchone()
        finally:
            await cursor.close()
        return row[0] if row else 0

    async def delayed_size(self) -> int:
        await self._ensure_init()
        conn = self._conn
        assert conn is not None
        cursor = await conn.execute(
            "SELECT COUNT(*) FROM queue WHERE execute_at IS NOT NULL"
        )
        try:
            row = await cursor.fetchone()
        finally:
            await cursor.close()
        return row[0] if row else 0

    async def contains(self, task_id: str) -> bool:
        await self._ensure_init()
        conn = self._conn
        assert conn is not None
        cursor = await conn.execute(
            "SELECT 1 FROM queue WHERE task_id = ?", (task_id,)
        )
        try:
            return await cursor.fetchone() is not None
        finally:
            await cursor.close()

    async def promote_delayed(self) -> int:
        await self._ensure_init()
        conn = self._conn
        assert conn is not None
        cursor = await conn.execute(
            "UPDATE queue SET execute_at = NULL WHERE execute_at IS NOT NULL"
        )
        changed = cursor.rowcount
        await cursor.close()
        await conn.commit()
        return changed

    async def count_by_priority(self) -> Dict[int, int]:
        """按优先级分组计数（走 idx_queue_order 索引）"""
        await self._ensure_init()
        conn: Any = self._conn
        cursor = await conn.execute(
            "SELECT priority, COUNT(*) FROM queue WHERE execute_at IS NULL GROUP BY priority"
        )
        try:
            rows = await cursor.fetchall()
        finally:
            await cursor.close()
        return {int(priority): int(count) for priority, count in rows}

    async def peek(self, count: int = 1) -> List[str]:
        if count <= 0:
            return []
        await self._ensure_init()
        cursor = await self._conn.execute(
            "SELECT task_id FROM queue "
            "WHERE execute_at IS NULL OR execute_at <= ? "
            "ORDER BY CASE WHEN execute_at IS NULL THEN 0 ELSE 1 END, "
            "priority ASC, COALESCE(execute_at, created_at) ASC LIMIT ?",
            (time.time(), count)
        )
        try:
            rows = await cursor.fetchall()
        finally:
            await cursor.close()
        return [row[0] for row in rows]

    async def clear(self) -> None:
        await self._ensure_init()
        await self._conn.execute("DELETE FROM queue")
        await self._conn.commit()

    async def close(self) -> None:
        """Close database connection."""
        conn = self._conn
        self._conn = None
        self._initialized = False
        if conn is not None:
            await sqlite_compat.release_shared_connection(conn)


def _row_to_checkpoint(row: Tuple[Any, ...]) -> CheckpointRecord:
    """task_checkpoints 表的一行还原成 CheckpointRecord"""
    task_id, version, state, created_at = row
    try:
        parsed_state = json.loads(state) if state else {}
    except (ValueError, TypeError):
        parsed_state = {}
    if not isinstance(parsed_state, dict):
        parsed_state = {}
    try:
        created = datetime.fromisoformat(created_at)
    except (ValueError, TypeError):
        created = datetime.now(timezone.utc)
    return CheckpointRecord(
        task_id=task_id,
        version=int(version),
        state=parsed_state,
        created_at=created,
    )


class SQLiteCheckpointRepository(CheckpointRepository):
    """SQLite checkpoint 存储（独立表 + 原子标记更新）"""

    #: save() 在同一事务内更新 tasks.checkpoint_version
    handles_task_marker = True

    def __init__(
            self,
            db_path: Optional[str] = None,
            *,
            pragmas: Optional[Iterable[str]] = None,
            connection: Optional[Any] = None,
    ):
        self.db_path = Path(db_path or "/data/tasks.db")
        self._pragmas = pragmas
        # connection= 为测试注入：调用方持有生命周期，close() 不释放它。
        # 默认路径按 db_path 取共享连接（引用计数 +1），与任务仓储共用一条连接。
        self._conn = connection
        self._owns_connection = connection is None
        if self._owns_connection:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._initialized = False

    async def _ensure_init(self) -> None:
        if self._initialized:
            return
        if self._conn is None:
            self._conn = sqlite_compat.acquire_shared_connection(
                self.db_path,
                pragmas=self._pragmas,
            )
        conn = self._conn
        await self._init_db(conn)
        if self._conn is conn:
            self._initialized = True

    async def ensure_ready(self) -> None:
        """启动期创建 task_checkpoints 表"""
        await self._ensure_init()

    async def _init_db(self, conn: Any) -> None:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS task_checkpoints (
                task_id TEXT NOT NULL,
                version INTEGER NOT NULL,
                state TEXT NOT NULL,
                created_at TEXT NOT NULL,
                PRIMARY KEY (task_id, version)
            )
        """)
        await conn.commit()

    async def save(self, task_id: str, version: int, state: Dict[str, Any]) -> None:
        """写 checkpoint 并更新任务标记：两条语句同一事务提交"""
        await self._ensure_init()
        conn: Any = self._conn
        await conn.statements_transaction([
            (
                "INSERT OR REPLACE INTO task_checkpoints "
                "(task_id, version, state, created_at) VALUES (?, ?, ?, ?)",
                (
                    task_id,
                    int(version),
                    json.dumps(state, ensure_ascii=False),
                    datetime.now(timezone.utc).isoformat(),
                ),
            ),
            (
                "UPDATE tasks SET checkpoint_version = ? WHERE task_id = ?",
                (int(version), task_id),
            ),
        ])

    async def load_latest(self, task_id: str) -> Optional[CheckpointRecord]:
        await self._ensure_init()
        conn: Any = self._conn
        cursor = await conn.execute(
            "SELECT task_id, version, state, created_at FROM task_checkpoints "
            "WHERE task_id = ? ORDER BY version DESC LIMIT 1",
            (task_id,)
        )
        try:
            row = await cursor.fetchone()
        finally:
            await cursor.close()
        return _row_to_checkpoint(row) if row else None

    async def load(self, task_id: str, version: int) -> Optional[CheckpointRecord]:
        await self._ensure_init()
        conn: Any = self._conn
        cursor = await conn.execute(
            "SELECT task_id, version, state, created_at FROM task_checkpoints "
            "WHERE task_id = ? AND version = ?",
            (task_id, int(version))
        )
        try:
            row = await cursor.fetchone()
        finally:
            await cursor.close()
        return _row_to_checkpoint(row) if row else None

    async def prune(self, task_id: str, keep: int) -> int:
        """只保留版本号最大的 keep 个 checkpoint，返回淘汰数量"""
        await self._ensure_init()
        conn: Any = self._conn
        keep = max(0, int(keep))
        if keep == 0:
            cursor = await conn.execute(
                "DELETE FROM task_checkpoints WHERE task_id = ?", (task_id,)
            )
        else:
            cursor = await conn.execute(
                "DELETE FROM task_checkpoints WHERE task_id = ? "
                "AND version NOT IN ("
                "SELECT version FROM task_checkpoints WHERE task_id = ? "
                "ORDER BY version DESC LIMIT ?)",
                (task_id, task_id, keep)
            )
        removed = cursor.rowcount
        await cursor.close()
        await conn.commit()
        return max(0, int(removed or 0))

    async def delete(self, task_id: str) -> None:
        await self._ensure_init()
        conn: Any = self._conn
        await conn.execute(
            "DELETE FROM task_checkpoints WHERE task_id = ?", (task_id,)
        )
        await conn.commit()

    async def count(self) -> Optional[int]:
        """统计全部 checkpoint 版本数"""
        await self._ensure_init()
        conn: Any = self._conn
        cursor = await conn.execute("SELECT COUNT(*) FROM task_checkpoints")
        try:
            row = await cursor.fetchone()
        finally:
            await cursor.close()
        return int(row[0]) if row else 0

    async def close(self) -> None:
        conn = self._conn
        self._conn = None
        self._initialized = False
        if conn is not None and self._owns_connection:
            await sqlite_compat.release_shared_connection(conn)
