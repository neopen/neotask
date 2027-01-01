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
from typing import (
    Any,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
    cast,
)

from neotask.common.exceptions import (
    EventCursorExpiredError,
    EventStoreFullError,
    TaskAlreadyExistsError,
)
from neotask.core.cost import round_cost
from neotask.core.signal import SIGNAL_DATA_KEY
from neotask.models.config import EventStoreConfig
from neotask.models.event import (
    EventDeadLetter,
    EventDelivery,
    EventDraft,
    EventRecord,
)
from neotask.models.idempotency import (
    IdempotencyRecord,
    IdempotencySubmitResult,
    IdempotencySubmitStatus,
    canonical_json,
)
from neotask.models.query import TaskQuery, normalize_limit, normalize_offset
from neotask.models.task import Task, TaskPriority, TaskStatus
from neotask.storage.base import (
    BlackboardStore,
    CheckpointRecord,
    CheckpointRepository,
    EventRepository,
    QueueRepository,
    TaskRepository,
    finalize_evaluation_summary,
    is_reserved_budget_scope_id,
    merge_cost_detail,
    merge_cost_summary,
    merge_evaluation_detail,
    new_cost_summary,
    new_evaluation_summary,
    normalize_blackboard_scope,
    record_task_cost,
    task_budget_scope_keys,
    validate_blackboard_key,
    validate_blackboard_max_entries,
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
    "progress", "progress_message", "progress_step", "progress_total_steps",
    "failure_reason",
    "checkpoint_version", "parent_task_id", "parent_trigger",
    "estimated_cost", "cost_tracking", "evaluation", "max_cost", "max_tokens",
    "queue_wait_ms", "duration_ms",
    "restore_pending", "task_group", "task_type", "batch_id", "session_id",
    "agent_id", "agent_version",
    "budget_scope_id", "budget_scope_max_cost", "budget_scope_max_tokens",
    "tags", "metadata", "max_retries", "retry_delay", "retry_backoff",
    "retry_max_delay", "error_info", "lock_fence", "executor_options",
}

#: tasks 表的 INSERT 列顺序与占位符；所有写入路径共用，避免多处列清单漂移
_TASK_INSERT_COLUMNS_SQL = (
    "task_id, data, status, priority, node_id, retry_count, ttl, "
    "created_at, started_at, completed_at, result, error, progress, "
    "progress_message, failure_reason, checkpoint_version, parent_task_id, "
    "estimated_cost, cost_tracking, queue_wait_ms, duration_ms, "
    "signal_timeout_at, restore_pending, task_group, task_type, batch_id, "
    "session_id, tags, metadata, max_retries, retry_delay, error_info, "
    "lock_fence, executor_options, progress_step, progress_total_steps, "
    "parent_trigger, retry_backoff, retry_max_delay, max_cost, max_tokens, "
    "evaluation, agent_id, agent_version, "
    "budget_scope_id, budget_scope_max_cost, budget_scope_max_tokens"
)
_TASK_INSERT_VALUES_SQL = ", ".join("?" for _ in range(47))
_TASK_INSERT_SQL = (
    "INSERT OR IGNORE INTO tasks (" + _TASK_INSERT_COLUMNS_SQL + ") "
    "VALUES (" + _TASK_INSERT_VALUES_SQL + ")"
)
_TASK_REPLACE_SQL = (
    "INSERT OR REPLACE INTO tasks (" + _TASK_INSERT_COLUMNS_SQL + ") "
    "VALUES (" + _TASK_INSERT_VALUES_SQL + ")"
)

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
    # v1.7.0：结构化元数据（可索引字段 + JSON 容器）、逐任务重试覆盖、结构化错误
    ("task_type", "TEXT"),
    ("batch_id", "TEXT"),
    # v1.14.0：会话 ID（可索引）；旧行按 "" 读取
    ("session_id", "TEXT NOT NULL DEFAULT ''"),
    ("tags", "TEXT"),
    ("metadata", "TEXT"),
    ("max_retries", "INTEGER"),
    ("retry_delay", "REAL"),
    ("error_info", "TEXT"),
    # v1.8.0：执行锁 fencing token；旧行与未启用 fencing 的执行为 NULL
    ("lock_fence", "INTEGER"),
    # v1.8.0：执行器透传选项（不透明 JSON，核心不解释）
    ("executor_options", "TEXT"),
    # v1.10.0：可选阶段进度；旧数据为 NULL
    ("progress_step", "INTEGER"),
    ("progress_total_steps", "INTEGER"),
    # v1.11.0：单父依赖触发（none/success），旧行按 none 处理
    ("parent_trigger", "TEXT NOT NULL DEFAULT 'none'"),
    # v1.11.0：重试退避方式（空串等价 linear）与指数退避上限
    ("retry_backoff", "TEXT NOT NULL DEFAULT ''"),
    ("retry_max_delay", "REAL"),
    # v1.13.0：任务级成本/Token 预算护栏；旧行按不限处理
    ("max_cost", "REAL"),
    ("max_tokens", "INTEGER"),
    # v1.14.0：评估结果 JSON 对象；未评估或旧行按 NULL 读取
    ("evaluation", "TEXT"),
    # v1.14 P2：智能体身份元数据（可索引）；旧行按 "" 读取
    ("agent_id", "TEXT NOT NULL DEFAULT ''"),
    ("agent_version", "TEXT NOT NULL DEFAULT ''"),
    # v1.14 P2：预算作用域（链级/父子/会话汇总）；旧行按未加入作用域处理
    ("budget_scope_id", "TEXT NOT NULL DEFAULT ''"),
    ("budget_scope_max_cost", "REAL"),
    ("budget_scope_max_tokens", "INTEGER"),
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


#: v1.6 持久化事件表结构：独立于任务表，旧库在启动期自动补建。
#: 重试与死信额外保存 ``event_json`` 快照，事件本体被保留策略清理后仍可投递/重放。
_EVENT_SCHEMA_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS task_events (
        sequence       INTEGER PRIMARY KEY,
        event_id       TEXT    NOT NULL UNIQUE,
        task_id        TEXT    NOT NULL,
        event_type     TEXT    NOT NULL,
        event_class    TEXT    NOT NULL,
        timestamp      REAL    NOT NULL,
        node_id        TEXT    NOT NULL DEFAULT '',
        schema_version INTEGER NOT NULL DEFAULT 1,
        data           TEXT
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_task_events_task
    ON task_events (task_id, sequence)
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_task_events_time
    ON task_events (event_class, timestamp)
    """,
    """
    CREATE TABLE IF NOT EXISTS event_store_meta (
        id                   INTEGER PRIMARY KEY CHECK (id = 1),
        next_sequence        INTEGER NOT NULL,
        total_count          INTEGER NOT NULL,
        last_pruned_sequence INTEGER NOT NULL DEFAULT 0
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS task_event_meta (
        task_id              TEXT PRIMARY KEY,
        last_pruned_sequence INTEGER NOT NULL DEFAULT 0,
        event_count          INTEGER NOT NULL DEFAULT 0
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS event_consumer_offsets (
        consumer   TEXT PRIMARY KEY,
        sequence   INTEGER NOT NULL,
        updated_at REAL    NOT NULL
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS event_delivery_retries (
        consumer        TEXT    NOT NULL,
        event_id        TEXT    NOT NULL,
        sequence        INTEGER NOT NULL,
        attempts        INTEGER NOT NULL,
        next_attempt_at REAL    NOT NULL,
        last_error      TEXT    NOT NULL,
        event_json      TEXT    NOT NULL,
        PRIMARY KEY (consumer, event_id)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_event_retries_due
    ON event_delivery_retries (consumer, next_attempt_at)
    """,
    """
    CREATE TABLE IF NOT EXISTS event_dead_letters (
        consumer   TEXT    NOT NULL,
        event_id   TEXT    NOT NULL,
        sequence   INTEGER NOT NULL,
        attempts   INTEGER NOT NULL,
        reason     TEXT    NOT NULL,
        created_at REAL    NOT NULL,
        event_json TEXT    NOT NULL,
        PRIMARY KEY (consumer, event_id)
    )
    """,
    """
    CREATE INDEX IF NOT EXISTS idx_event_dead_letters_created
    ON event_dead_letters (created_at)
    """,
)

#: task_events 读取列；顺序与 :func:`_row_to_event_record` 解包一致
_EVENT_COLUMNS = (
    "sequence, event_id, task_id, event_type, "
    "timestamp, node_id, schema_version, data"
)


async def _ensure_event_schema(conn: Any) -> None:
    """确保事件表、索引与全局计数行存在（幂等）"""
    for statement in _EVENT_SCHEMA_STATEMENTS:
        cursor = await conn.execute(statement)
        await cursor.close()
    cursor = await conn.execute(
        "INSERT OR IGNORE INTO event_store_meta "
        "(id, next_sequence, total_count, last_pruned_sequence) "
        "VALUES (1, 0, 0, 0)"
    )
    await cursor.close()
    await conn.commit()


async def _event_fetch_all(db: Any, sql: str, params: Any = ()) -> List[Any]:
    cursor = await db.execute(sql, params)
    try:
        return list(await cursor.fetchall())
    finally:
        await cursor.close()


async def _event_fetch_one(db: Any, sql: str, params: Any = ()) -> Optional[Any]:
    cursor = await db.execute(sql, params)
    try:
        return await cursor.fetchone()
    finally:
        await cursor.close()


async def _event_execute(db: Any, sql: str, params: Any = ()) -> int:
    cursor = await db.execute(sql, params)
    try:
        return int(cursor.rowcount or 0)
    finally:
        await cursor.close()


async def _event_execute_many(db: Any, sql: str, rows: Any) -> None:
    cursor = await db.executemany(sql, rows)
    try:
        return None
    finally:
        await cursor.close()


def _event_data_to_json(value: Any) -> Optional[str]:
    """事件负载序列化口径与任务 JSON 一致（``default=str``）"""
    if value is None:
        return None
    return json.dumps(value, ensure_ascii=False, default=str)


def _event_data_from_json(value: Any) -> Any:
    if value is None or not isinstance(value, str):
        return value
    try:
        return json.loads(value)
    except (TypeError, ValueError):
        return value


def _row_to_event_record(row: Tuple[Any, ...]) -> EventRecord:
    """task_events 一行还原成 EventRecord"""
    (
        sequence,
        event_id,
        task_id,
        event_type,
        timestamp,
        node_id,
        schema_version,
        data,
    ) = row
    return EventRecord(
        event_id=event_id,
        sequence=int(sequence),
        event_type=event_type,
        task_id=task_id,
        timestamp=float(timestamp),
        node_id=node_id or "",
        schema_version=int(schema_version),
        data=_event_data_from_json(data),
    )


def _record_to_json(record: EventRecord) -> str:
    """重试/死信快照：完整事件信封 JSON，跨事件本体清理保留"""
    return json.dumps(record.to_dict(), ensure_ascii=False, default=str)


def _record_from_json(payload: Any) -> EventRecord:
    return EventRecord.from_dict(json.loads(payload))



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
    if name == "evaluation":
        return json.dumps(dict(value), ensure_ascii=False, default=str) if value else None
    if name == "tags":
        return json.dumps(list(value or []), ensure_ascii=False)
    if name == "metadata":
        return json.dumps(dict(value or {}), ensure_ascii=False, default=str)
    if name == "error_info":
        return json.dumps(value, ensure_ascii=False, default=str) if value else None
    if name == "executor_options":
        return json.dumps(dict(value or {}), ensure_ascii=False, default=str)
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
        "progress_step": row.get("progress_step"),
        "progress_total_steps": row.get("progress_total_steps"),
        "failure_reason": row.get("failure_reason"),
        "task_group": row.get("task_group"),
        "checkpoint_version": row.get("checkpoint_version", 0),
        "parent_task_id": row.get("parent_task_id"),
        "parent_trigger": row.get("parent_trigger"),
        "estimated_cost": row.get("estimated_cost", 0.0),
        "cost_tracking": row.get("cost_tracking"),
        "evaluation": row.get("evaluation"),
        "max_cost": row.get("max_cost"),
        "max_tokens": row.get("max_tokens"),
        "queue_wait_ms": row.get("queue_wait_ms"),
        "duration_ms": row.get("duration_ms"),
        "restore_pending": row.get("restore_pending", 1),
        "task_type": row.get("task_type"),
        "batch_id": row.get("batch_id"),
        "session_id": row.get("session_id"),
        "agent_id": row.get("agent_id"),
        "agent_version": row.get("agent_version"),
        "budget_scope_id": row.get("budget_scope_id"),
        "budget_scope_max_cost": row.get("budget_scope_max_cost"),
        "budget_scope_max_tokens": row.get("budget_scope_max_tokens"),
        "tags": row.get("tags"),
        "metadata": row.get("metadata"),
        "max_retries": row.get("max_retries"),
        "retry_delay": row.get("retry_delay"),
        "retry_backoff": row.get("retry_backoff"),
        "retry_max_delay": row.get("retry_max_delay"),
        "error_info": row.get("error_info"),
        "lock_fence": row.get("lock_fence"),
        "executor_options": row.get("executor_options"),
    })


def _task_tag_rows(task: Task) -> List[Tuple[str, str]]:
    """任务的标签索引行（``task_tags``）；标签集合语义，顺序不参与查询"""
    return [(task.task_id, str(tag)) for tag in (task.tags or []) if str(tag)]


def _task_metadata_rows(task: Task) -> List[Tuple[str, str, str]]:
    """任务的 metadata 索引行（``task_metadata``），值统一规范化 JSON"""
    return [
        (task.task_id, str(key), canonical_json(value))
        for key, value in (task.metadata or {}).items()
    ]


def _parse_json_container(raw: Any, expected: type) -> Any:
    """解析库内 JSON 文本；兼容已是目标类型的旧数据"""
    if raw is None or raw == "":
        return expected()
    if isinstance(raw, expected):
        return raw
    try:
        parsed = json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return expected()
    return parsed if isinstance(parsed, expected) else expected()


class SQLiteTaskRepository(TaskRepository):
    """SQLite-based task repository."""

    #: 任务数据落盘，重启后可恢复
    is_persistent = True

    def __init__(
            self,
            db_path: Optional[str] = None,
            *,
            pragmas: Optional[Iterable[str]] = None,
            group_commit: bool = False,
            group_commit_max_batch: int = 16,
            group_commit_window_ms: float = 1.0,
    ):
        self.db_path = Path(db_path or "/data/tasks.db")
        self._pragmas = pragmas
        self._group_commit = group_commit
        self._group_commit_max_batch = group_commit_max_batch
        self._group_commit_window_ms = group_commit_window_ms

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
            shared_conn = sqlite_compat.acquire_shared_connection(
                self.db_path,
                pragmas=self._pragmas,
            )
            shared_conn.configure_group_commit(
                enabled=self._group_commit,
                max_batch=self._group_commit_max_batch,
                window_ms=self._group_commit_window_ms,
            )
            self._conn = shared_conn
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
        await conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_tasks_terminal_completed
            ON tasks(completed_at)
            WHERE status IN ('success', 'failed', 'cancelled')
        """)
        # 父子查询路径：get_children() 按 parent_task_id 过滤
        await conn.execute("""
            CREATE INDEX IF NOT EXISTS idx_tasks_parent
            ON tasks(parent_task_id)
        """)
        await self._ensure_v17_schema(conn)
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

    async def _ensure_v17_schema(self, conn) -> None:
        """v1.7 表结构：标签/metadata 索引表、幂等记录表与任务列索引。

        标签与 metadata 用独立映射表维护（不依赖 JSON1 扩展）；``neotask_meta``
        只记录一次性回填标记，供升级库在启动期重建索引行。
        """
        statements = (
            "CREATE TABLE IF NOT EXISTS task_tags ("
            "task_id TEXT NOT NULL, tag TEXT NOT NULL, "
            "PRIMARY KEY (task_id, tag))",
            "CREATE INDEX IF NOT EXISTS idx_task_tags_tag ON task_tags(tag)",
            "CREATE TABLE IF NOT EXISTS task_metadata ("
            "task_id TEXT NOT NULL, key TEXT NOT NULL, value TEXT NOT NULL, "
            "PRIMARY KEY (task_id, key))",
            "CREATE INDEX IF NOT EXISTS idx_task_metadata_key_value "
            "ON task_metadata(key, value)",
            "CREATE TABLE IF NOT EXISTS task_idempotency ("
            "idempotency_key TEXT PRIMARY KEY, task_id TEXT NOT NULL, "
            "request_digest TEXT NOT NULL, created_at REAL NOT NULL, "
            "expires_at REAL NOT NULL)",
            "CREATE INDEX IF NOT EXISTS idx_task_idempotency_expires "
            "ON task_idempotency(expires_at)",
            "CREATE TABLE IF NOT EXISTS neotask_meta ("
            "key TEXT PRIMARY KEY, value TEXT NOT NULL)",
            "CREATE TABLE IF NOT EXISTS budget_scope_retired ("
            "scope_id TEXT PRIMARY KEY, summary TEXT NOT NULL)",
            "CREATE INDEX IF NOT EXISTS idx_tasks_type ON tasks(task_type)",
            "CREATE INDEX IF NOT EXISTS idx_tasks_batch ON tasks(batch_id)",
            "CREATE INDEX IF NOT EXISTS idx_tasks_session ON tasks(session_id)",
            "CREATE INDEX IF NOT EXISTS idx_tasks_agent ON tasks(agent_id)",
            "CREATE INDEX IF NOT EXISTS idx_tasks_agent_version ON tasks(agent_version)",
            "CREATE INDEX IF NOT EXISTS idx_tasks_budget_scope "
            "ON tasks(budget_scope_id)",
            "CREATE INDEX IF NOT EXISTS idx_tasks_group ON tasks(task_group)",
        )
        for statement in statements:
            cursor = await conn.execute(statement)
            await cursor.close()
        await self._backfill_v17_indexes(conn)

    async def _backfill_v17_indexes(self, conn) -> None:
        """升级库一次性回填 ``task_tags`` / ``task_metadata``（按标记去重）"""
        cursor = await conn.execute(
            "SELECT value FROM neotask_meta WHERE key = ?",
            ("v17_task_index_backfill",),
        )
        try:
            done = await cursor.fetchone()
        finally:
            await cursor.close()
        if done is not None:
            return

        cursor = await conn.execute(
            "SELECT task_id, tags, metadata FROM tasks"
        )
        try:
            rows = await cursor.fetchall()
        finally:
            await cursor.close()

        tag_rows: List[Tuple[str, str]] = []
        metadata_rows: List[Tuple[str, str, str]] = []
        for task_id, tags_raw, metadata_raw in rows:
            tags = _parse_json_container(tags_raw, list)
            metadata = _parse_json_container(metadata_raw, dict)
            tag_rows.extend((task_id, str(tag)) for tag in tags if str(tag))
            metadata_rows.extend(
                (task_id, str(key), canonical_json(value))
                for key, value in metadata.items()
            )

        if tag_rows:
            await conn.executemany(
                "INSERT OR IGNORE INTO task_tags (task_id, tag) VALUES (?, ?)",
                tag_rows,
            )
        if metadata_rows:
            await conn.executemany(
                "INSERT OR IGNORE INTO task_metadata (task_id, key, value) "
                "VALUES (?, ?, ?)",
                metadata_rows,
            )
        await conn.execute(
            "INSERT OR REPLACE INTO neotask_meta (key, value) VALUES (?, ?)",
            ("v17_task_index_backfill", "1"),
        )

    async def _insert_task_index_rows(self, db: Any, task: Task) -> None:
        """为任务写标签与 metadata 映射行（幂等插入，不删除旧行）"""
        tag_rows = _task_tag_rows(task)
        if tag_rows:
            await db.executemany(
                "INSERT OR IGNORE INTO task_tags (task_id, tag) VALUES (?, ?)",
                tag_rows,
            )
        metadata_rows = _task_metadata_rows(task)
        if metadata_rows:
            await db.executemany(
                "INSERT OR IGNORE INTO task_metadata (task_id, key, value) "
                "VALUES (?, ?, ?)",
                metadata_rows,
            )

    async def _delete_task_index_rows(self, db: Any, task_ids: List[str]) -> None:
        """删除任务的标签/metadata 映射行（按任务 ID 分块，避开参数上限）"""
        for start in range(0, len(task_ids), 900):
            chunk = task_ids[start:start + 900]
            placeholders = ",".join("?" * len(chunk))
            for table in ("task_tags", "task_metadata"):
                cursor = await db.execute(
                    f"DELETE FROM {table} WHERE task_id IN ({placeholders})",
                    chunk,
                )
                await cursor.close()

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
            getattr(task, 'task_type', '') or "",
            getattr(task, 'batch_id', '') or "",
            getattr(task, 'session_id', '') or "",
            json.dumps(list(task.tags or []), ensure_ascii=False),
            json.dumps(
                dict(task.metadata or {}), ensure_ascii=False, default=str
            ),
            getattr(task, 'max_retries', None),
            getattr(task, 'retry_delay', None),
            (
                json.dumps(task.error_info, ensure_ascii=False, default=str)
                if task.error_info else None
            ),
            getattr(task, 'lock_fence', None),
            (
                json.dumps(dict(task.executor_options or {}), ensure_ascii=False, default=str)
                if task.executor_options else None
            ),
            getattr(task, 'progress_step', None),
            getattr(task, 'progress_total_steps', None),
            getattr(task, 'parent_trigger', None) or "none",
            getattr(task, 'retry_backoff', None) or "",
            getattr(task, 'retry_max_delay', None),
            getattr(task, 'max_cost', None),
            getattr(task, 'max_tokens', None),
            (
                json.dumps(dict(task.evaluation), ensure_ascii=False, default=str)
                if task.evaluation else None
            ),
            getattr(task, 'agent_id', '') or "",
            getattr(task, 'agent_version', '') or "",
            getattr(task, 'budget_scope_id', '') or "",
            getattr(task, 'budget_scope_max_cost', None),
            getattr(task, 'budget_scope_max_tokens', None),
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

    async def _append_events_in_transaction(
            self,
            db: Any,
            events: Sequence[EventDraft],
    ) -> None:
        """在已开启的写事务内追加事件；容量不足时随状态写入一起回滚"""
        if not events:
            return
        repository = self.event_repository
        append = getattr(repository, "append_in_transaction", None)
        if append is None:
            raise RuntimeError(
                "SQLite task repository requires a SQLite event repository"
            )
        await append(db, events)

    async def save(
            self,
            task: Task,
            *,
            events: Sequence[EventDraft] = (),
    ) -> None:
        await self._ensure_init()
        if not events:
            await self._conn.execute(_TASK_REPLACE_SQL, self._task_values(task))
            await self._insert_task_index_rows(self._conn, task)
            await self._conn.commit()
            return

        async def _transaction(db: Any) -> None:
            cursor = await db.execute(_TASK_REPLACE_SQL, self._task_values(task))
            await cursor.close()
            await self._append_events_in_transaction(db, events)
            await self._insert_task_index_rows(db, task)

        await self._conn.run_transaction(_transaction)

    async def save_if_absent(
            self,
            task: Task,
            *,
            events: Sequence[EventDraft] = (),
    ) -> bool:
        """插入新任务；主键已存在则跳过（单条语句完成查重 + 写入）"""
        await self._ensure_init()
        if not events:
            cursor = await self._conn.execute(_TASK_INSERT_SQL, self._task_values(task))
            inserted = cursor.rowcount > 0
            await cursor.close()
            if inserted:
                await self._insert_task_index_rows(self._conn, task)
            await self._conn.commit()
            return inserted

        async def _transaction(db: Any) -> bool:
            cursor = await db.execute(_TASK_INSERT_SQL, self._task_values(task))
            inserted = cursor.rowcount > 0
            await cursor.close()
            if inserted:
                await self._append_events_in_transaction(db, events)
                await self._insert_task_index_rows(db, task)
            return inserted

        return bool(await self._conn.run_transaction(_transaction))

    async def save_if_absent_and_enqueue(
            self,
            task: Task,
            max_size: int,
            *,
            events: Sequence[EventDraft] = (),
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
                _TASK_INSERT_SQL,
                self._task_values(task),
            )
            inserted = cursor.rowcount > 0
            await cursor.close()
            if not inserted:
                return None
            await self._append_events_in_transaction(db, events)
            await self._insert_task_index_rows(db, task)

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
            *,
            events: Sequence[EventDraft] = (),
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
                    _TASK_INSERT_SQL,
                    self._task_values(task),
                )
                inserted = cursor.rowcount > 0
                await cursor.close()
                if inserted:
                    saved.append(task)
                    await self._insert_task_index_rows(db, task)

            saved_ids = [task.task_id for task in saved]
            results = [False] * len(saved)
            if not saved:
                return saved_ids, results

            saved_set = set(saved_ids)
            await self._append_events_in_transaction(
                db,
                [draft for draft in events if draft.task_id in saved_set],
            )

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

    async def save_batch(
            self,
            tasks: List[Task],
            *,
            events: Sequence[EventDraft] = (),
    ) -> List[str]:
        """批量保存任务：单事务逐条 ``INSERT OR IGNORE`` 并按 rowcount 返回。

        预查会让并发同 ID 插入虚报成功；批内重复 ID 也会重复返回。
        ``events`` 只为实际写入成功的任务追加。
        """
        if not tasks:
            return []

        await self._ensure_init()
        params = [self._task_values(task) for task in tasks]

        async def _transaction(db) -> List[str]:
            saved = []
            for task, values in zip(tasks, params):
                cursor = await db.execute(_TASK_INSERT_SQL, values)
                inserted = cursor.rowcount > 0
                await cursor.close()
                if inserted:
                    await self._insert_task_index_rows(db, task)
                    saved.append(values[0])
            if events and saved:
                saved_set = set(saved)
                await self._append_events_in_transaction(
                    db,
                    [draft for draft in events if draft.task_id in saved_set],
                )
            return saved

        conn: Any = self._conn
        return list(await conn.run_transaction(_transaction))

    async def save_fields(
            self,
            task: Task,
            fields: Iterable[str],
            *,
            events: Sequence[EventDraft] = (),
    ) -> bool:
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
        statement = (
            f"UPDATE tasks SET {', '.join(f'{name} = ?' for name in columns)} "
            "WHERE task_id = ?"
        )

        if not events:
            cursor = await self._conn.execute(statement, params)
            await self._conn.commit()
            return cursor.rowcount > 0

        async def _transaction(db: Any) -> bool:
            cursor = await db.execute(statement, params)
            changed = cursor.rowcount
            await cursor.close()
            if changed > 0:
                await self._append_events_in_transaction(db, events)
            return bool(changed > 0)

        return bool(await self._conn.run_transaction(_transaction))

    async def save_fields_if_status(
            self,
            task: Task,
            fields: Iterable[str],
            expected,
            *,
            events: Sequence[EventDraft] = (),
            expected_fence: Optional[int] = None,
    ) -> bool:
        """状态 CAS：``UPDATE ... WHERE task_id = ? AND status = ?``

        状态比较与写入由同一条 UPDATE 完成，跨进程并发时数据库保证只有一个
        执行者能匹配到旧状态；整条语句放在写事务里执行，避免共享连接上
        其它写入插入到语句与提交之间。``events`` 只在 CAS 命中时写入。
        ``expected_fence`` 给出时追加 fence 条件，拒绝过期执行者的写入；
        存储中 fence 为 NULL（旧数据）时不追加该条件。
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
        condition = "task_id = ? AND status = ?"
        if expected_fence is not None:
            condition += " AND (lock_fence IS NULL OR lock_fence = ?)"
            params.append(expected_fence)

        async def _cas(db) -> bool:
            cursor = await db.execute(
                f"UPDATE tasks SET {', '.join(f'{name} = ?' for name in columns)} "
                f"WHERE {condition}",
                params,
            )
            changed = cursor.rowcount
            await cursor.close()
            if changed > 0:
                await self._append_events_in_transaction(db, events)
            return bool(changed > 0)

        conn: Any = self._conn
        return bool(await conn.run_transaction(_cas))

    async def update_progress(
            self,
            task_id: str,
            progress: float,
            message: str = "",
            step: Optional[int] = None,
            total_steps: Optional[int] = None,
    ) -> bool:
        """单条 UPDATE 更新进度，仅对未结束任务生效"""
        await self._ensure_init()
        cursor = await self._conn.execute(
            "UPDATE tasks SET progress = ?, progress_message = ?, "
            "progress_step = ?, progress_total_steps = ? "
            "WHERE task_id = ? AND status NOT IN (?, ?, ?)",
            (
                progress,
                message,
                step,
                total_steps,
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
            updates: Dict[str, Tuple],
    ) -> int:
        """单事务批量更新进度，减少提交次数"""
        if not updates:
            return 0
        await self._ensure_init()

        params = []
        for task_id, values in updates.items():
            values = tuple(values)
            progress, message = values[0], values[1]
            step = values[2] if len(values) > 2 else None
            total_steps = values[3] if len(values) > 3 else None
            params.append((
                progress,
                message,
                step,
                total_steps,
                task_id,
                TaskStatus.SUCCESS.value,
                TaskStatus.FAILED.value,
                TaskStatus.CANCELLED.value,
            ))
        cursor = await self._conn.executemany(
            "UPDATE tasks SET progress = ?, progress_message = ?, "
            "progress_step = ?, progress_total_steps = ? "
            "WHERE task_id = ? AND status NOT IN (?, ?, ?)",
            params
        )
        await self._conn.commit()
        return len(params) if cursor.rowcount < 0 else cursor.rowcount

    async def get_many(self, task_ids: Sequence[str]) -> List[Optional[Task]]:
        """批量读取任务；分块 ``IN`` 查询，返回列表与输入等长。"""
        if not task_ids:
            return []
        await self._ensure_init()
        unique_ids = list(dict.fromkeys(task_ids))
        found: Dict[str, Task] = {}
        chunk_size = self.get_many_chunk_size
        for start in range(0, len(unique_ids), chunk_size):
            chunk = unique_ids[start:start + chunk_size]
            placeholders = ",".join("?" * len(chunk))
            cursor = await self._conn.execute(
                f"SELECT * FROM tasks WHERE task_id IN ({placeholders})",
                chunk,
            )
            try:
                rows = await cursor.fetchall()
                columns = [desc[0] for desc in cursor.description]
            finally:
                # 同 get()：必须关闭游标，避免未耗尽 SELECT 持有读事务导致
                # WAL 下后续写入读转写升级失败。
                await cursor.close()
            for row in rows:
                record = dict(zip(columns, row))
                task = _row_to_task(record)
                found[task.task_id] = task
        return [found.get(task_id) for task_id in task_ids]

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

    async def _retire_budget_scope_tasks(self, db: Any, task_ids: Sequence[str]) -> None:
        """删除任务前把其预算作用域用量并入归档表（同事务调用）。"""
        if not task_ids:
            return
        placeholders = ",".join("?" * len(task_ids))
        cursor = await db.execute(
            "SELECT task_id, budget_scope_id, estimated_cost, cost_tracking, "
            f"max_cost, max_tokens FROM tasks WHERE task_id IN ({placeholders})",
            tuple(task_ids),
        )
        try:
            rows = await cursor.fetchall()
        finally:
            await cursor.close()
        grouped: Dict[str, Dict[str, Any]] = {}
        for row in rows:
            tracking: Dict[str, Any] = {}
            raw_tracking = row[3]
            if isinstance(raw_tracking, str) and raw_tracking:
                try:
                    parsed = json.loads(raw_tracking)
                except (TypeError, ValueError):
                    parsed = None
                if isinstance(parsed, dict):
                    tracking = parsed
            task = Task(
                task_id=str(row[0]),
                data={},
                budget_scope_id=str(row[1] or ""),
                estimated_cost=float(row[2] or 0.0),
                cost_tracking=tracking,
                max_cost=row[4],
                max_tokens=row[5],
            )
            for scope_id in task_budget_scope_keys(task):
                summary = grouped.setdefault(scope_id, new_cost_summary())
                record_task_cost(summary, task)
        for scope_id, delta in grouped.items():
            cursor = await db.execute(
                "SELECT summary FROM budget_scope_retired WHERE scope_id = ?",
                (scope_id,),
            )
            try:
                existing_row = await cursor.fetchone()
            finally:
                await cursor.close()
            summary = new_cost_summary()
            if existing_row:
                try:
                    existing = json.loads(existing_row[0])
                except (TypeError, ValueError):
                    existing = None
                if isinstance(existing, dict):
                    merge_cost_summary(summary, existing)
            merge_cost_summary(summary, delta)
            await db.execute(
                "INSERT OR REPLACE INTO budget_scope_retired (scope_id, summary) "
                "VALUES (?, ?)",
                (scope_id, json.dumps(summary, ensure_ascii=False)),
            )

    async def delete(
            self,
            task_id: str,
            *,
            events: Sequence[EventDraft] = (),
    ) -> None:
        await self._ensure_init()

        async def _transaction(db: Any) -> None:
            await self._retire_budget_scope_tasks(db, [task_id])
            cursor = await db.execute(
                "DELETE FROM tasks WHERE task_id = ?", (task_id,)
            )
            changed = cursor.rowcount
            await cursor.close()
            if changed > 0:
                await self._append_events_in_transaction(db, events)
            await self._delete_task_index_rows(db, [task_id])

        await self._conn.run_transaction(_transaction)

    async def delete_batch(self, task_ids: List[str]) -> int:
        """批量删除任务"""
        if not task_ids:
            return 0

        await self._ensure_init()

        async def _transaction(db: Any) -> int:
            await self._retire_budget_scope_tasks(db, task_ids)
            placeholders = ",".join("?" * len(task_ids))
            cursor = await db.execute(
                f"DELETE FROM tasks WHERE task_id IN ({placeholders})",
                task_ids,
            )
            deleted = cursor.rowcount
            await cursor.close()
            await self._delete_task_index_rows(db, task_ids)
            return int(deleted)

        return int(await self._conn.run_transaction(_transaction))

    async def delete_terminal_before(
            self,
            before_timestamp: float,
            statuses: Optional[Sequence[TaskStatus]] = None,
    ) -> List[str]:
        """按完成/创建时间范围删除终态任务（走终态时间索引）。"""
        selected = tuple(statuses or (
            TaskStatus.SUCCESS,
            TaskStatus.FAILED,
            TaskStatus.CANCELLED,
        ))
        if not selected:
            return []
        await self._ensure_init()
        placeholders = ", ".join("?" for _ in selected)
        before_iso = datetime.fromtimestamp(
            before_timestamp, timezone.utc
        ).isoformat()
        cursor = await self._conn.execute(
            f"SELECT task_id FROM tasks WHERE status IN ({placeholders}) "
            "AND julianday(COALESCE(completed_at, created_at)) < julianday(?)",
            (*[status.value for status in selected], before_iso),
        )
        try:
            rows = await cursor.fetchall()
        finally:
            await cursor.close()
        task_ids = [row[0] for row in rows]
        if task_ids:
            await self.delete_batch(task_ids)
        return task_ids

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

    @staticmethod
    def _query_where(query: TaskQuery) -> Tuple[str, list]:
        """把 ``TaskQuery`` 编译成 WHERE 子句与参数（全部 AND 组合）"""
        clauses: List[str] = []
        params: list = []
        if query.task_type is not None:
            clauses.append("task_type = ?")
            params.append(query.task_type)
        if query.batch_id is not None:
            clauses.append("batch_id = ?")
            params.append(query.batch_id)
        if query.session_id is not None:
            clauses.append("session_id = ?")
            params.append(query.session_id)
        if query.agent_id is not None:
            clauses.append("agent_id = ?")
            params.append(query.agent_id)
        if query.agent_version is not None:
            clauses.append("agent_version = ?")
            params.append(query.agent_version)
        if query.task_group is not None:
            clauses.append("task_group = ?")
            params.append(query.task_group)

        statuses = query.normalized_statuses()
        if statuses is not None:
            if not statuses:
                clauses.append("0 = 1")
            else:
                placeholders = ",".join("?" * len(statuses))
                clauses.append(f"status IN ({placeholders})")
                params.extend(statuses)

        for tag in query.normalized_tags():
            clauses.append(
                "task_id IN (SELECT task_id FROM task_tags WHERE tag = ?)"
            )
            params.append(tag)
        for key, value in query.normalized_metadata().items():
            clauses.append(
                "task_id IN (SELECT task_id FROM task_metadata "
                "WHERE key = ? AND value = ?)"
            )
            params.extend([key, canonical_json(value)])

        where = " AND ".join(clauses) if clauses else "1 = 1"
        return where, params

    async def query_tasks(
            self,
            query: TaskQuery,
            limit: int = 100,
            offset: int = 0,
    ) -> List[Task]:
        """按查询条件下推为 SQL（标签/metadata 走映射表索引）"""
        await self._ensure_init()
        limit = normalize_limit(limit)
        offset = normalize_offset(offset)
        where, params = self._query_where(query)
        cursor = await self._conn.execute(
            f"SELECT * FROM tasks WHERE {where} "
            "ORDER BY created_at DESC, task_id ASC LIMIT ? OFFSET ?",
            [*params, limit, offset],
        )
        try:
            rows = await cursor.fetchall()
            columns = [desc[0] for desc in cursor.description]
        finally:
            await cursor.close()
        return [_row_to_task(dict(zip(columns, row))) for row in rows]

    async def count_tasks(self, query: TaskQuery) -> int:
        await self._ensure_init()
        where, params = self._query_where(query)
        cursor = await self._conn.execute(
            f"SELECT COUNT(*) FROM tasks WHERE {where}", params
        )
        try:
            row = await cursor.fetchone()
        finally:
            await cursor.close()
        return int(row[0]) if row else 0

    async def submit_with_idempotency(
            self,
            task: Task,
            max_size: int,
            *,
            idempotency_key: str,
            request_digest: str,
            expires_at: float,
            delay: float = 0.0,
            events: Sequence[EventDraft] = (),
            push: Any = None,
            remove: Any = None,
            enqueue: bool = True,
    ) -> Optional[IdempotencySubmitResult]:
        """单事务完成幂等判定、容量校验、任务/索引/队列/记录写入。

        容量不足在任何写入之前返回 ``full``，事务提交后不会残留任务或
        事件；同键同摘要返回原 ``task_id``，同键不同摘要返回 ``conflict``。
        """
        await self._ensure_init()
        conn: Any = self._conn
        now = time.time()
        queued_at = datetime.now().isoformat()
        execute_at = time.time() + delay if delay > 0 else None

        async def _transaction(db: Any) -> IdempotencySubmitResult:
            cursor = await db.execute(
                "SELECT task_id, request_digest, expires_at "
                "FROM task_idempotency WHERE idempotency_key = ?",
                (idempotency_key,),
            )
            try:
                existing = await cursor.fetchone()
            finally:
                await cursor.close()
            if existing is not None and float(existing[2]) > now:
                if existing[1] == request_digest:
                    return IdempotencySubmitResult(
                        IdempotencySubmitStatus.DUPLICATE, existing[0]
                    )
                return IdempotencySubmitResult(
                    IdempotencySubmitStatus.CONFLICT
                )

            if enqueue:
                cursor = await db.execute("SELECT COUNT(*) FROM queue")
                try:
                    row = await cursor.fetchone()
                finally:
                    await cursor.close()
                if row is not None and int(row[0]) >= max_size:
                    return IdempotencySubmitResult(
                        IdempotencySubmitStatus.FULL
                    )

            cursor = await db.execute(
                _TASK_INSERT_SQL,
                self._task_values(task),
            )
            inserted = cursor.rowcount > 0
            await cursor.close()
            if not inserted:
                raise TaskAlreadyExistsError(task.task_id)

            await self._append_events_in_transaction(db, events)
            await self._insert_task_index_rows(db, task)

            if enqueue:
                cursor = await db.execute(
                    "UPDATE tasks SET restore_pending = 1 WHERE task_id = ?",
                    (task.task_id,),
                )
                await cursor.close()
                cursor = await db.execute(
                    "INSERT OR REPLACE INTO queue "
                    "(task_id, priority, created_at, execute_at) "
                    "VALUES (?, ?, ?, ?)",
                    (
                        task.task_id,
                        task.priority.value,
                        queued_at,
                        execute_at,
                    ),
                )
                await cursor.close()
            cursor = await db.execute(
                "INSERT OR REPLACE INTO task_idempotency "
                "(idempotency_key, task_id, request_digest, created_at, expires_at) "
                "VALUES (?, ?, ?, ?, ?)",
                (
                    idempotency_key,
                    task.task_id,
                    request_digest,
                    now,
                    expires_at,
                ),
            )
            await cursor.close()
            return IdempotencySubmitResult(
                IdempotencySubmitStatus.CREATED, task.task_id
            )

        return await conn.run_transaction(_transaction)

    async def get_idempotency_record(
            self, idempotency_key: str
    ) -> Optional[IdempotencyRecord]:
        await self._ensure_init()
        cursor = await self._conn.execute(
            "SELECT task_id, request_digest, created_at, expires_at "
            "FROM task_idempotency WHERE idempotency_key = ?",
            (idempotency_key,),
        )
        try:
            row = await cursor.fetchone()
        finally:
            await cursor.close()
        if row is None:
            return None
        return IdempotencyRecord(
            idempotency_key=idempotency_key,
            task_id=str(row[0]),
            request_digest=str(row[1]),
            created_at=float(row[2]),
            expires_at=float(row[3]),
        )

    async def put_idempotency_record(self, record: IdempotencyRecord) -> None:
        await self._ensure_init()
        await self._conn.execute(
            "INSERT OR REPLACE INTO task_idempotency "
            "(idempotency_key, task_id, request_digest, created_at, expires_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (
                record.idempotency_key,
                record.task_id,
                record.request_digest,
                record.created_at,
                record.expires_at,
            ),
        )
        await self._conn.commit()

    async def purge_idempotency_records(
            self, before: Optional[float] = None
    ) -> int:
        await self._ensure_init()
        if before is not None:
            cursor = await self._conn.execute(
                "DELETE FROM task_idempotency WHERE created_at < ?",
                (float(before),),
            )
        else:
            cursor = await self._conn.execute(
                "DELETE FROM task_idempotency WHERE expires_at <= ?",
                (time.time(),),
            )
        deleted = cursor.rowcount
        await cursor.close()
        await self._conn.commit()
        return max(0, deleted)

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

    async def _budget_scope_retired_summary(
            self,
            scope_id: str,
    ) -> Dict[str, Any]:
        await self._ensure_init()
        summary = new_cost_summary()
        if not scope_id:
            return summary
        cursor = await self._conn.execute(
            "SELECT summary FROM budget_scope_retired WHERE scope_id = ?",
            (scope_id,),
        )
        try:
            row = await cursor.fetchone()
        finally:
            await cursor.close()
        if row:
            try:
                retired = json.loads(row[0])
            except (TypeError, ValueError):
                retired = None
            if isinstance(retired, dict):
                merge_cost_summary(summary, retired)
        return summary

    async def export_budget_scope_retired(
            self,
    ) -> Dict[str, Dict[str, Any]]:
        await self._ensure_init()
        cursor = await self._conn.execute(
            "SELECT scope_id, summary FROM budget_scope_retired"
        )
        try:
            rows = await cursor.fetchall()
        finally:
            await cursor.close()
        result: Dict[str, Dict[str, Any]] = {}
        for scope_id, raw in rows:
            try:
                payload = json.loads(raw)
            except (TypeError, ValueError):
                continue
            if not isinstance(payload, dict):
                continue
            summary = new_cost_summary()
            merge_cost_summary(summary, payload)
            result[str(scope_id)] = summary
        return result

    async def import_budget_scope_retired(
            self,
            entries: Mapping[str, Mapping[str, Any]],
    ) -> int:
        if not entries:
            return 0
        await self._ensure_init()
        rows = []
        for scope_id, payload in entries.items():
            summary = new_cost_summary()
            merge_cost_summary(summary, payload)
            rows.append(
                (str(scope_id), json.dumps(summary, ensure_ascii=False))
            )

        async def _transaction(db: Any) -> int:
            await db.executemany(
                "INSERT OR REPLACE INTO budget_scope_retired "
                "(scope_id, summary) VALUES (?, ?)",
                rows,
            )
            return len(rows)

        return int(await self._conn.run_transaction(_transaction))

    async def _budget_scope_cost_summary_on(
            self,
            conn: Any,
            scope_id: str,
    ) -> Dict[str, Any]:
        """在给定连接/事务上聚合预算作用域（事务内调用可看到未提交写入）。"""
        if not scope_id:
            return new_cost_summary()
        cursor = await conn.execute(
            "SELECT summary FROM budget_scope_retired WHERE scope_id = ?",
            (scope_id,),
        )
        try:
            retired_row = await cursor.fetchone()
        finally:
            await cursor.close()
        summary = new_cost_summary()
        if retired_row:
            try:
                retired = json.loads(retired_row[0])
            except (TypeError, ValueError):
                retired = None
            if isinstance(retired, dict):
                merge_cost_summary(summary, retired)
        if is_reserved_budget_scope_id(scope_id):
            where = "WHERE (budget_scope_id = ?)"
            params: Tuple[Any, ...] = (scope_id,)
        else:
            where = "WHERE (budget_scope_id = ? OR task_id = ?)"
            params = (scope_id, scope_id)
        cursor = await conn.execute(
            "SELECT COUNT(*), "
            "COALESCE(SUM(estimated_cost), 0), "
            "SUM(CASE WHEN estimated_cost <> 0 "
            "OR (cost_tracking IS NOT NULL AND cost_tracking <> '') "
            "THEN 1 ELSE 0 END) "
            f"FROM tasks {where}",
            params,
        )
        try:
            row = await cursor.fetchone()
        finally:
            await cursor.close()

        if row:
            summary["task_count"] += int(row[0] or 0)
            summary["tasks_with_cost"] += int(row[2] or 0)
            summary["estimated_cost"] = round_cost(
                float(summary.get("estimated_cost") or 0.0)
                + float(row[1] or 0.0)
            )

        cursor = await conn.execute(
            "SELECT cost_tracking FROM tasks "
            f"{where} AND cost_tracking IS NOT NULL AND cost_tracking <> ''",
            params,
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

    async def save_cost_fields(
            self,
            task: Task,
            fields: Iterable[str],
            *,
            scope_id: str = "",
            events: Sequence[EventDraft] = (),
    ) -> Tuple[bool, Optional[Dict[str, Any]]]:
        """写入成本字段并在同一写事务内返回作用域聚合（BEGIN IMMEDIATE 串行化）。"""
        if not scope_id:
            saved = await self.save_fields(task, fields, events=events)
            return saved, None
        await self._ensure_init()
        columns = [name for name in fields if name in _TASK_COLUMNS]
        if not columns:
            return False, None
        params = [
            _serialize_field(name, getattr(task, name, None))
            for name in columns
        ]
        self._append_timeout_column(task, columns, params)
        params.append(task.task_id)
        statement = (
            f"UPDATE tasks SET {', '.join(f'{name} = ?' for name in columns)} "
            "WHERE task_id = ?"
        )

        async def _transaction(db: Any) -> Tuple[bool, Optional[Dict[str, Any]]]:
            cursor = await db.execute(statement, params)
            changed = cursor.rowcount
            await cursor.close()
            if changed > 0 and events:
                await self._append_events_in_transaction(db, events)
            summary = await self._budget_scope_cost_summary_on(db, scope_id)
            return bool(changed > 0), summary

        return await self._conn.run_transaction(_transaction)

    async def budget_scope_cost_summary(
            self,
            scope_id: str,
    ) -> Dict[str, Any]:
        """预算作用域聚合：归档台账 + 作用域成员/旧式锚点任务。"""
        await self._ensure_init()
        if not scope_id:
            return new_cost_summary()
        conn: Any = self._conn
        return await self._budget_scope_cost_summary_on(conn, scope_id)

    async def cost_summary(
            self,
            task_ids=None,
            *,
            session_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """成本聚合：金额与计数下推 SQL，明细 JSON 在 Python 侧累加"""
        if task_ids is not None:
            # 指定任务列表时复用基类（按主键逐条读取，无需全表扫描）
            return await super().cost_summary(task_ids, session_id=session_id)

        await self._ensure_init()
        conn: Any = self._conn
        where = "WHERE session_id = ?" if session_id is not None else ""
        params: Tuple[Any, ...] = (session_id,) if session_id is not None else ()
        cursor = await conn.execute(
            "SELECT COUNT(*), "
            "COALESCE(SUM(estimated_cost), 0), "
            "SUM(CASE WHEN estimated_cost <> 0 "
            "OR (cost_tracking IS NOT NULL AND cost_tracking <> '') "
            "THEN 1 ELSE 0 END) "
            f"FROM tasks {where}",
            params,
        )
        try:
            row = await cursor.fetchone()
        finally:
            await cursor.close()

        summary = new_cost_summary()
        if row:
            summary["task_count"] = int(row[0] or 0)
            summary["tasks_with_cost"] = int(row[2] or 0)
            summary["estimated_cost"] = round_cost(row[1] or 0.0)

        detail_where = "cost_tracking IS NOT NULL AND cost_tracking <> ''"
        if session_id is not None:
            detail_where = f"session_id = ? AND {detail_where}"
        cursor = await conn.execute(
            f"SELECT cost_tracking FROM tasks WHERE {detail_where}",
            params,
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

    async def evaluation_summary(
            self,
            task_ids=None,
            *,
            session_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """评估聚合：只读取 evaluation 列，避免反序列化整行任务"""
        if task_ids is not None:
            return await super().evaluation_summary(
                task_ids, session_id=session_id
            )
        await self._ensure_init()
        conn: Any = self._conn
        where = "WHERE session_id = ?" if session_id is not None else ""
        params: Tuple[Any, ...] = (session_id,) if session_id is not None else ()
        cursor = await conn.execute(
            f"SELECT evaluation FROM tasks {where}", params
        )
        try:
            rows = await cursor.fetchall()
        finally:
            await cursor.close()

        summary = new_evaluation_summary()
        summary["task_count"] = len(rows)
        for (raw,) in rows:
            if not raw:
                continue
            try:
                evaluation = json.loads(raw)
            except (ValueError, TypeError):
                continue
            if isinstance(evaluation, dict):
                merge_evaluation_detail(summary, evaluation)
        return finalize_evaluation_summary(summary)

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

    async def is_delayed(self, task_id: str) -> bool:
        await self._ensure_init()
        conn = self._conn
        assert conn is not None
        cursor = await conn.execute(
            "SELECT execute_at FROM queue WHERE task_id = ?", (task_id,)
        )
        try:
            row = await cursor.fetchone()
        finally:
            await cursor.close()
        return row is not None and row[0] is not None

    async def reprioritize(self, task_id: str, priority: int) -> bool:
        await self._ensure_init()
        cursor = await self._conn.execute(
            "UPDATE queue SET priority = ? WHERE task_id = ?",
            (priority, task_id),
        )
        changed = cursor.rowcount
        await cursor.close()
        await self._conn.commit()
        return changed > 0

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

    async def snapshot(self) -> List[Tuple[str, int, float]]:
        """返回队列快照（含延迟任务的剩余秒数）。"""
        await self._ensure_init()
        cursor = await self._conn.execute(
            "SELECT task_id, priority, execute_at FROM queue"
        )
        try:
            rows = await cursor.fetchall()
        finally:
            await cursor.close()
        now = time.time()
        return [
            (
                task_id,
                int(priority),
                max(0.0, float(execute_at) - now)
                if execute_at is not None else 0.0,
            )
            for task_id, priority, execute_at in rows
        ]

    async def count_by_priority(self) -> Dict[Any, int]:
        """按优先级分组计数（走 idx_queue_order 索引；系统带聚合为 ``system``）"""
        await self._ensure_init()
        conn: Any = self._conn
        cursor = await conn.execute(
            "SELECT priority, COUNT(*) FROM queue WHERE execute_at IS NULL GROUP BY priority"
        )
        try:
            rows = await cursor.fetchall()
        finally:
            await cursor.close()
        counts: Dict[Any, int] = {}
        system = 0
        for priority, count in rows:
            priority = int(priority)
            if priority < 0:
                system += int(count)
            else:
                counts[priority] = int(count)
        if system:
            counts["system"] = system
        return counts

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


class SQLiteEventRepository(EventRepository):
    """SQLite 持久化事件存储（v1.6）。

    与任务仓储按数据库路径共享同一条连接，因此可以在任务仓储的事务内调用
    :meth:`append_in_transaction`，把「任务状态写入 + 事件追加」合并为一次提交。
    公共方法各自开启 ``run_transaction``，容量检查、序号分配与插入在同一事务内
    完成，任一失败整体回滚，不产生部分写入。

    游标语义与 Memory 后端一致：``after_sequence`` 低于清理水位时抛
    :class:`~neotask.common.exceptions.EventCursorExpiredError`，不静默跳过。
    """

    def __init__(
            self,
            db_path: Optional[str] = None,
            *,
            config: Optional[EventStoreConfig] = None,
            pragmas: Optional[Iterable[str]] = None,
            connection: Optional[Any] = None,
    ):
        self.db_path = Path(db_path or "/data/tasks.db")
        self.config = config or EventStoreConfig(enabled=True)
        self._pragmas = pragmas
        # connection= 为测试注入：调用方持有生命周期，close() 不释放它
        self._conn = connection
        self._owns_connection = connection is None
        if self._owns_connection:
            self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._initialized = False

    async def _ensure_init(self) -> None:
        """确保表结构与全局计数行就绪（可被多个协程/仓储并发进入）"""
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
        """启动期补建事件表（旧库直接启用）"""
        await self._ensure_init()

    async def _init_db(self, conn: Any) -> None:
        await _ensure_event_schema(conn)

    async def append(self, drafts: Sequence[EventDraft]) -> List[EventRecord]:
        """原子追加一批事件；容量不足时不产生部分写入。"""
        items = self._validate_drafts(drafts)
        if not items:
            return []
        await self._ensure_init()
        conn: Any = self._conn
        records: List[EventRecord] = await conn.run_transaction(
            lambda db: self.append_in_transaction(db, items)
        )
        return records

    async def append_in_transaction(
            self,
            db: Any,
            drafts: Sequence[EventDraft],
    ) -> List[EventRecord]:
        """在调用方已开启的事务内追加事件（仅共享同一 SQLite 连接时使用）。

        不调用 ``_ensure_init`` 或代理上的加锁方法，避免在事务体内二次加锁；
        调用方必须已完成建表。
        """
        items = self._validate_drafts(drafts)
        if not items:
            return []

        meta = await _event_fetch_one(
            db,
            "SELECT next_sequence, total_count, last_pruned_sequence "
            "FROM event_store_meta WHERE id = 1",
        )
        if meta is None:
            raise RuntimeError("event store is not initialized")
        next_sequence = int(meta[0])
        total_count = int(meta[1])
        last_pruned = int(meta[2])

        # 先构造记录（深拷贝数据），失败时尚未执行任何删除或写入
        prepared = [
            draft.to_record(next_sequence + index + 1).clone()
            for index, draft in enumerate(items)
        ]

        per_task: Dict[str, int] = {}
        for draft in items:
            per_task[draft.task_id] = per_task.get(draft.task_id, 0) + 1
        for task_id, added in per_task.items():
            row = await _event_fetch_one(
                db,
                "SELECT event_count FROM task_event_meta WHERE task_id = ?",
                (task_id,),
            )
            current = int(row[0]) if row is not None else 0
            if current + added > self.config.max_events_per_task:
                raise EventStoreFullError(
                    "task",
                    self.config.max_events_per_task,
                    task_id=task_id,
                )

        if total_count + len(items) > self.config.max_total_events:
            if self.config.overflow_policy != "prune_terminal":
                raise EventStoreFullError(
                    "total", self.config.max_total_events
                )
            need = total_count + len(items) - self.config.max_total_events
            removed = await self._make_room_in_transaction(db, need)
            if removed is None:
                raise EventStoreFullError(
                    "total", self.config.max_total_events
                )
            removed_count, removed_max = removed
            total_count -= removed_count
            last_pruned = max(last_pruned, removed_max)

        await _event_execute(
            db,
            "UPDATE event_store_meta SET next_sequence = ?, "
            "total_count = ?, last_pruned_sequence = ? WHERE id = 1",
            (
                next_sequence + len(items),
                total_count + len(items),
                last_pruned,
            ),
        )
        for task_id, added in per_task.items():
            await _event_execute(
                db,
                "INSERT OR IGNORE INTO task_event_meta "
                "(task_id, last_pruned_sequence, event_count) "
                "VALUES (?, 0, 0)",
                (task_id,),
            )
            await _event_execute(
                db,
                "UPDATE task_event_meta SET event_count = event_count + ? "
                "WHERE task_id = ?",
                (added, task_id),
            )
        await _event_execute_many(
            db,
            "INSERT INTO task_events "
            "(sequence, event_id, task_id, event_type, event_class, "
            "timestamp, node_id, schema_version, data) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            [
                (
                    record.sequence,
                    record.event_id,
                    record.task_id,
                    record.event_type,
                    record.event_class,
                    record.timestamp,
                    record.node_id,
                    record.schema_version,
                    _event_data_to_json(record.data),
                )
                for record in prepared
            ],
        )
        return prepared

    async def list_by_task(
            self,
            task_id: str,
            after_sequence: int = 0,
            limit: int = 100,
            event_types: Optional[Iterable[str]] = None,
    ) -> List[EventRecord]:
        """按任务查询事件；游标早于该任务清理水位时抛过期错误。"""
        if after_sequence < 0:
            raise ValueError("after_sequence must be >= 0")
        limit = min(int(limit), 1000)
        if limit <= 0:
            return []
        wanted = set(event_types) if event_types is not None else None

        await self._ensure_init()
        conn: Any = self._conn

        sql = (
            f"SELECT {_EVENT_COLUMNS} FROM task_events "
            "WHERE task_id = ? AND sequence > ?"
        )
        params: List[Any] = [task_id, after_sequence]
        if wanted is not None:
            if not wanted:
                return []
            placeholders = ",".join("?" * len(wanted))
            sql += f" AND event_type IN ({placeholders})"
            params.extend(sorted(wanted))
        sql += " ORDER BY sequence ASC LIMIT ?"
        params.append(limit)
        rows = await _event_fetch_all(conn, sql, params)

        # 水位在事件查询之后读取：并发清理若发生在查询快照之后，保守地报过期，
        # 而不是返回缺少已清理事件的“静默跳过”结果。
        row = await _event_fetch_one(
            conn,
            "SELECT last_pruned_sequence FROM task_event_meta "
            "WHERE task_id = ?",
            (task_id,),
        )
        watermark = int(row[0]) if row is not None else 0
        if after_sequence < watermark:
            oldest = await _event_fetch_one(
                conn,
                "SELECT MIN(sequence) FROM task_events WHERE task_id = ?",
                (task_id,),
            )
            oldest_sequence = (
                int(oldest[0])
                if oldest is not None and oldest[0] is not None
                else watermark + 1
            )
            raise EventCursorExpiredError(
                after_sequence,
                oldest_sequence,
                last_pruned_sequence=watermark,
                task_id=task_id,
            )

        return [_row_to_event_record(row) for row in rows]

    async def list_after(
            self,
            after_sequence: int = 0,
            limit: int = 100,
            event_types: Optional[Iterable[str]] = None,
    ) -> List[EventRecord]:
        """跨任务查询事件；游标早于全局清理水位时抛过期错误。"""
        if after_sequence < 0:
            raise ValueError("after_sequence must be >= 0")
        limit = min(int(limit), 1000)
        if limit <= 0:
            return []
        wanted = set(event_types) if event_types is not None else None

        await self._ensure_init()
        conn: Any = self._conn

        sql = f"SELECT {_EVENT_COLUMNS} FROM task_events WHERE sequence > ?"
        params: List[Any] = [after_sequence]
        if wanted is not None:
            if not wanted:
                return []
            placeholders = ",".join("?" * len(wanted))
            sql += f" AND event_type IN ({placeholders})"
            params.extend(sorted(wanted))
        sql += " ORDER BY sequence ASC LIMIT ?"
        params.append(limit)
        rows = await _event_fetch_all(conn, sql, params)

        # 与 list_by_task 相同：先读事件再读水位，并发清理时保守报过期
        row = await _event_fetch_one(
            conn,
            "SELECT last_pruned_sequence FROM event_store_meta WHERE id = 1",
        )
        watermark = int(row[0]) if row is not None else 0
        if after_sequence < watermark:
            oldest = await _event_fetch_one(
                conn, "SELECT MIN(sequence) FROM task_events"
            )
            oldest_sequence = (
                int(oldest[0])
                if oldest is not None and oldest[0] is not None
                else watermark + 1
            )
            raise EventCursorExpiredError(
                after_sequence,
                oldest_sequence,
                last_pruned_sequence=watermark,
            )

        return [_row_to_event_record(row) for row in rows]

    async def get(self, event_id: str) -> Optional[EventRecord]:
        """按事件 ID 读取；不存在返回 None。"""
        await self._ensure_init()
        row = await _event_fetch_one(
            self._conn,
            f"SELECT {_EVENT_COLUMNS} FROM task_events WHERE event_id = ?",
            (event_id,),
        )
        return _row_to_event_record(row) if row is not None else None

    async def latest_sequence(self) -> int:
        """已分配的最大序号；清理不改变该值。"""
        await self._ensure_init()
        row = await _event_fetch_one(
            self._conn,
            "SELECT next_sequence FROM event_store_meta WHERE id = 1",
        )
        return int(row[0]) if row is not None else 0

    async def oldest_sequence(self) -> int:
        """当前仍保留的最小序号；空存储返回 0。"""
        await self._ensure_init()
        row = await _event_fetch_one(
            self._conn, "SELECT MIN(sequence) FROM task_events"
        )
        return int(row[0]) if row is not None and row[0] is not None else 0

    async def prune(self) -> int:
        """按保留策略清理单批事件，并清理过期死信。"""
        await self._ensure_init()
        conn: Any = self._conn
        now = time.time()
        lifecycle = self.config.terminal_retention_seconds
        progress = self.config.progress_retention_seconds
        batch = max(1, int(self.config.prune_batch_size))

        async def _transaction(db: Any) -> int:
            conditions: List[str] = []
            params: List[Any] = []
            if lifecycle > 0:
                conditions.append(
                    "(event_class = 'lifecycle' AND timestamp < ?)"
                )
                params.append(now - lifecycle)
            if progress > 0:
                conditions.append(
                    "(event_class = 'progress' AND timestamp < ?)"
                )
                params.append(now - progress)

            removed = 0
            if conditions:
                rows = await _event_fetch_all(
                    db,
                    "SELECT sequence, task_id FROM task_events "
                    f"WHERE {' OR '.join(conditions)} "
                    "ORDER BY timestamp ASC LIMIT ?",
                    [*params, batch],
                )
                if rows:
                    await self._delete_events_in_transaction(
                        db,
                        [
                            (int(row[0]), str(row[1]))
                            for row in rows
                        ],
                    )
                    removed = len(rows)

            dlq_retention = self.config.dead_letter_retention_seconds
            if dlq_retention > 0:
                await _event_execute(
                    db,
                    "DELETE FROM event_dead_letters WHERE created_at < ?",
                    (now - dlq_retention,),
                )
            return removed

        return int(await conn.run_transaction(_transaction))

    async def purge_task(self, task_id: str) -> int:
        """删除某任务的全部事件并推进该任务清理水位。"""
        await self._ensure_init()
        conn: Any = self._conn

        async def _transaction(db: Any) -> int:
            rows = await _event_fetch_all(
                db,
                "SELECT sequence, task_id FROM task_events WHERE task_id = ?",
                (task_id,),
            )
            if not rows:
                return 0
            await self._delete_events_in_transaction(
                db,
                [(int(row[0]), str(row[1])) for row in rows],
            )
            return len(rows)

        return int(await conn.run_transaction(_transaction))

    async def get_offset(self, consumer: str) -> int:
        """读取消费者位点；未提交返回 0。"""
        self._require_consumer(consumer)
        await self._ensure_init()
        row = await _event_fetch_one(
            self._conn,
            "SELECT sequence FROM event_consumer_offsets WHERE consumer = ?",
            (consumer,),
        )
        return int(row[0]) if row is not None else 0

    async def commit_offset(self, consumer: str, sequence: int) -> None:
        """提交消费者位点；允许回退，但不得越过已分配的最大序号。"""
        self._require_consumer(consumer)
        if sequence < 0:
            raise ValueError("sequence must be >= 0")
        await self._ensure_init()
        conn: Any = self._conn

        async def _transaction(db: Any) -> None:
            row = await _event_fetch_one(
                db,
                "SELECT next_sequence FROM event_store_meta WHERE id = 1",
            )
            latest = int(row[0]) if row is not None else 0
            if sequence > latest:
                raise ValueError(
                    "cannot commit offset beyond latest event sequence"
                )
            await _event_execute(
                db,
                "INSERT OR REPLACE INTO event_consumer_offsets "
                "(consumer, sequence, updated_at) VALUES (?, ?, ?)",
                (consumer, int(sequence), time.time()),
            )

        await conn.run_transaction(_transaction)

    async def record_delivery_failure(
            self,
            consumer: str,
            record: EventRecord,
            error: str,
            next_attempt_at: float,
    ) -> int:
        """记录一次失败并返回累计失败次数；保留完整事件快照。"""
        self._require_consumer(consumer)
        next_at = float(next_attempt_at)
        if next_at < 0:
            raise ValueError("next_attempt_at must be >= 0")
        await self._ensure_init()
        conn: Any = self._conn

        async def _transaction(db: Any) -> int:
            row = await _event_fetch_one(
                db,
                "SELECT attempts FROM event_delivery_retries "
                "WHERE consumer = ? AND event_id = ?",
                (consumer, record.event_id),
            )
            attempts = (int(row[0]) if row is not None else 0) + 1
            await _event_execute(
                db,
                "INSERT OR REPLACE INTO event_delivery_retries "
                "(consumer, event_id, sequence, attempts, "
                "next_attempt_at, last_error, event_json) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    consumer,
                    record.event_id,
                    record.sequence,
                    attempts,
                    next_at,
                    str(error),
                    _record_to_json(record),
                ),
            )
            return attempts

        return int(await conn.run_transaction(_transaction))

    async def due_deliveries(
            self,
            consumer: str,
            now: float,
            limit: int,
    ) -> List[EventDelivery]:
        """返回已到期的重投快照，按到期时间与序号升序。"""
        self._require_consumer(consumer)
        limit = int(limit)
        if limit <= 0:
            return []
        await self._ensure_init()
        rows = await _event_fetch_all(
            self._conn,
            "SELECT attempts, last_error, next_attempt_at, event_json "
            "FROM event_delivery_retries "
            "WHERE consumer = ? AND next_attempt_at <= ? "
            "ORDER BY next_attempt_at ASC, sequence ASC LIMIT ?",
            (consumer, float(now), limit),
        )
        return [
            EventDelivery(
                record=_record_from_json(row[3]),
                attempts=int(row[0]),
                last_error=row[1],
                next_attempt_at=float(row[2]),
            )
            for row in rows
        ]

    async def clear_delivery_failure(self, consumer: str, event_id: str) -> None:
        """清除指定事件的重试记录。"""
        self._require_consumer(consumer)
        await self._ensure_init()
        await _event_execute(
            self._conn,
            "DELETE FROM event_delivery_retries "
            "WHERE consumer = ? AND event_id = ?",
            (consumer, event_id),
        )

    async def move_to_dead_letter(
            self,
            consumer: str,
            record: EventRecord,
            reason: str,
    ) -> None:
        """移入死信；死信总量达到配置上限时抛容量错误。"""
        self._require_consumer(consumer)
        await self._ensure_init()
        conn: Any = self._conn
        created_at = time.time()

        async def _transaction(db: Any) -> None:
            existing = await _event_fetch_one(
                db,
                "SELECT 1 FROM event_dead_letters "
                "WHERE consumer = ? AND event_id = ?",
                (consumer, record.event_id),
            )
            if existing is None:
                row = await _event_fetch_one(
                    db, "SELECT COUNT(*) FROM event_dead_letters"
                )
                total = int(row[0]) if row is not None else 0
                if total >= self.config.max_dead_letters:
                    raise EventStoreFullError(
                        "dead_letter",
                        self.config.max_dead_letters,
                        consumer=consumer,
                    )
            retry = await _event_fetch_one(
                db,
                "SELECT attempts FROM event_delivery_retries "
                "WHERE consumer = ? AND event_id = ?",
                (consumer, record.event_id),
            )
            attempts = int(retry[0]) if retry is not None else 1
            await _event_execute(
                db,
                "INSERT OR REPLACE INTO event_dead_letters "
                "(consumer, event_id, sequence, attempts, reason, "
                "created_at, event_json) VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    consumer,
                    record.event_id,
                    record.sequence,
                    attempts,
                    str(reason),
                    created_at,
                    _record_to_json(record),
                ),
            )
            await _event_execute(
                db,
                "DELETE FROM event_delivery_retries "
                "WHERE consumer = ? AND event_id = ?",
                (consumer, record.event_id),
            )

        await conn.run_transaction(_transaction)

    async def list_dead_letters(
            self,
            consumer: Optional[str] = None,
            limit: int = 100,
            offset: int = 0,
    ) -> List[EventDeadLetter]:
        """分页查询死信；``consumer`` 为空时跨消费者查询。"""
        if consumer is not None:
            self._require_consumer(consumer)
        if offset < 0:
            raise ValueError("offset must be >= 0")
        limit = min(int(limit), 1000)
        if limit <= 0:
            return []
        await self._ensure_init()

        sql = (
            "SELECT consumer, event_id, sequence, attempts, reason, "
            "created_at, event_json FROM event_dead_letters"
        )
        params: List[Any] = []
        if consumer is not None:
            sql += " WHERE consumer = ?"
            params.append(consumer)
        sql += (
            " ORDER BY created_at ASC, sequence ASC, consumer ASC "
            "LIMIT ? OFFSET ?"
        )
        params.extend([limit, offset])
        rows = await _event_fetch_all(self._conn, sql, params)
        return [
            EventDeadLetter(
                consumer=row[0],
                event_id=row[1],
                sequence=int(row[2]),
                attempts=int(row[3]),
                reason=row[4],
                created_at=float(row[5]),
                record=_record_from_json(row[6]),
            )
            for row in rows
        ]

    async def count_dead_letters(self, consumer: Optional[str] = None) -> int:
        """统计当前死信总量；``consumer`` 为空时跨消费者统计。"""
        if consumer is not None:
            self._require_consumer(consumer)
        await self._ensure_init()
        sql = "SELECT COUNT(*) FROM event_dead_letters"
        params: List[Any] = []
        if consumer is not None:
            sql += " WHERE consumer = ?"
            params.append(consumer)
        rows = await _event_fetch_all(self._conn, sql, params)
        return int(rows[0][0]) if rows else 0

    async def replay_dead_letter(
            self,
            event_id: str,
            consumer: Optional[str] = None,
    ) -> bool:
        """把死信重新放回重试队列，等待下一次投递。"""
        if consumer is not None:
            self._require_consumer(consumer)
        await self._ensure_init()
        conn: Any = self._conn
        replayed_at = time.time()

        async def _transaction(db: Any) -> bool:
            sql = (
                "SELECT consumer, event_json FROM event_dead_letters "
                "WHERE event_id = ?"
            )
            params: List[Any] = [event_id]
            if consumer is not None:
                sql += " AND consumer = ?"
                params.append(consumer)
            sql += " ORDER BY created_at ASC, sequence ASC LIMIT 1"
            row = await _event_fetch_one(db, sql, params)
            if row is None:
                return False

            name, event_json = row[0], row[1]
            record = _record_from_json(event_json)
            await _event_execute(
                db,
                "DELETE FROM event_dead_letters "
                "WHERE consumer = ? AND event_id = ?",
                (name, event_id),
            )
            await _event_execute(
                db,
                "INSERT OR REPLACE INTO event_delivery_retries "
                "(consumer, event_id, sequence, attempts, "
                "next_attempt_at, last_error, event_json) "
                "VALUES (?, ?, ?, 0, ?, '', ?)",
                (name, event_id, record.sequence, replayed_at, event_json),
            )
            return True

        return bool(await conn.run_transaction(_transaction))

    async def purge_dead_letters(self, consumer: Optional[str] = None) -> int:
        """删除死信；``consumer`` 为空时删除全部消费者的死信。"""
        if consumer is not None:
            self._require_consumer(consumer)
        await self._ensure_init()
        if consumer is not None:
            return await _event_execute(
                self._conn,
                "DELETE FROM event_dead_letters WHERE consumer = ?",
                (consumer,),
            )
        return await _event_execute(
            self._conn, "DELETE FROM event_dead_letters"
        )

    async def close(self) -> None:
        """释放共享连接引用（注入连接的生命周期由调用方管理）"""
        conn = self._conn
        self._conn = None
        self._initialized = False
        if conn is not None and self._owns_connection:
            await sqlite_compat.release_shared_connection(conn)

    async def _make_room_in_transaction(
            self,
            db: Any,
            need: int,
    ) -> Optional[Tuple[int, int]]:
        """为 ``need`` 条新事件腾出空间；生命周期事件不足时返回 None。

        与 Memory 后端一致：先确认能删除足够数量再执行删除，避免「拒绝入队
        但仍清掉旧事件」的部分副作用。
        """
        rows = await _event_fetch_all(
            db,
            "SELECT sequence, task_id FROM task_events "
            "WHERE event_class = 'lifecycle' "
            "ORDER BY sequence ASC LIMIT ?",
            (need,),
        )
        if len(rows) < need:
            return None
        pairs = [(int(row[0]), str(row[1])) for row in rows]
        await self._delete_events_in_transaction(db, pairs)
        return len(pairs), max(sequence for sequence, _ in pairs)

    async def _delete_events_in_transaction(
            self,
            db: Any,
            pairs: List[Tuple[int, str]],
    ) -> None:
        """删除事件并回写总量、每任务计数与清理水位。"""
        if not pairs:
            return

        grouped: Dict[str, Tuple[int, int]] = {}
        for sequence, task_id in pairs:
            count, max_sequence = grouped.get(task_id, (0, 0))
            grouped[task_id] = (
                count + 1,
                max(max_sequence, sequence),
            )

        sequences = [sequence for sequence, _ in pairs]
        # 分块删除，避免超出旧版 SQLite 的绑定变量上限（默认 999）
        for start in range(0, len(sequences), 500):
            chunk = sequences[start:start + 500]
            placeholders = ",".join("?" * len(chunk))
            await _event_execute(
                db,
                f"DELETE FROM task_events WHERE sequence IN ({placeholders})",
                chunk,
            )
        for task_id, (count, max_sequence) in grouped.items():
            await _event_execute(
                db,
                "INSERT OR IGNORE INTO task_event_meta "
                "(task_id, last_pruned_sequence, event_count) "
                "VALUES (?, 0, 0)",
                (task_id,),
            )
            await _event_execute(
                db,
                "UPDATE task_event_meta SET "
                "event_count = MAX(0, event_count - ?), "
                "last_pruned_sequence = MAX(last_pruned_sequence, ?) "
                "WHERE task_id = ?",
                (count, max_sequence, task_id),
            )

        removed_count = len(pairs)
        removed_max = max(sequences)
        await _event_execute(
            db,
            "UPDATE event_store_meta SET "
            "total_count = MAX(0, total_count - ?), "
            "last_pruned_sequence = MAX(last_pruned_sequence, ?) "
            "WHERE id = 1",
            (removed_count, removed_max),
        )

    @staticmethod
    def _validate_drafts(drafts: Sequence[EventDraft]) -> List[EventDraft]:
        items = list(drafts)
        for draft in items:
            if not isinstance(draft, EventDraft):
                raise TypeError("drafts must contain EventDraft instances")
        return items

    @staticmethod
    def _require_consumer(consumer: str) -> None:
        if not isinstance(consumer, str) or not consumer:
            raise ValueError("consumer must be a non-empty string")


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

    async def list_records(self, task_id: str) -> List[CheckpointRecord]:
        await self._ensure_init()
        conn: Any = self._conn
        cursor = await conn.execute(
            "SELECT task_id, version, state, created_at FROM task_checkpoints "
            "WHERE task_id = ? ORDER BY version ASC",
            (task_id,)
        )
        try:
            rows = await cursor.fetchall()
        finally:
            await cursor.close()
        return [_row_to_checkpoint(row) for row in rows]

    async def truncate(self, task_id: str, version: int) -> int:
        await self._ensure_init()
        conn: Any = self._conn
        cursor = await conn.execute(
            "DELETE FROM task_checkpoints WHERE task_id = ? AND version > ?",
            (task_id, int(version))
        )
        removed = cursor.rowcount
        await cursor.close()
        await conn.commit()
        return max(0, int(removed or 0))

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


class SQLiteBlackboardStore(BlackboardStore):
    """SQLite Blackboard 存储（跨进程共享同一数据库文件 + LRU 上限）"""

    def __init__(
            self,
            db_path: Optional[str] = None,
            *,
            pragmas: Optional[Iterable[str]] = None,
            max_entries: Optional[int] = None,
            connection: Optional[Any] = None,
    ):
        self.db_path = Path(db_path or "/data/tasks.db")
        self._pragmas = pragmas
        self._max_entries = validate_blackboard_max_entries(max_entries)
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
        """启动期创建 ``blackboard`` 表与索引"""
        await self._ensure_init()

    async def _init_db(self, conn: Any) -> None:
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS blackboard (
                scope TEXT NOT NULL,
                key TEXT NOT NULL,
                value TEXT NOT NULL,
                expires_at REAL,
                accessed_at REAL NOT NULL,
                PRIMARY KEY (scope, key)
            )
        """)
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_blackboard_expires "
            "ON blackboard(expires_at) WHERE expires_at IS NOT NULL"
        )
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_blackboard_accessed "
            "ON blackboard(accessed_at)"
        )
        await conn.commit()

    @staticmethod
    async def _purge_expired(conn: Any, now: float) -> None:
        cursor = await conn.execute(
            "DELETE FROM blackboard "
            "WHERE expires_at IS NOT NULL AND expires_at <= ?",
            (now,),
        )
        await cursor.close()

    async def set(
            self,
            key: str,
            value: Any,
            ttl: Optional[float] = None,
            *,
            scope: Optional[str] = None,
    ) -> bool:
        validate_blackboard_key(key)
        scope_text = normalize_blackboard_scope(scope)
        payload = json.dumps(value, ensure_ascii=False)
        await self._ensure_init()
        conn: Any = self._conn
        max_entries = self._max_entries

        async def _tx(db: Any) -> bool:
            now = time.time()
            expires_at = now + float(ttl) if ttl is not None else None
            await self._purge_expired(db, now)
            cursor = await db.execute(
                "INSERT INTO blackboard "
                "(scope, key, value, expires_at, accessed_at) "
                "VALUES (?, ?, ?, ?, ?) "
                "ON CONFLICT(scope, key) DO UPDATE SET "
                "value = excluded.value, "
                "expires_at = excluded.expires_at, "
                "accessed_at = excluded.accessed_at",
                (scope_text, key, payload, expires_at, now),
            )
            await cursor.close()
            if max_entries is not None:
                cursor = await db.execute(
                    "SELECT COUNT(*) FROM blackboard"
                )
                row = await cursor.fetchone()
                await cursor.close()
                total = int(row[0]) if row else 0
                overflow = total - max_entries
                if overflow > 0:
                    cursor = await db.execute(
                        "DELETE FROM blackboard WHERE rowid IN ("
                        "SELECT rowid FROM blackboard "
                        "ORDER BY accessed_at ASC, rowid ASC LIMIT ?)",
                        (overflow,),
                    )
                    await cursor.close()
            return True

        return cast(bool, await conn.run_transaction(_tx))

    async def get(self, key: str, *, scope: Optional[str] = None) -> Any:
        validate_blackboard_key(key)
        scope_text = normalize_blackboard_scope(scope)
        await self._ensure_init()
        conn: Any = self._conn

        async def _tx(db: Any) -> Any:
            now = time.time()
            cursor = await db.execute(
                "SELECT value, expires_at FROM blackboard "
                "WHERE scope = ? AND key = ?",
                (scope_text, key),
            )
            row = await cursor.fetchone()
            await cursor.close()
            if row is None:
                return None
            raw_value, expires_at = row
            if expires_at is not None and float(expires_at) <= now:
                cursor = await db.execute(
                    "DELETE FROM blackboard WHERE scope = ? AND key = ?",
                    (scope_text, key),
                )
                await cursor.close()
                return None
            cursor = await db.execute(
                "UPDATE blackboard SET accessed_at = ? "
                "WHERE scope = ? AND key = ?",
                (now, scope_text, key),
            )
            await cursor.close()
            return json.loads(raw_value)

        return await conn.run_transaction(_tx)

    async def delete(self, key: str, *, scope: Optional[str] = None) -> bool:
        validate_blackboard_key(key)
        scope_text = normalize_blackboard_scope(scope)
        await self._ensure_init()
        conn: Any = self._conn

        async def _tx(db: Any) -> bool:
            now = time.time()
            cursor = await db.execute(
                "SELECT expires_at FROM blackboard "
                "WHERE scope = ? AND key = ?",
                (scope_text, key),
            )
            row = await cursor.fetchone()
            await cursor.close()
            if row is None:
                return False
            expires_at = row[0]
            alive = expires_at is None or float(expires_at) > now
            cursor = await db.execute(
                "DELETE FROM blackboard WHERE scope = ? AND key = ?",
                (scope_text, key),
            )
            await cursor.close()
            return alive

        return cast(bool, await conn.run_transaction(_tx))

    async def count(self) -> int:
        await self._ensure_init()
        conn: Any = self._conn

        async def _tx(db: Any) -> int:
            await self._purge_expired(db, time.time())
            cursor = await db.execute("SELECT COUNT(*) FROM blackboard")
            row = await cursor.fetchone()
            await cursor.close()
            return int(row[0]) if row else 0

        return cast(int, await conn.run_transaction(_tx))

    async def close(self) -> None:
        conn = self._conn
        self._conn = None
        self._initialized = False
        if conn is not None and self._owns_connection:
            await sqlite_compat.release_shared_connection(conn)
