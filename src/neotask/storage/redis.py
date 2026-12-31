"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_redis.py
@Description: Redis storage implementation with connection pooling.
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/3/27 23:55
"""

import asyncio
import json
import time
import uuid
from datetime import datetime
from typing import (
    TYPE_CHECKING,
    Any,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Sequence,
    Tuple,
)

from neotask.utils import redis_compat

if TYPE_CHECKING:
    import redis.asyncio as redis
    from redis.asyncio import ConnectionPool

try:
    import redis.asyncio as redis
    from redis.asyncio import ConnectionPool

    HAS_REDIS = True
except ImportError:  # pragma: no cover
    redis = None  # type: ignore[assignment]
    ConnectionPool = None  # type: ignore[assignment]
    HAS_REDIS = False

from neotask.common.constants import redis_key
from neotask.common.exceptions import (
    TaskAlreadyExistsError,
    UnsupportedFeatureError,
)
from neotask.common.logger import warning
from neotask.core.cost import round_cost
from neotask.models.event import EventDraft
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
    QueueRepository,
    TaskRepository,
    merge_cost_summary,
    new_cost_summary,
    normalize_blackboard_scope,
    record_task_cost,
    task_budget_scope_keys,
    task_matches_budget_scope,
    validate_blackboard_key,
    validate_blackboard_max_entries,
    waiting_timeout_at,
)
from neotask.storage.redis_events import (
    RedisEventRepository as RedisEventRepository,
)
from neotask.storage.redis_events import (
    build_event_script,
)

#: 队列 zset 键：任务仓储的「创建即入队」原子脚本需要直接写入这两个键
_QUEUE_PRIORITY_KEY = redis_key("queue:priority")
_QUEUE_DELAYED_KEY = redis_key("queue:delayed")
_QUEUE_DELAYED_PRIORITY_KEY = redis_key("queue:delayed:priorities")

#: 终态任务不再接受进度更新（与 SQLite 后端保持一致）
_TERMINAL_STATUS_VALUES = {
    TaskStatus.SUCCESS.value,
    TaskStatus.FAILED.value,
    TaskStatus.CANCELLED.value,
}

#: 供 Lua 用 ``string.find`` 定界匹配的状态白名单，形如 ``|cancelled|failed|success|``
_TERMINAL_STATUS_FILTER = "|" + "|".join(sorted(_TERMINAL_STATUS_VALUES)) + "|"

#: 终态过期索引：score = 完成时间 + ttl（无完成时间时用创建时间 + 2*ttl）。
#: 清理时按 score 范围取到期任务，避免全量读取任务实体。
_TERMINAL_EXPIRY_KEY = redis_key("terminal:expiry")

#: 等待超时索引：member = task_id，score = ``data.__signal__.timeout_at``。
#: 超时扫描按 score 范围取到期任务，避免每次 SMEMBERS + MGET 全量解码。
_SIGNAL_TIMEOUT_KEY = redis_key("signal_timeouts")

#: 索引回填标记：v1.3.0 升级前挂起的等待任务需要补进 ZSET（每个库一次）
_SIGNAL_TIMEOUT_READY_KEY = redis_key("signal_timeouts:ready")

#: 全量任务创建时间索引：score 取创建时间戳的负值，ZRANGE 即新到旧且同时间按 ID 升序。
_CREATED_INDEX_KEY = redis_key("tasks:created")
_CREATED_INDEX_READY_KEY = redis_key("tasks:created:ready")

#: v1.7 结构化查询索引：type/batch/group/tag/meta 各一个集合，成员为 task_id。
#: 一次回填标记覆盖老库升级；新任务在创建路径同步写入。
_QUERY_INDEX_ROOT = redis_key("tasks:index")
_QUERY_INDEX_READY_KEY = redis_key("tasks:index:ready")

#: v1.7 幂等记录键前缀：<prefix><idempotency_key> → 记录 JSON
_IDEMPOTENCY_PREFIX = redis_key("idempotency:")

#: 已清理终态任务的预算作用域归档用量前缀：<prefix><scope_id> → 汇总 JSON
_SCOPE_RETIRED_PREFIX = redis_key("budget_scope:retired:")

_SCOPE_RETIRE_LUA = """
local raw = redis.call('GET', KEYS[1])
local cur = {}
if raw then
    local ok, decoded = pcall(cjson.decode, raw)
    if ok and type(decoded) == 'table' then
        cur = decoded
    end
end
cur['task_count'] = (tonumber(cur['task_count']) or 0) + tonumber(ARGV[1])
cur['tasks_with_cost'] = (tonumber(cur['tasks_with_cost']) or 0) + tonumber(ARGV[2])
cur['tokens_in'] = (tonumber(cur['tokens_in']) or 0) + tonumber(ARGV[3])
cur['tokens_out'] = (tonumber(cur['tokens_out']) or 0) + tonumber(ARGV[4])
cur['api_calls'] = (tonumber(cur['api_calls']) or 0) + tonumber(ARGV[5])
cur['estimated_cost'] = (tonumber(cur['estimated_cost']) or 0) + tonumber(ARGV[6])
local existing = cur['currency'] or ''
local incoming = ARGV[7]
if incoming ~= '' then
    if existing == '' then
        cur['currency'] = incoming
    elseif existing ~= incoming then
        cur['currency'] = 'MIXED'
    end
end
redis.call('SET', KEYS[1], cjson.encode(cur))
return 1
"""


def _query_index_key(dimension: str, value: str) -> str:
    """结构化查询索引集合键"""
    return f"{_QUERY_INDEX_ROOT}:{dimension}:{value}"


def _metadata_index_value(key: str, value: Any) -> str:
    """metadata 索引值；带键长度前缀，避免 ``a:b`` 与 ``a``/``b:..`` 歧义"""
    text = str(key)
    return f"{len(text)}:{text}:{canonical_json(value)}"


def _query_index_pairs(task_dict: Dict[str, Any]) -> List[str]:
    """把任务的可索引字段展开成 ``[set_key, task_id, ...]``。

    ``task_type`` / ``batch_id`` / ``group`` 为空不建索引；``session_id`` /
    ``agent_id`` / ``agent_version`` 为空串时仍建索引（空串表示未归属，支持按空串
    查询旧任务/未归属任务）；标签逐项、metadata 逐键（值为规范化 JSON）。这些字段
    创建后不再变更，因此只在新建路径与删除路径维护成员关系。
    """
    task_id = str(task_dict.get("task_id") or "")
    if not task_id:
        return []

    pairs: List[str] = []

    def add(dimension: str, value: Any, *, allow_empty: bool = False) -> None:
        if value is None:
            return
        text = str(value)
        if not text and not allow_empty:
            return
        pairs.extend([_query_index_key(dimension, text), task_id])

    add("type", task_dict.get("task_type"))
    add("batch", task_dict.get("batch_id"))
    add("session", task_dict.get("session_id"), allow_empty=True)
    add("agent", task_dict.get("agent_id"), allow_empty=True)
    add("agent_version", task_dict.get("agent_version"), allow_empty=True)
    add("budget_scope", task_dict.get("budget_scope_id"))
    add("group", task_dict.get("task_group"))
    for tag in task_dict.get("tags") or ():
        add("tag", tag)

    metadata = task_dict.get("metadata")
    if isinstance(metadata, dict):
        for key, value in metadata.items():
            pairs.extend([
                _query_index_key("meta", _metadata_index_value(key, value)),
                task_id,
            ])
    return pairs


_INDEX_LUA = """
local mode = ARGV[1]
for i = 2, #ARGV, 2 do
    if mode == 'add' then
        redis.call('SADD', ARGV[i], ARGV[i + 1])
    else
        redis.call('SREM', ARGV[i], ARGV[i + 1])
    end
end
return 1
"""

#: v1.7 幂等提交脚本：记录判定 → 查重 → 事件预检 → 容量校验 → 任务/索引/队列/记录。
#: 返回 ``[code, task_id]``：1 创建 / 2 重复 / 3 摘要冲突 / 0 队列已满 / -1 ID 已存在。
#:
#: KEYS: 1=任务键 2=幂等记录键 3=优先队列 4=延迟队列 5=延迟优先级 6=创建时间索引
#: ARGV: 1=任务 JSON 2=task_id 3=队列上限 4=优先级 5=delay 6=当前时间 7=摘要
#:       8=记录过期时间 9=状态 10=父任务 ID 11=幂等键 12=状态索引前缀
#:       13=父子索引前缀 14=创建索引 score 15=结构化查询索引键数量
#:       16=是否入队（1/0，v1.11 阻塞依赖传 0）17..N=结构化查询索引集合键
_SUBMIT_IDEMPOTENT_LUA_BODY = """
local record = redis.call('GET', KEYS[2])
if record then
    local ok, decoded = pcall(cjson.decode, record)
    if ok and type(decoded) == 'table' then
        if tonumber(decoded['expires_at']) > tonumber(ARGV[6]) then
            if decoded['request_digest'] == ARGV[7] then
                return cjson.encode({2, decoded['task_id']})
            end
            return cjson.encode({3, ''})
        end
    end
end
if redis.call('EXISTS', KEYS[1]) == 1 then
    return cjson.encode({-1, ''})
end
--EV:PRECHECK
local enqueue = ARGV[16] == '1'
if enqueue then
    local size = redis.call('ZCARD', KEYS[3]) + redis.call('ZCARD', KEYS[4])
    if size >= tonumber(ARGV[3]) then
        return cjson.encode({0, ''})
    end
end
local ok, current = pcall(cjson.decode, ARGV[1])
if ok and type(current) == 'table' then
    current['restore_pending'] = enqueue
    ARGV[1] = cjson.encode(current)
end
redis.call('SET', KEYS[1], ARGV[1])
redis.call('SADD', ARGV[12] .. ARGV[9], ARGV[2])
if ARGV[10] ~= '' then
    redis.call('SADD', ARGV[13] .. ARGV[10], ARGV[2])
end
redis.call('ZADD', KEYS[6], ARGV[14], ARGV[2])
if enqueue then
    if tonumber(ARGV[5]) > 0 then
        redis.call('ZADD', KEYS[4], tonumber(ARGV[6]) + tonumber(ARGV[5]), ARGV[2])
        redis.call('HSET', KEYS[5], ARGV[2], ARGV[4])
    else
        redis.call('ZADD', KEYS[3], ARGV[4], ARGV[2])
    end
end
local index_count = tonumber(ARGV[15])
for i = 17, 16 + index_count do
    redis.call('SADD', ARGV[i], ARGV[2])
end
redis.call('SET', KEYS[2], cjson.encode({
    idempotency_key = ARGV[11],
    task_id = ARGV[2],
    request_digest = ARGV[7],
    created_at = tonumber(ARGV[6]),
    expires_at = tonumber(ARGV[8]),
}))
--EV:COMMIT
return cjson.encode({1, ARGV[2]})
"""


def _parse_timestamp(value: Any) -> Optional[float]:
    """把存储里的时间值解析为 Unix 时间戳"""
    if not value:
        return None
    if isinstance(value, datetime):
        return value.timestamp()
    if isinstance(value, (int, float)):
        return float(value)
    try:
        return datetime.fromisoformat(str(value)).timestamp()
    except (ValueError, TypeError):
        return None


def _expiry_score(task_dict: Dict[str, Any]) -> Optional[float]:
    """计算终态任务的过期时间戳；非终态返回 None"""
    if task_dict.get("status") not in _TERMINAL_STATUS_VALUES:
        return None

    try:
        ttl = int(task_dict.get("ttl") or 3600)
    except (TypeError, ValueError):
        ttl = 3600

    completed_at = _parse_timestamp(task_dict.get("completed_at"))
    if completed_at is not None:
        return completed_at + ttl

    created_at = _parse_timestamp(task_dict.get("created_at"))
    if created_at is not None:
        return created_at + ttl * 2

    return time.time() + ttl


def _created_index_score(task_dict: Dict[str, Any]) -> float:
    """创建时间索引 score；负值让 ZRANGE 自然实现新到旧与 ID 升序。"""
    created_at = _parse_timestamp(task_dict.get("created_at"))
    return -created_at if created_at is not None else 0.0


#: 事件接入标记：任务脚本正文里的独立注释行。纯任务脚本剔除这些行，事件版
#: 脚本替换成真正的 Lua 调用——事件容量校验必须在任何写入之前完成，
#: 否则容量失败时任务已写入且无法回滚。
_EV_PRECHECK = "--EV:PRECHECK"
_EV_PRECHECK_FILTERED = "--EV:PRECHECK:FILTERED"
_EV_COMMIT = "--EV:COMMIT"
_EV_COMMIT_FILTERED = "--EV:COMMIT:FILTERED"

_EVENT_PRECHECK_LUA = (
    "local ev_err = ev_precheck(nil)\n"
    "if ev_err then\n"
    "    return ev_err\n"
    "end"
)
_EVENT_PRECHECK_FILTERED_LUA = (
    "local ev_err = ev_precheck(allowed)\n"
    "if ev_err then\n"
    "    return ev_err\n"
    "end"
)
_EVENT_COMMIT_LUA = (
    "local ev_commit_err = ev_commit(nil)\n"
    "if ev_commit_err then\n"
    "    return ev_commit_err\n"
    "end"
)
_EVENT_COMMIT_FILTERED_LUA = (
    "local ev_commit_err = ev_commit(allowed)\n"
    "if ev_commit_err then\n"
    "    return ev_commit_err\n"
    "end"
)


def _plain_script(body: str) -> str:
    """剔除事件接入标记，得到不带事件的纯任务脚本"""
    return "\n".join(
        line for line in body.splitlines()
        if not line.strip().startswith("--EV:")
    )


def _event_script(body: str, key_count: int, arg_count: int) -> str:
    """把事件接入标记替换成 Lua 调用，并前置事件函数库"""
    text = body.replace(_EV_PRECHECK_FILTERED, _EVENT_PRECHECK_FILTERED_LUA)
    text = text.replace(_EV_PRECHECK, _EVENT_PRECHECK_LUA)
    text = text.replace(_EV_COMMIT_FILTERED, _EVENT_COMMIT_FILTERED_LUA)
    text = text.replace(_EV_COMMIT, _EVENT_COMMIT_LUA)
    return build_event_script(text, key_count, arg_count)


#: 新任务写入脚本：任务键不存在时写 JSON 并加入状态索引（原子，1 次往返）
_SAVE_IF_ABSENT_LUA_BODY = """
if redis.call('EXISTS', KEYS[1]) == 1 then
    return 0
end
--EV:PRECHECK
redis.call('SET', KEYS[1], ARGV[1])
redis.call('SADD', KEYS[2], ARGV[2])
if ARGV[3] ~= '' then
    redis.call('SADD', KEYS[3], ARGV[2])
end
if ARGV[4] == '' then
    redis.call('ZREM', KEYS[4], ARGV[2])
else
    redis.call('ZADD', KEYS[4], ARGV[4], ARGV[2])
end
if ARGV[5] == '' then
    redis.call('ZREM', KEYS[5], ARGV[2])
else
    redis.call('ZADD', KEYS[5], ARGV[5], ARGV[2])
end
redis.call('ZADD', KEYS[6], ARGV[6], ARGV[2])
--EV:COMMIT
return 1
"""

_SAVE_LUA_BODY = """
--EV:PRECHECK
local raw = redis.call('GET', KEYS[1])
if raw then
    local ok, current = pcall(cjson.decode, raw)
    if ok and type(current) == 'table' then
        local old_status = current['status']
        if old_status and old_status ~= ARGV[3] then
            redis.call('SREM', KEYS[6] .. old_status, ARGV[2])
        end
        local old_parent = current['parent_task_id']
        if old_parent == cjson.null then
            old_parent = ''
        end
        if old_parent and old_parent ~= '' and old_parent ~= ARGV[4] then
            redis.call('SREM', KEYS[7] .. old_parent, ARGV[2])
        end
    end
end
redis.call('SET', KEYS[1], ARGV[1])
redis.call('SADD', KEYS[2], ARGV[2])
if ARGV[4] ~= '' then
    redis.call('SADD', KEYS[3], ARGV[2])
end
if ARGV[5] == '' then
    redis.call('ZREM', KEYS[4], ARGV[2])
else
    redis.call('ZADD', KEYS[4], ARGV[5], ARGV[2])
end
if ARGV[6] == '' then
    redis.call('ZREM', KEYS[5], ARGV[2])
else
    redis.call('ZADD', KEYS[5], ARGV[6], ARGV[2])
end
redis.call('ZADD', KEYS[8], ARGV[7], ARGV[2])
--EV:COMMIT
return 1
"""

#: 提交脚本：查重 → 容量校验 → 写任务 → 状态索引 → 入队（整条提交 1 次往返）
#: 返回 -1 已存在 / 0 队列已满（任务仍写入，交由调用方标记失败）/ 1 成功
_SUBMIT_LUA_BODY = """
if redis.call('EXISTS', KEYS[1]) == 1 then
    return -1
end
--EV:PRECHECK
local size = redis.call('ZCARD', KEYS[3]) + redis.call('ZCARD', KEYS[4])
local limit = tonumber(ARGV[3])
local queued = 0
local payload = ARGV[1]
if size < limit then
    redis.call('ZADD', KEYS[3], ARGV[4], ARGV[2])
    local ok, current = pcall(cjson.decode, ARGV[1])
    if ok and type(current) == 'table' then
        current['restore_pending'] = true
        payload = cjson.encode(current)
    end
    queued = 1
else
    local ok, current = pcall(cjson.decode, ARGV[1])
    if ok and type(current) == 'table' then
        current['restore_pending'] = false
        payload = cjson.encode(current)
    end
end
redis.call('SET', KEYS[1], payload)
redis.call('SADD', KEYS[2], ARGV[2])
if ARGV[5] ~= '' then
    redis.call('SADD', KEYS[5], ARGV[2])
end
if ARGV[6] == '' then
    redis.call('ZREM', KEYS[6], ARGV[2])
else
    redis.call('ZADD', KEYS[6], ARGV[6], ARGV[2])
end
if ARGV[7] == '' then
    redis.call('ZREM', KEYS[7], ARGV[2])
else
    redis.call('ZADD', KEYS[7], ARGV[7], ARGV[2])
end
redis.call('ZADD', KEYS[8], ARGV[8], ARGV[2])
--EV:COMMIT
return queued
"""

_SUBMIT_BATCH_LUA_BODY = """
local prefix = ARGV[5]
local tasks = cjson.decode(ARGV[4])
local scores = cjson.decode(ARGV[6])
local size = redis.call('ZCARD', KEYS[1]) + redis.call('ZCARD', KEYS[2])
local saved = {}
local seen = {}
local additions = 0
for _, task in ipairs(tasks) do
    local task_id = task['task_id']
    if not seen[task_id] then
        seen[task_id] = true
        if redis.call('EXISTS', prefix .. task_id) == 0 then
            saved[#saved + 1] = task
            if not redis.call('ZSCORE', KEYS[1], task_id)
                    and not redis.call('ZSCORE', KEYS[2], task_id) then
                additions = additions + 1
            end
        end
    end
end
local allowed = {}
for _, task in ipairs(saved) do
    allowed[task['task_id']] = true
end
--EV:PRECHECK:FILTERED
local accepted = {}
if ARGV[3] == '1' and size + additions > tonumber(ARGV[1]) then
    for _, task in ipairs(saved) do accepted[task['task_id']] = false end
else
    local current = size
    for _, task in ipairs(saved) do
        local task_id = task['task_id']
        local present = redis.call('ZSCORE', KEYS[1], task_id)
            or redis.call('ZSCORE', KEYS[2], task_id)
        local ok = present or current < tonumber(ARGV[1])
        accepted[task_id] = ok and true or false
        if ok and not present then current = current + 1 end
    end
end
local ids = {}
local results = {}
for _, task in ipairs(saved) do
    local task_id = task['task_id']
    local ok = accepted[task_id]
    task['restore_pending'] = ok
    redis.call('SET', prefix .. task_id, cjson.encode(task))
    redis.call('SADD', KEYS[4], task_id)
    redis.call('ZADD', KEYS[5], scores[task_id], task_id)
    if ok then redis.call('ZADD', KEYS[1], task['priority'], task_id) end
    ids[#ids + 1] = task_id
    results[#results + 1] = ok
end
--EV:COMMIT:FILTERED
return cjson.encode({ids, results})
"""

#: 带事件的批量保存：先查重并校验事件容量，再统一写入，最后提交事件。
#: 容量不足时整批不写入，与 Memory / SQLite 的整批回滚语义一致。
#: KEYS: 1=终态过期索引 2=等待超时索引 3=创建时间索引
#: ARGV: 1=任务键前缀 2=状态索引前缀 3=父子索引前缀 4=任务数组 JSON
_SAVE_BATCH_LUA_BODY = """
local task_prefix = ARGV[1]
local status_prefix = ARGV[2]
local parent_prefix = ARGV[3]
local tasks = cjson.decode(ARGV[4])
local saved = {}
local allowed = {}
for _, task in ipairs(tasks) do
    local task_id = task['task_id']
    if not allowed[task_id] and redis.call('EXISTS', task_prefix .. task_id) == 0 then
        allowed[task_id] = true
        saved[#saved + 1] = task
    end
end
--EV:PRECHECK:FILTERED
for _, task in ipairs(saved) do
    local task_id = task['task_id']
    redis.call('SET', task_prefix .. task_id, task['payload'])
    redis.call('SADD', status_prefix .. task['status'], task_id)
    if task['parent'] ~= '' then
        redis.call('SADD', parent_prefix .. task['parent'], task_id)
    end
    if task['expiry'] == '' then
        redis.call('ZREM', KEYS[1], task_id)
    else
        redis.call('ZADD', KEYS[1], task['expiry'], task_id)
    end
    if task['timeout'] == '' then
        redis.call('ZREM', KEYS[2], task_id)
    else
        redis.call('ZADD', KEYS[2], task['timeout'], task_id)
    end
    redis.call('ZADD', KEYS[3], task['created'], task_id)
end
--EV:COMMIT:FILTERED
local ids = {}
for i, task in ipairs(saved) do
    ids[i] = task['task_id']
end
return cjson.encode(ids)
"""

_SAVE_IF_ABSENT_LUA = _plain_script(_SAVE_IF_ABSENT_LUA_BODY)
_SAVE_LUA = _plain_script(_SAVE_LUA_BODY)

#: 预算作用域成本写入互斥：释放时仅删除自己持有的 token，避免锁过期后误删他人锁。
_SCOPE_LOCK_RELEASE_LUA = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""
_SCOPE_LOCK_TTL_MS = 10_000
_SCOPE_LOCK_WAIT_SECONDS = 15.0
_SCOPE_LOCK_POLL_SECONDS = 0.005

_SUBMIT_LUA = _plain_script(_SUBMIT_LUA_BODY)
_SUBMIT_BATCH_LUA = _plain_script(_SUBMIT_BATCH_LUA_BODY)
_SUBMIT_IDEMPOTENT_LUA = _plain_script(_SUBMIT_IDEMPOTENT_LUA_BODY)

#: 显式入队：在同一 Lua 中更新恢复标记并写入队列。
#: KEYS: 1=任务 2=即时队列 3=延迟队列 4=延迟优先级
#: ARGV: 1=task_id 2=priority 3=delay 4=now 5=max_size（空串不限容量）
_MARK_RESTORABLE_AND_ENQUEUE_LUA = """
local raw = redis.call('GET', KEYS[1])
if not raw then
    return 0
end
local ok, current = pcall(cjson.decode, raw)
if not ok or type(current) ~= 'table' or current['status'] ~= 'pending' then
    return 0
end
current['restore_pending'] = true
local encoded = cjson.encode(current)
if redis.call('ZSCORE', KEYS[2], ARGV[1])
        or redis.call('ZSCORE', KEYS[3], ARGV[1]) then
    redis.call('SET', KEYS[1], encoded)
    return 1
end
if ARGV[5] ~= '' then
    local size = redis.call('ZCARD', KEYS[2]) + redis.call('ZCARD', KEYS[3])
    if size >= tonumber(ARGV[5]) then
        return 0
    end
end
redis.call('SET', KEYS[1], encoded)
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[3], ARGV[1])
redis.call('HDEL', KEYS[4], ARGV[1])
local delay = tonumber(ARGV[3])
if delay > 0 then
    redis.call('ZADD', KEYS[3], tonumber(ARGV[4]) + delay, ARGV[1])
    redis.call('HSET', KEYS[4], ARGV[1], ARGV[2])
else
    redis.call('ZADD', KEYS[2], ARGV[2], ARGV[1])
end
return 1
"""

#: 删除脚本：在实体自己的读改写事务里取当前状态，一次性清理状态索引、父子索引、
#: 终态过期索引与等待超时索引。
#:
#: 分步 ``GET`` → ``SREM`` 有几毫秒窗口：并发状态 CAS 会把状态改成别的值，
#: 于是 SREM 打到错误的状态集合，实体已消失但状态集合里留下永久僵尸成员，
#: ``count_by_status`` 从此恒偏高。
#:
#: KEYS: 1=任务键 2=终态过期索引 3=状态索引前缀 4=父子索引前缀 5=等待超时索引
#:       6=创建时间索引
#: ARGV: 1=task_id 2=状态白名单（形如 ``|a|b|``，空串表示无条件删除）
#: 返回 1 已删除 / 0 实体不存在 / -1 实体保留（状态不在白名单，仅摘出过期索引）
_DELETE_LUA_BODY = """
local raw = redis.call('GET', KEYS[1])
if not raw then
    redis.call('ZREM', KEYS[2], ARGV[1])
    redis.call('ZREM', KEYS[5], ARGV[1])
    redis.call('ZREM', KEYS[6], ARGV[1])
    return 0
end
local decoded_ok, current = pcall(cjson.decode, raw)
if decoded_ok and type(current) == 'table' then
    local status = current['status']
    if ARGV[2] ~= '' then
        if not status then
            status = ''
        end
        if string.find(ARGV[2], '|' .. tostring(status) .. '|', 1, true) == nil then
            redis.call('ZREM', KEYS[2], ARGV[1])
            return -1
        end
    end
end
--EV:PRECHECK
if decoded_ok and type(current) == 'table' then
    local status = current['status']
    if status then
        redis.call('SREM', KEYS[3] .. tostring(status), ARGV[1])
    end
    local parent = current['parent_task_id']
    if parent and parent ~= cjson.null then
        redis.call('SREM', KEYS[4] .. tostring(parent), ARGV[1])
    end
end
redis.call('DEL', KEYS[1])
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[5], ARGV[1])
redis.call('ZREM', KEYS[6], ARGV[1])
--EV:COMMIT
return 1
"""

_DELETE_LUA = _plain_script(_DELETE_LUA_BODY)

#: 状态 CAS 脚本：GET → 比较 status → SET → 状态索引 / 父子索引 / 终态过期索引 / 等待超时索引
#: 返回 0 表示任务不存在或状态已被其它实例改写，1 表示本次转换生效
#:
#: KEYS: 1=任务键 2=新状态集合 3=旧状态集合 4=父子索引 5=终态过期索引
#:       6=等待超时索引
#: ARGV: 1=字段补丁 JSON 2=task_id 3=expected 4=新状态 5=parent_task_id(可空)
#:       6=字段名 JSON 数组 7=是否更新父索引 8=expected_fence（空串表示不校验）
_DERIVED_INDEX_LUA = """
local function parse_timestamp(value)
    if not value then
        return nil
    end
    local numeric = tonumber(value)
    if numeric then
        return numeric
    end
    local year, month, day, hour, minute, second, rest = string.match(
        tostring(value),
        '^(%d%d%d%d)-(%d%d)-(%d%d)[T ](%d%d):(%d%d):(%d%d)(.*)$'
    )
    if not year then
        return nil
    end
    year, month, day = tonumber(year), tonumber(month), tonumber(day)
    hour, minute, second = tonumber(hour), tonumber(minute), tonumber(second)
    local fraction = 0
    local digits = string.match(rest, '^%.(%d+)')
    if digits then
        fraction = tonumber('0.' .. digits) or 0
        rest = string.sub(rest, #digits + 2)
    end
    if rest == '' then
        return os.time({
            year = year, month = month, day = day,
            hour = hour, min = minute, sec = second,
        }) + fraction
    end
    local offset = 0
    if rest ~= 'Z' then
        local sign, offset_hour, offset_minute = string.match(
            rest, '^([+-])(%d%d):?(%d%d)$'
        )
        if sign then
            offset = tonumber(offset_hour) * 3600 + tonumber(offset_minute) * 60
            if sign == '-' then
                offset = -offset
            end
        end
    end
    local adjusted_year = year
    if month <= 2 then
        adjusted_year = adjusted_year - 1
    end
    local era = math.floor(adjusted_year / 400)
    local year_of_era = adjusted_year - era * 400
    local adjusted_month = month
    if month > 2 then
        adjusted_month = month - 3
    else
        adjusted_month = month + 9
    end
    local day_of_year = math.floor((153 * adjusted_month + 2) / 5) + day - 1
    local day_of_era = year_of_era * 365 + math.floor(year_of_era / 4)
        - math.floor(year_of_era / 100) + day_of_year
    local days = era * 146097 + day_of_era - 719468
    return days * 86400 + hour * 3600 + minute * 60 + second + fraction - offset
end

local function terminal_expiry(current)
    local status = current['status']
    if status ~= 'success' and status ~= 'failed' and status ~= 'cancelled' then
        return nil
    end
    local ttl = tonumber(current['ttl']) or 3600
    local completed_at = parse_timestamp(current['completed_at'])
    if completed_at then
        return completed_at + ttl
    end
    local created_at = parse_timestamp(current['created_at'])
    if created_at then
        return created_at + ttl * 2
    end
    return os.time() + ttl
end

local function waiting_timeout(current)
    if current['status'] ~= 'waiting' then
        return nil
    end
    local data = current['data']
    if type(data) == 'string' then
        local decoded
        local ok
        ok, decoded = pcall(cjson.decode, data)
        if ok then
            data = decoded
        end
    end
    if type(data) ~= 'table' then
        return nil
    end
    local signal = data['__signal__']
    if type(signal) ~= 'table' then
        return nil
    end
    return tonumber(signal['timeout_at'])
end
"""

_CAS_FIELDS_LUA_BODY = _DERIVED_INDEX_LUA + """
local raw = redis.call('GET', KEYS[1])
if not raw then
    return 0
end
local ok, current = pcall(cjson.decode, raw)
if not ok or type(current) ~= 'table' or current['status'] ~= ARGV[3] then
    return 0
end
if ARGV[8] ~= '' then
    local stored_fence = current['lock_fence']
    if stored_fence ~= nil and stored_fence ~= cjson.null
        and tonumber(stored_fence) ~= tonumber(ARGV[8]) then
        return 0
    end
end
local patch_ok, patch = pcall(cjson.decode, ARGV[1])
local fields_ok, fields = pcall(cjson.decode, ARGV[6])
if not patch_ok or not fields_ok or type(patch) ~= 'table' or type(fields) ~= 'table' then
    return redis.error_reply('invalid CAS field payload')
end
local old_parent = current['parent_task_id']
if old_parent == cjson.null then
    old_parent = ''
end
local expiry_changed = false
local timeout_changed = false
for _, field in ipairs(fields) do
    if field == 'status' or field == 'completed_at' or field == 'ttl' then
        expiry_changed = true
    end
    if field == 'status' or field == 'data' then
        timeout_changed = true
    end
    if field == 'parent_task_id' then
        local parent = patch[field]
        if parent == cjson.null then
            patch[field] = ''
        elseif parent ~= nil and type(parent) ~= 'string' then
            return redis.error_reply('invalid parent_task_id')
        end
    end
    current[field] = patch[field]
end
--EV:PRECHECK
redis.call('SET', KEYS[1], cjson.encode(current))
redis.call('SADD', KEYS[2], ARGV[2])
if ARGV[4] ~= ARGV[3] then
    redis.call('SREM', KEYS[3], ARGV[2])
end
if ARGV[7] == '1' then
    if old_parent and old_parent ~= '' and old_parent ~= ARGV[5] then
        redis.call('SREM', KEYS[4] .. old_parent, ARGV[2])
    end
    if ARGV[5] ~= '' then
        redis.call('SADD', KEYS[4] .. ARGV[5], ARGV[2])
    end
end
if expiry_changed then
    local score = terminal_expiry(current)
    if score then
        redis.call('ZADD', KEYS[5], score, ARGV[2])
    else
        redis.call('ZREM', KEYS[5], ARGV[2])
    end
end
if timeout_changed then
    local timeout_at = waiting_timeout(current)
    if timeout_at then
        redis.call('ZADD', KEYS[6], timeout_at, ARGV[2])
    else
        redis.call('ZREM', KEYS[6], ARGV[2])
    end
end
--EV:COMMIT
return 1
"""

_CAS_FIELDS_LUA = _plain_script(_CAS_FIELDS_LUA_BODY)


_UPDATE_FIELDS_LUA = _DERIVED_INDEX_LUA + """
local raw = redis.call('GET', KEYS[1])
if not raw then
    return 0
end
local ok, current = pcall(cjson.decode, raw)
if not ok or type(current) ~= 'table' then
    return redis.error_reply('invalid task payload')
end
if ARGV[4] == '1' then
    local status = current['status']
    if status == 'success' or status == 'failed' or status == 'cancelled' then
        return 0
    end
end
local patch_ok, patch = pcall(cjson.decode, ARGV[1])
local fields_ok, fields = pcall(cjson.decode, ARGV[3])
if not patch_ok or not fields_ok or type(patch) ~= 'table' or type(fields) ~= 'table' then
    return redis.error_reply('invalid update field payload')
end
local old_status = current['status']
local old_parent = current['parent_task_id']
if old_parent == cjson.null then
    old_parent = ''
end
local expiry_changed = false
local timeout_changed = false
for _, field in ipairs(fields) do
    if field == 'status' or field == 'completed_at' or field == 'ttl' then
        expiry_changed = true
    end
    if field == 'status' or field == 'data' then
        timeout_changed = true
    end
    current[field] = patch[field]
end
local new_status = current['status']
local new_parent = current['parent_task_id']
if ARGV[5] == '1' then
    if old_parent ~= nil and old_parent ~= '' and type(old_parent) ~= 'string' then
        return redis.error_reply('invalid parent_task_id')
    end
    if new_parent == cjson.null then
        new_parent = ''
        current['parent_task_id'] = new_parent
    elseif new_parent ~= nil and type(new_parent) ~= 'string' then
        return redis.error_reply('invalid parent_task_id')
    end
end
redis.call('SET', KEYS[1], cjson.encode(current))
if old_status ~= new_status then
    redis.call('SREM', KEYS[2] .. old_status, ARGV[2])
end
redis.call('SADD', KEYS[2] .. new_status, ARGV[2])
if ARGV[5] == '1' then
    if old_parent and old_parent ~= '' and old_parent ~= new_parent then
        redis.call('SREM', KEYS[3] .. old_parent, ARGV[2])
    end
    if new_parent and new_parent ~= '' then
        redis.call('SADD', KEYS[3] .. new_parent, ARGV[2])
    end
end
if expiry_changed then
    local score = terminal_expiry(current)
    if score then
        redis.call('ZADD', KEYS[4], score, ARGV[2])
    else
        redis.call('ZREM', KEYS[4], ARGV[2])
    end
end
if timeout_changed then
    local timeout_at = waiting_timeout(current)
    if timeout_at then
        redis.call('ZADD', KEYS[5], timeout_at, ARGV[2])
    else
        redis.call('ZREM', KEYS[5], ARGV[2])
    end
end
return 1
"""


class RedisTaskRepository(TaskRepository):
    """Redis-based task repository."""

    def __init__(self, redis_url: str, max_connections: int = 10):
        self.redis_url = redis_url
        self.max_connections = max_connections
        # 使用 loop 安全客户端：命令统一在专用事件循环执行，
        # 避免 TaskPool 内部 loop 与调用方 loop 共用连接池时跨 loop 报错
        self._client: Optional[Any] = None
        self._save_if_absent_script: Optional[Any] = None
        self._save_script: Optional[Any] = None
        self._submit_script: Optional[Any] = None
        self._submit_batch_script: Optional[Any] = None
        self._mark_enqueue_script: Optional[Any] = None
        self._cas_script: Optional[Any] = None
        self._update_fields_script: Optional[Any] = None
        self._delete_script: Optional[Any] = None
        self._index_script: Optional[Any] = None
        self._scope_retire_script: Optional[Any] = None
        self._submit_idempotent_script: Optional[Any] = None
        self._expiry_key = _TERMINAL_EXPIRY_KEY
        #: 事件版脚本缓存：key 为脚本名，避免每次写入都重新注册
        self._event_scripts: Dict[str, Any] = {}


    async def _get_client(self) -> Any:
        """Get Redis client with connection pooling."""
        if not HAS_REDIS:
            raise RuntimeError("redis not installed. Run: pip install neotask[redis]")
        if self._client is None:
            self._client = redis_compat.create_client(
                self.redis_url,
                max_connections=self.max_connections,
                decode_responses=True
            )
        return self._client

    async def ensure_ready(self) -> None:
        await self._ensure_created_index()
        await self._ensure_query_index()

    async def _apply_index_pairs(self, mode: str, pairs: Sequence[str]) -> None:
        """按 ``mode``（add/rem）批量维护结构化查询索引成员"""
        if not pairs:
            return
        client = await self._get_client()
        if self._index_script is None:
            self._index_script = client.register_script(_INDEX_LUA)
        await self._index_script(keys=[], args=[mode, *pairs])

    async def _index_task_dicts(self, task_dicts: Sequence[Dict[str, Any]]) -> None:
        """新任务写入后补齐结构化查询索引（集合写入幂等）"""
        pairs: List[str] = []
        for task_dict in task_dicts:
            pairs.extend(_query_index_pairs(task_dict))
        await self._apply_index_pairs("add", pairs)

    async def _unindex_task_ids(self, task_ids: Sequence[str]) -> None:
        """删除任务前先读取 JSON，摘除其结构化查询索引成员"""
        if not task_ids:
            return
        client = await self._get_client()
        raws = await client.mget([self._task_key(task_id) for task_id in task_ids])
        pairs: List[str] = []
        for raw in raws:
            if not raw:
                continue
            try:
                task_dict = json.loads(raw)
            except (ValueError, TypeError):
                continue
            pairs.extend(_query_index_pairs(task_dict))
        await self._apply_index_pairs("rem", pairs)

    async def _ensure_query_index(self) -> None:
        """为升级前的任务一次性回填 v1.7 结构化查询索引"""
        client = await self._get_client()
        if await client.exists(_QUERY_INDEX_READY_KEY):
            return

        cursor = 0
        while True:
            cursor, entries = await client.zscan(
                _CREATED_INDEX_KEY, cursor=cursor, count=500
            )
            task_ids = [str(member) for member, _ in entries]
            if task_ids:
                raws = await client.mget(
                    [self._task_key(task_id) for task_id in task_ids]
                )
                task_dicts = []
                for raw in raws:
                    if not raw:
                        continue
                    try:
                        task_dicts.append(json.loads(raw))
                    except (ValueError, TypeError):
                        continue
                await self._index_task_dicts(task_dicts)
            if cursor == 0:
                break
        await client.set(_QUERY_INDEX_READY_KEY, "1")

    async def _ensure_created_index(self) -> None:
        """为升级前的任务回填创建时间索引；每个库只执行一次。"""
        client = await self._get_client()
        if await client.exists(_CREATED_INDEX_READY_KEY):
            return

        batch_keys: List[str] = []
        batch_size = 500

        async def flush_batch() -> None:
            if not batch_keys:
                return
            raws = await client.mget(batch_keys)
            scores = {}
            for raw in raws:
                if not raw:
                    continue
                try:
                    task_dict = json.loads(raw)
                except (ValueError, TypeError):
                    continue
                task_id = task_dict.get("task_id")
                if task_id:
                    scores[task_id] = _created_index_score(task_dict)
            if scores:
                await client.zadd(_CREATED_INDEX_KEY, scores)
            batch_keys.clear()

        cursor = 0
        while True:
            cursor, keys = await client.scan(
                cursor=cursor, match=self._task_key("*"), count=batch_size
            )
            batch_keys.extend(keys)
            if len(batch_keys) >= batch_size:
                await flush_batch()
            if cursor == 0:
                break
        await flush_batch()
        await client.set(_CREATED_INDEX_READY_KEY, "1")

    @staticmethod
    def _task_key(task_id: str) -> str:
        """任务数据键（统一根前缀 + task:<task_id>）"""
        return redis_key(f"task:{task_id}")

    def _event_section(
            self,
            events: Sequence[EventDraft],
    ) -> Tuple[List[str], List[Any], Any]:
        """事件键、事件参数与事件仓储；键与参数排在任务脚本自己的 KEYS / ARGV 之后"""
        repository = self.event_repository
        if repository is None:
            raise RuntimeError(
                "durable events requested but no event repository is attached"
            )
        if not isinstance(repository, RedisEventRepository):
            raise UnsupportedFeatureError(
                "atomic durable events", type(repository).__name__
            )
        return (
            repository.build_event_keys(events),
            repository.build_event_args(events),
            repository,
        )

    def _get_event_script(
            self,
            client: Any,
            name: str,
            body: str,
            key_count: int,
            arg_count: int,
    ) -> Any:
        """按名字缓存事件版任务脚本"""
        script = self._event_scripts.get(name)
        if script is None:
            script = client.register_script(_event_script(body, key_count, arg_count))
            self._event_scripts[name] = script
        return script

    @staticmethod
    def _status_key(status: str) -> str:
        """状态索引键（统一根前缀 + status:<status>）"""
        return redis_key(f"status:{status}")

    @staticmethod
    def _parent_key(parent_task_id: str) -> str:
        """父子索引键（``parent:<parent_task_id>`` 集合）"""
        return redis_key(f"parent:{parent_task_id}")

    def _delete_keys(self, task_id: str) -> List[str]:
        """删除脚本的 KEYS：实体、终态过期索引、两类索引前缀、等待超时索引"""
        return [
            self._task_key(task_id),
            self._expiry_key,
            redis_key("status:"),
            redis_key("parent:"),
            _SIGNAL_TIMEOUT_KEY,
            _CREATED_INDEX_KEY,
        ]

    def _get_delete_script(self, client: Any) -> Any:
        if self._delete_script is None:
            self._delete_script = client.register_script(_DELETE_LUA)
        return self._delete_script

    async def save(
            self,
            task: Task,
            *,
            events: Sequence[EventDraft] = (),
    ) -> None:
        """原子保存任务 JSON、状态索引、父子索引与到期索引。"""
        client = await self._get_client()
        task_dict = task.to_dict()
        score = _expiry_score(task_dict)
        timeout_at = waiting_timeout_at(task)
        keys = [
            self._task_key(task.task_id),
            self._status_key(task.status.value),
            self._parent_key(task.parent_task_id or "_none_"),
            self._expiry_key,
            _SIGNAL_TIMEOUT_KEY,
            redis_key("status:"),
            redis_key("parent:"),
            _CREATED_INDEX_KEY,
        ]
        args: List[Any] = [
            json.dumps(task_dict, default=str),
            task.task_id,
            task.status.value,
            task.parent_task_id or "",
            "" if score is None else score,
            "" if timeout_at is None else timeout_at,
            _created_index_score(task_dict),
        ]
        if events:
            event_keys, event_args, event_repo = self._event_section(events)
            script = self._get_event_script(
                client, "save", _SAVE_LUA_BODY, len(keys), len(args)
            )
            outcome = await script(keys=[*keys, *event_keys], args=[*args, *event_args])
            event_repo.check_append_result(outcome)
            await self._index_task_dicts([task_dict])
            return
        if self._save_script is None:
            self._save_script = client.register_script(_SAVE_LUA)
        await self._save_script(keys=keys, args=args)
        await self._index_task_dicts([task_dict])

    async def save_if_absent(
            self,
            task: Task,
            *,
            events: Sequence[EventDraft] = (),
    ) -> bool:
        """单条 Lua 完成「查重 + SET + SADD」，把新任务提交压到 1 次往返"""
        client = await self._get_client()
        task_dict = task.to_dict()
        score = _expiry_score(task_dict)
        timeout_at = waiting_timeout_at(task)
        keys = [
            self._task_key(task.task_id),
            self._status_key(task.status.value),
            self._parent_key(task.parent_task_id or "_none_"),
            self._expiry_key,
            _SIGNAL_TIMEOUT_KEY,
            _CREATED_INDEX_KEY,
        ]
        args: List[Any] = [
            json.dumps(task_dict, default=str),
            task.task_id,
            task.parent_task_id or "",
            "" if score is None else score,
            "" if timeout_at is None else timeout_at,
            _created_index_score(task_dict),
        ]
        if events:
            event_keys, event_args, event_repo = self._event_section(events)
            script = self._get_event_script(
                client, "save_if_absent", _SAVE_IF_ABSENT_LUA_BODY, len(keys), len(args)
            )
            outcome = await script(keys=[*keys, *event_keys], args=[*args, *event_args])
            event_repo.check_append_result(outcome)
            created = int(outcome) == 1
            if created:
                await self._index_task_dicts([task_dict])
            return created
        script = self._save_if_absent_script
        if script is None:
            script = client.register_script(_SAVE_IF_ABSENT_LUA)
            self._save_if_absent_script = script
        created = int(await script(keys=keys, args=args)) == 1
        if created:
            await self._index_task_dicts([task_dict])
        return created

    async def save_if_absent_and_enqueue(
            self,
            task: Task,
            max_size: int,
            *,
            events: Sequence[EventDraft] = (),
    ) -> Optional[bool]:
        """单条 Lua 完成「查重 → 容量校验 → 写任务 → 状态索引 → 入队」

        Returns:
            True: 创建并入队成功
            False: 队列已满（任务仍已写入存储，调用方应标记失败）
            None: 不会返回（该后端支持合并）

        Raises:
            TaskAlreadyExistsError: ``task_id`` 已存在
        """
        client = await self._get_client()
        task_dict = task.to_dict()
        score = _expiry_score(task_dict)
        timeout_at = waiting_timeout_at(task)
        keys = [
            self._task_key(task.task_id),
            self._status_key(task.status.value),
            _QUEUE_PRIORITY_KEY,
            _QUEUE_DELAYED_KEY,
            self._parent_key(task.parent_task_id or "_none_"),
            self._expiry_key,
            _SIGNAL_TIMEOUT_KEY,
            _CREATED_INDEX_KEY,
        ]
        args: List[Any] = [
            json.dumps(task_dict, default=str),
            task.task_id,
            max_size,
            task.priority.value,
            task.parent_task_id or "",
            "" if score is None else score,
            "" if timeout_at is None else timeout_at,
            _created_index_score(task_dict),
        ]
        if events:
            event_keys, event_args, event_repo = self._event_section(events)
            script = self._get_event_script(
                client, "submit", _SUBMIT_LUA_BODY, len(keys), len(args)
            )
            outcome = await script(keys=[*keys, *event_keys], args=[*args, *event_args])
            event_repo.check_append_result(outcome)
        else:
            script = self._submit_script
            if script is None:
                script = client.register_script(_SUBMIT_LUA)
                self._submit_script = script
            outcome = await script(keys=keys, args=args)
        outcome = int(outcome)
        if outcome < 0:
            raise TaskAlreadyExistsError(task.task_id)
        # 队列满时任务仍已落库（与既有语义一致），索引也要同步写入
        await self._index_task_dicts([task_dict])
        return outcome == 1

    async def save_batch_if_absent_and_enqueue(
            self,
            tasks: List[Task],
            max_size: int,
            all_or_nothing: bool = True,
            *,
            events: Sequence[EventDraft] = (),
    ) -> Tuple[List[str], List[bool]]:
        """单条 Lua 原子完成批量创建、容量校验、恢复标记与入队。"""
        if not tasks:
            return [], []
        client = await self._get_client()
        keys = [
            _QUEUE_PRIORITY_KEY,
            _QUEUE_DELAYED_KEY,
            _QUEUE_DELAYED_PRIORITY_KEY,
            self._status_key(TaskStatus.PENDING.value),
            _CREATED_INDEX_KEY,
        ]
        payload = [task.to_dict() for task in tasks]
        args: List[Any] = [
            max_size,
            time.time(),
            1 if all_or_nothing else 0,
            json.dumps(payload, default=str),
            redis_key("task:"),
            json.dumps({
                task.task_id: _created_index_score(task_dict)
                for task, task_dict in zip(tasks, payload)
            }),
        ]
        if events:
            event_keys, event_args, event_repo = self._event_section(events)
            script = self._get_event_script(
                client, "submit_batch", _SUBMIT_BATCH_LUA_BODY, len(keys), len(args)
            )
            raw = await script(keys=[*keys, *event_keys], args=[*args, *event_args])
            event_repo.check_append_result(raw)
        else:
            if self._submit_batch_script is None:
                self._submit_batch_script = client.register_script(_SUBMIT_BATCH_LUA)
            raw = await self._submit_batch_script(keys=keys, args=args)
        decoded = json.loads(raw)
        saved_ids = set(decoded[0])
        await self._index_task_dicts([
            task.to_dict() for task in tasks if task.task_id in saved_ids
        ])
        return list(decoded[0]), [bool(value) for value in decoded[1]]

    async def mark_restorable_and_enqueue(
            self,
            task_id: str,
            priority: int,
            delay: float = 0,
            max_size: Optional[int] = None,
    ) -> bool:
        """单条 Lua 同时更新恢复标记和队列，拒绝时不留下部分写入。"""
        client = await self._get_client()
        if self._mark_enqueue_script is None:
            self._mark_enqueue_script = client.register_script(
                _MARK_RESTORABLE_AND_ENQUEUE_LUA
            )
        outcome = await self._mark_enqueue_script(
            keys=[
                self._task_key(task_id),
                _QUEUE_PRIORITY_KEY,
                _QUEUE_DELAYED_KEY,
                _QUEUE_DELAYED_PRIORITY_KEY,
            ],
            args=[
                task_id,
                priority,
                delay,
                time.time(),
                "" if max_size is None else max_size,
            ],
        )
        return int(outcome) == 1

    async def save_fields_if_status(
            self,
            task: Task,
            fields: Iterable[str],
            expected,
            *,
            events: Sequence[EventDraft] = (),
            expected_fence: Optional[int] = None,
    ) -> bool:
        """状态 CAS：单条 Lua 合并请求字段并同步索引，保留并发写入的其它字段

        ``expected_fence`` 给出时脚本同时比较 ``lock_fence``，拒绝过期执行者
        的写入；存储中该字段缺失或为 null（旧数据）时不做比较。
        """
        client = await self._get_client()
        task_dict = task.to_dict()
        field_names = tuple(fields)
        patch = {field: task_dict.get(field) for field in field_names}
        keys = [
            self._task_key(task.task_id),
            self._status_key(task.status.value),
            self._status_key(self._status_value(expected)),
            self._parent_key(""),
            self._expiry_key,
            _SIGNAL_TIMEOUT_KEY,
        ]
        args: List[Any] = [
            json.dumps(patch, default=str),
            task.task_id,
            self._status_value(expected),
            task.status.value,
            task.parent_task_id or "",
            json.dumps(field_names),
            "1" if "parent_task_id" in field_names else "0",
            "" if expected_fence is None else str(expected_fence),
        ]
        if events:
            event_keys, event_args, event_repo = self._event_section(events)
            script = self._get_event_script(
                client, "cas", _CAS_FIELDS_LUA_BODY, len(keys), len(args)
            )
            outcome = await script(keys=[*keys, *event_keys], args=[*args, *event_args])
            event_repo.check_append_result(outcome)
            return int(outcome) == 1
        script = self._cas_script
        if script is None:
            script = client.register_script(_CAS_FIELDS_LUA)
            self._cas_script = script
        outcome = await script(keys=keys, args=args)
        return int(outcome) == 1

    async def save_batch(
            self,
            tasks: List[Task],
            *,
            events: Sequence[EventDraft] = (),
    ) -> List[str]:
        """批量保存任务：pipeline 内逐条原子查重写入。

        返回实际新增的 task_id；不能用 ``MGET`` 预查结果虚报成功，因为预查与
        写入之间其它实例可能插入同 ID。带事件时改用单条脚本先整体校验事件容量，
        容量不足时整批不写入。
        """
        if not tasks:
            return []

        client = await self._get_client()
        if events:
            event_keys, event_args, event_repo = self._event_section(events)
            script = self._get_event_script(
                client, "save_batch", _SAVE_BATCH_LUA_BODY, 3, 4
            )
            payload = []
            for task in tasks:
                task_dict = task.to_dict()
                score = _expiry_score(task_dict)
                timeout_at = waiting_timeout_at(task)
                payload.append({
                    "payload": json.dumps(task_dict, default=str),
                    "task_id": task.task_id,
                    "status": task.status.value,
                    "parent": task.parent_task_id or "",
                    "expiry": "" if score is None else score,
                    "timeout": "" if timeout_at is None else timeout_at,
                    "created": _created_index_score(task_dict),
                })
            raw = await script(
                keys=[
                    self._expiry_key,
                    _SIGNAL_TIMEOUT_KEY,
                    _CREATED_INDEX_KEY,
                    *event_keys,
                ],
                args=[
                    redis_key("task:"),
                    redis_key("status:"),
                    redis_key("parent:"),
                    json.dumps(payload, default=str),
                    *event_args,
                ],
            )
            event_repo.check_append_result(raw)
            saved_ids = [str(value) for value in json.loads(raw)]
            saved_set = set(saved_ids)
            await self._index_task_dicts([
                task.to_dict() for task in tasks if task.task_id in saved_set
            ])
            return saved_ids

        script = self._save_if_absent_script
        if script is None:
            script = client.register_script(_SAVE_IF_ABSENT_LUA)
            self._save_if_absent_script = script

        pipe = client.pipeline()
        for task in tasks:
            task_dict = task.to_dict()
            score = _expiry_score(task_dict)
            timeout_at = waiting_timeout_at(task)
            script(
                keys=[
                    self._task_key(task.task_id),
                    self._status_key(task.status.value),
                    self._parent_key(task.parent_task_id or "_none_"),
                    self._expiry_key,
                    _SIGNAL_TIMEOUT_KEY,
                    _CREATED_INDEX_KEY,
                ],
                args=[
                    json.dumps(task_dict, default=str),
                    task.task_id,
                    task.parent_task_id or "",
                    "" if score is None else score,
                    "" if timeout_at is None else timeout_at,
                    _created_index_score(task_dict),
                ],
                client=pipe,
            )

        outcomes = await pipe.execute()
        created = [
            task
            for task, outcome in zip(tasks, outcomes)
            if int(outcome) == 1
        ]
        await self._index_task_dicts([task.to_dict() for task in created])
        return [task.task_id for task in created]

    def _scope_retired_key(self, scope_id: str) -> str:
        return f"{_SCOPE_RETIRED_PREFIX}{scope_id}"

    async def _retire_scope_snapshots(self, tasks: Sequence[Task]) -> None:
        """把已删除任务的预算作用域用量累加到归档键。"""
        grouped: Dict[str, Dict[str, Any]] = {}
        for task in tasks:
            for scope_id in task_budget_scope_keys(task):
                summary = grouped.setdefault(scope_id, new_cost_summary())
                record_task_cost(summary, task)
        if not grouped:
            return
        client = await self._get_client()
        if self._scope_retire_script is None:
            self._scope_retire_script = client.register_script(_SCOPE_RETIRE_LUA)
        for scope_id, delta in grouped.items():
            await self._scope_retire_script(
                keys=[self._scope_retired_key(scope_id)],
                args=[
                    delta["task_count"],
                    delta["tasks_with_cost"],
                    delta["tokens_in"],
                    delta["tokens_out"],
                    delta["api_calls"],
                    delta["estimated_cost"],
                    delta["currency"],
                ],
            )

    async def export_budget_scope_retired(
            self,
    ) -> Dict[str, Dict[str, Any]]:
        client = await self._get_client()
        result: Dict[str, Dict[str, Any]] = {}
        cursor = 0
        while True:
            cursor, keys = await client.scan(
                cursor=cursor,
                match=f"{_SCOPE_RETIRED_PREFIX}*",
                count=500,
            )
            if keys:
                raws = await client.mget(list(keys))
                for key, raw in zip(keys, raws):
                    if not raw:
                        continue
                    try:
                        payload = json.loads(raw)
                    except (TypeError, ValueError):
                        continue
                    if not isinstance(payload, dict):
                        continue
                    scope_id = str(key)[len(_SCOPE_RETIRED_PREFIX):]
                    summary = new_cost_summary()
                    merge_cost_summary(summary, payload)
                    result[scope_id] = summary
            if cursor == 0:
                break
        return result

    async def import_budget_scope_retired(
            self,
            entries: Mapping[str, Mapping[str, Any]],
    ) -> int:
        if not entries:
            return 0
        client = await self._get_client()
        pipe = client.pipeline(transaction=False)
        for scope_id, payload in entries.items():
            summary = new_cost_summary()
            merge_cost_summary(summary, payload)
            pipe.set(
                self._scope_retired_key(str(scope_id)),
                json.dumps(summary, ensure_ascii=False),
            )
        await pipe.execute()
        return len(entries)

    @staticmethod
    def _parse_raw_tasks(raws: Sequence[Any]) -> List[Task]:
        tasks: List[Task] = []
        for raw in raws:
            if not raw:
                continue
            try:
                tasks.append(Task.from_dict(json.loads(raw)))
            except (KeyError, TypeError, ValueError):
                continue
        return tasks

    @staticmethod
    def _scope_lock_key(scope_id: str) -> str:
        """作用域成本写入互斥键（仅成本上报期间短暂存在）"""
        return redis_key(f"budget-scope-lock:{scope_id}")

    async def _release_scope_lock(
            self,
            client: Any,
            lock_key: str,
            token: str,
    ) -> None:
        script = getattr(self, "_scope_lock_release_script", None)
        if script is None:
            script = client.register_script(_SCOPE_LOCK_RELEASE_LUA)
            self._scope_lock_release_script = script
        await script(keys=[lock_key], args=[token])

    async def save_cost_fields(
            self,
            task: Task,
            fields: Iterable[str],
            *,
            scope_id: str = "",
            events: Sequence[EventDraft] = (),
    ) -> Tuple[bool, Optional[Dict[str, Any]]]:
        """在作用域互斥保护下写入成本字段并返回聚合（跨实例串行化）。

        未设作用域时直接走 ``save_fields``；设了作用域时用 Redis SET NX PX
        互斥键把「写成本 + 汇总作用域」串成一个临界区，避免多个实例并发上报
        时所有任务都看到对方已落库的成本而全部误判超限。
        """
        if not scope_id:
            saved = await self.save_fields(task, fields, events=events)
            return saved, None
        client = await self._get_client()
        lock_key = self._scope_lock_key(scope_id)
        token = uuid.uuid4().hex
        acquired = False
        deadline = time.monotonic() + _SCOPE_LOCK_WAIT_SECONDS
        while True:
            acquired = bool(
                await client.set(
                    lock_key, token, nx=True, px=_SCOPE_LOCK_TTL_MS
                )
            )
            if acquired or time.monotonic() >= deadline:
                break
            await asyncio.sleep(_SCOPE_LOCK_POLL_SECONDS)
        if not acquired:
            warning(
                f"Budget scope lock timeout for scope '{scope_id}'; "
                "proceeding without cross-instance serialization"
            )
        try:
            saved = await self.save_fields(task, fields, events=events)
            summary = await self.budget_scope_cost_summary(scope_id)
            return saved, summary
        finally:
            if acquired:
                try:
                    await self._release_scope_lock(client, lock_key, token)
                except Exception:
                    pass

    async def budget_scope_cost_summary(
            self,
            scope_id: str,
    ) -> Dict[str, Any]:
        """预算作用域聚合：归档台账 + 作用域索引集合 + 可能的锚点任务 ID。"""
        summary = new_cost_summary()
        if not scope_id:
            return summary
        client = await self._get_client()
        retired_raw = await client.get(self._scope_retired_key(scope_id))
        if retired_raw:
            try:
                retired = json.loads(retired_raw)
            except (TypeError, ValueError):
                retired = None
            if isinstance(retired, dict):
                merge_cost_summary(summary, retired)
        members = await client.smembers(
            _query_index_key("budget_scope", scope_id)
        )
        task_ids = {str(member) for member in members}
        task_ids.add(scope_id)
        tasks = await self.get_many(sorted(task_ids))
        for task in tasks:
            if task is None:
                continue
            if not task_matches_budget_scope(task, scope_id):
                continue
            record_task_cost(summary, task)
        summary["estimated_cost"] = round_cost(summary["estimated_cost"])
        return summary

    async def get_many(self, task_ids: Sequence[str]) -> List[Optional[Task]]:
        """批量读取任务（``MGET`` 分块），返回列表与输入等长。"""
        if not task_ids:
            return []
        client = await self._get_client()
        results: List[Optional[Task]] = []
        chunk_size = self.get_many_chunk_size
        for start in range(0, len(task_ids), chunk_size):
            chunk = task_ids[start:start + chunk_size]
            raws = await client.mget([self._task_key(task_id) for task_id in chunk])
            for data in raws:
                if not data:
                    results.append(None)
                else:
                    results.append(Task.from_dict(json.loads(data)))
        return results

    async def get(self, task_id: str) -> Optional[Task]:
        """获取任务"""
        client = await self._get_client()
        key = self._task_key(task_id)
        data = await client.get(key)

        if not data:
            return None

        task_dict = json.loads(data)
        return Task.from_dict(task_dict)

    async def delete(
            self,
            task_id: str,
            *,
            events: Sequence[EventDraft] = (),
    ) -> bool:
        """原子删除任务实体与全部派生索引（1 次往返）"""
        client = await self._get_client()
        raw = await client.get(self._task_key(task_id))
        await self._unindex_task_ids([task_id])
        keys = self._delete_keys(task_id)
        if events:
            event_keys, event_args, event_repo = self._event_section(events)
            script = self._get_event_script(
                client, "delete", _DELETE_LUA_BODY, len(keys), 2
            )
            outcome = await script(
                keys=[*keys, *event_keys],
                args=[task_id, "", *event_args],
            )
            event_repo.check_append_result(outcome)
            deleted = int(outcome) == 1
        else:
            script = self._get_delete_script(client)
            outcome = await script(keys=keys, args=[task_id, ""])
            deleted = int(outcome) == 1
        if deleted and raw:
            await self._retire_scope_snapshots(self._parse_raw_tasks([raw]))
        return deleted

    async def delete_batch(self, task_ids: List[str]) -> int:
        """批量删除任务

        Args:
            task_ids: 任务ID列表

        Returns:
            成功删除的数量
        """
        if not task_ids:
            return 0

        client = await self._get_client()
        raws = await client.mget([self._task_key(task_id) for task_id in task_ids])
        await self._unindex_task_ids(task_ids)
        script = self._get_delete_script(client)
        pipe = client.pipeline()
        for task_id in task_ids:
            script(keys=self._delete_keys(task_id), args=[task_id, ""], client=pipe)

        outcomes = await pipe.execute()
        deleted_raws = [
            raw for raw, outcome in zip(raws, outcomes) if int(outcome) == 1
        ]
        deleted_tasks = self._parse_raw_tasks(deleted_raws)
        if deleted_tasks:
            await self._retire_scope_snapshots(deleted_tasks)
        return sum(1 for outcome in outcomes if int(outcome) == 1)

    async def delete_expired_terminal(
            self,
            max_age_seconds: Optional[int] = None,
            statuses: Optional[Sequence[TaskStatus]] = None,
    ) -> List[str]:
        """按终态过期索引清理，避免全量读取任务实体。

        统一保留时长（``max_age_seconds > 0``）或状态子集无法直接复用按
        ttl 计算的 score，退化为基类分页扫描。
        """
        if max_age_seconds and max_age_seconds > 0:
            return await super().delete_expired_terminal(
                max_age_seconds, statuses
            )
        all_terminal = (
            TaskStatus.SUCCESS,
            TaskStatus.FAILED,
            TaskStatus.CANCELLED,
        )
        selected = tuple(statuses or all_terminal)
        if set(selected) != set(all_terminal):
            return await super().delete_expired_terminal(
                max_age_seconds, statuses
            )

        client = await self._get_client()
        candidates = await client.zrangebyscore(self._expiry_key, "-inf", time.time())
        if not candidates:
            return []

        raws = await client.mget([self._task_key(task_id) for task_id in candidates])
        await self._unindex_task_ids(candidates)
        script = self._get_delete_script(client)
        pipe = client.pipeline()
        for task_id in candidates:
            script(keys=self._delete_keys(task_id),
                   args=[task_id, _TERMINAL_STATUS_FILTER], client=pipe)
        outcomes = await pipe.execute()

        deleted_tasks = self._parse_raw_tasks([
            raw for raw, outcome in zip(raws, outcomes) if int(outcome) == 1
        ])
        if deleted_tasks:
            await self._retire_scope_snapshots(deleted_tasks)
        # 脚本已顺带将「实体不存在」与「已被改回非终态」的候选摘出过期索引，
        # 这里只需统计真正删掉的任务
        return [
            task_id
            for task_id, outcome in zip(candidates, outcomes)
            if int(outcome) == 1
        ]

    async def list_by_status(self, status: TaskStatus, limit: int = 100, offset: int = 0) -> List[Task]:
        """按创建时间索引筛选状态，保持与 Memory/SQLite 相同的稳定分页。"""
        if limit <= 0:
            return []
        client = await self._get_client()
        await self._ensure_created_index()
        matched: List[Task] = []
        stale: List[str] = []
        scan_offset = 0
        batch_size = 500
        while len(matched) < offset + limit:
            task_ids = list(await client.zrange(
                _CREATED_INDEX_KEY, scan_offset, scan_offset + batch_size - 1
            ))
            if not task_ids:
                break
            raws = await client.mget([self._task_key(task_id) for task_id in task_ids])
            for task_id, raw in zip(task_ids, raws):
                if not raw:
                    stale.append(task_id)
                    continue
                try:
                    task = Task.from_dict(json.loads(raw))
                except (KeyError, ValueError, TypeError):
                    stale.append(task_id)
                    continue
                if task.status == status:
                    matched.append(task)
            scan_offset += len(task_ids)
            if len(task_ids) < batch_size:
                break
        if stale:
            await client.zrem(_CREATED_INDEX_KEY, *stale)
        return matched[offset:offset + limit]

    async def list_recent(self, limit: int = 100, offset: int = 0) -> List[Task]:
        if limit <= 0:
            return []
        client = await self._get_client()
        await self._ensure_created_index()
        tasks: List[Task] = []
        stale: List[str] = []
        scan_offset = 0
        batch_size = 500
        while len(tasks) < offset + limit:
            task_ids = list(await client.zrange(
                _CREATED_INDEX_KEY, scan_offset, scan_offset + batch_size - 1
            ))
            if not task_ids:
                break
            raws = await client.mget([self._task_key(task_id) for task_id in task_ids])
            for task_id, raw in zip(task_ids, raws):
                if not raw:
                    stale.append(task_id)
                    continue
                try:
                    tasks.append(Task.from_dict(json.loads(raw)))
                except (KeyError, ValueError, TypeError):
                    stale.append(task_id)
            scan_offset += len(task_ids)
            if len(task_ids) < batch_size:
                break
        if stale:
            await client.zrem(_CREATED_INDEX_KEY, *stale)
        safe_offset = max(0, offset)
        return tasks[safe_offset:safe_offset + limit]

    async def _ensure_timeout_index(self, client: Any) -> None:
        """一次性把升级前已挂起的 WAITING 任务补进超时索引

        v1.3.0 之前/升级前挂起的任务只有 ``data`` 里的 ``timeout_at``，没有
        ZSET 成员；标记键存在后不再回填，后续由写入路径维护。
        """
        if await client.exists(_SIGNAL_TIMEOUT_READY_KEY):
            return

        task_ids = list(
            await client.smembers(self._status_key(TaskStatus.WAITING.value))
        )
        for start in range(0, len(task_ids), 500):
            chunk = task_ids[start:start + 500]
            raws = await client.mget([self._task_key(tid) for tid in chunk])
            scores = {}
            for task_id, raw in zip(chunk, raws):
                if not raw:
                    continue
                try:
                    task = Task.from_dict(json.loads(raw))
                except (ValueError, TypeError):
                    continue
                timeout_at = waiting_timeout_at(task)
                if timeout_at is not None:
                    scores[task_id] = timeout_at
            if scores:
                await client.zadd(_SIGNAL_TIMEOUT_KEY, scores)

        await client.set(_SIGNAL_TIMEOUT_READY_KEY, "1")

    async def list_expired_waiting(
            self,
            now: Optional[float] = None,
            limit: int = 1000,
            offset: int = 0,
    ) -> List[Task]:
        """等待超时任务：按 ZSET 范围取到期成员后分批 MGET

        索引里的残留成员（例如状态已被改写但 ZREM 未执行）在读取时按实际
        任务状态过滤并顺手清理，扫描结果与 ``waiting_timeout_at`` 一致。
        """
        client = await self._get_client()
        await self._ensure_timeout_index(client)

        current = time.time() if now is None else now
        task_ids = list(await client.zrangebyscore(
            _SIGNAL_TIMEOUT_KEY, "-inf", current,
            start=offset, num=limit,
        ))
        if not task_ids:
            return []

        raws = await client.mget([self._task_key(tid) for tid in task_ids])
        tasks: List[Task] = []
        stale: List[str] = []
        for task_id, raw in zip(task_ids, raws):
            if not raw:
                stale.append(task_id)
                continue
            try:
                task = Task.from_dict(json.loads(raw))
            except (ValueError, TypeError):
                stale.append(task_id)
                continue
            if waiting_timeout_at(task) is None:
                stale.append(task_id)
                continue
            tasks.append(task)

        if stale:
            await client.zrem(_SIGNAL_TIMEOUT_KEY, *stale)
        return tasks

    async def count_by_status(self, status: TaskStatus) -> int:
        """统计状态索引里的任务数量（一次 SCARD，不读取任务实体）"""
        client = await self._get_client()
        return int(await client.scard(self._status_key(status.value)))

    async def oldest_pending_created_at(self) -> Optional[datetime]:
        """最早 PENDING 任务的创建时间（SMEMBERS + 分批 MGET）

        Redis 没有按时间排序的状态索引，只能取状态集合再读任务 JSON。分批
        MGET 把往返压到 ``O(n / 500)``，且只解析 ``created_at`` 字段，比逐条
        ``get`` 重建任务对象便宜得多。监控默认采样间隔下这是可接受的成本。
        """
        client = await self._get_client()
        task_ids = list(await client.smembers(
            self._status_key(TaskStatus.PENDING.value)
        ))
        if not task_ids:
            return None

        oldest_ts: Optional[float] = None
        batch = 500
        for start in range(0, len(task_ids), batch):
            chunk = task_ids[start:start + batch]
            raws = await client.mget(
                [self._task_key(task_id) for task_id in chunk]
            )
            for raw in raws:
                if not raw:
                    continue
                try:
                    created_at = _parse_timestamp(json.loads(raw).get("created_at"))
                except (ValueError, TypeError):
                    continue
                if created_at is not None and (
                        oldest_ts is None or created_at < oldest_ts
                ):
                    oldest_ts = created_at

        return datetime.fromtimestamp(oldest_ts) if oldest_ts is not None else None

    async def list_by_parent(
            self, parent_task_id: str, limit: int = 100, offset: int = 0
    ) -> List[Task]:
        """按父子索引集合取子任务（一次 SMEMBERS + MGET），按创建时间排序"""
        client = await self._get_client()
        task_ids = list(await client.smembers(self._parent_key(parent_task_id)))
        if not task_ids:
            return []

        raws = await client.mget([self._task_key(task_id) for task_id in task_ids])
        tasks: List[Task] = []
        for task_id, raw in zip(task_ids, raws):
            if not raw:
                # 任务已删除但索引残留，顺手清理
                await client.srem(self._parent_key(parent_task_id), task_id)
                continue
            try:
                task = Task.from_dict(json.loads(raw))
            except (ValueError, TypeError):
                continue
            if task.parent_task_id == parent_task_id:
                tasks.append(task)

        tasks.sort(key=lambda task: task.created_at)
        return tasks[offset:offset + limit]

    def _queue_field_update(
            self,
            client: Any,
            pipe: Any,
            task_id: str,
            task_dict: Dict[str, Any],
            changes: Dict[str, Any],
            guard_terminal: bool = False,
    ) -> Any:
        if self._update_fields_script is None:
            self._update_fields_script = client.register_script(_UPDATE_FIELDS_LUA)
        return self._update_fields_script(
            keys=[
                self._task_key(task_id),
                self._status_key(""),
                self._parent_key(""),
                self._expiry_key,
                _SIGNAL_TIMEOUT_KEY,
            ],
            args=[
                json.dumps(changes, default=str),
                task_id,
                json.dumps(list(changes)),
                "1" if guard_terminal else "0",
                "1" if "parent_task_id" in changes else "0",
            ],
            client=pipe,
        )

    async def update_status(self, task_id: str, status: TaskStatus, **kwargs) -> bool:
        """更新任务状态"""
        client = await self._get_client()
        data = await client.get(self._task_key(task_id))
        if not data:
            return False
        task_dict = json.loads(data)
        changes = {"status": status.value if hasattr(status, "value") else status}
        for name, value in kwargs.items():
            if name in task_dict:
                changes[name] = (
                    "" if name == "parent_task_id" and value is None else value
                )
        pipe = client.pipeline()
        self._queue_field_update(client, pipe, task_id, task_dict, changes)
        outcomes = await pipe.execute()
        return bool(outcomes and int(outcomes[0]) == 1)

    async def update_status_batch(
        self,
        updates: List[Tuple[str, TaskStatus, dict]]
    ) -> int:
        """批量更新任务状态（使用 pipeline）

        Args:
            updates: 更新列表，每个元素为 (task_id, status, kwargs)

        Returns:
            成功更新的数量
        """
        if not updates:
            return 0

        client = await self._get_client()
        task_ids = [task_id for task_id, _, _ in updates]
        read_pipe = client.pipeline()
        for task_id in task_ids:
            read_pipe.get(self._task_key(task_id))
        raws = await read_pipe.execute()

        write_pipe = client.pipeline()
        for (task_id, status, kwargs), raw in zip(updates, raws):
            if not raw:
                continue
            task_dict = json.loads(raw)
            changes = {"status": status.value if hasattr(status, "value") else status}
            for name, value in kwargs.items():
                if name in task_dict:
                    changes[name] = (
                        "" if name == "parent_task_id" and value is None else value
                    )
            self._queue_field_update(client, write_pipe, task_id, task_dict, changes)

        outcomes = await write_pipe.execute()
        return sum(int(outcome) == 1 for outcome in outcomes)

    async def update_progress(
            self,
            task_id: str,
            progress: float,
            message: str = "",
            step: Optional[int] = None,
            total_steps: Optional[int] = None,
    ) -> bool:
        """单条更新进度：GET + SET，避免走基类 get+save 的重复读取"""
        client = await self._get_client()
        key = self._task_key(task_id)

        data = await client.get(key)
        if not data:
            return False
        try:
            task_dict = json.loads(data)
        except (ValueError, TypeError):
            return False

        if task_dict.get("status") in _TERMINAL_STATUS_VALUES:
            return False

        changes = {
            "progress": progress,
            "progress_message": message,
            "progress_step": step,
            "progress_total_steps": total_steps,
        }
        outcome = await self._queue_field_update(
            client, None, task_id, task_dict, changes, guard_terminal=True
        )
        return int(outcome) == 1

    async def update_progress_batch(
            self,
            updates: Dict[str, Tuple],
    ) -> int:
        """批量更新进度：一次 pipeline 读 + 一次 pipeline 写

        写回缓存每秒会把多个任务的进度合并到这一批里，逐条 GET/SET 会产生
        O(任务数) 次往返；用 pipeline 后整批只占 2 次往返，多进程高并发时
        不会把 Redis 连接压满。
        """
        if not updates:
            return 0

        client = await self._get_client()
        task_ids = list(updates)

        # 1. 批量读取现有任务 JSON
        read_pipe = client.pipeline()
        for task_id in task_ids:
            read_pipe.get(self._task_key(task_id))
        raws = await read_pipe.execute()

        # 2. 合并进度后批量写回
        write_pipe = client.pipeline()
        for task_id, raw in zip(task_ids, raws):
            if not raw:
                continue
            try:
                task_dict = json.loads(raw)
            except (ValueError, TypeError):
                continue
            values = tuple(updates[task_id])
            progress, message = values[0], values[1]
            step = values[2] if len(values) > 2 else None
            total_steps = values[3] if len(values) > 3 else None
            self._queue_field_update(
                client,
                write_pipe,
                task_id,
                task_dict,
                {
                    "progress": progress,
                    "progress_message": message,
                    "progress_step": step,
                    "progress_total_steps": total_steps,
                },
                guard_terminal=True,
            )

        outcomes = await write_pipe.execute()
        return sum(int(outcome) == 1 for outcome in outcomes)

    async def exists(self, task_id: str) -> bool:
        """检查任务是否存在"""
        client = await self._get_client()
        key = self._task_key(task_id)
        return await client.exists(key) > 0

    async def _candidate_set_key(
            self,
            client: Any,
            query: TaskQuery,
            temp_keys: List[str],
    ) -> Optional[str]:
        """把查询条件编译成候选集合键。

        Returns:
            None: 无过滤条件（直接用创建时间索引分页）
            "": 条件不可能命中（如空状态列表）
            str: 候选集合键
        """
        sets: List[str] = []

        statuses = query.normalized_statuses()
        if statuses is not None:
            if not statuses:
                return ""
            if len(statuses) == 1:
                sets.append(self._status_key(statuses[0]))
            else:
                union_key = redis_key(f"query:u:{uuid.uuid4().hex}")
                await client.sunionstore(
                    union_key, [self._status_key(s) for s in statuses]
                )
                temp_keys.append(union_key)
                sets.append(union_key)

        if query.task_type is not None:
            sets.append(_query_index_key("type", query.task_type))
        if query.batch_id is not None:
            sets.append(_query_index_key("batch", query.batch_id))
        if query.session_id is not None:
            sets.append(_query_index_key("session", query.session_id))
        if query.agent_id is not None:
            sets.append(_query_index_key("agent", query.agent_id))
        if query.agent_version is not None:
            sets.append(_query_index_key("agent_version", query.agent_version))
        if query.task_group is not None:
            sets.append(_query_index_key("group", query.task_group))
        for tag in query.normalized_tags():
            sets.append(_query_index_key("tag", tag))
        for key, value in query.normalized_metadata().items():
            sets.append(
                _query_index_key("meta", _metadata_index_value(key, value))
            )

        if not sets:
            return None
        if len(sets) == 1:
            return sets[0]
        intersect_key = redis_key(f"query:i:{uuid.uuid4().hex}")
        await client.sinterstore(intersect_key, sets)
        temp_keys.append(intersect_key)
        return intersect_key

    async def query_tasks(
            self,
            query: TaskQuery,
            limit: int = 100,
            offset: int = 0,
    ) -> List[Task]:
        """结构化查询：集合交 + 创建时间 ZSET，分页保持稳定顺序"""
        client = await self._get_client()
        limit = normalize_limit(limit)
        offset = normalize_offset(offset)
        temp_keys: List[str] = []
        try:
            candidate = await self._candidate_set_key(client, query, temp_keys)
            if candidate == "":
                return []
            if candidate is None:
                task_ids = await client.zrange(
                    _CREATED_INDEX_KEY, offset, offset + limit - 1
                )
            else:
                ranked_key = redis_key(f"query:z:{uuid.uuid4().hex}")
                await client.zinterstore(
                    ranked_key,
                    [_CREATED_INDEX_KEY, candidate],
                    aggregate="MIN",
                )
                temp_keys.append(ranked_key)
                task_ids = await client.zrange(
                    ranked_key, offset, offset + limit - 1
                )
        finally:
            if temp_keys:
                await client.delete(*temp_keys)

        tasks: List[Task] = []
        for task_id in task_ids:
            task = await self.get(str(task_id))
            if task is not None:
                tasks.append(task)
        return tasks

    async def count_tasks(self, query: TaskQuery) -> int:
        client = await self._get_client()
        temp_keys: List[str] = []
        try:
            candidate = await self._candidate_set_key(client, query, temp_keys)
            if candidate == "":
                return 0
            if candidate is None:
                return int(await client.zcard(_CREATED_INDEX_KEY))
            ranked_key = redis_key(f"query:z:{uuid.uuid4().hex}")
            await client.zinterstore(
                ranked_key,
                [_CREATED_INDEX_KEY, candidate],
                aggregate="MIN",
            )
            temp_keys.append(ranked_key)
            return int(await client.zcard(ranked_key))
        finally:
            if temp_keys:
                await client.delete(*temp_keys)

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
        """单条 Lua 完成幂等判定、容量校验、任务/索引/队列/记录写入"""
        client = await self._get_client()
        task_dict = task.to_dict()
        keys = [
            self._task_key(task.task_id),
            f"{_IDEMPOTENCY_PREFIX}{idempotency_key}",
            _QUEUE_PRIORITY_KEY,
            _QUEUE_DELAYED_KEY,
            _QUEUE_DELAYED_PRIORITY_KEY,
            _CREATED_INDEX_KEY,
        ]
        index_pairs = _query_index_pairs(task_dict)
        index_keys = index_pairs[0::2]
        args: List[Any] = [
            json.dumps(task_dict, default=str),
            task.task_id,
            max_size,
            task.priority.value,
            delay,
            time.time(),
            request_digest,
            expires_at,
            task.status.value,
            task.parent_task_id or "",
            idempotency_key,
            redis_key("status:"),
            redis_key("parent:"),
            _created_index_score(task_dict),
            len(index_keys),
            1 if enqueue else 0,
            *index_keys,
        ]

        if events:
            event_keys, event_args, event_repo = self._event_section(events)
            script = self._get_event_script(
                client,
                "submit_idempotent",
                _SUBMIT_IDEMPOTENT_LUA_BODY,
                len(keys),
                len(args),
            )
            raw = await script(keys=[*keys, *event_keys], args=[*args, *event_args])
            event_repo.check_append_result(raw)
        else:
            if self._submit_idempotent_script is None:
                self._submit_idempotent_script = client.register_script(
                    _SUBMIT_IDEMPOTENT_LUA
                )
            raw = await self._submit_idempotent_script(keys=keys, args=args)

        code, task_id = json.loads(raw)
        code = int(code)
        if code < 0:
            raise TaskAlreadyExistsError(task.task_id)
        if code == 1:
            return IdempotencySubmitResult(
                IdempotencySubmitStatus.CREATED, str(task_id)
            )
        if code == 2:
            return IdempotencySubmitResult(
                IdempotencySubmitStatus.DUPLICATE, str(task_id)
            )
        if code == 3:
            return IdempotencySubmitResult(IdempotencySubmitStatus.CONFLICT)
        return IdempotencySubmitResult(IdempotencySubmitStatus.FULL)

    async def get_idempotency_record(
            self, idempotency_key: str
    ) -> Optional[IdempotencyRecord]:
        client = await self._get_client()
        raw = await client.get(f"{_IDEMPOTENCY_PREFIX}{idempotency_key}")
        if not raw:
            return None
        try:
            return IdempotencyRecord.from_storage(json.loads(raw))
        except (ValueError, TypeError, KeyError):
            return None

    async def put_idempotency_record(self, record: IdempotencyRecord) -> None:
        client = await self._get_client()
        await client.set(
            f"{_IDEMPOTENCY_PREFIX}{record.idempotency_key}",
            json.dumps(record.to_storage_dict(), default=str),
        )

    async def purge_idempotency_records(
            self, before: Optional[float] = None
    ) -> int:
        client = await self._get_client()
        cutoff = float(before) if before is not None else time.time()
        deleted = 0
        cursor = 0
        while True:
            cursor, keys = await client.scan(
                cursor=cursor, match=f"{_IDEMPOTENCY_PREFIX}*", count=500
            )
            if keys:
                raws = await client.mget(keys)
                stale = []
                for key, raw in zip(keys, raws):
                    if not raw:
                        stale.append(key)
                        continue
                    try:
                        payload = json.loads(raw)
                    except (ValueError, TypeError):
                        stale.append(key)
                        continue
                    expires_at = float(payload.get("expires_at") or 0)
                    created_at = float(payload.get("created_at") or 0)
                    is_stale = (
                        expires_at <= cutoff if before is None
                        else created_at < cutoff
                    )
                    if is_stale:
                        stale.append(key)
                if stale:
                    deleted += int(await client.delete(*stale))
            if cursor == 0:
                break
        return deleted

    async def close(self) -> None:
        """Close Redis connection."""
        if self._client:
            await self._client.close()
            self._client = None
        self._event_scripts.clear()


_QUEUE_REPLACE_LUA = """
local removed = redis.call('ZREM', KEYS[1], ARGV[1])
removed = removed + redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('HDEL', KEYS[3], ARGV[1])
if tonumber(ARGV[3]) > 0 then
    redis.call('ZADD', KEYS[2], tonumber(ARGV[2]) + tonumber(ARGV[3]), ARGV[1])
    redis.call('HSET', KEYS[3], ARGV[1], ARGV[4])
else
    redis.call('ZADD', KEYS[1], ARGV[4], ARGV[1])
end
return 1
"""

_QUEUE_PUSH_CAPACITY_LUA = """
local removed = redis.call('ZREM', KEYS[1], ARGV[1])
removed = removed + redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('HDEL', KEYS[3], ARGV[1])
local size = redis.call('ZCARD', KEYS[1]) + redis.call('ZCARD', KEYS[2])
if removed == 0 and size >= tonumber(ARGV[5]) then
    return 0
end
if tonumber(ARGV[3]) > 0 then
    redis.call('ZADD', KEYS[2], tonumber(ARGV[2]) + tonumber(ARGV[3]), ARGV[1])
    redis.call('HSET', KEYS[3], ARGV[1], ARGV[4])
else
    redis.call('ZADD', KEYS[1], ARGV[4], ARGV[1])
end
return 1
"""

_QUEUE_PUSH_BATCH_CAPACITY_LUA = """
local results = {}
local offset = 1
while offset <= #ARGV do
    local task_id = ARGV[offset]
    local priority = ARGV[offset + 1]
    local delay = tonumber(ARGV[offset + 2])
    local removed = redis.call('ZREM', KEYS[1], task_id)
    removed = removed + redis.call('ZREM', KEYS[2], task_id)
    redis.call('HDEL', KEYS[3], task_id)
    local size = redis.call('ZCARD', KEYS[1]) + redis.call('ZCARD', KEYS[2])
    if removed > 0 or size < tonumber(ARGV[offset + 3]) then
        if delay > 0 then
            redis.call('ZADD', KEYS[2], tonumber(ARGV[offset + 4]) + delay, task_id)
            redis.call('HSET', KEYS[3], task_id, priority)
        else
            redis.call('ZADD', KEYS[1], priority, task_id)
        end
        results[#results + 1] = 1
    else
        results[#results + 1] = 0
    end
    offset = offset + 5
end
return results
"""

_QUEUE_PUSH_BATCH_ATOMIC_LUA = """
local size = redis.call('ZCARD', KEYS[1]) + redis.call('ZCARD', KEYS[2])
local seen = {}
local additions = 0
local offset = 3
while offset <= #ARGV do
    local task_id = ARGV[offset]
    if not seen[task_id] then
        seen[task_id] = true
        if not redis.call('ZSCORE', KEYS[1], task_id)
                and not redis.call('ZSCORE', KEYS[2], task_id) then
            additions = additions + 1
        end
    end
    offset = offset + 3
end
if size + additions > tonumber(ARGV[1]) then
    return 0
end
offset = 3
while offset <= #ARGV do
    local task_id = ARGV[offset]
    local priority = ARGV[offset + 1]
    local delay = tonumber(ARGV[offset + 2])
    redis.call('ZREM', KEYS[1], task_id)
    redis.call('ZREM', KEYS[2], task_id)
    redis.call('HDEL', KEYS[3], task_id)
    if delay > 0 then
        redis.call('ZADD', KEYS[2], tonumber(ARGV[2]) + delay, task_id)
        redis.call('HSET', KEYS[3], task_id, priority)
    else
        redis.call('ZADD', KEYS[1], priority, task_id)
    end
    offset = offset + 3
end
return 1
"""

_QUEUE_CLEAR_LUA = """
redis.call('DEL', KEYS[1])
redis.call('DEL', KEYS[2])
redis.call('DEL', KEYS[3])
return 1
"""


class RedisQueueRepository(QueueRepository):
    """Redis-based priority queue repository."""

    supports_persistent_delayed = True

    def __init__(self, redis_url: str, max_connections: int = 10):
        self.redis_url = redis_url
        self.max_connections = max_connections
        # 同 RedisTaskRepository：使用 loop 安全客户端
        self._client: Optional[Any] = None
        self._queue_key = _QUEUE_PRIORITY_KEY
        self._delayed_key = _QUEUE_DELAYED_KEY
        self._delayed_priority_key = _QUEUE_DELAYED_PRIORITY_KEY

        self._pop_script: Optional[Any] = None
        self._pop_delayed_script: Optional[Any] = None
        self._promote_script: Optional[Any] = None
        self._replace_script: Optional[Any] = None
        self._push_capacity_script: Optional[Any] = None
        self._push_batch_capacity_script: Optional[Any] = None
        self._push_batch_atomic_script: Optional[Any] = None
        self._clear_script: Optional[Any] = None
        self._reprioritize_script: Optional[Any] = None

    async def _get_client(self) -> Any:
        """Get Redis client with connection pooling."""
        if not HAS_REDIS:
            raise RuntimeError("redis not installed. Run: pip install neotask[redis]")
        if self._client is None:
            self._client = redis_compat.create_client(
                self.redis_url,
                max_connections=self.max_connections,
                decode_responses=True
            )
        return self._client

    async def _get_pop_script(self):
        """Get or create Lua pop script."""
        if self._pop_script is None:
            client = await self._get_client()
            lua_script = """
            local queue_key = KEYS[1]
            local delayed_key = KEYS[2]
            local count = tonumber(ARGV[1])
            local now = tonumber(ARGV[2])
            local delayed_ids = redis.call(
                'ZRANGEBYSCORE', delayed_key, '-inf', now, 'LIMIT', 0, count
            )
            for _, task_id in ipairs(delayed_ids) do
                local priority = tonumber(redis.call(
                    'HGET', KEYS[3], task_id
                )) or 2
                redis.call('ZADD', queue_key, priority, task_id)
                redis.call('ZREM', delayed_key, task_id)
                redis.call('HDEL', KEYS[3], task_id)
            end
            local task_ids = redis.call('ZRANGE', queue_key, 0, count-1)
            for _, task_id in ipairs(task_ids) do
                redis.call('ZREM', queue_key, task_id)
            end
            return task_ids
            """
            self._pop_script = client.register_script(lua_script)
        return self._pop_script

    async def push(self, task_id: str, priority: int, delay: float = 0) -> None:
        """推入任务到队列；同 ID 的即时/延迟旧副本会被原子替换。"""
        client = await self._get_client()
        if self._replace_script is None:
            self._replace_script = client.register_script(_QUEUE_REPLACE_LUA)
        await self._replace_script(
            keys=[
                self._queue_key,
                self._delayed_key,
                self._delayed_priority_key,
            ],
            args=[task_id, time.time(), delay, priority],
        )

    async def push_with_capacity(
            self, task_id: str, priority: int, delay: float, max_size: int
    ) -> bool:
        client = await self._get_client()
        if self._push_capacity_script is None:
            self._push_capacity_script = client.register_script(
                _QUEUE_PUSH_CAPACITY_LUA
            )
        outcome = await self._push_capacity_script(
            keys=[
                self._queue_key,
                self._delayed_key,
                self._delayed_priority_key,
            ],
            args=[task_id, time.time(), delay, priority, max_size],
        )
        return int(outcome) == 1

    async def push_batch_with_capacity(
            self, items: List[Tuple[str, int, float]], max_size: int
    ) -> List[bool]:
        if not items:
            return []
        client = await self._get_client()
        if self._push_batch_capacity_script is None:
            self._push_batch_capacity_script = client.register_script(
                _QUEUE_PUSH_BATCH_CAPACITY_LUA
            )
        now = time.time()
        args: List[Any] = []
        for task_id, priority, delay in items:
            args.extend((task_id, priority, delay, max_size, now))
        outcome = await self._push_batch_capacity_script(
            keys=[
                self._queue_key,
                self._delayed_key,
                self._delayed_priority_key,
            ],
            args=args,
        )
        return [bool(int(value)) for value in outcome]

    async def push_batch_all_or_nothing(
            self, items: List[Tuple[str, int, float]], max_size: int
    ) -> bool:
        """单条 Lua 完成整批容量校验与入队，拒绝时不产生部分入队。"""
        if not items:
            return True
        client = await self._get_client()
        if self._push_batch_atomic_script is None:
            self._push_batch_atomic_script = client.register_script(
                _QUEUE_PUSH_BATCH_ATOMIC_LUA
            )
        args: List[Any] = [max_size, time.time()]
        for task_id, priority, delay in items:
            args.extend((task_id, priority, delay))
        outcome = await self._push_batch_atomic_script(
            keys=[
                self._queue_key,
                self._delayed_key,
                self._delayed_priority_key,
            ],
            args=args,
        )
        return int(outcome) == 1

    async def push_batch(self, items: List[Tuple[str, int]]) -> int:
        """批量入队：一个 pipeline 完成全部 ZADD"""
        if not items:
            return 0

        client = await self._get_client()
        pipe = client.pipeline()
        for task_id, priority in items:
            pipe.zadd(self._queue_key, {task_id: priority})
        await pipe.execute()
        return len(items)

    async def pop(self, count: int = 1) -> List[str]:
        """原子地提升到期任务并从优先级队列弹出"""
        if count <= 0:
            return []
        script = await self._get_pop_script()
        return await script(
            keys=[self._queue_key, self._delayed_key, self._delayed_priority_key],
            args=[count, time.time()],
        )

    async def pop_delayed(self, count: int = 1) -> List[str]:
        """仅原子地弹出到期的延迟任务（不自动加入优先级队列）"""
        if count <= 0:
            return []
        client = await self._get_client()
        if self._pop_delayed_script is None:
            self._pop_delayed_script = client.register_script("""
                local task_ids = redis.call(
                    'ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1],
                    'LIMIT', 0, tonumber(ARGV[2])
                )
                for _, task_id in ipairs(task_ids) do
                    redis.call('ZREM', KEYS[1], task_id)
                    redis.call('HDEL', KEYS[2], task_id)
                end
                return task_ids
            """)
        return await self._pop_delayed_script(
            keys=[self._delayed_key, self._delayed_priority_key],
            args=[time.time(), count]
        )

    async def remove(self, task_id: str) -> bool:
        """从优先级队列与延时队列同时移除任务

        不能写成「先删优先级队列，没删到再删延时队列」：promote 与提交的竞态下
        任务可能同时挂在两个 zset 里，短路会留下延时队列幽灵副本，到期后又弹出
        一个已经不存在的任务。
        """
        client = await self._get_client()
        pipe = client.pipeline(transaction=False)
        pipe.zrem(self._queue_key, task_id)
        pipe.zrem(self._delayed_key, task_id)
        pipe.hdel(self._delayed_priority_key, task_id)
        from_priority, from_delayed, _ = await pipe.execute()
        return int(from_priority) + int(from_delayed) > 0

    async def size(self) -> int:
        """获取队列大小（两个 ZCARD 合并为一个 pipeline 往返）"""
        client = await self._get_client()
        pipe = client.pipeline(transaction=False)
        pipe.zcard(self._queue_key)
        pipe.zcard(self._delayed_key)
        priority_size, delayed_size = await pipe.execute()
        return int(priority_size) + int(delayed_size)

    async def delayed_size(self) -> int:
        client = await self._get_client()
        return int(await client.zcard(self._delayed_key))

    async def promote_delayed(self) -> int:
        client = await self._get_client()
        if self._promote_script is None:
            self._promote_script = client.register_script("""
                local task_ids = redis.call('ZRANGE', KEYS[1], 0, -1)
                for _, task_id in ipairs(task_ids) do
                    local priority = tonumber(redis.call(
                        'HGET', KEYS[3], task_id
                    )) or 2
                    redis.call('ZADD', KEYS[2], priority, task_id)
                    redis.call('ZREM', KEYS[1], task_id)
                    redis.call('HDEL', KEYS[3], task_id)
                end
                return #task_ids
            """)
        return int(await self._promote_script(
            keys=[self._delayed_key, self._queue_key, self._delayed_priority_key]
        ))

    async def snapshot(self) -> List[Tuple[str, int, float]]:
        """返回队列快照（含延迟任务的剩余秒数）。"""
        client = await self._get_client()
        now = time.time()
        entries: List[Tuple[str, int, float]] = []
        immediate = await client.zrange(self._queue_key, 0, -1, withscores=True)
        for task_id, score in immediate:
            entries.append((task_id, int(float(score)), 0.0))
        delayed = await client.zrange(self._delayed_key, 0, -1, withscores=True)
        if delayed:
            ids = [task_id for task_id, _ in delayed]
            priorities = await client.hmget(self._delayed_priority_key, ids)
            for (task_id, score), priority in zip(delayed, priorities):
                entries.append((
                    task_id,
                    int(priority) if priority is not None else 2,
                    max(0.0, float(score) - now),
                ))
        return entries

    async def count_by_priority(self) -> Dict[Any, int]:
        """按优先级统计排队任务数（每个档位一次 ZCOUNT，合并为一个 pipeline）"""
        client = await self._get_client()
        levels = [level.value for level in TaskPriority]
        pipe = client.pipeline(transaction=False)
        for level in levels:
            pipe.zcount(self._queue_key, level, level)
        pipe.zcount(self._queue_key, "-inf", "-1")
        results = await pipe.execute()
        counts: Dict[Any, int] = {
            level: int(count)
            for level, count in zip(levels, results[:-1])
            if int(count) > 0
        }
        system = int(results[-1])
        if system:
            counts["system"] = system
        return counts

    async def peek(self, count: int = 1) -> List[str]:
        """查看队首任务"""
        if count <= 0:
            return []
        client = await self._get_client()
        return await client.zrange(self._queue_key, 0, count - 1)

    async def clear(self) -> None:
        """原子清空队列，避免并发延迟入队落在两次 DELETE 之间。"""
        client = await self._get_client()
        if self._clear_script is None:
            self._clear_script = client.register_script(_QUEUE_CLEAR_LUA)
        await self._clear_script(
            keys=[
                self._queue_key,
                self._delayed_key,
                self._delayed_priority_key,
            ]
        )

    async def contains(self, task_id: str) -> bool:
        """检查任务是否在队列中"""
        client = await self._get_client()

        score = await client.zscore(self._queue_key, task_id)
        if score is not None:
            return True

        score = await client.zscore(self._delayed_key, task_id)
        return score is not None

    async def is_delayed(self, task_id: str) -> bool:
        """检查任务是否在延迟队列"""
        client = await self._get_client()
        score = await client.zscore(self._delayed_key, task_id)
        return score is not None

    async def reprioritize(self, task_id: str, priority: int) -> bool:
        """修改队列中任务优先级：即时队列覆盖分数，延迟队列更新优先级哈希。"""
        client = await self._get_client()
        if self._reprioritize_script is None:
            self._reprioritize_script = client.register_script("""
                if redis.call('ZSCORE', KEYS[1], ARGV[1]) then
                    redis.call('ZADD', KEYS[1], ARGV[2], ARGV[1])
                    return 1
                end
                if redis.call('ZSCORE', KEYS[2], ARGV[1]) then
                    redis.call('HSET', KEYS[3], ARGV[1], ARGV[2])
                    return 1
                end
                return 0
            """)
        outcome = await self._reprioritize_script(
            keys=[
                self._queue_key,
                self._delayed_key,
                self._delayed_priority_key,
            ],
            args=[task_id, priority],
        )
        return int(outcome) == 1

    async def pause(self) -> None:
        """暂停队列"""
        client = await self._get_client()
        await client.set(f"{self._queue_key}:paused", "1", ex=3600)

    async def resume(self) -> None:
        """恢复队列"""
        client = await self._get_client()
        await client.delete(f"{self._queue_key}:paused")

    async def is_paused(self) -> bool:
        """检查是否暂停"""
        client = await self._get_client()
        return await client.exists(f"{self._queue_key}:paused") > 0

    async def disable(self) -> None:
        """禁用队列"""
        client = await self._get_client()
        await client.set(f"{self._queue_key}:disabled", "1", ex=3600)

    async def enable(self) -> None:
        """启用队列"""
        client = await self._get_client()
        await client.delete(f"{self._queue_key}:disabled")

    async def is_disabled(self) -> bool:
        """检查是否禁用"""
        client = await self._get_client()
        return await client.exists(f"{self._queue_key}:disabled") > 0

    async def close(self) -> None:
        """Close Redis connection."""
        if self._client:
            await self._client.close()
            self._client = None


#: checkpoint 原子写脚本：更新任务 JSON 里的 checkpoint_version 并写 hash 字段。
#: 两条写入在同一脚本内完成，Redis 单线程执行天然原子。
_SAVE_CHECKPOINT_LUA = """
local raw = redis.call('GET', KEYS[1])
if raw then
    local ok, task = pcall(cjson.decode, raw)
    if ok and type(task) == 'table' then
        task['checkpoint_version'] = tonumber(ARGV[1])
        redis.call('SET', KEYS[1], cjson.encode(task))
    end
end
redis.call('HSET', KEYS[2], ARGV[1], ARGV[2])
return 1
"""


def _parse_checkpoint(task_id: str, version: Any, raw: Any) -> Optional[CheckpointRecord]:
    """把 hash 字段值还原成 CheckpointRecord，损坏数据返回 None"""
    try:
        payload = json.loads(raw)
    except (ValueError, TypeError):
        return None
    if not isinstance(payload, dict):
        return None
    state = payload.get("state")
    if not isinstance(state, dict):
        state = {}
    created_raw = payload.get("created_at") or ""
    try:
        created = datetime.fromisoformat(created_raw)
    except (ValueError, TypeError):
        created = datetime.now()
    try:
        version_int = int(version)
    except (ValueError, TypeError):
        return None
    return CheckpointRecord(
        task_id=task_id,
        version=version_int,
        state=state,
        created_at=created,
    )


class RedisCheckpointRepository(CheckpointRepository):
    """Redis checkpoint 存储（``neotask:ckpt:{task_id}`` hash，field=version）"""

    #: save() 用 Lua 原子更新任务 JSON 中的 checkpoint_version
    handles_task_marker = True

    def __init__(self, redis_url: str, max_connections: int = 10):
        self.redis_url = redis_url
        self.max_connections = max_connections
        self._client: Optional[Any] = None
        self._save_script: Optional[Any] = None

    async def _get_client(self) -> Any:
        if not HAS_REDIS:
            raise RuntimeError("redis not installed. Run: pip install neotask[redis]")
        if self._client is None:
            self._client = redis_compat.create_client(
                self.redis_url,
                max_connections=self.max_connections,
                decode_responses=True,
            )
        return self._client

    @staticmethod
    def _ckpt_key(task_id: str) -> str:
        return redis_key(f"ckpt:{task_id}")

    @staticmethod
    def _task_key(task_id: str) -> str:
        return redis_key(f"task:{task_id}")

    async def save(self, task_id: str, version: int, state: Dict[str, Any]) -> None:
        client = await self._get_client()
        script = self._save_script
        if script is None:
            script = client.register_script(_SAVE_CHECKPOINT_LUA)
            self._save_script = script
        payload = json.dumps(
            {
                "state": state,
                "created_at": datetime.now().isoformat(),
            },
            default=str,
        )
        await script(
            keys=[self._task_key(task_id), self._ckpt_key(task_id)],
            args=[int(version), payload],
        )

    async def load_latest(self, task_id: str) -> Optional[CheckpointRecord]:
        client = await self._get_client()
        raw_map = await client.hgetall(self._ckpt_key(task_id))
        best_version: Optional[int] = None
        best_raw: Any = None
        for field, raw in raw_map.items():
            try:
                version = int(field)
            except (ValueError, TypeError):
                continue
            if best_version is None or version > best_version:
                best_version = version
                best_raw = raw
        if best_version is None:
            return None
        return _parse_checkpoint(task_id, best_version, best_raw)

    async def load(self, task_id: str, version: int) -> Optional[CheckpointRecord]:
        client = await self._get_client()
        raw = await client.hget(self._ckpt_key(task_id), str(int(version)))
        if not raw:
            return None
        return _parse_checkpoint(task_id, version, raw)

    async def list_records(self, task_id: str) -> List[CheckpointRecord]:
        client = await self._get_client()
        raw_map = await client.hgetall(self._ckpt_key(task_id))
        records: List[CheckpointRecord] = []
        for field, raw in raw_map.items():
            record = _parse_checkpoint(task_id, field, raw)
            if record is not None:
                records.append(record)
        records.sort(key=lambda item: item.version)
        return records

    async def truncate(self, task_id: str, version: int) -> int:
        client = await self._get_client()
        key = self._ckpt_key(task_id)
        keep_version = int(version)
        fields = await client.hkeys(key)
        stale = []
        for field in fields:
            try:
                field_version = int(field)
            except (ValueError, TypeError):
                continue
            if field_version > keep_version:
                stale.append(field)
        if not stale:
            return 0
        await client.hdel(key, *stale)
        return len(stale)

    async def prune(self, task_id: str, keep: int) -> int:
        client = await self._get_client()
        key = self._ckpt_key(task_id)
        fields = await client.hkeys(key)
        versions = []
        for field in fields:
            try:
                versions.append(int(field))
            except (ValueError, TypeError):
                continue
        keep = max(0, int(keep))
        versions.sort(reverse=True)
        stale = versions[keep:]
        if not stale:
            return 0
        await client.hdel(key, *[str(version) for version in stale])
        return len(stale)

    async def delete(self, task_id: str) -> None:
        client = await self._get_client()
        await client.delete(self._ckpt_key(task_id))

    async def count(self) -> Optional[int]:
        """统计全部 checkpoint 版本数（SCAN 键 + pipeline HLEN）

        checkpoint 是 ``hash``，每个任务一个键，Redis 没有全局计数；用 SCAN
        分批枚举 ``ckpt:*`` 键并把 HLEN 合并到一个 pipeline，避免逐键往返。
        """
        client = await self._get_client()
        pattern = redis_key("ckpt:*")
        keys: List[str] = []
        cursor = 0
        while True:
            cursor, batch = await client.scan(
                cursor=cursor, match=pattern, count=500
            )
            keys.extend(batch)
            if int(cursor) == 0:
                break

        if not keys:
            return 0

        total = 0
        batch_size = 500
        for start in range(0, len(keys), batch_size):
            pipe = client.pipeline(transaction=False)
            for key in keys[start:start + batch_size]:
                pipe.hlen(key)
            total += sum(int(size) for size in await pipe.execute())
        return total

    async def close(self) -> None:
        if self._client:
            await self._client.close()
            self._client = None


#: Blackboard 原子操作：hash 存 JSON 值，lru zset 记最近访问，exp zset 记过期时刻。
#: 所有清理 / 淘汰 / 读写都在同一 Lua 脚本内完成，跨进程并发写不会互相覆盖索引。
_BB_KEYS_PREAMBLE = """
if redis.replicate_commands then
    redis.replicate_commands()
end
local hash_key = KEYS[1]
local lru_key = KEYS[2]
local exp_key = KEYS[3]
local t = redis.call('TIME')
local now = tonumber(t[1]) + tonumber(t[2]) / 1000000
local function purge_expired()
    local expired = redis.call('ZRANGEBYSCORE', exp_key, '-inf', now)
    for _, member in ipairs(expired) do
        redis.call('HDEL', hash_key, member)
        redis.call('ZREM', lru_key, member)
        redis.call('ZREM', exp_key, member)
    end
end
"""

_BB_SET_LUA = _BB_KEYS_PREAMBLE + """
local field = ARGV[1]
local value = ARGV[2]
local ttl = ARGV[3]
local max_entries = tonumber(ARGV[4]) or 0
purge_expired()
local exists = redis.call('HEXISTS', hash_key, field)
if exists == 0 and max_entries > 0 then
    while redis.call('HLEN', hash_key) >= max_entries do
        local oldest = redis.call('ZRANGE', lru_key, 0, 0)
        if #oldest == 0 then
            break
        end
        local victim = oldest[1]
        redis.call('ZREM', lru_key, victim)
        redis.call('HDEL', hash_key, victim)
        redis.call('ZREM', exp_key, victim)
    end
end
redis.call('HSET', hash_key, field, value)
redis.call('ZADD', lru_key, now, field)
if ttl ~= '' then
    redis.call('ZADD', exp_key, now + tonumber(ttl), field)
else
    redis.call('ZREM', exp_key, field)
end
if max_entries > 0 then
    while redis.call('HLEN', hash_key) > max_entries do
        local oldest = redis.call('ZRANGE', lru_key, 0, 0)
        if #oldest == 0 then
            break
        end
        local victim = oldest[1]
        if victim == field then
            redis.call('ZADD', lru_key, now, field)
            break
        end
        redis.call('ZREM', lru_key, victim)
        redis.call('HDEL', hash_key, victim)
        redis.call('ZREM', exp_key, victim)
    end
end
return 1
"""

_BB_GET_LUA = _BB_KEYS_PREAMBLE + """
local field = ARGV[1]
local exp = redis.call('ZSCORE', exp_key, field)
if exp and tonumber(exp) <= now then
    redis.call('HDEL', hash_key, field)
    redis.call('ZREM', lru_key, field)
    redis.call('ZREM', exp_key, field)
    return false
end
local value = redis.call('HGET', hash_key, field)
if not value then
    redis.call('ZREM', lru_key, field)
    redis.call('ZREM', exp_key, field)
    return false
end
redis.call('ZADD', lru_key, now, field)
return value
"""

_BB_DELETE_LUA = _BB_KEYS_PREAMBLE + """
local field = ARGV[1]
local exp = redis.call('ZSCORE', exp_key, field)
if exp and tonumber(exp) <= now then
    redis.call('HDEL', hash_key, field)
    redis.call('ZREM', lru_key, field)
    redis.call('ZREM', exp_key, field)
    return 0
end
local removed = redis.call('HDEL', hash_key, field)
redis.call('ZREM', lru_key, field)
redis.call('ZREM', exp_key, field)
return removed
"""

_BB_COUNT_LUA = _BB_KEYS_PREAMBLE + """
purge_expired()
return redis.call('HLEN', hash_key)
"""


class RedisBlackboardStore(BlackboardStore):
    """Redis Blackboard 存储（跨进程共享 + Lua 原子 TTL / LRU 淘汰）"""

    def __init__(
            self,
            redis_url: str,
            max_connections: int = 10,
            max_entries: Optional[int] = None,
    ):
        self.redis_url = redis_url
        self.max_connections = max_connections
        self._max_entries = validate_blackboard_max_entries(max_entries)
        self._client: Optional[Any] = None
        self._set_script: Optional[Any] = None
        self._get_script: Optional[Any] = None
        self._delete_script: Optional[Any] = None
        self._count_script: Optional[Any] = None

    async def _get_client(self) -> Any:
        if not HAS_REDIS:
            raise RuntimeError("redis not installed. Run: pip install neotask[memory-redis]")
        if self._client is None:
            self._client = redis_compat.create_client(
                self.redis_url,
                max_connections=self.max_connections,
                decode_responses=True,
            )
        return self._client

    @staticmethod
    def _keys() -> List[str]:
        return [
            redis_key("blackboard"),
            redis_key("blackboard:lru"),
            redis_key("blackboard:exp"),
        ]

    @staticmethod
    def _field(key: str, scope: Optional[str]) -> str:
        validate_blackboard_key(key)
        scope_text = normalize_blackboard_scope(scope)
        return json.dumps([scope_text, key], ensure_ascii=False, separators=(",", ":"))

    async def _scripts(self) -> Tuple[Any, Any, Any, Any]:
        client = await self._get_client()
        if self._set_script is None:
            self._set_script = client.register_script(_BB_SET_LUA)
            self._get_script = client.register_script(_BB_GET_LUA)
            self._delete_script = client.register_script(_BB_DELETE_LUA)
            self._count_script = client.register_script(_BB_COUNT_LUA)
        return (
            self._set_script,
            self._get_script,
            self._delete_script,
            self._count_script,
        )

    async def set(
            self,
            key: str,
            value: Any,
            ttl: Optional[float] = None,
            *,
            scope: Optional[str] = None,
    ) -> bool:
        field = self._field(key, scope)
        payload = json.dumps(value, ensure_ascii=False)
        ttl_arg = "" if ttl is None else repr(float(ttl))
        set_script, _, _, _ = await self._scripts()
        await set_script(
            keys=self._keys(),
            args=[field, payload, ttl_arg, str(self._max_entries or 0)],
        )
        return True

    async def get(self, key: str, *, scope: Optional[str] = None) -> Any:
        field = self._field(key, scope)
        _, get_script, _, _ = await self._scripts()
        raw = await get_script(keys=self._keys(), args=[field])
        if not raw:
            return None
        return json.loads(raw)

    async def delete(self, key: str, *, scope: Optional[str] = None) -> bool:
        field = self._field(key, scope)
        _, _, delete_script, _ = await self._scripts()
        removed = await delete_script(keys=self._keys(), args=[field])
        return bool(removed)

    async def count(self) -> int:
        _, _, _, count_script = await self._scripts()
        total = await count_script(keys=self._keys(), args=[])
        return int(total or 0)

    async def close(self) -> None:
        client = self._client
        self._client = None
        if client is not None:
            await client.close()
