"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: exceptions.py
@Description: 异常定义
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/1 19:02
"""
from typing import Optional


class TaskSchedulerError(Exception):
    """Base exception for task scheduler."""
    pass


class NeoTaskError(TaskSchedulerError):
    """能力级错误基类。

    用于「当前后端/配置不支持某特性」这类可预期失败；调用方据此决定降级
    或换后端，而不是把它当成任务执行失败。
    """
    pass


class UnsupportedFeatureError(NeoTaskError):
    """后端或运行配置不支持请求的能力

    Args:
        feature: 能力名，如 ``checkpoint`` / ``blackboard``
        backend: 后端名，如 ``redis`` / ``sqlite``
    """

    def __init__(self, feature: str, backend: str):
        super().__init__(
            f"{feature} is not supported by the '{backend}' backend"
        )
        self.feature = feature
        self.backend = backend


class TaskNotFoundError(TaskSchedulerError):
    """Raised when task is not found."""

    def __init__(self, task_id: str):
        super().__init__(f"Task not found: {task_id}")
        self.task_id = task_id

class TaskError(TaskSchedulerError):
    def __init__(self, task_id: str):
        super().__init__(f"Task Error: {task_id}")
        self.task_id = task_id

class TaskAlreadyExistsError(TaskSchedulerError):
    """Raised when task already exists."""

    def __init__(self, task_id: str):
        super().__init__(f"Task already exists: {task_id}")
        self.task_id = task_id


class TaskFailedError(TaskSchedulerError):
    """等待任务结果时任务以 ``failed`` 终态结束。

    Attributes:
        task_id: 任务 ID
        error_info: 结构化错误信息（``Task.error_info``，可能为 None）
        failure_reason: 失败原因分类（``Task.failure_reason``，可能为 None）
    """

    def __init__(
            self,
            task_id: str,
            message: Optional[str] = None,
            *,
            error_info: Optional[dict] = None,
            failure_reason: Optional[str] = None,
    ):
        super().__init__(message or "Task failed")
        self.task_id = task_id
        self.error_info = error_info
        self.failure_reason = failure_reason


class TaskCancelledError(TaskSchedulerError):
    """等待任务结果时任务被取消。"""

    def __init__(self, task_id: str, message: str = "Task was cancelled"):
        super().__init__(message)
        self.task_id = task_id


class NonRetryableError(Exception):
    """任务处理函数抛出的不可重试异常（v1.13 C3）。

    Worker 捕获后直接以 ``error_info.code="NON_RETRYABLE_ERROR"``
    （``retryable=False``）终结任务：不进入自动重试、不投递死信，也不消耗
    ``retry_count``。适用于输入校验失败、内容策略拒绝等重试无意义的场景。
    """

    code = "NON_RETRYABLE_ERROR"


class InvalidPriorityError(TaskSchedulerError, ValueError):
    """公开入口收到非法优先级（系统保留带不对用户开放）。"""

    def __init__(self, priority: object):
        super().__init__(
            f"Invalid task priority {priority!r}: allowed 0..3 "
            "(system priorities are internal only)"
        )
        self.priority = priority
        self.allowed = (0, 1, 2, 3)


class UnknownGroupError(ValueError):
    """提交了未登记的 ``group`` 且配置了 ``strict_groups=True``"""

    def __init__(self, group: str):
        super().__init__(
            f"Unknown task group '{group}': register it in group_limits "
            "or set group_limit_default"
        )
        self.group = group


class QueueFullError(TaskSchedulerError):
    """Raised when queue is full."""

    def __init__(self, queue_size: int):
        super().__init__(f"Queue is full (max: {queue_size})")
        self.queue_size = queue_size


class EventStoreFullError(TaskSchedulerError):
    """持久化事件达到容量上限（总量、单任务或死信）。

    Args:
        reason: ``"total"`` / ``"task"`` / ``"dead_letter"``
        limit: 触发的上限值
        task_id: 单任务超限时的任务 ID
        consumer: 死信超限时的消费者名
    """

    def __init__(
            self,
            reason: str,
            limit: int,
            *,
            task_id: Optional[str] = None,
            consumer: Optional[str] = None,
    ):
        if reason == "task" and task_id:
            message = f"Event store for task {task_id} is full (max: {limit})"
        elif reason == "dead_letter":
            scope = f" for consumer {consumer}" if consumer else ""
            message = f"Event dead letter store{scope} is full (max: {limit})"
        else:
            message = f"Event store is full (max: {limit})"
        super().__init__(message)
        self.reason = reason
        self.limit = limit
        self.task_id = task_id
        self.consumer = consumer


class EventCursorExpiredError(TaskSchedulerError):
    """事件游标落在已清理区间。

    Args:
        cursor: 调用方请求的 ``after_sequence``
        oldest_sequence: 当前最早可能仍可读取的序号（仅作提示）
        last_pruned_sequence: 已清理水位；游标小于它即过期
        task_id: 单任务查询时的任务 ID
    """

    def __init__(
            self,
            cursor: int,
            oldest_sequence: int,
            *,
            last_pruned_sequence: Optional[int] = None,
            task_id: Optional[str] = None,
    ):
        scope = f" for task {task_id}" if task_id else ""
        detail = (
            f"; last pruned sequence: {last_pruned_sequence}"
            if last_pruned_sequence is not None else ""
        )
        super().__init__(
            f"Event cursor {cursor} has expired{scope} "
            f"(oldest available sequence: {oldest_sequence}{detail})"
        )
        self.cursor = cursor
        self.oldest_sequence = oldest_sequence
        self.last_pruned_sequence = last_pruned_sequence
        self.task_id = task_id


class BatchSubmitError(TaskSchedulerError):
    """批量提交失败（默认全有或全无语义）

    只要任意一条任务创建或入队失败，整批任务都不会保留，已写入的任务
    会在抛出前回滚。``index`` 为失败任务在下发批次中的位置，``cause``
    为底层异常（序列化失败、存储不可写等）。
    """

    def __init__(self, message: str, index: int = -1, cause: Optional[BaseException] = None):
        super().__init__(message)
        self.index = index
        self.cause = cause


class TimeoutError(TaskSchedulerError):
    """Raised when wait operation times out."""

    def __init__(self, task_id: str, timeout: float):
        super().__init__(f"Timeout waiting for task {task_id} after {timeout}s")
        self.task_id = task_id
        self.timeout = timeout


class WaitAllTimeoutError(TaskSchedulerError):
    """``wait_all`` 超过共享截止时间（v1.7）。

    Args:
        results: 与输入顺序一致的结果列表；未结束的位置为 None
        timed_out: 仍未结束的 task_id 列表
        timeout: 本次共享截止时间
    """

    def __init__(
            self,
            results: list,
            timed_out: list,
            timeout: Optional[float],
    ):
        super().__init__(
            f"wait_all timed out after {timeout}s; "
            f"{len(timed_out)} task(s) still pending"
        )
        self.results = results
        self.timed_out = timed_out
        self.timeout = timeout
        self.code = "WAIT_ALL_TIMEOUT"


class WaitAnyTimeoutError(TaskSchedulerError):
    """``wait_any`` 超过共享截止时间仍无终态任务（v1.12）。

    Args:
        timed_out: 仍未结束的 task_id 列表（输入顺序、去重）
        timeout: 本次共享截止时间
    """

    def __init__(
            self,
            timed_out: list,
            timeout: Optional[float],
    ):
        super().__init__(
            f"wait_any timed out after {timeout}s; "
            f"{len(timed_out)} task(s) still pending"
        )
        self.timed_out = timed_out
        self.timeout = timeout
        self.code = "WAIT_ANY_TIMEOUT"


class WaitStreamTimeoutError(TaskSchedulerError):
    """流式结果回收（``iter_results_async`` / ``as_completed``）超过共享截止时间（v1.13）。

    Args:
        completed: 超时前已产出的结果视图数量
        timed_out: 仍未结束且存在的唯一 task_id 列表（输入顺序）
        timeout: 本次共享截止时间
    """

    def __init__(
            self,
            completed: int,
            timed_out: list,
            timeout: Optional[float],
    ):
        super().__init__(
            f"stream results timed out after {timeout}s; "
            f"{completed} completed, {len(timed_out)} task(s) still pending"
        )
        self.completed = completed
        self.timed_out = timed_out
        self.timeout = timeout
        self.code = "WAIT_STREAM_TIMEOUT"


class ParentTaskNotFoundError(TaskSchedulerError):
    """依赖父任务不存在（v1.11）

    ``parent_trigger="success"`` 提交时父任务在共享存储中不可见。
    """

    def __init__(self, parent_task_id: str):
        super().__init__(f"Parent task not found: {parent_task_id}")
        self.parent_task_id = parent_task_id
        self.code = "PARENT_NOT_FOUND"


class ParentTaskNotSuccessError(TaskSchedulerError):
    """依赖父任务已是失败/取消终态（v1.11）

    子任务不会被创建，调用方需先处理父任务或改走独立任务。
    """

    def __init__(self, parent_task_id: str, parent_status: str):
        super().__init__(
            f"Parent task {parent_task_id} is in terminal status "
            f"'{parent_status}', cannot submit a success-triggered child"
        )
        self.parent_task_id = parent_task_id
        self.parent_status = parent_status
        self.code = "PARENT_NOT_SUCCESS"


class InvalidTaskFieldError(ValueError):
    """提交字段非法或超限（v1.7）。

    Args:
        field: 字段名，如 ``task_type`` / ``tags`` / ``idempotency_key``
        message: 具体原因
        code: 稳定错误码，缺省为 ``INVALID_TASK_FIELD``
    """

    def __init__(
            self,
            field: str,
            message: str,
            *,
            code: str = "INVALID_TASK_FIELD",
    ):
        super().__init__(f"Invalid {field}: {message}")
        self.field = field
        self.code = code


class IdempotencyConflictError(TaskSchedulerError):
    """同一幂等键对应不同提交参数（v1.7）。

    Args:
        idempotency_key: 发生冲突的幂等键
        existing_task_id: 首次提交创建的任务 ID
        existing_digest: 首次提交的参数摘要
        request_digest: 本次提交的参数摘要
    """

    def __init__(
            self,
            idempotency_key: str,
            existing_task_id: str,
            existing_digest: str,
            request_digest: str,
    ):
        super().__init__(
            f"Idempotency key '{idempotency_key}' was already used with "
            f"different parameters (task: {existing_task_id})"
        )
        self.idempotency_key = idempotency_key
        self.existing_task_id = existing_task_id
        self.existing_digest = existing_digest
        self.request_digest = request_digest
        self.code = "IDEMPOTENCY_CONFLICT"


class UnsupportedQueryError(TaskSchedulerError):
    """查询使用了未登记索引的字段（v1.7）。

    当前只对 ``metadata`` 键触发：任意 JSON 可存储读取，但只有
    ``metadata_index_keys`` 中登记的键承诺索引查询，不静默全表扫描。
    """

    def __init__(self, field_key: str):
        super().__init__(
            f"Query on metadata key '{field_key}' is not indexed; "
            "register it in metadata_index_keys"
        )
        self.field_key = field_key
        self.code = "QUERY_FIELD_UNSUPPORTED"
