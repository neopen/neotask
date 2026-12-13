"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: prometheus.py
@Description: Prometheus 文本导出与 FastAPI 端点集成
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/11/30
"""

import math
from collections.abc import Mapping
from numbers import Real
from typing import Any, Dict, Tuple

__all__ = ["MetricsExporter"]

_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8"

# 快照值均为瞬时观测量，因此统一导出为 gauge。
_METRIC_SPECS: Tuple[Tuple[str, str, str], ...] = (
    ("neotask_pending", "pending", "Current number of pending tasks"),
    ("neotask_running", "running", "Current number of running tasks"),
    ("neotask_waiting", "waiting", "Current number of tasks waiting for a signal"),
    ("neotask_completed", "completed", "Number of completed tasks in the current snapshot"),
    ("neotask_failed", "failed", "Number of failed tasks in the current snapshot"),
    ("neotask_cancelled", "cancelled", "Number of cancelled tasks in the current snapshot"),
    ("neotask_queue_size", "queue_size", "Current number of tasks waiting in the queue"),
    ("neotask_active_workers", "active_workers", "Current number of active workers"),
    (
        "neotask_worker_concurrency",
        "worker_concurrency",
        "Configured maximum number of concurrent workers",
    ),
    ("neotask_retry_queue_size", "retry_queue_size", "Current number of tasks waiting to retry"),
    ("neotask_success_rate", "success_rate", "Task success rate"),
    (
        "neotask_oldest_pending_age_seconds",
        "oldest_pending_age_seconds",
        "Age of the oldest pending task in seconds",
    ),
    ("neotask_storage_healthy", "storage_healthy", "Whether the storage backend is healthy"),
    (
        "neotask_unenqueued_pending",
        "unenqueued_pending",
        "Number of pending tasks that have not been enqueued",
    ),
)


def _escape_label(value: Any) -> str:
    """转义 Prometheus 标签值中的反斜杠、双引号和换行。"""
    if value is None:
        return ""
    if hasattr(value, "value"):
        value = value.value
    return str(value).replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _format_number(value: Any) -> str:
    """输出 Prometheus 数值字面量；不可用值统一输出 NaN。"""
    if value is None:
        return "NaN"
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, float):
        if math.isnan(value):
            return "NaN"
        if math.isinf(value):
            return "+Inf" if value > 0 else "-Inf"
        return repr(value)
    return "NaN"


def _queue_size(snapshot: Mapping) -> Any:
    """优先使用显式队列大小，否则聚合轻量快照中的优先级队列深度。"""
    explicit_size = snapshot.get("queue_size")
    if explicit_size is not None:
        return explicit_size

    depth = snapshot.get("queue_depth_by_priority")
    if depth is None:
        return None
    if not isinstance(depth, Mapping):
        return None

    total: Any = 0
    for count in depth.values():
        if isinstance(count, bool) or not isinstance(count, Real):
            return None
        total += count
    return total


def _queue_depth(snapshot: Mapping, priority: int) -> Any:
    """读取单个优先级队列深度；快照未提供该维度时返回 None。"""
    depth = snapshot.get("queue_depth_by_priority")
    if not isinstance(depth, Mapping):
        return None
    value = depth.get(priority, depth.get(str(priority), 0))
    if isinstance(value, bool) or not isinstance(value, Real):
        return None
    return value


def _group_counts(snapshot: Mapping, key: str) -> Dict[str, Any]:
    """读取按分组拆分的指标；快照未提供时返回空字典。"""
    value = snapshot.get(key)
    if not isinstance(value, Mapping):
        return {}
    return {str(group): count for group, count in value.items()}


def _success_rate(snapshot: Mapping) -> Any:
    """兼容尚未直接提供 success_rate 的旧版轻量快照。"""
    if "success_rate" in snapshot:
        return snapshot["success_rate"]

    completed = snapshot.get("completed")
    failed = snapshot.get("failed")
    if (
        isinstance(completed, bool)
        or isinstance(failed, bool)
        or not isinstance(completed, Real)
        or not isinstance(failed, Real)
    ):
        return None

    finished = completed + failed
    if finished == 0:
        return 1.0
    return completed / finished


def _event_metric_lines(snapshot: Mapping, labels: str) -> list:
    """渲染持久化事件指标：水位、消费者 lag、死信与投递计数。"""
    event = snapshot.get("event_store")
    if not isinstance(event, Mapping) or not event.get("enabled"):
        return []

    lines: list = []

    def gauge_block(
        name: str,
        help_text: str,
        samples: list,
    ) -> None:
        samples = [sample for sample in samples if sample[0] is not None]
        if not samples:
            return
        lines.extend([f"# HELP {name} {help_text}", f"# TYPE {name} gauge"])
        for value, extra in samples:
            lines.append(
                f"{name}{{{labels}{extra}}} {_format_number(value)}"
            )

    gauge_block(
        "neotask_event_latest_sequence",
        "Latest persisted event sequence",
        [(event.get("latest_sequence"), "")],
    )
    gauge_block(
        "neotask_event_dead_letters",
        "Current number of persisted event dead letters",
        [(event.get("dead_letter_count"), "")],
    )
    lag = event.get("consumer_lag")
    if isinstance(lag, Mapping):
        gauge_block(
            "neotask_event_consumer_lag",
            "Persisted event consumer lag",
            [
                (value, f',consumer="{_escape_label(consumer)}"')
                for consumer, value in lag.items()
            ],
        )

    pruned = event.get("pruned_total")
    if pruned is not None:
        lines.extend([
            "# HELP neotask_event_pruned_total Total number of pruned events",
            "# TYPE neotask_event_pruned_total counter",
            f"neotask_event_pruned_total{{{labels}}} {_format_number(pruned)}",
        ])

    delivery = event.get("delivery")
    if isinstance(delivery, Mapping):
        lines.extend([
            "# HELP neotask_event_delivery_total Event delivery outcomes",
            "# TYPE neotask_event_delivery_total counter",
        ])
        for result, value in delivery.items():
            lines.append(
                f'neotask_event_delivery_total{{{labels},'
                f'result="{_escape_label(result)}"}} {_format_number(value)}'
            )
    return lines


def _internal_requeue_lines(snapshot: Mapping, labels: str) -> list:
    """渲染系统内部重排队计数器（按 signal/timeout/recovery 区分）。"""
    requeues = snapshot.get("internal_requeues")
    if not isinstance(requeues, Mapping):
        return []
    lines = [
        "# HELP neotask_internal_requeues_total "
        "Total number of system-internal requeues by source",
        "# TYPE neotask_internal_requeues_total counter",
    ]
    for source, count in requeues.items():
        lines.append(
            f'neotask_internal_requeues_total{{{labels},'
            f'source="{_escape_label(source)}"}} {_format_number(count)}'
        )
    return lines


def _lock_metric_lines(snapshot: Mapping, labels: str) -> list:
    """渲染锁可靠性计数器。

    ``lock_renew_fail_total`` 带 ``reason`` 标签（transient / missing /
    mismatch）；其余为无标签计数器。快照缺少锁指标时返回空列表。
    """
    lock = snapshot.get("lock_metrics")
    if not isinstance(lock, Mapping):
        return []

    lines = []
    renew_fail = lock.get("renew_fail")
    if isinstance(renew_fail, Mapping):
        lines.append(
            "# HELP neotask_lock_renew_fail_total "
            "Total number of lock renewal failures by reason"
        )
        lines.append("# TYPE neotask_lock_renew_fail_total counter")
        for reason, count in renew_fail.items():
            lines.append(
                f'neotask_lock_renew_fail_total{{{labels},'
                f'reason="{_escape_label(reason)}"}} {_format_number(count)}'
            )

    counter_specs = (
        (
            "neotask_lock_regrab_total",
            "regrab_total",
            "Total number of expired locks safely re-acquired",
        ),
        (
            "neotask_lock_lost_total",
            "lost_total",
            "Total number of confirmed lock losses",
        ),
        (
            "neotask_lock_lost_uncertain_total",
            "lost_uncertain_total",
            "Total number of uncertain lock losses",
        ),
        (
            "neotask_lock_stale_fence_total",
            "stale_fence_total",
            "Total number of writes rejected by a stale fencing token",
        ),
    )
    for name, key, help_text in counter_specs:
        if key not in lock:
            continue
        lines.append(f"# HELP {name} {help_text}")
        lines.append(f"# TYPE {name} counter")
        lines.append(
            f"{name}{{{labels}}} {_format_number(lock.get(key))}"
        )
    return lines


class MetricsExporter:
    """将 TaskPool 或 TaskScheduler 的轻量指标快照导出为 Prometheus 文本。

    导出器自身不启动 HTTP 服务，也不维护线程或端口。``attach()`` 仅用于把
    GET 端点注册到调用方已经拥有的 FastAPI 应用。
    """

    def __init__(self, scheduler_or_pool: Any) -> None:
        self._scheduler_or_pool = scheduler_or_pool
        if not any(
            callable(getattr(scheduler_or_pool, method, None))
            for method in ("get_metrics", "get_metrics_async")
        ):
            raise TypeError("scheduler_or_pool must provide get_metrics() or get_metrics_async()")

    def _render_snapshot(self, snapshot: Mapping) -> str:
        if not isinstance(snapshot, Mapping):
            raise TypeError("metrics snapshot must be a mapping")

        values: Dict[str, Any] = dict(snapshot)
        values["queue_size"] = _queue_size(snapshot)
        values["success_rate"] = _success_rate(snapshot)
        # 旧版快照没有该字段；按约定视为没有未入队任务。显式 None 仍表示未知。
        values["unenqueued_pending"] = snapshot.get("unenqueued_pending", 0)

        labels = (
            f'node_id="{_escape_label(snapshot.get("node_id"))}",'
            f'storage_backend="{_escape_label(snapshot.get("storage_backend"))}"'
        )
        lines = []
        for name, key, help_text in _METRIC_SPECS:
            lines.append(f"# HELP {name} {help_text}")
            lines.append(f"# TYPE {name} gauge")
            lines.append(f"{name}{{{labels}}} {_format_number(values.get(key))}")

        lines.append("# HELP neotask_queue_depth Number of queued tasks by priority")
        lines.append("# TYPE neotask_queue_depth gauge")
        for priority in range(4):
            lines.append(
                f"neotask_queue_depth{{{labels},priority=\"{priority}\"}} "
                f"{_format_number(_queue_depth(snapshot, priority))}"
            )
        lines.append(
            f'neotask_queue_depth{{{labels},priority="system"}} '
            f'{_format_number(_queue_depth(snapshot, "system"))}'
        )

        group_specs = (
            (
                "neotask_group_running",
                "group_running",
                "gauge",
                "Current number of running tasks by group",
            ),
            (
                "neotask_group_deferrals_total",
                "group_deferrals",
                "counter",
                "Total number of group rate-limit deferrals by group",
            ),
        )
        for name, key, metric_type, help_text in group_specs:
            lines.append(f"# HELP {name} {help_text}")
            lines.append(f"# TYPE {name} {metric_type}")
            for group, count in _group_counts(snapshot, key).items():
                lines.append(
                    f'{name}{{{labels},group="{_escape_label(group)}"}} '
                    f"{_format_number(count)}"
                )

        lines.extend(_event_metric_lines(snapshot, labels))
        lines.extend(_lock_metric_lines(snapshot, labels))
        lines.extend(_internal_requeue_lines(snapshot, labels))
        return "\n".join(lines) + "\n"

    def render(self) -> str:
        """同步读取 ``get_metrics()`` 快照并返回 Prometheus 文本。"""
        get_metrics = getattr(self._scheduler_or_pool, "get_metrics", None)
        if not callable(get_metrics):
            raise TypeError("scheduler_or_pool does not provide get_metrics()")
        return self._render_snapshot(get_metrics())

    async def render_async(self) -> str:
        """异步读取 ``get_metrics_async()`` 快照并返回 Prometheus 文本。"""
        get_metrics_async = getattr(self._scheduler_or_pool, "get_metrics_async", None)
        if not callable(get_metrics_async):
            raise TypeError("scheduler_or_pool does not provide get_metrics_async()")
        snapshot = await get_metrics_async()
        return self._render_snapshot(snapshot)

    def attach(self, app: Any, path: str = "/metrics") -> None:
        """在已有 FastAPI 应用上注册返回原始 Prometheus 文本的 GET 端点。"""
        try:
            from fastapi.responses import PlainTextResponse
        except ImportError as exc:
            raise ImportError(
                "FastAPI metrics endpoints require the metrics extra: pip install 'neotask[metrics]'"
            ) from exc

        if not callable(getattr(app, "add_api_route", None)):
            raise TypeError("app must be a FastAPI application")

        async def metrics_endpoint() -> Any:
            return PlainTextResponse(await self.render_async(), media_type=_CONTENT_TYPE)

        app.add_api_route(
            path,
            metrics_endpoint,
            methods=["GET"],
            response_class=PlainTextResponse,
            name="neotask_metrics",
        )
