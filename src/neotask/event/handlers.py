"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: handlers.py
@Description: 事件处理器 - 内置事件处理器
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""

from typing import Dict, Any, Optional

from neotask.common.constants import EventType
from neotask.common.logger import error
from neotask.event.bus import TaskEvent, EventBus
from neotask.models.task import TaskPriority


class MetricsHandler:
    """指标事件处理器"""

    def __init__(self, metrics_collector):
        self._metrics = metrics_collector

    async def handle(self, event: TaskEvent) -> None:
        """处理事件

        MetricsCollector 的记录方法都是协程，必须 await，否则指标不会被写入。
        """
        data = event.data if isinstance(event.data, dict) else {}

        if event.event_type == EventType.CREATED:
            await self._metrics.record_task_submit(
                event.task_id, data.get("priority", TaskPriority.NORMAL.value)
            )
        elif event.event_type == EventType.STARTED:
            await self._metrics.record_task_start(event.task_id)
        elif event.event_type == EventType.COMPLETED:
            await self._metrics.record_task_complete(event.task_id)
        elif event.event_type == EventType.FAILED:
            await self._metrics.record_task_failed(event.task_id)
        elif event.event_type == EventType.CANCELLED:
            await self._metrics.record_task_cancelled(event.task_id)
        elif event.event_type == EventType.RETRY:
            await self._metrics.record_task_retry(
                event.task_id, data.get("retry_count", 1)
            )


class PersistenceHandler:
    """持久化事件处理器"""

    def __init__(self, storage):
        self._storage = storage

    async def handle(self, event: TaskEvent) -> None:
        """处理事件"""
        # 将重要事件持久化到存储
        event_data = event.to_dict()
        await self._storage.save_event(event_data)


class NotificationHandler:
    """通知事件处理器"""

    def __init__(self, notifiers: Dict[str, Any]):
        self._notifiers = notifiers

    async def handle(self, event: TaskEvent) -> None:
        """处理事件"""
        # 根据事件类型发送通知
        if event.event_type in [EventType.FAILED, EventType.COMPLETED]:
            for name, notifier in self._notifiers.items():
                try:
                    await notifier.send(event)
                except Exception as e:
                    error(f"Failed to send notification via {name}: {e}")


def setup_default_handlers(
        event_bus: EventBus,
        metrics_collector=None,
        storage=None,
        notifiers: Optional[Dict[str, Any]] = None
) -> None:
    """设置默认事件处理器"""

    # 指标处理器：只关心生命周期事件，按类型订阅，避免高频事件的全局空跑
    if metrics_collector:
        metrics_handler = MetricsHandler(metrics_collector)
        for event_type in (
            EventType.CREATED,
            EventType.STARTED,
            EventType.COMPLETED,
            EventType.FAILED,
            EventType.CANCELLED,
            EventType.RETRY,
        ):
            event_bus.subscribe(event_type, metrics_handler.handle)

    # 持久化处理器
    if storage:
        persistence_handler = PersistenceHandler(storage)
        event_bus.subscribe(EventType.CREATED, persistence_handler.handle)
        event_bus.subscribe(EventType.COMPLETED, persistence_handler.handle)
        event_bus.subscribe(EventType.FAILED, persistence_handler.handle)

    # 通知处理器
    if notifiers:
        notification_handler = NotificationHandler(notifiers)
        event_bus.subscribe(EventType.FAILED, notification_handler.handle)
        if notifiers.get("on_complete"):
            event_bus.subscribe(EventType.COMPLETED, notification_handler.handle)
