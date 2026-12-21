"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: source.py
@Description: EventStore → OutboundEvent 事件源适配（补齐任务派发元数据）
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/21
"""

from __future__ import annotations

import json
from typing import Any, Mapping, Sequence

from neotask.contracts.helpenx import HELPENX_META_KEY
from neotask.flow.models import OutboundEvent


def _task_data(task: Any) -> Mapping[str, Any]:
    data = getattr(task, "data", None)
    if isinstance(data, Mapping):
        return data
    if isinstance(data, str) and data:
        try:
            parsed = json.loads(data)
        except json.JSONDecodeError:
            return {}
        return parsed if isinstance(parsed, Mapping) else {}
    return {}


def _assignment_metadata(task: Any) -> tuple[str | None, str | None, int | None]:
    meta = _task_data(task).get(HELPENX_META_KEY)
    if not isinstance(meta, Mapping):
        return None, None, None
    execution_id = meta.get("execution_id")
    assignment_id = meta.get("assignment_id")
    generation = meta.get("assignment_generation")
    if not isinstance(execution_id, str) or not execution_id:
        execution_id = None
    if not isinstance(assignment_id, str) or not assignment_id:
        assignment_id = None
    if isinstance(generation, bool) or not isinstance(generation, int) or generation < 1:
        generation = None
    if assignment_id is None or generation is None:
        assignment_id = None
        generation = None
    return execution_id, assignment_id, generation


class TaskEventSource:
    """包装核心 ``EventRepository`` 与任务仓储，输出携带代次元数据的出站事件。"""

    def __init__(
        self,
        event_repo: Any,
        task_repo: Any = None,
        *,
        source_key: str = "core",
    ) -> None:
        if event_repo is None:
            raise ValueError("event_repo is required")
        self._event_repo = event_repo
        self._task_repo = task_repo
        self.source_key = source_key

    async def list_after(self, after_sequence: int, limit: int) -> Sequence[OutboundEvent]:
        if limit <= 0:
            return []
        records = await self._event_repo.list_after(after_sequence, limit)
        if not records:
            return []
        tasks_by_id: dict[str, Any] = {}
        if self._task_repo is not None:
            task_ids = list(dict.fromkeys(record.task_id for record in records))
            try:
                tasks = await self._task_repo.get_many(task_ids)
            except Exception:
                tasks = []
            for task_id, task in zip(task_ids, tasks):
                if task is not None:
                    tasks_by_id[task_id] = task
        events: list[OutboundEvent] = []
        for record in records:
            events.append(self._to_outbound(record, tasks_by_id.get(record.task_id)))
        return events

    async def get(self, event_id: str) -> OutboundEvent | None:
        getter = getattr(self._event_repo, "get", None)
        if not callable(getter):
            return None
        record = await getter(event_id)
        if record is None:
            return None
        task = None
        if self._task_repo is not None:
            try:
                task = await self._task_repo.get(record.task_id)
            except Exception:
                task = None
        return self._to_outbound(record, task)

    async def latest_sequence(self) -> int:
        return int(await self._event_repo.latest_sequence())

    @staticmethod
    def _to_outbound(record: Any, task: Any) -> OutboundEvent:
        execution_id, assignment_id, generation = _assignment_metadata(task)
        node_id = str(getattr(record, "node_id", "") or "")
        if not node_id and task is not None:
            node_id = str(getattr(task, "node_id", "") or "")
        return OutboundEvent(
            event_id=str(record.event_id),
            sequence=int(record.sequence),
            event_type=str(record.event_type),
            task_id=str(record.task_id),
            data=getattr(record, "data", None),
            timestamp=float(record.timestamp),
            node_id=node_id,
            schema_version=int(getattr(record, "schema_version", 1) or 1),
            execution_id=execution_id,
            assignment_id=assignment_id,
            assignment_generation=generation,
        )
