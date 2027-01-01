"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: query.py
@Description: v1.7 结构化任务查询模型
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/9
"""

from dataclasses import dataclass
from typing import Any, Dict, List, Mapping, Optional, Sequence, Union

from neotask.common.exceptions import UnsupportedQueryError
from neotask.models.idempotency import canonical_json
from neotask.models.task import Task, TaskStatus

#: 单次查询返回上限
QUERY_LIMIT_MAX = 1000
#: 单次批量清理上限
PURGE_MAX_TASKS = 1000


@dataclass
class TaskQuery:
    """有限 AND 组合条件；``metadata`` 只允许白名单键的等值匹配。"""

    task_type: Optional[str] = None
    batch_id: Optional[str] = None
    tags: Optional[Sequence[str]] = None
    status: Optional[Sequence[Union[str, TaskStatus]]] = None
    task_group: Optional[str] = None
    metadata: Optional[Mapping[str, Any]] = None
    session_id: Optional[str] = None
    agent_id: Optional[str] = None
    agent_version: Optional[str] = None

    def normalized_tags(self) -> List[str]:
        seen: Dict[str, None] = {}
        for tag in self.tags or ():
            text = str(tag)
            seen.setdefault(text, None)
        return list(seen)

    def normalized_statuses(self) -> Optional[List[str]]:
        if self.status is None:
            return None
        return [TaskStatus.from_value(item).value for item in self.status]

    def normalized_metadata(self) -> Dict[str, Any]:
        return dict(self.metadata or {})

    def validate_metadata_keys(self, indexed_keys: Sequence[str]) -> None:
        """未登记索引的 metadata 键直接拒绝，不静默退化为全表扫描。"""
        allowed = set(indexed_keys or ())
        for key in self.normalized_metadata():
            if key not in allowed:
                raise UnsupportedQueryError(key)

    def matches(self, task: Task) -> bool:
        """内存/默认后端的过滤语义；存储后端的索引实现须保持一致。"""
        if self.task_type is not None and task.task_type != self.task_type:
            return False
        if self.batch_id is not None and task.batch_id != self.batch_id:
            return False
        if self.session_id is not None and task.session_id != self.session_id:
            return False
        if self.agent_id is not None and task.agent_id != self.agent_id:
            return False
        if self.agent_version is not None and task.agent_version != self.agent_version:
            return False
        if self.task_group is not None and task.group != self.task_group:
            return False
        statuses = self.normalized_statuses()
        if statuses is not None and task.status.value not in statuses:
            return False
        tags = set(task.tags or ())
        if not all(tag in tags for tag in self.normalized_tags()):
            return False
        for key, expected in self.normalized_metadata().items():
            if key not in (task.metadata or {}):
                return False
            if canonical_json(task.metadata.get(key)) != canonical_json(expected):
                return False
        return True

    def is_empty(self) -> bool:
        return not (
            self.task_type is not None
            or self.batch_id is not None
            or self.tags
            or self.status is not None
            or self.task_group is not None
            or self.metadata
            or self.session_id is not None
            or self.agent_id is not None
            or self.agent_version is not None
        )


def normalize_limit(limit: int) -> int:
    """把 limit 收敛到 1..QUERY_LIMIT_MAX"""
    try:
        value = int(limit)
    except (TypeError, ValueError):
        value = 100
    return max(1, min(QUERY_LIMIT_MAX, value))


def normalize_offset(offset: int) -> int:
    try:
        return max(0, int(offset))
    except (TypeError, ValueError):
        return 0
