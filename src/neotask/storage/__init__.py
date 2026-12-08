"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: __init__.py
@Description: Storage module exports.
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/4/8 00:00
"""

from neotask.storage.base import EventRepository, TaskRepository, QueueRepository
from neotask.storage.memory import (
    MemoryEventRepository,
    MemoryTaskRepository,
    MemoryQueueRepository,
)
from neotask.storage.redis import (
    RedisEventRepository,
    RedisTaskRepository,
    RedisQueueRepository,
)
from neotask.storage.sqlite import (
    SQLiteEventRepository,
    SQLiteTaskRepository,
    SQLiteQueueRepository,
)
from neotask.storage.factory import StorageFactory, RepositoryFactory
from neotask.storage.periodic import (
    PeriodicStore,
    MemoryPeriodicStore,
    SQLitePeriodicStore,
    RedisPeriodicStore,
    create_periodic_store,
)

__all__ = [
    "TaskRepository",
    "QueueRepository",
    "EventRepository",
    "MemoryTaskRepository",
    "MemoryQueueRepository",
    "MemoryEventRepository",
    "RedisTaskRepository",
    "RedisQueueRepository",
    "RedisEventRepository",
    "SQLiteTaskRepository",
    "SQLiteQueueRepository",
    "SQLiteEventRepository",
    "StorageFactory",
    "RepositoryFactory",
    "PeriodicStore",
    "MemoryPeriodicStore",
    "SQLitePeriodicStore",
    "RedisPeriodicStore",
    "create_periodic_store",
]