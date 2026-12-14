"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_multiprocess_config.py
@Description: v1.9 多进程角色开关、停机范围与 draining 配置
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/13
"""

import pytest

from neotask import TaskPool, TaskPoolConfig
from neotask.api.task_scheduler import TaskScheduler
from neotask.models.config import SchedulerConfig


def test_drain_scope_validation():
    with pytest.raises(ValueError):
        TaskPoolConfig(shutdown_drain_scope="bad")
    with pytest.raises(ValueError):
        SchedulerConfig(shutdown_drain_scope="bad")


def test_scheduler_forwards_role_flags_to_pool():
    config = SchedulerConfig(
        maintenance_enabled=False,
        event_dispatcher_enabled=False,
        startup_recovery_enabled=False,
        shutdown_drain_scope="local",
    )
    scheduler = TaskScheduler(lambda data: None, config=config)
    pool_config = scheduler._pool._config
    assert pool_config.maintenance_enabled is False
    assert pool_config.event_dispatcher_enabled is False
    assert pool_config.startup_recovery_enabled is False
    assert pool_config.shutdown_drain_scope == "local"


def test_worker_role_skips_maintenance_loops():
    config = TaskPoolConfig.memory()
    config.maintenance_enabled = False
    config.enable_terminal_cleanup = True
    config.waiting_scan_interval = 30
    pool = TaskPool(lambda data: None, config)
    pool.start()
    try:
        assert pool._cleanup_task is None
        assert pool._waiting_scan_task is None
        assert pool._event_prune_task is None
    finally:
        pool.shutdown()


def test_local_shutdown_does_not_wait_for_shared_queue():
    config = TaskPoolConfig.memory()
    config.shutdown_drain_scope = "local"
    pool = TaskPool(lambda data: None, config)
    pool.start()
    called = False
    original = pool._queue_scheduler.wait_until_empty

    async def spy(*args, **kwargs):
        nonlocal called
        called = True
        return await original(*args, **kwargs)

    pool._queue_scheduler.wait_until_empty = spy
    pool.shutdown(graceful=True, timeout=1)
    assert called is False
