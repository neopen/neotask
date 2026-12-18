"""v1.12 生产配置预设测试。"""

import dataclasses
import os
import socket

import pytest

from neotask.models.config import (
    EventStoreConfig,
    SchedulerConfig,
    StorageType,
    TaskPoolConfig,
)


class TestTaskPoolConfigProduction:
    def test_sqlite_preset_snapshot(self):
        cfg = TaskPoolConfig.production("sqlite", sqlite_path="/tmp/nt.db")
        assert cfg.storage_type is StorageType.SQLITE
        assert cfg.sqlite_path == "/tmp/nt.db"
        assert cfg.redis_url is None
        assert cfg.lock_type == "memory"
        assert cfg.persist_queue is True
        assert cfg.event_store == EventStoreConfig()
        assert cfg.event_store.enabled is False
        assert cfg.running_persist_delay == 0.0
        assert cfg.enable_metrics is True
        assert cfg.enable_health_check is True
        assert cfg.enable_terminal_cleanup is True
        assert cfg.enable_dead_letter is True
        assert cfg.enable_reclaimer is True
        assert cfg.enable_heartbeat is True
        assert cfg.enable_checkpoint is True
        assert cfg.startup_recovery_enabled is True

    def test_redis_preset_enables_redis_lock(self):
        cfg = TaskPoolConfig.production("redis", redis_url="redis://127.0.0.1:6379/1")
        assert cfg.storage_type is StorageType.REDIS
        assert cfg.redis_url == "redis://127.0.0.1:6379/1"
        assert cfg.lock_type == "redis"

    def test_accepts_storage_type_member(self):
        cfg = TaskPoolConfig.production(StorageType.SQLITE, sqlite_path="/tmp/nt-enum.db")
        assert cfg.storage_type is StorageType.SQLITE
        assert cfg.sqlite_path == "/tmp/nt-enum.db"

    def test_node_id_override_and_auto_derivation(self):
        named = TaskPoolConfig.production("sqlite", sqlite_path="/tmp/nt.db", node_id="node-a")
        assert named.node_id == "node-a"

        auto = TaskPoolConfig.production("sqlite", sqlite_path="/tmp/nt.db")
        assert auto.node_id == f"{socket.gethostname()}-{os.getpid()}"

    def test_durable_events_enables_event_store(self):
        cfg = TaskPoolConfig.production("sqlite", sqlite_path="/tmp/nt.db", durable_events=True)
        assert cfg.event_store.enabled is True
        assert cfg.running_persist_delay == 0.0

    def test_durable_events_false_keeps_store_disabled(self):
        cfg = TaskPoolConfig.production(
            "redis", redis_url="redis://127.0.0.1:6379/1", durable_events=False
        )
        assert cfg.event_store == EventStoreConfig()
        assert cfg.event_store.enabled is False

    @pytest.mark.parametrize("storage", ["memory", StorageType.MEMORY])
    def test_memory_storage_rejected(self, storage):
        with pytest.raises(ValueError, match="requires sqlite or redis storage"):
            TaskPoolConfig.production(storage)

    def test_unknown_storage_rejected(self):
        with pytest.raises(ValueError, match="Unknown storage type"):
            TaskPoolConfig.production("postgres")

    @pytest.mark.parametrize("redis_url", [None, ""])
    def test_redis_requires_url(self, redis_url):
        with pytest.raises(ValueError, match="redis_url is required"):
            TaskPoolConfig.production("redis", redis_url=redis_url)

    def test_sqlite_rejects_empty_path(self):
        with pytest.raises(ValueError, match="sqlite_path must not be empty"):
            TaskPoolConfig.production("sqlite", sqlite_path="")

    def test_replace_customizes_without_dropping_preset_values(self):
        cfg = TaskPoolConfig.production("sqlite", sqlite_path="/tmp/nt.db")
        updated = dataclasses.replace(cfg, worker_concurrency=4, lock_type="redis")
        assert updated.storage_type is StorageType.SQLITE
        assert updated.sqlite_path == "/tmp/nt.db"
        assert updated.worker_concurrency == 4
        assert updated.lock_type == "redis"


class TestSchedulerConfigProduction:
    def test_sqlite_preset_snapshot(self):
        cfg = SchedulerConfig.production("sqlite", sqlite_path="/tmp/s.db")
        assert cfg.storage_type is StorageType.SQLITE
        assert cfg.sqlite_path == "/tmp/s.db"
        assert cfg.redis_url is None
        assert cfg.persist_queue is True
        assert cfg.event_store == EventStoreConfig()
        assert cfg.running_persist_delay == 0.0
        assert cfg.enable_persistence is True
        assert cfg.maintenance_enabled is True
        assert cfg.event_dispatcher_enabled is True
        assert cfg.startup_recovery_enabled is True

    def test_redis_preset(self):
        cfg = SchedulerConfig.production("redis", redis_url="redis://127.0.0.1:6379/1")
        assert cfg.storage_type is StorageType.REDIS
        assert cfg.redis_url == "redis://127.0.0.1:6379/1"

    def test_durable_events_enables_event_store(self):
        cfg = SchedulerConfig.production("sqlite", sqlite_path="/tmp/s.db", durable_events=True)
        assert cfg.event_store.enabled is True
        assert cfg.running_persist_delay == 0.0

    @pytest.mark.parametrize("storage", ["memory", StorageType.MEMORY])
    def test_memory_storage_rejected(self, storage):
        with pytest.raises(ValueError, match="requires sqlite or redis storage"):
            SchedulerConfig.production(storage)

    def test_unknown_storage_rejected(self):
        with pytest.raises(ValueError, match="Unknown storage type"):
            SchedulerConfig.production("postgres")

    @pytest.mark.parametrize("redis_url", [None, ""])
    def test_redis_requires_url(self, redis_url):
        with pytest.raises(ValueError, match="redis_url is required"):
            SchedulerConfig.production("redis", redis_url=redis_url)

    def test_sqlite_rejects_empty_path(self):
        with pytest.raises(ValueError, match="sqlite_path must not be empty"):
            SchedulerConfig.production("sqlite", sqlite_path="")


def test_existing_factories_unchanged():
    pool_mem = TaskPoolConfig.memory()
    assert pool_mem.storage_type is StorageType.MEMORY
    assert pool_mem.lock_type == "memory"

    pool_sqlite = TaskPoolConfig.sqlite("/tmp/plain.db")
    assert pool_sqlite.storage_type is StorageType.SQLITE
    assert pool_sqlite.event_store.enabled is False

    scheduler_mem = SchedulerConfig.memory()
    assert scheduler_mem.storage_type is StorageType.MEMORY

    scheduler_fast = SchedulerConfig.high_performance()
    assert scheduler_fast.enable_time_wheel is True
    assert scheduler_fast.storage_type is StorageType.MEMORY
