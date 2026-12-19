"""v1.13 C1 仓储批量读取 get_many 测试（memory / sqlite / redis 与默认回退）。"""

import json
import os

import pytest

from neotask.models.task import Task, TaskStatus
from neotask.storage.base import TaskRepository
from neotask.storage.memory import MemoryTaskRepository
from neotask.storage.redis import RedisTaskRepository
from neotask.storage.sqlite import SQLiteTaskRepository


def _make_task(task_id: str, status: TaskStatus = TaskStatus.SUCCESS) -> Task:
    return Task(
        task_id=task_id,
        data={"id": task_id},
        status=status,
        result={"ok": task_id} if status.is_terminal() else None,
        failure_reason="failed" if status == TaskStatus.FAILED else None,
    )


def _assert_same_views(expected, actual):
    assert len(expected) == len(actual)
    for left, right in zip(expected, actual):
        if left is None:
            assert right is None
        else:
            assert right is not None
            assert right.to_dict() == left.to_dict()


class TestDefaultFallback:
    async def test_default_uses_get_in_input_order(self):
        class _GetOnlyRepo:
            def __init__(self):
                self.calls = []

            async def get(self, task_id):
                self.calls.append(task_id)
                if task_id == "missing":
                    return None
                return _make_task(task_id)

        repo = _GetOnlyRepo()
        result = await TaskRepository.get_many(
            repo,
            ["task-2", "missing", "task-1", "task-2"],
        )
        assert repo.calls == ["task-2", "missing", "task-1", "task-2"]
        assert [task.task_id if task else None for task in result] == [
            "task-2", None, "task-1", "task-2",
        ]

    async def test_default_empty_input_short_circuits(self):
        class _GetOnlyRepo:
            async def get(self, task_id):  # pragma: no cover - 不应被调用
                raise AssertionError(task_id)

        assert await TaskRepository.get_many(_GetOnlyRepo(), []) == []


class _BackendContract:
    async def _check_backend(self, repo):
        tasks = [
            _make_task("gm-a"),
            _make_task("gm-b", TaskStatus.FAILED),
            _make_task("gm-c", TaskStatus.PENDING),
        ]
        await repo.save_batch(tasks)

        ids = ["gm-b", "gm-a", "missing", "gm-b", "gm-c"]
        expected = [await repo.get(task_id) for task_id in ids]
        actual = await repo.get_many(ids)
        _assert_same_views(expected, actual)

        assert await repo.get_many([]) == []
        missing_only = await repo.get_many(["none-1", "none-2"])
        assert missing_only == [None, None]


class TestMemoryGetMany(_BackendContract):
    async def test_contract(self):
        await self._check_backend(MemoryTaskRepository())

    async def test_returns_independent_clones(self):
        repo = MemoryTaskRepository()
        await repo.save(_make_task("gm-clone"))
        first, second = await repo.get_many(["gm-clone", "gm-clone"])
        assert first is not None and second is not None
        assert first is not second
        first.data["mutated"] = True
        reloaded = await repo.get("gm-clone")
        assert "mutated" not in reloaded.data


class TestSQLiteGetMany(_BackendContract):
    async def test_contract(self, tmp_path):
        repo = SQLiteTaskRepository(str(tmp_path / "get_many.db"))
        try:
            await self._check_backend(repo)
        finally:
            await repo.close()

    async def test_chunks_more_than_500_ids(self, tmp_path):
        repo = SQLiteTaskRepository(str(tmp_path / "chunk.db"))
        try:
            tasks = [_make_task(f"chunk-{i:04d}") for i in range(505)]
            await repo.save_batch(tasks)
            ids = [task.task_id for task in tasks]
            ids.extend(["missing-1", "chunk-0001", "missing-2"])
            result = await repo.get_many(ids)
            assert len(result) == len(ids)
            assert result[0].task_id == "chunk-0000"
            assert result[504].task_id == "chunk-0504"
            assert result[505] is None
            assert result[506].task_id == "chunk-0001"
            assert result[507] is None
        finally:
            await repo.close()


class _FakeRedisClient:
    def __init__(self):
        self.mget_calls = []

    async def mget(self, keys):
        self.mget_calls.append(list(keys))
        values = []
        for key in keys:
            task_id = key.rsplit(":", 1)[-1]
            if task_id.startswith("missing"):
                values.append(None)
            else:
                values.append(json.dumps(_make_task(task_id).to_dict()))
        return values


class TestRedisGetManyShape:
    async def test_mget_chunks_and_preserves_duplicates(self):
        client = _FakeRedisClient()
        repo = RedisTaskRepository("redis://unused")
        repo._client = client

        ids = ["task-b", "missing-one", "task-a", "task-b"]
        result = await repo.get_many(ids)
        assert [task.task_id if task else None for task in result] == [
            "task-b", None, "task-a", "task-b",
        ]
        assert len(client.mget_calls) == 1
        assert len(client.mget_calls[0]) == 4

        many_ids = [f"bulk-{i}" for i in range(501)]
        client.mget_calls.clear()
        result = await repo.get_many(many_ids)
        assert len(result) == 501
        assert [len(keys) for keys in client.mget_calls] == [500, 1]


@pytest.mark.skipif(
    not os.environ.get("REDIS_TEST_URL"),
    reason="REDIS_TEST_URL environment variable not set",
)
class TestRedisGetManyIntegration(_BackendContract):
    async def test_contract(self):
        repo = RedisTaskRepository(os.environ["REDIS_TEST_URL"])
        try:
            await repo.delete_batch(["gm-a", "gm-b", "gm-c"])
            await self._check_backend(repo)
        finally:
            await repo.delete_batch(["gm-a", "gm-b", "gm-c"])
            await repo.close()
