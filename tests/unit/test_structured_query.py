"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_structured_query.py
@Description: v1.7 TaskQuery 过滤语义与白名单校验测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/9
"""

import pytest

from neotask.common.exceptions import UnsupportedQueryError
from neotask.models.query import (
    QUERY_LIMIT_MAX,
    TaskQuery,
    normalize_limit,
    normalize_offset,
)
from neotask.models.task import Task, TaskStatus


def _task(**overrides):
    base = {
        "task_id": "t-1",
        "data": {},
        "task_type": "etl",
        "batch_id": "b-1",
        "tags": ["a", "b"],
        "metadata": {"k": "v", "n": 1},
        "group": "g-1",
    }
    base.update(overrides)
    task = Task(**base)
    return task


class TestMatches:
    def test_empty_query_matches_everything(self):
        assert TaskQuery().matches(_task())
        assert TaskQuery().is_empty()

    def test_equality_fields(self):
        assert TaskQuery(task_type="etl").matches(_task())
        assert not TaskQuery(task_type="other").matches(_task())
        assert TaskQuery(batch_id="b-1").matches(_task())
        assert TaskQuery(task_group="g-1").matches(_task())
        assert not TaskQuery(task_group="g-2").matches(_task())

    def test_tags_require_all(self):
        assert TaskQuery(tags=["a"]).matches(_task())
        assert TaskQuery(tags=["a", "b"]).matches(_task())
        assert not TaskQuery(tags=["a", "missing"]).matches(_task())

    def test_status_in(self):
        query = TaskQuery(status=["pending", TaskStatus.PENDING])
        assert query.matches(_task())
        assert not TaskQuery(status=["success"]).matches(_task())

    def test_metadata_canonical_equality(self):
        assert TaskQuery(metadata={"k": "v"}).matches(_task())
        assert TaskQuery(metadata={"n": 1}).matches(_task())
        assert not TaskQuery(metadata={"n": 1.5}).matches(_task())
        assert not TaskQuery(metadata={"missing": "v"}).matches(_task())

    def test_conditions_are_anded(self):
        query = TaskQuery(task_type="etl", tags=["a"], metadata={"k": "v"})
        assert query.matches(_task())
        assert not TaskQuery(task_type="etl", tags=["z"]).matches(_task())


class TestMetadataWhitelist:
    def test_registered_keys_pass(self):
        TaskQuery(metadata={"k": "v"}).validate_metadata_keys(["k"])

    def test_unknown_key_raises(self):
        with pytest.raises(UnsupportedQueryError) as excinfo:
            TaskQuery(metadata={"secret": 1}).validate_metadata_keys(["k"])
        assert excinfo.value.field_key == "secret"
        assert excinfo.value.code == "QUERY_FIELD_UNSUPPORTED"


class TestPaginationNormalization:
    def test_limit_clamped(self):
        assert normalize_limit(0) == 1
        assert normalize_limit(10_000) == QUERY_LIMIT_MAX
        assert normalize_limit("bad") == 100

    def test_offset_clamped(self):
        assert normalize_offset(-1) == 0
        assert normalize_offset("bad") == 0
        assert normalize_offset(5) == 5
