"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_task_fields.py
@Description: v1.7 提交字段校验与归一化测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/9
"""

import pytest
from types import MappingProxyType

from neotask.common.error_codes import TaskErrorCode
from neotask.common.exceptions import InvalidTaskFieldError
from neotask.models.task_fields import (
    BATCH_ID_MAX_LENGTH,
    METADATA_MAX_BYTES,
    TAG_MAX_LENGTH,
    TAGS_MAX_COUNT,
    TASK_TYPE_MAX_LENGTH,
    normalize_metadata,
    normalize_retry_policy,
    normalize_submission_fields,
    normalize_tags,
    normalize_task_data,
    normalize_ttl,
    validate_idempotency_key,
)


class TestNormalizeText:
    def test_defaults_to_empty_string(self):
        fields = normalize_submission_fields()
        assert fields["task_type"] == ""
        assert fields["batch_id"] == ""

    def test_max_length_boundary(self):
        fields = normalize_submission_fields(
            task_type="t" * TASK_TYPE_MAX_LENGTH,
            batch_id="b" * BATCH_ID_MAX_LENGTH,
        )
        assert len(fields["task_type"]) == TASK_TYPE_MAX_LENGTH
        assert len(fields["batch_id"]) == BATCH_ID_MAX_LENGTH

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"task_type": "t" * (TASK_TYPE_MAX_LENGTH + 1)},
            {"batch_id": "b" * (BATCH_ID_MAX_LENGTH + 1)},
            {"task_type": 123},
            {"batch_id": b"bytes"},
        ],
    )
    def test_invalid_text_raises(self, kwargs):
        with pytest.raises(InvalidTaskFieldError):
            normalize_submission_fields(**kwargs)


class TestNormalizeTags:
    def test_dedup_and_keep_order(self):
        assert normalize_tags([" b", "a", "b", " "]) == ["b", "a"]

    def test_none_and_empty(self):
        assert normalize_tags(None) == []
        assert normalize_tags([]) == []

    def test_count_boundary(self):
        tags = [f"tag-{index}" for index in range(TAGS_MAX_COUNT)]
        assert len(normalize_tags(tags)) == TAGS_MAX_COUNT
        with pytest.raises(InvalidTaskFieldError):
            normalize_tags([*tags, "overflow"])

    def test_tag_length_boundary(self):
        assert normalize_tags(["x" * TAG_MAX_LENGTH]) == ["x" * TAG_MAX_LENGTH]
        with pytest.raises(InvalidTaskFieldError):
            normalize_tags(["x" * (TAG_MAX_LENGTH + 1)])

    @pytest.mark.parametrize("tags", ["not-a-list", b"bytes", [1], [None]])
    def test_invalid_tags_raise(self, tags):
        with pytest.raises(InvalidTaskFieldError):
            normalize_tags(tags)


class TestNormalizeMetadata:
    def test_none_and_empty(self):
        assert normalize_metadata(None) == {}
        assert normalize_metadata({"k": 1}) == {"k": 1}

    def test_non_mapping_raises(self):
        with pytest.raises(InvalidTaskFieldError):
            normalize_metadata([("k", 1)])  # type: ignore[arg-type]

    def test_key_validation(self):
        with pytest.raises(InvalidTaskFieldError):
            normalize_metadata({1: "v"})  # type: ignore[dict-item]
        with pytest.raises(InvalidTaskFieldError):
            normalize_metadata({"": "v"})
        with pytest.raises(InvalidTaskFieldError):
            normalize_metadata({"k" * 65: "v"})

    def test_not_serializable_raises(self):
        with pytest.raises(InvalidTaskFieldError):
            normalize_metadata({"bad": object()})

    def test_size_limit(self):
        payload = {"k": "x" * METADATA_MAX_BYTES}
        with pytest.raises(InvalidTaskFieldError):
            normalize_metadata(payload)


class TestRetryPolicy:
    def test_none_passthrough(self):
        assert normalize_retry_policy(None, None) == (None, None)

    def test_values_normalized(self):
        assert normalize_retry_policy(2, 0) == (2, 0.0)

    @pytest.mark.parametrize(
        "max_retries,retry_delay",
        [(-1, None), (True, None), (1.5, None), (None, -0.1), (None, True), (None, "1")],
    )
    def test_invalid_policy_raises(self, max_retries, retry_delay):
        with pytest.raises(InvalidTaskFieldError):
            normalize_retry_policy(max_retries, retry_delay)


class TestIdempotencyKey:
    def test_none_means_disabled(self):
        assert validate_idempotency_key(None) is None

    def test_length_boundary(self):
        key = "k" * 255
        assert validate_idempotency_key(key) == key

    @pytest.mark.parametrize("key", ["", "k" * 256, 123])
    def test_invalid_key_raises_with_code(self, key):
        with pytest.raises(InvalidTaskFieldError) as excinfo:
            validate_idempotency_key(key)
        assert excinfo.value.code == TaskErrorCode.IDEMPOTENCY_KEY_INVALID


class TestTaskDataAndTtl:
    def test_data_requires_mapping(self):
        assert normalize_task_data({"a": 1}) == {"a": 1}
        assert normalize_task_data(MappingProxyType({"a": 1})) == {"a": 1}
        for bad in (None, [1, 2], "hello", 1, True):
            with pytest.raises(InvalidTaskFieldError) as excinfo:
                normalize_task_data(bad)
            assert excinfo.value.field == "data"

    def test_ttl_accepts_positive_int(self):
        assert normalize_ttl(1) == 1
        assert normalize_ttl(3600) == 3600

    @pytest.mark.parametrize("ttl", [0, -1, -3600, True, False, 1.5, "10", None])
    def test_ttl_rejects_non_positive_or_non_int(self, ttl):
        with pytest.raises(InvalidTaskFieldError) as excinfo:
            normalize_ttl(ttl)
        assert excinfo.value.field == "ttl"

    def test_ttl_rejects_64bit_overflow(self):
        with pytest.raises(InvalidTaskFieldError) as excinfo:
            normalize_ttl(2**63)
        assert excinfo.value.field == "ttl"
        assert normalize_ttl(2**63 - 1) == 2**63 - 1

    def test_data_rejects_non_string_keys(self):
        with pytest.raises(InvalidTaskFieldError) as excinfo:
            normalize_task_data({1: "one"})
        assert excinfo.value.field == "data"

    def test_data_rejects_non_json_serializable_value(self):
        with pytest.raises(InvalidTaskFieldError) as excinfo:
            normalize_task_data({"x": object()})
        assert excinfo.value.field == "data"
