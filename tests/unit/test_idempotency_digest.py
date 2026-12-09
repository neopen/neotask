"""
Copyright (c) 2025 - 2026 neopen (余一叶知秋尽)
Licensed under the Apache License, Version 2.0.
See LICENSE File For Details.

@FileName: test_idempotency_digest.py
@Description: v1.7 幂等摘要与记录模型测试
@Author: neopen
@GitHub: https://github.com/neopen/neotask
@Time: 2026/12/9
"""

import time

from neotask.models.idempotency import (
    IdempotencyRecord,
    build_request_digest,
    build_submit_payload,
    canonical_json,
)


def _payload(**overrides):
    base = {
        "data": {"b": 2, "a": 1},
        "priority": 2,
        "delay": 0.0,
        "ttl": 3600,
        "task_group": None,
        "parent_task_id": None,
        "task_type": "t",
        "batch_id": "b",
        "tags": ["y", "x"],
        "metadata": {"k": "v", "n": 1},
        "max_retries": None,
        "retry_delay": None,
        "resume_from_checkpoint": False,
        "task_id": None,
    }
    base.update(overrides)
    return build_submit_payload(**base)


class TestDigest:
    def test_format(self):
        digest = build_request_digest(_payload())
        prefix = "v1:sha256:"
        assert digest.startswith(prefix)
        assert len(digest) == len(prefix) + 64

    def test_data_key_order_is_irrelevant(self):
        left = build_request_digest(_payload(data={"b": 2, "a": 1}))
        right = build_request_digest(_payload(data={"a": 1, "b": 2}))
        assert left == right

    def test_tags_are_set_semantics(self):
        left = build_request_digest(_payload(tags=["y", "x"]))
        right = build_request_digest(_payload(tags=["x", "y", "x"]))
        assert left == right

    def test_metadata_key_order_is_irrelevant(self):
        left = build_request_digest(_payload(metadata={"k": "v", "n": 1}))
        right = build_request_digest(_payload(metadata={"n": 1, "k": "v"}))
        assert left == right

    def test_delay_participates(self):
        left = build_request_digest(_payload(delay=0))
        right = build_request_digest(_payload(delay=0.5))
        assert left != right

    def test_explicit_task_id_participates(self):
        auto = build_request_digest(_payload(task_id=None))
        explicit = build_request_digest(_payload(task_id="TSK-1"))
        assert auto != explicit

    def test_none_and_empty_string_normalize_alike(self):
        left = build_request_digest(_payload(task_type=None, batch_id=None))
        right = build_request_digest(_payload(task_type="", batch_id=""))
        assert left == right

    def test_canonical_json_is_stable(self):
        assert canonical_json({"b": 1, "a": [2]}) == '{"a":[2],"b":1}'


class TestRecord:
    def test_expiry(self):
        record = IdempotencyRecord(
            idempotency_key="k",
            task_id="t",
            request_digest="d",
            created_at=time.time(),
            expires_at=time.time() + 60,
        )
        assert not record.is_expired()
        assert record.is_expired(now=record.expires_at)

    def test_public_dict_uses_iso_times(self):
        now = time.time()
        record = IdempotencyRecord("k", "t", "d", now, now + 60)
        payload = record.to_dict()
        assert payload["created_at"].endswith("+00:00")
        assert payload["expires_at"].endswith("+00:00")
        assert payload["task_id"] == "t"

    def test_storage_roundtrip(self):
        now = time.time()
        record = IdempotencyRecord("k", "t", "d", now, now + 60)
        restored = IdempotencyRecord.from_storage(record.to_storage_dict())
        assert restored == record
