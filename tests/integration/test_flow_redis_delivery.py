"""v2.0 Redis 集成测试：Delivery State 仓储与 Redis Streams 传输（需外部 Redis 7+）。"""

import json
import os
import uuid

import pytest

from neotask.flow import (
    DeliveryState,
    SourceMessage,
    TargetErrorCode,
)
from neotask.flow.adapters.redis_stream import RedisStreamTransport
from neotask.flow.models import DeliveryRecord
from neotask.flow.storage import RedisOutboundDeliveryRepository

REDIS_URL = os.environ.get("NEOTASK_TEST_REDIS_URL")
pytestmark = pytest.mark.skipif(
    not REDIS_URL,
    reason="NEOTASK_TEST_REDIS_URL is required for Redis flow integration tests",
)


def _record(target_id, event_id="evt_1", sequence=1, **overrides):
    base = {
        "target_id": target_id,
        "event_id": event_id,
        "task_id": "task-1",
        "sequence": sequence,
        "state": DeliveryState.PENDING,
        "attempt": 0,
        "next_retry_at": None,
        "created_at": 100.0,
        "updated_at": 100.0,
    }
    base.update(overrides)
    return DeliveryRecord(**base)


async def _cleanup_prefix(prefix: str) -> None:
    import redis.asyncio as redis_async

    client = redis_async.Redis.from_url(REDIS_URL, decode_responses=True)
    try:
        keys = [key async for key in client.scan_iter(match=f"{prefix}*")]
        if keys:
            await client.delete(*keys)
    finally:
        await client.close()


class TestRedisDeliveryRepository:
    async def test_roundtrip_claim_retry_ack_dead_and_requeue(self):
        target = f"neotask-test-{uuid.uuid4().hex[:8]}"
        prefix = f"neotask:flow:delivery:{target}"
        repo = RedisOutboundDeliveryRepository(REDIS_URL)
        try:
            await repo.ensure_ready()
            assert await repo.get_cursor(target, "core") == 0
            await repo.set_cursor(target, "core", 5)
            await repo.set_cursor(target, "core", 3)
            assert await repo.get_cursor(target, "core") == 5

            assert await repo.create_if_absent(_record(target)) is True
            assert await repo.create_if_absent(_record(target)) is False
            await repo.create_if_absent(_record(target, "evt_2", 2, next_retry_at=200.0))
            await repo.create_if_absent(
                _record(
                    target,
                    "evt_3",
                    3,
                    state=DeliveryState.INFLIGHT,
                    lease_owner="other",
                    lease_expires_at=150.0,
                )
            )

            claimed = await repo.claim_due(
                target, owner="owner-a", now=100.0, lease_ttl=30.0, limit=10
            )
            assert [item.event_id for item in claimed] == ["evt_1"]
            assert claimed[0].state == DeliveryState.INFLIGHT
            assert claimed[0].lease_owner == "owner-a"
            assert claimed[0].lease_expires_at == pytest.approx(130.0)

            assert (
                await repo.claim_due(target, owner="owner-b", now=120.0, lease_ttl=30.0, limit=10)
                == []
            )
            reclaimed = await repo.claim_due(
                target, owner="owner-b", now=131.0, lease_ttl=30.0, limit=10
            )
            assert [item.event_id for item in reclaimed] == ["evt_1"]
            assert reclaimed[0].lease_owner == "owner-b"

            await repo.mark_retryable(
                target,
                "evt_1",
                code=TargetErrorCode.SERVER_ERROR,
                detail="boom",
                attempt=1,
                next_retry_at=140.0,
                now=131.0,
            )
            assert (
                await repo.claim_due(target, owner="owner-a", now=139.0, lease_ttl=30.0, limit=10)
                == []
            )
            due = await repo.claim_due(target, owner="owner-a", now=140.0, lease_ttl=30.0, limit=10)
            assert [item.event_id for item in due] == ["evt_1"]
            await repo.mark_acked(target, ["evt_1"], now=141.0)

            counts = await repo.counts(target)
            assert counts[DeliveryState.ACKED] == 1
            assert counts[DeliveryState.PENDING] == 1
            assert counts[DeliveryState.INFLIGHT] == 1
            later = await repo.claim_due(
                target, owner="owner-a", now=200.0, lease_ttl=30.0, limit=10
            )
            assert {item.event_id for item in later} == {"evt_2", "evt_3"}
            await repo.mark_dead(
                target,
                "evt_2",
                code=TargetErrorCode.CLIENT_ERROR,
                detail="bad",
                attempt=1,
                now=201.0,
            )
            dead = await repo.list_dead(target)
            assert [item.event_id for item in dead] == ["evt_2"]
            assert dead[0].last_error == {
                "code": TargetErrorCode.CLIENT_ERROR,
                "detail": "bad",
            }
            assert await repo.requeue_dead(target, "missing", now=202.0) is False
            assert await repo.requeue_dead(target, "evt_2", now=202.0) is True
            requeued = [
                item for item in await repo.list_records(target) if item.event_id == "evt_2"
            ]
            assert requeued[0].state == DeliveryState.PENDING
            assert requeued[0].attempt == 0
            assert requeued[0].next_retry_at is None
        finally:
            await repo.close()
            await _cleanup_prefix(prefix)


class TestRedisStreamTransportIntegration:
    async def test_publish_receive_ack_dead_letter_and_replay(self):
        prefix = f"neotask-flow-test-{uuid.uuid4().hex[:8]}"
        worker_instance_id = f"worker-{uuid.uuid4().hex[:8]}"
        topic = f"out:execution.assign.{worker_instance_id}"
        transport = RedisStreamTransport(
            REDIS_URL,
            prefix=prefix,
            environment="test",
            max_stream_len=1000,
        )
        try:
            await transport.start()
            await transport.publish(
                topic,
                message_id="msg-1",
                message_type="execution.assign",
                subject="assign-1",
                payload={"hello": "world"},
                headers={"trace_id": "t-1"},
            )
            await transport.ensure_group(topic, "group-1")
            messages = await transport.read_group(
                [topic],
                group="group-1",
                consumer="consumer-1",
                count=10,
                block_ms=100,
            )
            assert len(messages) == 1
            first = messages[0]
            assert isinstance(first, SourceMessage)
            body = json.loads(first.body)
            assert body["message_type"] == "execution.assign"
            assert body["payload"] == {"hello": "world"}
            assert body["headers"] == {"trace_id": "t-1"}

            dead_letter_id = await transport.dead_letter(
                first.delivery_id,
                group="group-1",
                error_code="SCHEMA_INVALID",
                detail="bad message",
                redelivered_count=1,
            )
            assert dead_letter_id and dead_letter_id.endswith(
                ":dlq|" + dead_letter_id.split("|", 1)[1]
            )
            dead = await transport.list_dead_letters([topic], limit=10)
            assert [item.error_code for item in dead] == ["SCHEMA_INVALID"]
            assert dead[0].message_id == "msg-1"

            assert await transport.replay_dead_letter(dead_letter_id) is True
            replayed = await transport.read_group(
                [topic],
                group="group-1",
                consumer="consumer-1",
                count=10,
                block_ms=100,
            )
            assert len(replayed) == 1
            replayed_body = json.loads(replayed[0].body)
            assert replayed_body["message_id"] == "msg-1"
            await transport.ack(replayed[0].delivery_id, group="group-1")
            assert await transport.list_dead_letters([topic], limit=10) == []
        finally:
            await transport.close()
            await _cleanup_prefix(prefix)
