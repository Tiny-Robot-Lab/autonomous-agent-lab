from __future__ import annotations

from collections.abc import AsyncGenerator
from typing import Any

import pytest
from agent_contracts import (
    ClaimedUnacknowledgedDelivery,
    PendingDispatchIntent,
)
from orchestrator.application.ports import (
    ReachabilityRecordConflictError,
    ReachabilityRecordCorruptionError,
)
from orchestrator.infrastructure.redis_keys import (
    delivery_expiry_index_key,
    delivery_expiry_member,
    delivery_expiry_record_key,
    pending_dispatch_index_key,
    pending_dispatch_record_key,
)

from scripts.redis_test_support import fixture_admin_client, make_test_gateway

pytestmark = [pytest.mark.anyio, pytest.mark.redis]


@pytest.fixture
async def clean_reachability_redis(
    redis_url: str,
) -> AsyncGenerator[tuple[str, Any], None]:
    admin = fixture_admin_client(redis_url)
    await admin.flushdb()
    try:
        yield redis_url, admin
    finally:
        await admin.flushdb()
        await admin.aclose()


def _intent(task_id: str, capability: str = "general") -> PendingDispatchIntent:
    return PendingDispatchIntent(
        version=1,
        task_id=task_id,
        required_capability=capability,
    )


def _delivery(
    task_id: str,
    assignment_id: str,
    deadline: str,
    *,
    epoch: int = 1,
    capability: str = "general",
    prior_status: str = "pending",
    continuation_version: int | None = None,
) -> ClaimedUnacknowledgedDelivery:
    return ClaimedUnacknowledgedDelivery(
        version=1,
        task_id=task_id,
        assignment_id=assignment_id,
        fencing_epoch=epoch,
        delivery_expires_at=deadline,
        prior_claimable_status=prior_status,
        required_capability=capability,
        continuation_version=continuation_version,
    )


@pytest.mark.anyio
async def test_pending_dispatch_establish_read_order_conflict_and_clear(
    clean_reachability_redis: tuple[str, Any],
) -> None:
    redis_url, admin = clean_reachability_redis
    gateway = make_test_gateway(redis_url)
    try:
        task_b = _intent("task-b", "general")
        task_a = _intent("task-a", "general")
        task_other_capability = _intent("task-c", "research")

        assert await gateway.establish_pending_dispatch(task_b) is True
        assert await gateway.establish_pending_dispatch(task_b) is False
        assert await gateway.establish_pending_dispatch(task_a) is True
        assert await gateway.establish_pending_dispatch(task_other_capability) is True
        assert await gateway.read_pending_dispatch("general", limit=1) == (task_a,)
        assert await gateway.read_pending_dispatch("general", limit=2) == (task_a, task_b)
        assert await gateway.read_pending_dispatch("research") == (task_other_capability,)

        with pytest.raises(ReachabilityRecordConflictError):
            await gateway.establish_pending_dispatch(_intent("task-b", "research"))

        assert await gateway.clear_pending_dispatch(task_a) is True
        assert await gateway.clear_pending_dispatch(task_a) is False
        assert await gateway.establish_pending_dispatch(task_a) is False
        assert await gateway.clear_pending_dispatch(_intent("task-missing")) is False
        assert await gateway.read_pending_dispatch("general") == (task_b,)
        assert await admin.get(pending_dispatch_record_key("task-a")) == task_a.to_json()
        assert await admin.zscore(pending_dispatch_index_key("general"), "task-a") is None
    finally:
        await gateway.aclose()

@pytest.mark.anyio
async def test_pending_dispatch_rejects_wrong_types_and_corrupt_records(
    clean_reachability_redis: tuple[str, Any],
) -> None:
    redis_url, admin = clean_reachability_redis
    gateway = make_test_gateway(redis_url)
    try:
        index_key = pending_dispatch_index_key("general")
        await admin.set(index_key, "wrong-type")
        with pytest.raises(ReachabilityRecordCorruptionError):
            await gateway.read_pending_dispatch("general")
        await admin.delete(index_key)

        missing_record_id = "task-index-only"
        await admin.zadd(index_key, {missing_record_id: 0})
        with pytest.raises(ReachabilityRecordCorruptionError):
            await gateway.read_pending_dispatch("general")
        await admin.delete(index_key)

        intent = _intent("task-corrupt")
        record_key = pending_dispatch_record_key(intent.task_id)
        await admin.sadd(record_key, "wrong-type")
        with pytest.raises(ReachabilityRecordCorruptionError):
            await gateway.establish_pending_dispatch(intent)
        await admin.delete(record_key)

        await admin.set(record_key, '{"version":2}')
        await admin.zadd(index_key, {intent.task_id: 0})
        with pytest.raises(ReachabilityRecordCorruptionError):
            await gateway.read_pending_dispatch("general")
    finally:
        await gateway.aclose()


@pytest.mark.anyio
async def test_delivery_expiry_is_claim_bound_partitioned_bounded_and_idempotent(
    clean_reachability_redis: tuple[str, Any],
) -> None:
    redis_url, admin = clean_reachability_redis
    gateway = make_test_gateway(redis_url)
    try:
        now = "2026-12-03T20:00:00Z"
        first = _delivery(
            "task-due-first",
            "assignment-1",
            "2026-12-03T19:59:58Z",
            epoch=4,
        )
        second = _delivery(
            "task-due-second",
            "assignment-2",
            "2026-12-03T19:59:59Z",
            epoch=7,
            prior_status="resumable",
            continuation_version=3,
        )
        future = _delivery(
            "task-not-due",
            "assignment-3",
            "2026-12-03T20:00:01Z",
            epoch=2,
        )
        other_capability = _delivery(
            "task-other-capability",
            "assignment-4",
            "2026-12-03T19:59:57Z",
            epoch=8,
            capability="research",
        )

        assert await gateway.establish_delivery_expiry(first) is True
        assert await gateway.establish_delivery_expiry(first) is False
        assert await gateway.establish_delivery_expiry(second) is True
        assert await gateway.establish_delivery_expiry(future) is True
        assert await gateway.establish_delivery_expiry(other_capability) is True
        assert await gateway.read_due_delivery_expiries("general", now, limit=1) == (
            first,
        )
        assert await gateway.read_due_delivery_expiries("general", now) == (
            first,
            second,
        )
        assert await gateway.read_due_delivery_expiries("research", now) == (
            other_capability,
        )

        with pytest.raises(ReachabilityRecordConflictError):
            await gateway.establish_delivery_expiry(
                _delivery(
                    "task-due-first",
                    "assignment-1",
                    "2026-12-03T19:59:57Z",
                    epoch=4,
                )
            )
        assert await gateway.clear_delivery_expiry(
            _delivery(
                "task-due-first",
                "assignment-rebound",
                "2026-12-03T19:59:58Z",
                epoch=4,
            )
        ) is False
        assert await gateway.clear_delivery_expiry(
            _delivery(
                "task-due-first",
                "assignment-1",
                "2026-12-03T19:59:58Z",
                epoch=5,
            )
        ) is False
        assert await gateway.read_due_delivery_expiries("general", now) == (
            first,
            second,
        )

        assert await gateway.clear_delivery_expiry(first) is True
        assert await gateway.clear_delivery_expiry(first) is False
        assert await gateway.establish_delivery_expiry(first) is False
        assert await gateway.clear_delivery_expiry(
            _delivery("task-absent", "assignment-absent", "2026-12-03T19:00:00Z")
        ) is False
        assert await gateway.read_due_delivery_expiries("general", now) == (second,)
        first_member = delivery_expiry_member(
            first.task_id, first.assignment_id, first.fencing_epoch
        )
        first_record_key = delivery_expiry_record_key(
            first.task_id, first.assignment_id, first.fencing_epoch
        )
        assert await admin.get(first_record_key) == first.to_json()
        assert await admin.zscore(delivery_expiry_index_key("general"), first_member) is None
    finally:
        await gateway.aclose()


@pytest.mark.anyio
async def test_delivery_expiry_fails_closed_on_wrong_types_mismatch_and_corruption(
    clean_reachability_redis: tuple[str, Any],
) -> None:
    redis_url, admin = clean_reachability_redis
    gateway = make_test_gateway(redis_url)
    try:
        index_key = delivery_expiry_index_key("general")
        now = "2026-12-03T20:00:00Z"
        await admin.set(index_key, "wrong-type")
        with pytest.raises(ReachabilityRecordCorruptionError):
            await gateway.read_due_delivery_expiries("general", now)
        await admin.delete(index_key)

        missing_record_id = "task-index-only"
        missing_member = delivery_expiry_member(missing_record_id, "assignment-missing", 1)
        await admin.zadd(index_key, {missing_member: 1})
        with pytest.raises(ReachabilityRecordCorruptionError):
            await gateway.read_due_delivery_expiries("general", now)
        await admin.delete(index_key)

        delivery = _delivery(
            "task-corrupt-delivery",
            "assignment-corrupt",
            "2026-12-03T19:00:00Z",
        )
        member = delivery_expiry_member(
            delivery.task_id, delivery.assignment_id, delivery.fencing_epoch
        )
        record_key = delivery_expiry_record_key(
            delivery.task_id, delivery.assignment_id, delivery.fencing_epoch
        )
        await admin.sadd(record_key, "wrong-type")
        with pytest.raises(ReachabilityRecordCorruptionError):
            await gateway.establish_delivery_expiry(delivery)
        await admin.delete(record_key)

        await admin.set(record_key, '{"version":2}')
        await admin.zadd(index_key, {member: 1})
        with pytest.raises(ReachabilityRecordCorruptionError):
            await gateway.read_due_delivery_expiries("general", now)
        await admin.set(record_key, delivery.to_json())
        await admin.zadd(index_key, {member: 2})
        with pytest.raises(ReachabilityRecordCorruptionError):
            await gateway.read_due_delivery_expiries("general", now)
    finally:
        await gateway.aclose()



@pytest.mark.anyio
async def test_delivery_expiry_equal_deadlines_use_canonical_full_member_order(
    clean_reachability_redis: tuple[str, Any],
) -> None:
    """Issue #280 Increment 7: equal delivery deadlines are ordered deterministically.

    - The index orders equal deadlines by the canonical full member (encoded task
      ID, encoded assignment ID, fencing epoch), independent of insertion order.
    - The inert reader's bounded window selects the first ``limit`` members in that
      canonical full-member order.
    - The inert reader then returns its window ordered by (deadline, decoded task
      ID), keeping canonical member order within one task. No production reader
      uses this index in v0.6.0; activation-time ordering belongs to Issue #281.

    This pins determinism only; it makes no fairness claim.
    """
    redis_url, admin = clean_reachability_redis
    gateway = make_test_gateway(redis_url)
    try:
        now = "2026-12-03T20:00:00Z"
        deadline = "2026-12-03T19:59:58Z"
        deliveries = [
            _delivery("task-zeta", "assignment-a", deadline, epoch=1),
            _delivery("task-alpha", "assignment-z", deadline, epoch=3),
            _delivery("task-alpha", "assignment-b", deadline, epoch=2),
            _delivery("task-mu", "assignment-m", deadline, epoch=9),
            _delivery("task-beta", "assignment-a", deadline, epoch=10),
        ]
        by_member = {
            delivery_expiry_member(d.task_id, d.assignment_id, d.fencing_epoch): d
            for d in deliveries
        }
        canonical_members = sorted(by_member)
        canonical = [by_member[m] for m in canonical_members]
        # Insertion order deliberately differs from canonical member order.
        assert deliveries != canonical

        def reader_order(window: list) -> tuple:
            # Stable sort: canonical member order is retained within one task.
            return tuple(sorted(window, key=lambda d: d.task_id))

        index_key = delivery_expiry_index_key("general")
        for insertion_order in (deliveries, list(reversed(deliveries))):
            await admin.flushdb()
            for delivery in insertion_order:
                assert await gateway.establish_delivery_expiry(delivery) is True

            scored = await admin.zrange(index_key, 0, -1, withscores=True)
            assert len({score for _, score in scored}) == 1
            assert [member for member, _ in scored] == canonical_members

            full = await gateway.read_due_delivery_expiries("general", now)
            assert full == reader_order(canonical)
            assert await gateway.read_due_delivery_expiries("general", now) == full
            for limit in (1, 2, 3):
                window = await gateway.read_due_delivery_expiries("general", now, limit=limit)
                assert window == reader_order(canonical[:limit])
    finally:
        await gateway.aclose()
