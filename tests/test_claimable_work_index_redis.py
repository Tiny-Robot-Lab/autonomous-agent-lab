from __future__ import annotations

import asyncio
import secrets
from collections.abc import AsyncGenerator
from typing import Any

import pytest
from agent_contracts import MAX_CLAIMABLE_SEQUENCE
from orchestrator.application.ports import (
    ClaimableWorkIndexCorruptionError,
    ClaimableWorkIndexWriteError,
)
from orchestrator.infrastructure.redis_adapter import RedisGateway
from orchestrator.infrastructure.redis_keys import (
    claimable_work_index_key,
    claimable_work_sequence_key,
)

from scripts.redis_test_support import fixture_admin_client, make_test_gateway

pytestmark = [pytest.mark.anyio, pytest.mark.redis]


@pytest.fixture
async def clean_claimable_redis(
    redis_url: str,
) -> AsyncGenerator[tuple[str, Any], None]:
    admin = fixture_admin_client(redis_url)
    await admin.flushdb()
    try:
        yield redis_url, admin
    finally:
        await admin.flushdb()
        await admin.aclose()


@pytest.mark.anyio
async def test_claimable_index_add_remove_and_reentry_order(
    clean_claimable_redis: tuple[str, Any],
) -> None:
    redis_url, admin = clean_claimable_redis
    gateway = make_test_gateway(redis_url)
    try:
        first, inserted = await gateway.add_membership("general", "task-1")
        repeated, duplicate_inserted = await gateway.add_membership("general", "task-1")
        assert await admin.get(claimable_work_sequence_key("general")) == "1"
        second, second_inserted = await gateway.add_membership("general", "task-2")

        assert inserted is True
        assert duplicate_inserted is False
        assert repeated.sequence == first.sequence == 1
        assert second_inserted is True
        assert second.sequence == 2
        assert await admin.get(claimable_work_sequence_key("general")) == "2"
        assert await gateway.read_candidates("general", limit=1) == (first,)
        assert await gateway.read_candidates("general", limit=32) == (first, second)

        assert await gateway.remove_membership("general", "absent") is False
        assert await gateway.remove_membership("general", "task-1") is True
        assert await gateway.remove_membership("general", "task-1") is False
        reentered, reentered_inserted = await gateway.add_membership("general", "task-1")
        assert reentered_inserted is True
        assert reentered.sequence == 3
        assert await gateway.read_candidates("general") == (second, reentered)

        isolated, _ = await gateway.add_membership("research", "task-1")
        assert isolated.sequence == 1
        assert await gateway.read_candidates("research") == (isolated,)
        assert await gateway.read_candidates("analysis") == ()
    finally:
        await gateway.aclose()


@pytest.mark.anyio
async def test_claimable_index_concurrent_adds_allocate_unique_sequences(
    clean_claimable_redis: tuple[str, Any],
) -> None:
    redis_url, _ = clean_claimable_redis
    gateway = make_test_gateway(redis_url)
    try:
        unique_ids = [f"task-{number}" for number in range(10)]
        results = await asyncio.gather(
            *(gateway.add_membership("research", task_id) for task_id in unique_ids),
            *(gateway.add_membership("research", "same-task") for _ in range(4)),
        )
        same_task = [candidate for candidate, _ in results if candidate.task_id == "same-task"]
        candidates = await gateway.read_candidates("research", limit=32)

        assert len(candidates) == 11
        assert sorted(candidate.sequence for candidate in candidates) == list(range(1, 12))
        assert len({candidate.task_id for candidate in candidates}) == 11
        assert len({candidate.sequence for candidate in same_task}) == 1
        assert sum(inserted for _, inserted in results) == 11
    finally:
        await gateway.aclose()


@pytest.mark.anyio
async def test_claimable_sequence_overflow_fails_without_partial_membership(
    clean_claimable_redis: tuple[str, Any],
) -> None:
    redis_url, admin = clean_claimable_redis
    gateway = make_test_gateway(redis_url)
    sequence_key = claimable_work_sequence_key("analysis")
    index_key = claimable_work_index_key("analysis")
    try:
        await admin.set(sequence_key, str(MAX_CLAIMABLE_SEQUENCE - 1))
        last, inserted = await gateway.add_membership("analysis", "last-task")
        assert inserted is True
        assert last.sequence == MAX_CLAIMABLE_SEQUENCE
        with pytest.raises(OverflowError):
            await gateway.add_membership("analysis", "overflow-task")
        assert await admin.get(sequence_key) == str(MAX_CLAIMABLE_SEQUENCE)
        assert await admin.zscore(index_key, "overflow-task") is None
    finally:
        await gateway.aclose()


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("starting_sequence", "failures"),
    [(None, 1), (7, 1), (None, 3), (MAX_CLAIMABLE_SEQUENCE - 1, 1)],
)
async def test_claimable_add_retains_gaps_when_zadd_fails(
    clean_claimable_redis: tuple[str, Any],
    starting_sequence: int | None,
    failures: int,
) -> None:
    redis_url, admin = clean_claimable_redis
    username = "claimable-no-zadd"
    password = secrets.token_urlsafe(24)
    await admin.execute_command(
        "ACL",
        "SETUSER",
        username,
        "on",
        f">{password}",
        "resetkeys",
        "resetchannels",
        "-@all",
        "+eval",
        "+type",
        "+zscore",
        "+get",
        "+set",
        "~task.claimable_v1:*",
        "~task.claimable_sequence_v1:*",
    )
    restricted_gateway = RedisGateway(
        redis_url,
        username=username,
        password=password,
    )
    gateway = make_test_gateway(redis_url)
    sequence_key = claimable_work_sequence_key("general")
    index_key = claimable_work_index_key("general")
    try:
        if starting_sequence is not None:
            await admin.set(sequence_key, str(starting_sequence))
        for attempt in range(failures):
            with pytest.raises(ClaimableWorkIndexWriteError, match="remains unused"):
                await restricted_gateway.add_membership("general", "rejected-task")
            assert await admin.get(sequence_key) == str((starting_sequence or 0) + attempt + 1)
        assert await admin.zscore(index_key, "rejected-task") is None
        assert await gateway.read_candidates("general") == ()

        if starting_sequence == MAX_CLAIMABLE_SEQUENCE - 1:
            with pytest.raises(OverflowError):
                await gateway.add_membership("general", "accepted-task")
            assert await admin.get(sequence_key) == str(MAX_CLAIMABLE_SEQUENCE)
            assert await admin.zscore(index_key, "accepted-task") is None
        else:
            candidate, inserted = await gateway.add_membership("general", "accepted-task")
            assert inserted is True
            assert candidate.sequence == (starting_sequence or 0) + failures + 1
            assert await gateway.read_candidates("general", limit=1) == (candidate,)
            await admin.execute_command("ACL", "SETUSER", username, "-get")
            duplicate, inserted = await restricted_gateway.add_membership(
                "general", "accepted-task"
            )
            assert not inserted and duplicate == candidate
            assert await admin.get(sequence_key) == str(candidate.sequence)
    finally:
        await restricted_gateway.aclose()
        await gateway.aclose()
        await admin.execute_command("ACL", "DELUSER", username)


@pytest.mark.anyio
async def test_claimable_index_fails_closed_on_wrong_type_and_corrupt_scores(
    clean_claimable_redis: tuple[str, Any],
) -> None:
    redis_url, admin = clean_claimable_redis
    gateway = make_test_gateway(redis_url)
    general_key = claimable_work_index_key("general")
    sequence_key = claimable_work_sequence_key("research")
    research_key = claimable_work_index_key("research")
    try:
        await admin.set(general_key, "not-a-sorted-set")
        with pytest.raises(ClaimableWorkIndexCorruptionError):
            await gateway.read_candidates("general")
        with pytest.raises(ClaimableWorkIndexCorruptionError):
            await gateway.add_membership("general", "task-1")

        await admin.zadd(research_key, {"fractional-score": 1.5})
        with pytest.raises(ClaimableWorkIndexCorruptionError):
            await gateway.read_candidates("research")

        await admin.zrem(research_key, "fractional-score")
        await admin.set(sequence_key, "not-an-integer")
        with pytest.raises(ClaimableWorkIndexCorruptionError):
            await gateway.add_membership("research", "task-2")
        assert await admin.zscore(research_key, "task-2") is None
    finally:
        await gateway.aclose()


@pytest.mark.anyio
@pytest.mark.parametrize(
    "value",
    ["-1", "01", "1.5", str(MAX_CLAIMABLE_SEQUENCE + 1), "not-an-integer"],
)
async def test_claimable_add_rejects_invalid_sequence_without_mutation(
    clean_claimable_redis: tuple[str, Any], value: str
) -> None:
    redis_url, admin = clean_claimable_redis
    gateway = make_test_gateway(redis_url)
    sequence_key = claimable_work_sequence_key("general")
    index_key = claimable_work_index_key("general")
    try:
        await admin.set(sequence_key, value)
        with pytest.raises(ClaimableWorkIndexCorruptionError):
            await gateway.add_membership("general", "rejected-task")
        assert await admin.get(sequence_key) == value
        assert await admin.zscore(index_key, "rejected-task") is None
    finally:
        await gateway.aclose()


@pytest.mark.anyio
async def test_claimable_index_rejects_invalid_utf8_members(
    clean_claimable_redis: tuple[str, Any],
) -> None:
    redis_url, _ = clean_claimable_redis
    admin = fixture_admin_client(redis_url, decode_responses=False)
    gateway = make_test_gateway(redis_url)
    try:
        await admin.zadd(claimable_work_index_key("general"), {b"\xff": 1})
        with pytest.raises(ClaimableWorkIndexCorruptionError):
            await gateway.read_candidates("general")
    finally:
        await admin.aclose()
        await gateway.aclose()
