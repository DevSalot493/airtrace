import asyncio
import os
import time
import uuid
from collections.abc import AsyncIterator

import pytest
from dotenv import load_dotenv
from redis.asyncio import Redis

from aqm.core.budget import CallBudget

load_dotenv()
URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")


@pytest.fixture
async def redis() -> AsyncIterator[Redis]:
    client = Redis.from_url(URL)
    yield client
    await client.aclose()


@pytest.fixture
async def key(redis: Redis) -> AsyncIterator[str]:
    name = f"test:budget:{uuid.uuid4().hex}"
    yield name
    await redis.delete(f"{name}:calls", f"{name}:cooldown")


async def test_calls_over_the_limit_are_told_to_wait(redis: Redis, key: str) -> None:
    budget = CallBudget(redis, key, [(3, 60.0)])
    assert [await budget.try_acquire() for _ in range(3)] == [0, 0, 0]
    assert 0 < await budget.try_acquire() <= 60


async def test_concurrent_clients_share_one_budget(key: str) -> None:
    clients = [Redis.from_url(URL) for _ in range(4)]
    budgets = [CallBudget(c, key, [(10, 60.0)]) for c in clients]
    waits = await asyncio.gather(*(budgets[i % 4].try_acquire() for i in range(50)))
    for client in clients:
        await client.aclose()
    assert sum(w == 0 for w in waits) == 10


async def test_longer_window_still_applies_after_short_one_clears(redis: Redis, key: str) -> None:
    budget = CallBudget(redis, key, [(5, 0.2), (7, 60.0)])
    assert [await budget.try_acquire() for _ in range(5)] == [0] * 5
    await asyncio.sleep(0.25)
    assert [await budget.try_acquire() for _ in range(2)] == [0, 0]
    assert await budget.try_acquire() > 1


async def test_acquire_waits_for_the_window_to_slide(redis: Redis, key: str) -> None:
    budget = CallBudget(redis, key, [(2, 1.0)])
    start = time.monotonic()
    for _ in range(3):
        await budget.acquire()
    assert time.monotonic() - start >= 0.9


async def test_cooldown_blocks_every_client(redis: Redis, key: str) -> None:
    await CallBudget(redis, key).block_for(30)
    assert 29 < await CallBudget(redis, key).try_acquire() <= 30
