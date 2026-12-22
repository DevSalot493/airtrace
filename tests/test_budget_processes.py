import asyncio
import multiprocessing
import os
import time
import uuid
from multiprocessing.queues import Queue

from dotenv import load_dotenv
from redis.asyncio import Redis

from aqm.core.budget import CallBudget

load_dotenv()
URL = os.environ.get("REDIS_URL", "redis://localhost:6379/0")
LIMIT = 10
WINDOW = 2.0
PROCESSES = 4
CALLS_EACH = 12
TOLERANCE = 0.05  # recording a timestamp happens a moment after Redis grants the call


async def _hammer(key: str) -> list[float]:
    client = Redis.from_url(URL)
    budget = CallBudget(client, key, [(LIMIT, WINDOW)])
    stamps: list[float] = []
    for _ in range(CALLS_EACH):
        await budget.acquire()
        stamps.append(time.time())
    await client.aclose()
    return stamps


def _run(key: str, out: Queue[list[float]]) -> None:
    out.put(asyncio.run(_hammer(key)))


async def test_separate_processes_never_exceed_the_shared_limit() -> None:
    key = f"test:budget:{uuid.uuid4().hex}"
    ctx = multiprocessing.get_context("spawn")
    out: Queue[list[float]] = ctx.Queue()
    procs = [ctx.Process(target=_run, args=(key, out)) for _ in range(PROCESSES)]
    for p in procs:
        p.start()
    results = [await asyncio.to_thread(out.get, True, 90) for _ in procs]
    for p in procs:
        p.join(timeout=15)

    client = Redis.from_url(URL)
    await client.delete(f"{key}:calls", f"{key}:cooldown")
    await client.aclose()

    stamps = sorted(t for result in results for t in result)
    assert [p.exitcode for p in procs] == [0] * PROCESSES
    assert len(stamps) == PROCESSES * CALLS_EACH
    worst = max(sum(s <= t < s + WINDOW - TOLERANCE for t in stamps) for s in stamps)
    assert worst <= LIMIT
    assert stamps[-1] - stamps[0] >= 6  # 48 calls at 10 per 2s cannot finish sooner
