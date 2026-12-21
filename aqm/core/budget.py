"""Shared OpenAQ call budget: a sliding-window log in Redis, checked and updated atomically."""

import asyncio
import uuid
from collections.abc import Sequence

from redis.asyncio import Redis

# OpenAQ allows 60/min and 2000/h; the margin covers network delay between us and the server.
DEFAULT_LIMITS: tuple[tuple[int, float], ...] = ((55, 60.0), (1900, 3600.0))

# KEYS[1] = call log (sorted set scored by ms), KEYS[2] = cooldown flag
# ARGV = unique member, then (limit, window_ms) pairs with the longest window last
# Returns 0 if the call is allowed (and records it), else milliseconds to wait.
ACQUIRE = """
local blocked = redis.call('PTTL', KEYS[2])
if blocked > 0 then
    return blocked
end
local t = redis.call('TIME')
local now = t[1] * 1000 + math.floor(t[2] / 1000)
local longest = tonumber(ARGV[#ARGV])
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now - longest)
local wait = 0
for i = 2, #ARGV, 2 do
    local limit = tonumber(ARGV[i])
    local window = tonumber(ARGV[i + 1])
    local from = '(' .. (now - window)
    local used = redis.call('ZCOUNT', KEYS[1], from, '+inf')
    if used >= limit then
        local oldest = redis.call('ZRANGEBYSCORE', KEYS[1], from, '+inf',
            'WITHSCORES', 'LIMIT', used - limit, 1)
        wait = math.max(wait, tonumber(oldest[2]) + window - now)
    end
end
if wait > 0 then
    return wait
end
redis.call('ZADD', KEYS[1], now, ARGV[1])
redis.call('PEXPIRE', KEYS[1], longest)
return 0
"""


class CallBudget:
    def __init__(
        self,
        redis: Redis,
        key: str = "aqm:openaq",
        limits: Sequence[tuple[int, float]] = DEFAULT_LIMITS,
    ) -> None:
        self._redis = redis
        self._log = f"{key}:calls"
        self._cooldown = f"{key}:cooldown"
        self._limits = sorted(limits, key=lambda pair: pair[1])
        self._script = redis.register_script(ACQUIRE)

    async def try_acquire(self) -> float:
        """Take one call if allowed. Returns 0, or the seconds to wait before retrying."""
        args: list[str | int] = [uuid.uuid4().hex]
        for limit, seconds in self._limits:
            args += [limit, int(seconds * 1000)]
        wait_ms = await self._script(keys=[self._log, self._cooldown], args=args)
        return int(wait_ms) / 1000

    async def acquire(self) -> None:
        """Wait until a call is allowed, then take it."""
        while (wait := await self.try_acquire()) > 0:
            await asyncio.sleep(wait)

    async def block_for(self, seconds: float) -> None:
        """Stop every worker sharing this key, for example after a 429."""
        await self._redis.set(self._cooldown, "1", px=max(1, int(seconds * 1000)))
