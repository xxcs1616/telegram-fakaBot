import redis.asyncio as aioredis
import asyncio
import json
from typing import Optional, Union
from redis.exceptions import ConnectionError, TimeoutError

class RedisService:
    def __init__(self, redis_url: str, max_retries: int = 3):
        self.redis_url = redis_url
        self.redis: Optional[aioredis.Redis] = None
        self.max_retries = max_retries

    async def connect(self):
        if not self.redis:
            self.redis = await aioredis.from_url(
                self.redis_url,
                decode_responses=True,
                health_check_interval=30 
            )

    async def _execute(self, func, *args, **kwargs):
        attempt = 0
        while attempt < self.max_retries:
            await self.connect()
            try:
                return await func(*args, **kwargs)
            except (ConnectionError, TimeoutError):
                # 关闭旧连接并重建
                if self.redis:
                    await self.redis.close()
                self.redis = None
                attempt += 1
                if attempt >= self.max_retries:
                    raise
                await asyncio.sleep(0.5)  # 等待 0.5 秒再重试

    async def set(self, key: str, value: Union[str, dict], expire: Optional[int] = 0):
        if isinstance(value, dict):
            value = json.dumps(value)
        ex = expire if (expire and expire > 0) else None
        return await self._execute(self.redis.set, key, value, ex=ex)

    async def get(self, key: str) -> Optional[Union[str, dict]]:
        value = await self._execute(self.redis.get, key)
        try:
            return json.loads(value)
        except (TypeError, json.JSONDecodeError):
            return value

    async def delete(self, *keys: str):
        return await self._execute(self.redis.delete, *keys)

    async def exists(self, *keys: str) -> bool:
        result = await self._execute(self.redis.exists, *keys)
        return result > 0

    async def incr(self, key: str, amount: float = 1.0):
        return await self._execute(self.redis.incrbyfloat, key, amount)

    async def scan(self, cursor=0, match=None, count=None):
        return await self._execute(self.redis.scan, cursor=cursor, match=match, count=count)

    async def close(self):
        if self.redis:
            await self.redis.close()
            self.redis = None

redis = RedisService("redis://localhost:6379/9")
