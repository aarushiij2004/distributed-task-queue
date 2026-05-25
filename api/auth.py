import time
from fastapi import Header, HTTPException, status, Request
from config import settings
import redis.asyncio as aioredis


async def verify_api_key(x_api_key: str = Header(..., alias="X-API-Key")):
    if x_api_key != settings.API_KEY:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid API key",
        )


async def rate_limit(request: Request, x_api_key: str = Header(..., alias="X-API-Key")):
    await verify_api_key(x_api_key)
    r: aioredis.Redis = request.app.state.redis
    key = f"ratelimit:{x_api_key}:{int(time.time() // 60)}"
    count = await r.incr(key)
    await r.expire(key, 60)
    if count > settings.RATE_LIMIT_PER_MINUTE:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Rate limit exceeded",
            headers={"Retry-After": "60"},
        )
