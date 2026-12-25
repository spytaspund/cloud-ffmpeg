from fastapi import FastAPI
from fastapi.responses import JSONResponse
from contextlib import asynccontextmanager
from config import settings
import asyncpg
import redis.asyncio as aioredis

@asynccontextmanager
async def lifespan(app: FastAPI):
    # создаём клиенты pSQL и Redis ОДИН РАЗ при старте сервера
    app.state.db = await asyncpg.create_pool(settings.database_url, min_size = 1, max_size = 10)
    app.state.redis = aioredis.from_url(settings.redis_url, decode_responses = True)

    yield # конец настройки - дальше идёт оснавная логика fastAPI

    # остановка сервера - закрываем клиентские соединения
    await app.state.db.close()
    await app.state.redis.aclose()

app = FastAPI(lifespan = lifespan)

@app.get("/health")
async def home():
    checks = {"database": "ok", "queue": "ok"}

    try:
        async with app.state.db.acquire() as conn:
            await conn.fetchval("SELECT 1")
    except Exception as e:
        checks["database"] = f"error ({e})"

    try:
        await app.state.redis.ping()
    except Exception as e:
        checks["queue"] = f"error ({e})"

    healthy = checks["database"] == "ok" and checks["queue"] == "ok"
    return JSONResponse(status_code = 200 if healthy else 503, content = {"status": "ok" if healthy else "degraded", "checks": checks})