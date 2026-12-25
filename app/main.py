from contextlib import asynccontextmanager
from fastapi import FastAPI, Depends
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from app.db.database import engine, redis_client, get_db
from app.api.auth import router as auth_router
from app.api.restaurants import router as restaurants_router
from app.api.orders import router as orders_router
from app.api.riders import router as riders_router
from app.api.payments import router as payments_router
from app.api.eval import router as eval_router
import asyncio
from app.services.dispatch import dispatch_worker_loop
from app.core.rate_limit import rate_limit_middleware
from app.api import support
@asynccontextmanager
async def lifespan(app: FastAPI):
    worker_task = asyncio.create_task(dispatch_worker_loop())
    yield
    worker_task.cancel()
    await engine.dispose()
    await redis_client.aclose()


app = FastAPI(title="Tomato Live API", lifespan=lifespan)
app.middleware("http")(rate_limit_middleware)
app.include_router(auth_router, prefix="/api")
app.include_router(restaurants_router, prefix="/api")
app.include_router(orders_router, prefix="/api")
app.include_router(riders_router, prefix="/api")
app.include_router(payments_router, prefix="/api")
app.include_router(eval_router, prefix="/api")
app.include_router(support.router, prefix="/api")

@app.get("/health")
async def health_check(db: AsyncSession = Depends(get_db)):
    await db.execute(text("SELECT 1"))
    redis_ok = await redis_client.ping()
    return {
        "status": "ok",
        "database": "connected",
        "redis": "connected" if redis_ok else "error",
    }