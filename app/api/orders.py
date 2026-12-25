import json
import asyncio
import math
from decimal import Decimal
from typing import Optional
from fastapi import APIRouter, Depends, Header, HTTPException, Request, status
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.security import get_current_user
from app.db.database import AsyncSessionLocal, get_db, redis_client
from app.services.dispatch import enqueue_order_for_dispatch

router = APIRouter(prefix="/orders", tags=["orders"])

CACHE_TTL_SECONDS = 30

ALLOWED_TRANSITIONS = {
    "PLACED": {"ACCEPTED", "CANCELLED"},
    "ACCEPTED": {"READY", "CANCELLED"},
    "READY": {"PICKED_UP", "CANCELLED"},
    "PICKED_UP": {"DELIVERED"},
    "DELIVERED": set(),
    "CANCELLED": set(),
}


class OrderCreate(BaseModel):
    restaurant_id: str
    total_amount: Decimal = Field(..., gt=0)
    idempotency_key: Optional[str] = None


class OrderStatusUpdate(BaseModel):
    status: str


def _serialize_order(row) -> dict:
    total = float(row["total_amount"])
    return {
        "id": str(row["id"]),
        "customer_id": str(row["customer_id"]),
        "restaurant_id": str(row["restaurant_id"]),
        "rider_id": str(row["rider_id"]) if row["rider_id"] else None,
        "status": row["status"],
        "total": total,
        "total_amount": total,
        "idempotency_key": row["idempotency_key"],
        "created_at": row["created_at"].isoformat(),
        "updated_at": row["updated_at"].isoformat(),
    }


def _haversine_eta_minutes(
    lat1: float,
    lng1: float,
    lat2: float,
    lng2: float,
    speed_kmh: float = 25.0,
) -> Optional[float]:
    r = 6371.0  # Earth radius in km
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)
    a = math.sin(d_phi / 2) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2) ** 2
    distance_km = 2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    return round((distance_km / speed_kmh) * 60, 1)


def _sse_stream(order_id: str) -> StreamingResponse:
    async def event_generator():
        while True:
            async with AsyncSessionLocal() as db:
                result = await db.execute(
                    text("""
                        SELECT o.id, o.rider_id, o.status, o.updated_at,
                               r.lat AS rest_lat, r.lng AS rest_lng
                        FROM orders o
                        JOIN restaurants r ON r.id = o.restaurant_id
                        WHERE o.id = :id
                    """),
                    {"id": order_id},
                )
                order_row = result.mappings().one_or_none()

            if not order_row:
                yield f"data: {json.dumps({'error': 'Order not found'})}\n\n"
                break

            rider_id = str(order_row["rider_id"]) if order_row["rider_id"] else None
            live_loc = None
            eta_minutes = None

            if rider_id:
                raw_loc = await redis_client.get(f"rider:loc:{rider_id}")
                if raw_loc:
                    live_loc = json.loads(raw_loc)
                    eta_minutes = _haversine_eta_minutes(
                        live_loc["lat"],
                        live_loc["lng"],
                        order_row["rest_lat"],
                        order_row["rest_lng"],
                    )

            payload = {
                "order_id": str(order_row["id"]),
                "status": order_row["status"],
                "rider_id": rider_id,
                "rider_online": bool(live_loc),
                "live_location": live_loc,
                "eta_minutes": eta_minutes,
                "updated_at": order_row["updated_at"].isoformat(),
            }
            yield f"data: {json.dumps(payload)}\n\n"

            if order_row["status"] in ("DELIVERED", "CANCELLED"):
                break

            await asyncio.sleep(2.0)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
        },
    )


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_order(
    payload: OrderCreate,
    idempotency_key_header: Optional[str] = Header(default=None, alias="Idempotency-Key"),
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    customer_id = current_user["id"]
    idem_key = idempotency_key_header or payload.idempotency_key

    if idem_key:
        existing = await db.execute(
            text("""
                SELECT id, customer_id, restaurant_id, rider_id, status,
                       total_amount, idempotency_key, created_at, updated_at
                FROM orders
                WHERE idempotency_key = :key
            """),
            {"key": idem_key},
        )
        existing_row = existing.mappings().one_or_none()
        if existing_row:
            return _serialize_order(existing_row)

    rest = await db.execute(
        text("SELECT id, is_open FROM restaurants WHERE id = :id"),
        {"id": payload.restaurant_id},
    )
    rest_row = rest.mappings().one_or_none()
    if not rest_row:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Restaurant not found",
        )
    if not rest_row["is_open"]:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Restaurant is currently closed",
        )

    result = await db.execute(
        text("""
            INSERT INTO orders (customer_id, restaurant_id, total_amount, idempotency_key)
            VALUES (:customer_id, :restaurant_id, :total_amount, :idempotency_key)
            RETURNING id, customer_id, restaurant_id, rider_id, status,
                      total_amount, idempotency_key, created_at, updated_at
        """),
        {
            "customer_id": customer_id,
            "restaurant_id": payload.restaurant_id,
            "total_amount": payload.total_amount,
            "idempotency_key": idem_key,
        },
    )
    row = result.mappings().one()
    await db.commit()

    await redis_client.delete(f"orders:user:{customer_id}")
    return _serialize_order(row)


@router.get("")
async def list_my_orders(
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    customer_id = current_user["id"]
    cache_key = f"orders:user:{customer_id}"

    cached = await redis_client.get(cache_key)
    if cached:
        return {"source": "redis_cache", "data": json.loads(cached)}

    result = await db.execute(
        text("""
            SELECT id, customer_id, restaurant_id, rider_id, status,
                   total_amount, idempotency_key, created_at, updated_at
            FROM orders
            WHERE customer_id = :customer_id
            ORDER BY created_at DESC
        """),
        {"customer_id": customer_id},
    )
    rows = result.mappings().all()
    data = [_serialize_order(r) for r in rows]

    await redis_client.setex(cache_key, CACHE_TTL_SECONDS, json.dumps(data))
    return {"source": "postgres", "data": data}


@router.get("/{order_id}")
async def get_order(
    order_id: str,
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    result = await db.execute(
        text("""
            SELECT id, customer_id, restaurant_id, rider_id, status,
                   total_amount, idempotency_key, created_at, updated_at
            FROM orders
            WHERE id = :id
        """),
        {"id": order_id},
    )
    row = result.mappings().one_or_none()
    if not row:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Order not found",
        )
    return _serialize_order(row)


@router.post("/{order_id}/status")
@router.patch("/{order_id}/status")
async def update_order_status(
    order_id: str,
    payload: OrderStatusUpdate,
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    new_status = payload.status.upper()

    result = await db.execute(
        text("""
            SELECT id, customer_id, rider_id, status
            FROM orders
            WHERE id = :id
            FOR UPDATE
        """),
        {"id": order_id},
    )
    row = result.mappings().one_or_none()
    if not row:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Order not found",
        )

    current_status = row["status"]
    if new_status not in ALLOWED_TRANSITIONS.get(current_status, set()):
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Invalid transition from {current_status} to {new_status}",
        )

    updated = await db.execute(
        text("""
            UPDATE orders
            SET status = :new_status,
                updated_at = NOW()
            WHERE id = :id
            RETURNING id, customer_id, restaurant_id, rider_id, status,
                      total_amount, idempotency_key, created_at, updated_at
        """),
        {"new_status": new_status, "id": order_id},
    )
    updated_row = updated.mappings().one()
    await db.commit()

    await redis_client.delete(f"orders:user:{row['customer_id']}")

    if new_status == "READY":
        await enqueue_order_for_dispatch(order_id)

    return _serialize_order(updated_row)


@router.get("/{order_id}/track")
async def track_order(
    order_id: str,
    request: Request,
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    if "text/event-stream" in request.headers.get("accept", ""):
        return _sse_stream(order_id)

    result = await db.execute(
        text("""
            SELECT id, customer_id, restaurant_id, rider_id, status,
                   total_amount, updated_at
            FROM orders
            WHERE id = :id
        """),
        {"id": order_id},
    )
    order_row = result.mappings().one_or_none()
    if not order_row:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Order not found",
        )

    rider_id = str(order_row["rider_id"]) if order_row["rider_id"] else None
    live_loc = None
    if rider_id:
        raw_loc = await redis_client.get(f"rider:loc:{rider_id}")
        if raw_loc:
            live_loc = json.loads(raw_loc)

    return {
        "order_id": str(order_row["id"]),
        "status": order_row["status"],
        "rider_id": rider_id,
        "rider_online": bool(live_loc),
        "live_location": live_loc,
        "updated_at": order_row["updated_at"].isoformat(),
    }


@router.get("/{order_id}/stream")
async def stream_order_tracking(order_id: str):
    return _sse_stream(order_id)