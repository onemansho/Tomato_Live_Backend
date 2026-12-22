import json
from decimal import Decimal
from typing import Optional
from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.security import get_current_user
from app.db.database import get_db, redis_client

router = APIRouter(prefix="/orders", tags=["orders"])

CACHE_TTL_SECONDS = 30

ALLOWED_TRANSITIONS = {
    "PLACED": {"ASSIGNED", "CANCELLED"},
    "ASSIGNED": {"PICKED_UP", "CANCELLED"},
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
    return {
        "id": str(row["id"]),
        "customer_id": str(row["customer_id"]),
        "restaurant_id": str(row["restaurant_id"]),
        "rider_id": str(row["rider_id"]) if row["rider_id"] else None,
        "status": row["status"],
        "total_amount": float(row["total_amount"]),
        "idempotency_key": row["idempotency_key"],
        "created_at": row["created_at"].isoformat(),
        "updated_at": row["updated_at"].isoformat(),
    }


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_order(
    payload: OrderCreate,
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    customer_id = current_user["id"]

    # 1. Check idempotency key to prevent duplicate orders
    if payload.idempotency_key:
        existing = await db.execute(
            text("""
                SELECT id, customer_id, restaurant_id, rider_id, status,
                       total_amount, idempotency_key, created_at, updated_at
                FROM orders
                WHERE idempotency_key = :key
            """),
            {"key": payload.idempotency_key},
        )
        existing_row = existing.mappings().one_or_none()
        if existing_row:
            return {
                "message": "Order already exists (idempotent replay)",
                "order": _serialize_order(existing_row),
            }

    # 2. Verify restaurant exists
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

    # 3. Create the order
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
            "idempotency_key": payload.idempotency_key,
        },
    )
    row = result.mappings().one()
    await db.commit()

    # Invalidate this user's cached order list
    await redis_client.delete(f"orders:user:{customer_id}")

    return {"order": _serialize_order(row)}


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
            WHERE id = :id AND customer_id = :customer_id
        """),
        {"id": order_id, "customer_id": current_user["id"]},
    )
    row = result.mappings().one_or_none()
    if not row:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Order not found",
        )
    return _serialize_order(row)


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

    # Invalidate customer's cached order list
    await redis_client.delete(f"orders:user:{row['customer_id']}")

    return {
        "message": f"Order status updated to {new_status}",
        "order": _serialize_order(updated_row),
    }


@router.get("/{order_id}/track")
async def track_order(
    order_id: str,
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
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