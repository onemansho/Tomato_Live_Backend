import json
from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.security import get_current_user
from app.db.database import get_db, redis_client

router = APIRouter(prefix="/riders", tags=["riders"])

LOCATION_TTL_SECONDS = 60


class RiderLocationUpdate(BaseModel):
    lat: float
    lng: float
    is_available: bool = True


@router.post("/register", status_code=status.HTTP_201_CREATED)
async def register_rider(
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    user_id = current_user["id"]

    existing = await db.execute(
        text("SELECT id, user_id, is_available, current_lat, current_lng FROM riders WHERE user_id = :user_id"),
        {"user_id": user_id},
    )
    row = existing.mappings().one_or_none()
    if row:
        return {
            "message": "Rider profile already exists",
            "rider": {
                "id": str(row["id"]),
                "user_id": str(row["user_id"]),
                "is_available": row["is_available"],
                "current_lat": row["current_lat"],
                "current_lng": row["current_lng"],
            },
        }

    result = await db.execute(
        text("""
            INSERT INTO riders (user_id, is_available)
            VALUES (:user_id, TRUE)
            RETURNING id, user_id, is_available, current_lat, current_lng, updated_at
        """),
        {"user_id": user_id},
    )
    new_row = result.mappings().one()
    await db.commit()

    return {
        "rider": {
            "id": str(new_row["id"]),
            "user_id": str(new_row["user_id"]),
            "is_available": new_row["is_available"],
            "current_lat": new_row["current_lat"],
            "current_lng": new_row["current_lng"],
            "updated_at": new_row["updated_at"].isoformat(),
        }
    }


@router.post("/location")
async def update_location(
    payload: RiderLocationUpdate,
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    user_id = current_user["id"]

    result = await db.execute(
        text("""
            UPDATE riders
            SET current_lat = :lat,
                current_lng = :lng,
                is_available = :is_available,
                updated_at = NOW()
            WHERE user_id = :user_id
            RETURNING id, user_id, is_available, current_lat, current_lng, updated_at
        """),
        {
            "user_id": user_id,
            "lat": payload.lat,
            "lng": payload.lng,
            "is_available": payload.is_available,
        },
    )
    row = result.mappings().one_or_none()
    if not row:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Rider profile not found. Call POST /riders/register first.",
        )
    await db.commit()

    rider_id = str(row["id"])
    location_data = {
        "rider_id": rider_id,
        "lat": payload.lat,
        "lng": payload.lng,
        "is_available": payload.is_available,
    }
    await redis_client.setex(
        f"rider:loc:{rider_id}",
        LOCATION_TTL_SECONDS,
        json.dumps(location_data),
    )

    return {"status": "location_updated", "ttl_seconds": LOCATION_TTL_SECONDS, "location": location_data}


@router.get("/me")
async def get_my_rider_profile(
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    result = await db.execute(
        text("""
            SELECT id, user_id, is_available, current_lat, current_lng, updated_at
            FROM riders
            WHERE user_id = :user_id
        """),
        {"user_id": current_user["id"]},
    )
    row = result.mappings().one_or_none()
    if not row:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Rider profile not found",
        )

    rider_id = str(row["id"])
    live_loc = await redis_client.get(f"rider:loc:{rider_id}")

    return {
        "rider": {
            "id": rider_id,
            "user_id": str(row["user_id"]),
            "is_available": row["is_available"],
            "current_lat": row["current_lat"],
            "current_lng": row["current_lng"],
            "updated_at": row["updated_at"].isoformat(),
        },
        "live_redis_location": json.loads(live_loc) if live_loc else None,
        "is_online": bool(live_loc),
    }


@router.post("/orders/{order_id}/assign")
async def assign_order_to_rider(
    order_id: str,
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    # Find this user's rider profile
    rider_res = await db.execute(
        text("SELECT id, is_available FROM riders WHERE user_id = :user_id"),
        {"user_id": current_user["id"]},
    )
    rider_row = rider_res.mappings().one_or_none()
    if not rider_row:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Rider profile not found",
        )
    if not rider_row["is_available"]:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Rider is currently unavailable",
        )

    # Lock the order row so two riders cannot grab it simultaneously
    order_res = await db.execute(
        text("SELECT id, status, customer_id FROM orders WHERE id = :order_id FOR UPDATE"),
        {"order_id": order_id},
    )
    order_row = order_res.mappings().one_or_none()
    if not order_row:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Order not found",
        )
    if order_row["status"] != "PLACED":
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=f"Order cannot be assigned (current status: {order_row['status']})",
        )

    rider_id = str(rider_row["id"])
    updated = await db.execute(
        text("""
            UPDATE orders
            SET rider_id = :rider_id,
                status = 'ASSIGNED',
                updated_at = NOW()
            WHERE id = :order_id
            RETURNING id, customer_id, restaurant_id, rider_id, status, updated_at
        """),
        {"rider_id": rider_id, "order_id": order_id},
    )
    updated_order = updated.mappings().one()
    await db.commit()

    # Invalidate customer's cached order list
    await redis_client.delete(f"orders:user:{order_row['customer_id']}")

    return {
        "message": "Order assigned successfully",
        "order": {
            "id": str(updated_order["id"]),
            "customer_id": str(updated_order["customer_id"]),
            "restaurant_id": str(updated_order["restaurant_id"]),
            "rider_id": str(updated_order["rider_id"]),
            "status": updated_order["status"],
            "updated_at": updated_order["updated_at"].isoformat(),
        },
    }