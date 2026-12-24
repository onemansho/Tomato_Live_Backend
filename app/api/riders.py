import json
from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.security import get_current_user
from app.db.database import get_db, redis_client
from app.services.dispatch import enqueue_order_for_dispatch

router = APIRouter(prefix="/riders", tags=["riders"])

LOCATION_TTL_SECONDS = 60


class LocationUpdate(BaseModel):
    lat: float
    lng: float
    is_available: bool = True


async def _save_rider_location(rider_id: str, payload: LocationUpdate) -> dict:
    data = {
        "rider_id": rider_id,
        "lat": payload.lat,
        "lng": payload.lng,
        "is_available": payload.is_available,
    }
    await redis_client.geoadd("riders:geo", [payload.lng, payload.lat, rider_id])
    await redis_client.setex(f"rider:loc:{rider_id}", LOCATION_TTL_SECONDS, json.dumps(data))
    return {"status": "ok", "ttl_seconds": LOCATION_TTL_SECONDS, "location": data}


@router.post("/register", status_code=status.HTTP_201_CREATED)
async def register_rider(
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    user_id = current_user["id"]
    existing = await db.execute(
        text("SELECT id, user_id, is_available, capacity FROM riders WHERE user_id = :uid"),
        {"uid": user_id},
    )
    row = existing.mappings().one_or_none()
    if row:
        return {"id": str(row["id"]), "user_id": str(row["user_id"]), "capacity": row["capacity"]}

    res = await db.execute(
        text("""
            INSERT INTO riders (user_id, is_available)
            VALUES (:uid, true)
            RETURNING id, user_id, is_available, capacity
        """),
        {"uid": user_id},
    )
    new_row = res.mappings().one()
    await db.commit()
    return {"id": str(new_row["id"]), "user_id": str(new_row["user_id"]), "capacity": new_row["capacity"]}


@router.post("/location")
async def update_location(
    payload: LocationUpdate,
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    res = await db.execute(
        text("SELECT id FROM riders WHERE user_id = :uid"),
        {"uid": current_user["id"]},
    )
    rider_id = res.scalar_one_or_none()
    if not rider_id:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Rider profile not found")
    return await _save_rider_location(str(rider_id), payload)


@router.post("/{rider_id}/location")
async def update_rider_location_by_id(
    rider_id: str,
    payload: LocationUpdate,
):
    return await _save_rider_location(rider_id, payload)


@router.get("/me")
async def get_my_rider_profile(
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    res = await db.execute(
        text("SELECT id, user_id, is_available, capacity FROM riders WHERE user_id = :uid"),
        {"uid": current_user["id"]},
    )
    row = res.mappings().one_or_none()
    if not row:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Rider profile not found")
    rider_id = str(row["id"])
    raw_loc = await redis_client.get(f"rider:loc:{rider_id}")
    return {
        "id": rider_id,
        "user_id": str(row["user_id"]),
        "is_available": row["is_available"],
        "capacity": row["capacity"],
        "rider_online": bool(raw_loc),
        "live_location": json.loads(raw_loc) if raw_loc else None,
    }


@router.get("/{rider_id}/offers")
async def list_rider_offers(
    rider_id: str,
    db: AsyncSession = Depends(get_db),
):
    res = await db.execute(
        text("""
            SELECT id, order_id
            FROM offers
            WHERE rider_id = :rid
              AND status = 'PENDING'
              AND expires_at > NOW()
            ORDER BY created_at ASC
        """),
        {"rid": rider_id},
    )
    offers = [{"offer_id": str(r["id"]), "order_id": str(r["order_id"])} for r in res.mappings().all()]
    return {"offers": offers}


@router.post("/{rider_id}/offers/{offer_id}/accept")
async def accept_offer(
    rider_id: str,
    offer_id: str,
    db: AsyncSession = Depends(get_db),
):
    # Lock the offer row
    off_res = await db.execute(
        text("""
            SELECT id, order_id, rider_id, status, expires_at
            FROM offers
            WHERE id = :oid AND rider_id = :rid
            FOR UPDATE
        """),
        {"oid": offer_id, "rid": rider_id},
    )
    offer = off_res.mappings().one_or_none()
    if not offer:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Offer not found")

    if offer["status"] != "PENDING":
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=f"Offer already {offer['status']}")

    # Check 30-second timeout
    expired_check = await db.execute(
        text("SELECT expires_at <= NOW() FROM offers WHERE id = :oid"),
        {"oid": offer_id},
    )
    if expired_check.scalar_one():
        await db.execute(
            text("UPDATE offers SET status = 'EXPIRED' WHERE id = :oid"),
            {"oid": offer_id},
        )
        await db.commit()
        await enqueue_order_for_dispatch(str(offer["order_id"]))
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Offer expired")

    # Lock the order row to prevent double assignment
    ord_res = await db.execute(
        text("SELECT id, rider_id, status, customer_id FROM orders WHERE id = :oid FOR UPDATE"),
        {"oid": offer["order_id"]},
    )
    order = ord_res.mappings().one_or_none()
    if not order or order["rider_id"] is not None:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Order already assigned")

    # Enforce rider capacity
    cap_res = await db.execute(
        text("""
            SELECT r.capacity, COUNT(o.id) AS active_orders
            FROM riders r
            LEFT JOIN orders o
                ON o.rider_id = r.id
               AND o.status IN ('READY', 'PICKED_UP')
            WHERE r.id = :rid
            GROUP BY r.id, r.capacity
        """),
        {"rid": rider_id},
    )
    cap = cap_res.mappings().one_or_none()
    if not cap or cap["active_orders"] >= cap["capacity"]:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Rider at full capacity")

    await db.execute(
        text("UPDATE offers SET status = 'ACCEPTED' WHERE id = :oid"),
        {"oid": offer_id},
    )
    await db.execute(
        text("UPDATE orders SET rider_id = :rid, updated_at = NOW() WHERE id = :oid"),
        {"rid": rider_id, "oid": offer["order_id"]},
    )
    await db.commit()
    await redis_client.delete(f"orders:user:{order['customer_id']}")

    return {
        "status": "accepted",
        "offer_id": offer_id,
        "order_id": str(offer["order_id"]),
        "rider_id": rider_id,
    }


@router.post("/orders/{order_id}/assign")
async def assign_order_to_rider(
    order_id: str,
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    r_res = await db.execute(
        text("SELECT id FROM riders WHERE user_id = :uid"),
        {"uid": current_user["id"]},
    )
    rider_id = r_res.scalar_one_or_none()
    if not rider_id:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Rider profile not found")

    o_res = await db.execute(
        text("SELECT id, rider_id, status, customer_id FROM orders WHERE id = :oid FOR UPDATE"),
        {"oid": order_id},
    )
    order = o_res.mappings().one_or_none()
    if not order:
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="Order not found")
    if order["rider_id"] is not None:
        raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="Order already assigned")

    await db.execute(
        text("UPDATE orders SET rider_id = :rid, updated_at = NOW() WHERE id = :oid"),
        {"rid": str(rider_id), "oid": order_id},
    )
    await db.commit()
    await redis_client.delete(f"orders:user:{order['customer_id']}")
    return {"status": "assigned", "order_id": order_id, "rider_id": str(rider_id)}