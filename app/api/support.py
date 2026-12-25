import json
import math
from typing import Optional
from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.security import get_current_user
from app.db.database import get_db, redis_client

router = APIRouter(prefix="/support", tags=["support"])


class SupportAskRequest(BaseModel):
    order_id: str
    question: str = Field(..., min_length=1)


def _haversine_eta_minutes(
    lat1: float,
    lng1: float,
    lat2: float,
    lng2: float,
    speed_kmh: float = 25.0,
) -> float:
    r = 6371.0
    phi1, phi2 = math.radians(lat1), math.radians(lat2)
    d_phi = math.radians(lat2 - lat1)
    d_lambda = math.radians(lng2 - lng1)
    a = (
        math.sin(d_phi / 2) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(d_lambda / 2) ** 2
    )
    distance_km = 2 * r * math.atan2(math.sqrt(a), math.sqrt(1 - a))
    return round((distance_km / speed_kmh) * 60, 1)


async def _tool_get_order_snapshot(db: AsyncSession, order_id: str) -> Optional[dict]:
    """Tool call: fetch live ground-truth order state from PostgreSQL + Redis."""
    res = await db.execute(
        text("""
            SELECT o.id, o.customer_id, o.restaurant_id, o.rider_id, o.status,
                   o.total_amount, o.created_at, o.updated_at,
                   r.lat AS rest_lat, r.lng AS rest_lng
            FROM orders o
            JOIN restaurants r ON r.id = o.restaurant_id
            WHERE o.id = :id
        """),
        {"id": order_id},
    )
    row = res.mappings().one_or_none()
    if not row:
        return None

    rider_id = str(row["rider_id"]) if row["rider_id"] else None
    rider_online = False
    live_loc = None
    eta_minutes = None

    if rider_id:
        raw_loc = await redis_client.get(f"rider:loc:{rider_id}")
        if raw_loc:
            rider_online = True
            live_loc = json.loads(raw_loc)
            eta_minutes = _haversine_eta_minutes(
                live_loc["lat"],
                live_loc["lng"],
                row["rest_lat"],
                row["rest_lng"],
            )

    # Check if there is currently a live pending offer
    offer_res = await db.execute(
        text("""
            SELECT id, status, expires_at
            FROM offers
            WHERE order_id = :oid
            ORDER BY expires_at DESC
            LIMIT 1
        """),
        {"oid": order_id},
    )
    latest_offer = offer_res.mappings().one_or_none()

    return {
        "order_id": str(row["id"]),
        "status": row["status"],
        "total": float(row["total_amount"]),
        "rider_id": rider_id,
        "rider_online": rider_online,
        "live_location": live_loc,
        "eta_minutes": eta_minutes,
        "latest_offer_status": latest_offer["status"] if latest_offer else None,
        "created_at": row["created_at"].isoformat(),
        "updated_at": row["updated_at"].isoformat(),
    }


def _classify_delay_reason(snapshot: dict) -> str:
    """Classify ops delay reason strictly from observed system state."""
    st = snapshot["status"]
    if st == "DELIVERED":
        return "NO_DELAY_DELIVERED"
    if st == "CANCELLED":
        return "ORDER_CANCELLED"
    if st == "PLACED":
        return "AWAITING_PAYMENT_OR_CONFIRMATION"
    if st == "ACCEPTED":
        return "RESTAURANT_PREPARING"
    if st == "READY":
        if not snapshot["rider_id"]:
            if snapshot["latest_offer_status"] == "PENDING":
                return "AWAITING_RIDER_ACCEPTANCE"
            if snapshot["latest_offer_status"] == "EXPIRED":
                return "NO_RIDER_ACCEPTED_RETRYING"
            return "NO_RIDER_AVAILABLE"
        if not snapshot["rider_online"]:
            return "RIDER_OFFLINE"
        return "RIDER_EN_ROUTE_TO_RESTAURANT"
    if st == "PICKED_UP":
        if not snapshot["rider_online"]:
            return "RIDER_OFFLINE"
        return "IN_TRANSIT_TO_CUSTOMER"
    return "UNKNOWN"


def _build_grounded_answer(snapshot: dict, delay_reason: str, question: str) -> str:
    q = question.lower()
    st = snapshot["status"]
    oid = snapshot["order_id"]

    if "late" in q or "delay" in q or "why" in q:
        reason_map = {
            "NO_DELAY_DELIVERED": f"Order {oid} is already DELIVERED.",
            "ORDER_CANCELLED": f"Order {oid} has been CANCELLED.",
            "AWAITING_PAYMENT_OR_CONFIRMATION": f"Order {oid} is currently PLACED and waiting for payment/restaurant confirmation.",
            "RESTAURANT_PREPARING": f"Order {oid} is ACCEPTED and still being prepared by the restaurant.",
            "AWAITING_RIDER_ACCEPTANCE": f"Order {oid} is READY and a dispatch offer is currently pending rider acceptance.",
            "NO_RIDER_ACCEPTED_RETRYING": f"Order {oid} is READY; the previous rider offer expired and the dispatcher is retrying.",
            "NO_RIDER_AVAILABLE": f"Order {oid} is READY, but no free online rider is currently assigned.",
            "RIDER_OFFLINE": f"Order {oid} has status {st}, but the assigned rider is currently offline (no ping in the last 60 seconds).",
            "RIDER_EN_ROUTE_TO_RESTAURANT": f"Order {oid} is READY with rider {snapshot['rider_id']} heading to the restaurant (ETA: {snapshot['eta_minutes']} min).",
            "IN_TRANSIT_TO_CUSTOMER": f"Order {oid} is PICKED_UP and in transit (ETA: {snapshot['eta_minutes']} min).",
        }
        return reason_map.get(delay_reason, f"Order {oid} is currently in status {st}.")

    # Default: "where is my order?"
    base = f"Order {oid} is currently {st}."
    if snapshot["rider_id"]:
        if snapshot["rider_online"] and snapshot["eta_minutes"] is not None:
            base += f" Rider {snapshot['rider_id']} is online (ETA: {snapshot['eta_minutes']} min)."
        else:
            base += f" Rider {snapshot['rider_id']} is assigned but currently offline."
    return base


@router.post("/ask")
async def ask_support(
    payload: SupportAskRequest,
    current_user: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_db),
):
    snapshot = await _tool_get_order_snapshot(db, payload.order_id)
    if not snapshot:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Order not found",
        )

    delay_reason = _classify_delay_reason(snapshot)
    answer = _build_grounded_answer(snapshot, delay_reason, payload.question)

    return {
        "order_id": snapshot["order_id"],
        "status": snapshot["status"],
        "answer": answer,
        "delay_reason": delay_reason,
        "eta_minutes": snapshot["eta_minutes"],
        "tool_calls": [
            {"tool": "get_order_snapshot", "order_id": snapshot["order_id"]},
            {"tool": "classify_delay_reason", "result": delay_reason},
        ],
        "data": snapshot,
    }