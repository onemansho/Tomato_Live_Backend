from typing import Set
import asyncio
import json
from datetime import datetime, timedelta, timezone
from sqlalchemy import text
from app.db.database import AsyncSessionLocal, redis_client

DISPATCH_QUEUE_KEY = "dispatch:queue"
OFFER_TTL_SECONDS = 30
SEARCH_RADIUS_KM = 10.0


async def enqueue_order_for_dispatch(order_id: str) -> None:
    """Push order_id onto the Redis dispatch queue (non-blocking)."""
    await redis_client.rpush(DISPATCH_QUEUE_KEY, order_id)


async def _find_nearest_available_rider(db, lat: float, lng: float, excluded_rider_ids: Set[str]):
    """Query Redis GEO for nearest online riders who still have free capacity."""
    try:
        candidates = await redis_client.geosearch(
            "riders:geo",
            longitude=lng,
            latitude=lat,
            radius=SEARCH_RADIUS_KM,
            unit="km",
            sort="ASC",
            count=25,
        )
    except Exception:
        return None

    for rider_id in candidates:
        if rider_id in excluded_rider_ids:
            continue

        # Must still be online (60s TTL key exists)
        loc_raw = await redis_client.get(f"rider:loc:{rider_id}")
        if not loc_raw:
            continue

        # Check capacity against currently active assigned orders
        res = await db.execute(
            text("""
                SELECT r.capacity,
                       COUNT(o.id) AS active_orders
                FROM riders r
                LEFT JOIN orders o
                    ON o.rider_id = r.id
                   AND o.status IN ('READY', 'PICKED_UP')
                WHERE r.id = :rid
                GROUP BY r.id, r.capacity
            """),
            {"rid": rider_id},
        )
        row = res.mappings().one_or_none()
        if row and row["active_orders"] < row["capacity"]:
            return rider_id

    return None


async def dispatch_single_order(order_id: str) -> None:
    async with AsyncSessionLocal() as db:
        # Expire any stale pending offers for this order
        await db.execute(
            text("""
                UPDATE offers
                SET status = 'EXPIRED'
                WHERE order_id = :oid
                  AND status = 'PENDING'
                  AND expires_at <= NOW()
            """),
            {"oid": order_id},
        )
        await db.commit()

        # Check order still needs a rider
        ord_res = await db.execute(
            text("""
                SELECT id, restaurant_id, rider_id, status
                FROM orders
                WHERE id = :oid
            """),
            {"oid": order_id},
        )
        order = ord_res.mappings().one_or_none()
        if not order or order["rider_id"] is not None or order["status"] != "READY":
            return

        # Skip if there is already a live PENDING offer
        pending_res = await db.execute(
            text("""
                SELECT id FROM offers
                WHERE order_id = :oid
                  AND status = 'PENDING'
                  AND expires_at > NOW()
                LIMIT 1
            """),
            {"oid": order_id},
        )
        if pending_res.first():
            return

        # Exclude riders who already got an offer for this order
        prev_res = await db.execute(
            text("SELECT rider_id FROM offers WHERE order_id = :oid"),
            {"oid": order_id},
        )
        excluded = {str(r[0]) for r in prev_res.all()}

        # Use Prayagraj/default coordinates if restaurant has no lat/lng column yet
        rest_lat, rest_lng = 25.4358, 81.8463
        rider_id = await _find_nearest_available_rider(db, rest_lat, rest_lng, excluded)
        if not rider_id:
            return

        expires_at = datetime.now(timezone.utc) + timedelta(seconds=OFFER_TTL_SECONDS)
        await db.execute(
            text("""
                INSERT INTO offers (order_id, rider_id, status, expires_at)
                VALUES (:oid, :rid, 'PENDING', :expires_at)
            """),
            {"oid": order_id, "rid": rider_id, "expires_at": expires_at},
        )
        await db.commit()


async def dispatch_worker_loop() -> None:
    """Background worker consuming dispatch:queue and expiring stale offers."""
    while True:
        try:
            order_id = await redis_client.lpop(DISPATCH_QUEUE_KEY)
            if order_id:
                await dispatch_single_order(order_id)
            else:
                # Periodically sweep expired offers and re-enqueue unassigned READY orders
                async with AsyncSessionLocal() as db:
                    expired = await db.execute(
                        text("""
                            UPDATE offers
                            SET status = 'EXPIRED'
                            WHERE status = 'PENDING' AND expires_at <= NOW()
                            RETURNING order_id
                        """)
                    )
                    requeue_ids = {str(r[0]) for r in expired.all()}
                    await db.commit()
                    for oid in requeue_ids:
                        await enqueue_order_for_dispatch(oid)
                await asyncio.sleep(1.0)
        except asyncio.CancelledError:
            break
        except Exception:
            await asyncio.sleep(1.0)