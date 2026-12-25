from typing import Optional, Set, Tuple
import asyncio
from datetime import datetime, timedelta, timezone
from sqlalchemy import text
from app.db.database import AsyncSessionLocal, redis_client

DISPATCH_QUEUE_KEY = "dispatch:queue"
OFFER_TTL_SECONDS = 30
SEARCH_RADIUS_KM = 10.0


async def enqueue_order_for_dispatch(order_id: str) -> None:
    """Push order_id onto the Redis dispatch queue (non-blocking)."""
    await redis_client.rpush(DISPATCH_QUEUE_KEY, order_id)


async def _get_surge_context(db) -> Tuple[float, float]:
    """Return (search_radius_km, surge_multiplier) based on live demand vs online riders."""
    ready_res = await db.execute(
        text("SELECT COUNT(*) FROM orders WHERE status = 'READY' AND rider_id IS NULL")
    )
    pending_orders = ready_res.scalar() or 0
    online_riders = await redis_client.zcard("riders:geo") or 1

    surge_ratio = pending_orders / online_riders
    if surge_ratio >= 2.0:
        return 20.0, 1.5    # high surge: widen radius + 1.5x multiplier
    if surge_ratio >= 1.2:
        return 15.0, 1.25   # moderate surge: widen radius + 1.25x multiplier
    return SEARCH_RADIUS_KM, 1.0  # normal


async def _find_batchable_rider(
    db,
    restaurant_id: str,
    excluded_rider_ids: Set[str],
) -> Optional[Tuple[str, str]]:
    """Find an online rider with 1 active order from the same restaurant and free capacity.

    Returns (rider_id, batched_with_order_id) or None.
    """
    res = await db.execute(
        text("""
            SELECT r.id AS rider_id,
                   MIN(o.id::text) AS existing_order_id,
                   COUNT(o.id) AS active_orders,
                   r.capacity
            FROM riders r
            JOIN orders o
                ON o.rider_id = r.id
               AND o.status IN ('READY', 'PICKED_UP')
            GROUP BY r.id, r.capacity
            HAVING COUNT(o.id) = 1
               AND r.capacity >= 2
               AND BOOL_OR(o.restaurant_id = :rest_id)
        """),
        {"rest_id": restaurant_id},
    )
    for row in res.mappings().all():
        rider_id = str(row["rider_id"])
        if rider_id in excluded_rider_ids:
            continue

        # Must still be online (60s TTL key exists)
        loc_raw = await redis_client.get(f"rider:loc:{rider_id}")
        if not loc_raw:
            await redis_client.zrem("riders:geo", rider_id)
            continue

        return rider_id, str(row["existing_order_id"])

    return None


async def _find_nearest_available_rider(
    db,
    lat: float,
    lng: float,
    excluded_rider_ids: Set[str],
    radius_km: float = SEARCH_RADIUS_KM,
):
    """Query Redis GEO for nearest online riders who still have free capacity."""
    try:
        candidates = await redis_client.geosearch(
            "riders:geo",
            longitude=lng,
            latitude=lat,
            radius=radius_km,
            unit="km",
            sort="ASC",
            count=500,
        )
    except Exception as e:
        print(f"[DISPATCH] geosearch error: {type(e).__name__}: {e}")
        return None

    for raw_rid in candidates:
        rider_id = raw_rid.decode() if isinstance(raw_rid, bytes) else str(raw_rid)
        if rider_id in excluded_rider_ids:
            continue

        # Must still be online (60s TTL key exists); prune stale GEO entry if expired
        loc_raw = await redis_client.get(f"rider:loc:{rider_id}")
        if not loc_raw:
            await redis_client.zrem("riders:geo", rider_id)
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


async def dispatch_single_order(order_id: str) -> bool:
    """Try to create a dispatch offer for one order. Returns True if an offer was created."""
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
            return False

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
            return False

        # Exclude riders who already got an offer for this order
        prev_res = await db.execute(
            text("SELECT rider_id FROM offers WHERE order_id = :oid"),
            {"oid": order_id},
        )
        excluded = {str(r[0]) for r in prev_res.all()}

        # Compute dynamic surge radius & multiplier
        radius_km, surge_multiplier = await _get_surge_context(db)

        # 1. Try 2-order route batching first (same restaurant, online rider with capacity >= 2)
        batched_with = None
        batch_match = await _find_batchable_rider(db, str(order["restaurant_id"]), excluded)
        if batch_match:
            rider_id, batched_with = batch_match
        else:
            # 2. Fall back to nearest available online rider within surge-adjusted radius
            rest_lat, rest_lng = 25.4358, 81.8463
            rider_id = await _find_nearest_available_rider(
                db, rest_lat, rest_lng, excluded, radius_km=radius_km
            )
            if not rider_id:
                return False

        expires_at = datetime.now(timezone.utc) + timedelta(seconds=OFFER_TTL_SECONDS)
        await db.execute(
            text("""
                INSERT INTO offers (order_id, rider_id, status, expires_at)
                VALUES (:oid, :rid, 'PENDING', :expires_at)
            """),
            {"oid": order_id, "rid": rider_id, "expires_at": expires_at},
        )
        await db.commit()

        # Cache surge & batch metadata for this offer (matches offer TTL)
        await redis_client.setex(
            f"offer:surge:{order_id}:{rider_id}",
            OFFER_TTL_SECONDS,
            str(surge_multiplier),
        )
        if batched_with:
            await redis_client.setex(
                f"offer:batch:{order_id}:{rider_id}",
                OFFER_TTL_SECONDS,
                batched_with,
            )
            print(
                f"[DISPATCH] BATCHED order {order_id} with {batched_with} -> "
                f"rider {rider_id} (surge={surge_multiplier}x)"
            )
        else:
            print(
                f"[DISPATCH] Created offer for order {order_id} -> rider {rider_id} "
                f"(surge={surge_multiplier}x, radius={radius_km}km)"
            )
        return True


async def sweep_unassigned_ready_orders() -> None:
    """Expire stale offers and dispatch any READY orders without a live offer."""
    async with AsyncSessionLocal() as db:
        await db.execute(
            text("""
                UPDATE offers
                SET status = 'EXPIRED'
                WHERE status = 'PENDING' AND expires_at <= NOW()
            """)
        )
        res = await db.execute(
            text("""
                SELECT o.id
                FROM orders o
                WHERE o.status = 'READY'
                  AND o.rider_id IS NULL
                  AND NOT EXISTS (
                      SELECT 1 FROM offers f
                      WHERE f.order_id = o.id
                        AND f.status = 'PENDING'
                        AND f.expires_at > NOW()
                  )
                ORDER BY o.id ASC
                LIMIT 20
            """)
        )
        ready_order_ids = [str(r[0]) for r in res.all()]
        await db.commit()

    for oid in ready_order_ids:
        await dispatch_single_order(oid)


async def dispatch_worker_loop() -> None:
    """Background worker consuming dispatch:queue and sweeping unassigned READY orders."""
    print("[DISPATCH] Worker loop started.")
    while True:
        try:
            order_id = await redis_client.lpop(DISPATCH_QUEUE_KEY)
            if order_id:
                oid_str = order_id.decode() if isinstance(order_id, bytes) else str(order_id)
                await dispatch_single_order(oid_str)
            else:
                await sweep_unassigned_ready_orders()
                await asyncio.sleep(1.0)
        except asyncio.CancelledError:
            print("[DISPATCH] Worker loop stopped.")
            break
        except Exception as e:
            print(f"[DISPATCH WORKER ERROR]: {type(e).__name__}: {e}")
            await asyncio.sleep(1.0)