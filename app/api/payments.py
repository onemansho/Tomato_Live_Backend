import hashlib
import hmac
import json
import os
import time
from fastapi import APIRouter, Depends, Header, HTTPException, Request, status
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from app.db.database import get_db, redis_client

router = APIRouter(prefix="/payments", tags=["payments"])

WEBHOOK_SECRET = os.getenv("WEBHOOK_SECRET", "whsec_aiopen_r2_test")
WEBHOOK_TOLERANCE_SECONDS = 300
IDEMPOTENCY_TTL_SECONDS = 86400  # 24 hours


def _verify_signature(raw_body: bytes, sig_header: str) -> None:
    if not sig_header:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing X-Signature header",
        )

    parts = {}
    for item in sig_header.split(","):
        if "=" in item:
            k, v = item.strip().split("=", 1)
            parts[k] = v

    timestamp = parts.get("t")
    signature = parts.get("v1")
    if not timestamp or not signature:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Malformed X-Signature header",
        )

    try:
        ts_int = int(timestamp)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid timestamp in X-Signature",
        )

    if abs(time.time() - ts_int) > WEBHOOK_TOLERANCE_SECONDS:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Webhook timestamp expired",
        )

    signed_payload = f"{timestamp}.".encode("utf-8") + raw_body
    expected = hmac.new(
        WEBHOOK_SECRET.encode("utf-8"),
        signed_payload,
        hashlib.sha256,
    ).hexdigest()

    if not hmac.compare_digest(expected, signature):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid webhook signature",
        )


@router.post("/webhook")
async def payment_webhook(
    request: Request,
    x_signature: str = Header(default="", alias="X-Signature"),
    db: AsyncSession = Depends(get_db),
):
    raw_body = await request.body()
    _verify_signature(raw_body, x_signature)

    try:
        payload = json.loads(raw_body.decode("utf-8"))
    except json.JSONDecodeError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Invalid JSON payload",
        )

    event_id = payload.get("id")
    event_type = payload.get("type")
    data = payload.get("data") or {}
    order_id = data.get("order_id")

    if not event_id or not event_type or not order_id:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Missing required fields: id, type, data.order_id",
        )

    # Idempotency / replay protection
    event_key = f"webhook:event:{event_id}"
    acquired = await redis_client.set(event_key, "1", nx=True, ex=IDEMPOTENCY_TTL_SECONDS)
    if not acquired:
        return {"status": "ignored", "reason": "duplicate_event", "event_id": event_id}

    if event_type == "payment.succeeded":
        result = await db.execute(
            text("""
                SELECT id, customer_id, status
                FROM orders
                WHERE id = :id
                FOR UPDATE
            """),
            {"id": order_id},
        )
        order_row = result.mappings().one_or_none()
        if not order_row:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Order not found",
            )

        if order_row["status"] == "PLACED":
            await db.execute(
                text("""
                    UPDATE orders
                    SET status = 'ACCEPTED',
                        updated_at = NOW()
                    WHERE id = :id
                """),
                {"id": order_id},
            )
            await db.commit()
            await redis_client.delete(f"orders:user:{order_row['customer_id']}")

    return {"status": "processed", "event_id": event_id, "order_id": order_id}