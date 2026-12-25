import json
import os
import uuid
from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from app.core.security import create_access_token, hash_password
from app.db.database import get_db, redis_client

router = APIRouter(prefix="/eval", tags=["eval"])

ENABLE_EVAL_HOOK = os.getenv("ENABLE_EVAL_HOOK", "true").lower() == "true"


class NearLocation(BaseModel):
    lat: float
    lng: float


class EvalActorsRequest(BaseModel):
    riders: int = Field(default=0, ge=0, le=500)
    restaurants: int = Field(default=0, ge=0, le=100)
    customers: int = Field(default=0, ge=0, le=500)
    near: NearLocation
    rider_capacity: int = Field(default=2, ge=1, le=10)


@router.post("/actors")
async def seed_eval_actors(
    payload: EvalActorsRequest,
    db: AsyncSession = Depends(get_db),
):
    if not ENABLE_EVAL_HOOK:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Eval hook is disabled",
        )

    pw_hash = hash_password("eval-test-pass")
    tag = uuid.uuid4().hex[:8]

    riders_out = []
    restaurants_out = []
    customers_out = []

    # Create riders
    for i in range(payload.riders):
        email = f"rider_{tag}_{i}@eval.local"
        u_res = await db.execute(
            text("""
                INSERT INTO users (name, email, password_hash, role)
                VALUES (:name, :email, :pw, 'rider')
                RETURNING id
            """),
            {"name": f"Eval Rider {i}", "email": email, "pw": pw_hash},
        )
        user_id = str(u_res.scalar_one())

        r_res = await db.execute(
            text("""
                INSERT INTO riders (user_id, is_available, current_lat, current_lng)
                VALUES (:user_id, true, :lat, :lng)
                RETURNING id
            """),
            {
                "user_id": user_id,
                "lat": payload.near.lat,
                "lng": payload.near.lng,
            },
        )
        rider_id = str(r_res.scalar_one())

        token = create_access_token(user_id, "rider")
        riders_out.append({
            "id": rider_id,
            "token": token,
            "capacity": payload.rider_capacity,
        })

        # Seed live location + Redis GEO index
        await redis_client.geoadd("riders:geo", [payload.near.lng, payload.near.lat, rider_id])
        await redis_client.setex(
            f"rider:loc:{rider_id}",
            60,
            json.dumps({
                "rider_id": rider_id,
                "lat": payload.near.lat,
                "lng": payload.near.lng,
                "is_available": True,
            }),
        )

    # Create restaurants
    for i in range(payload.restaurants):
        email = f"rest_{tag}_{i}@eval.local"
        u_res = await db.execute(
            text("""
                INSERT INTO users (name, email, password_hash, role)
                VALUES (:name, :email, :pw, 'restaurant')
                RETURNING id
            """),
            {"name": f"Eval Rest Owner {i}", "email": email, "pw": pw_hash},
        )
        user_id = str(u_res.scalar_one())

        rest_res = await db.execute(
            text("""
                INSERT INTO restaurants (name, lat, lng, is_open)
                VALUES (:name, :lat, :lng, true)
                RETURNING id
            """),
            {
                "name": f"Eval Kitchen {tag}-{i}",
                "lat": payload.near.lat,
                "lng": payload.near.lng,
            },
        )
        rest_id = str(rest_res.scalar_one())

        token = create_access_token(user_id, "restaurant")
        restaurants_out.append({"id": rest_id, "token": token})

    # Create customers
    for i in range(payload.customers):
        email = f"cust_{tag}_{i}@eval.local"
        u_res = await db.execute(
            text("""
                INSERT INTO users (name, email, password_hash, role)
                VALUES (:name, :email, :pw, 'customer')
                RETURNING id
            """),
            {"name": f"Eval Customer {i}", "email": email, "pw": pw_hash},
        )
        user_id = str(u_res.scalar_one())
        token = create_access_token(user_id, "customer")
        customers_out.append({"id": user_id, "token": token})

    await db.commit()
    return {
        "riders": riders_out,
        "restaurants": restaurants_out,
        "customers": customers_out,
    }