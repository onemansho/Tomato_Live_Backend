import json
from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession
from app.db.database import get_db, redis_client

router = APIRouter(prefix="/restaurants", tags=["restaurants"])

CACHE_KEY = "restaurants:list"
CACHE_TTL_SECONDS = 60


class RestaurantCreate(BaseModel):
    name: str
    lat: float
    lng: float
    is_open: bool = True


@router.post("", status_code=status.HTTP_201_CREATED)
async def create_restaurant(
    payload: RestaurantCreate,
    db: AsyncSession = Depends(get_db),
):
    result = await db.execute(
        text("""
            INSERT INTO restaurants (name, lat, lng, is_open)
            VALUES (:name, :lat, :lng, :is_open)
            RETURNING id, name, lat, lng, is_open, created_at
        """),
        {
            "name": payload.name,
            "lat": payload.lat,
            "lng": payload.lng,
            "is_open": payload.is_open,
        },
    )
    row = result.mappings().one()
    await db.commit()
    await redis_client.delete(CACHE_KEY)

    return {
        "id": str(row["id"]),
        "name": row["name"],
        "lat": row["lat"],
        "lng": row["lng"],
        "is_open": row["is_open"],
        "created_at": row["created_at"].isoformat(),
    }


@router.get("")
async def list_restaurants(db: AsyncSession = Depends(get_db)):
    cached = await redis_client.get(CACHE_KEY)
    if cached:
        return {"source": "redis_cache", "data": json.loads(cached)}

    result = await db.execute(
        text("""
            SELECT id, name, lat, lng, is_open, created_at
            FROM restaurants
            ORDER BY created_at DESC
        """)
    )
    rows = result.mappings().all()
    data = [
        {
            "id": str(r["id"]),
            "name": r["name"],
            "lat": r["lat"],
            "lng": r["lng"],
            "is_open": r["is_open"],
            "created_at": r["created_at"].isoformat(),
        }
        for r in rows
    ]

    await redis_client.setex(CACHE_KEY, CACHE_TTL_SECONDS, json.dumps(data))
    return {"source": "postgres", "data": data}


@router.get("/{restaurant_id}")
async def get_restaurant(restaurant_id: str, db: AsyncSession = Depends(get_db)):
    result = await db.execute(
        text("""
            SELECT id, name, lat, lng, is_open, created_at
            FROM restaurants
            WHERE id = :id
        """),
        {"id": restaurant_id},
    )
    row = result.mappings().one_or_none()
    if not row:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail="Restaurant not found",
        )

    return {
        "id": str(row["id"]),
        "name": row["name"],
        "lat": row["lat"],
        "lng": row["lng"],
        "is_open": row["is_open"],
        "created_at": row["created_at"].isoformat(),
    }