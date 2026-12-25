import asyncio
import os
import random
import time
from typing import Dict, List
import httpx

BASE_URL = os.getenv("API_BASE_URL", "http://127.0.0.1:8000/api")
NUM_RIDERS = int(os.getenv("SIM_RIDERS", "100"))
NUM_ORDERS = int(os.getenv("SIM_ORDERS", "200"))
CONCURRENCY = int(os.getenv("SIM_CONCURRENCY", "20"))


async def _seed_world(client: httpx.AsyncClient) -> Dict:
    payload = {
        "riders": NUM_RIDERS,
        "restaurants": 1,
        "customers": 1,
        "near": {"lat": 25.4358, "lng": 81.8463},
        "rider_capacity": 2,
    }
    resp = await client.post(f"{BASE_URL}/eval/actors", json=payload)
    resp.raise_for_status()
    return resp.json()


async def _move_riders(client: httpx.AsyncClient, riders: List[Dict], stop_event: asyncio.Event):
    coords = {
        r["id"]: [25.4358 + random.uniform(-0.015, 0.015), 81.8463 + random.uniform(-0.015, 0.015)]
        for r in riders
    }
    sem = asyncio.Semaphore(CONCURRENCY)

    async def ping_one(rider: Dict):
        rid = rider["id"]
        coords[rid][0] += random.uniform(-0.001, 0.001)
        coords[rid][1] += random.uniform(-0.001, 0.001)
        async with sem:
            try:
                await client.post(
                    f"{BASE_URL}/riders/{rid}/location",
                    headers={"Authorization": f"Bearer {rider['token']}"},
                    json={"lat": coords[rid][0], "lng": coords[rid][1]},
                )
            except httpx.HTTPError:
                pass

    while not stop_event.is_set():
        await asyncio.gather(*(ping_one(r) for r in riders))
        await asyncio.sleep(2.0)


async def _create_and_advance_order(
    client: httpx.AsyncClient,
    sem: asyncio.Semaphore,
    customer_headers: Dict[str, str],
    restaurant_headers: Dict[str, str],
    restaurant_id: str,
    run_id: str,
    idx: int,
) -> bool:
    async with sem:
        try:
            create_resp = await client.post(
                f"{BASE_URL}/orders",
                headers={**customer_headers, "Idempotency-Key": f"sim-{run_id}-{idx}"},
                json={"restaurant_id": restaurant_id, "total_amount": round(random.uniform(120, 850), 2)},
            )
            if create_resp.status_code not in (200, 201):
                return False
            order_id = create_resp.json()["id"]

            for next_status in ("ACCEPTED", "READY"):
                st_resp = await client.patch(
                    f"{BASE_URL}/orders/{order_id}/status",
                    headers=restaurant_headers,
                    json={"status": next_status},
                )
                if st_resp.status_code != 200:
                    return False
            return True
        except httpx.HTTPError:
            return False


async def main():
    run_id = str(int(time.time()))
    start = time.monotonic()

    async with httpx.AsyncClient(timeout=120.0) as client:
        print(f"Seeding {NUM_RIDERS} riders and 1 restaurant...")
        seeded = await _seed_world(client)
        riders = seeded["riders"]
        restaurant = seeded["restaurants"][0]

        customer_headers = {"Authorization": f"Bearer {seeded['customers'][0]['token']}"}
        restaurant_headers = {"Authorization": f"Bearer {restaurant['token']}"}

        stop_event = asyncio.Event()
        rider_task = asyncio.create_task(_move_riders(client, riders, stop_event))

        print(f"Dispatching {NUM_ORDERS} orders across {NUM_RIDERS} moving riders...")
        sem = asyncio.Semaphore(CONCURRENCY)
        results = await asyncio.gather(
            *(
                _create_and_advance_order(
                    client, sem, customer_headers, restaurant_headers, restaurant["id"], run_id, i
                )
                for i in range(NUM_ORDERS)
            )
        )

        stop_event.set()
        await rider_task

    elapsed = time.monotonic() - start
    ok = sum(1 for r in results if r)
    print(f"Done in {elapsed:.1f}s -> {ok}/{NUM_ORDERS} orders reached READY and entered dispatch queue.")


if __name__ == "__main__":
    asyncio.run(main())