import asyncio
import os
import time
from typing import Dict, List
import httpx

BASE_URL = os.getenv("API_BASE_URL", "http://127.0.0.1:8000/api")


async def _seed_actors(client: httpx.AsyncClient) -> Dict:
    payload = {
        "riders": 2,
        "restaurants": 1,
        "customers": 1,
        "near": {"lat": 25.4358, "lng": 81.8463},
        "rider_capacity": 2,
    }
    resp = await client.post(f"{BASE_URL}/eval/actors", json=payload)
    resp.raise_for_status()
    return resp.json()


async def _wait_for_offer(
    client: httpx.AsyncClient, riders: List[Dict], timeout_s: float = 10.0
):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        for rider in riders:
            headers = {"Authorization": f"Bearer {rider['token']}"}
            resp = await client.get(f"{BASE_URL}/riders/{rider['id']}/offers", headers=headers)
            print(f"Poll rider {rider['id'][:8]} -> {resp.status_code}: {resp.text[:120]}")
            if resp.status_code == 200:
                offers = resp.json()
                if isinstance(offers, dict):
                    offers = offers.get("data") or offers.get("offers") or []
                if offers:
                    return rider, offers[0]["offer_id"]
        await asyncio.sleep(0.5)
    raise TimeoutError("No dispatch offer appeared before timeout")


async def test_concurrent_offer_accept_race():
    run_id = str(int(time.time()))
    async with httpx.AsyncClient(timeout=15.0) as client:
        # 1. Seed 2 riders, 1 restaurant, 1 customer
        seeded = await _seed_actors(client)
        restaurant = seeded["restaurants"][0]
        riders = seeded["riders"]
        customer_headers = {"Authorization": f"Bearer {seeded['customers'][0]['token']}"}
        restaurant_headers = {"Authorization": f"Bearer {restaurant['token']}"}

        # 2. Push live GPS pings for both riders so Redis GEO sees them online
        for rider in riders:
            await client.post(
                f"{BASE_URL}/riders/{rider['id']}/location",
                headers={"Authorization": f"Bearer {rider['token']}"},
                json={"lat": 25.4360, "lng": 81.8465},
            )

        # 3. Create order and transition PLACED -> ACCEPTED -> READY
        order_resp = await client.post(
            f"{BASE_URL}/orders",
            headers={**customer_headers, "Idempotency-Key": f"race-{run_id}"},
            json={"restaurant_id": restaurant["id"], "total_amount": 250.0},
        )
        order_resp.raise_for_status()
        order_id = order_resp.json()["id"]

        for next_status in ("ACCEPTED", "READY"):
            st_resp = await client.patch(
                f"{BASE_URL}/orders/{order_id}/status",
                headers=restaurant_headers,
                json={"status": next_status},
            )
            st_resp.raise_for_status()

        # 4. Wait for background worker to create an offer
        winner_rider, offer_id = await _wait_for_offer(client, riders)
        rider_headers = {"Authorization": f"Bearer {winner_rider['token']}"}

        # 5. Fire 5 concurrent accept requests for the exact same offer
        tasks = [
            client.post(
                f"{BASE_URL}/riders/{winner_rider['id']}/offers/{offer_id}/accept",
                headers=rider_headers,
            )
            for _ in range(5)
        ]
        results = await asyncio.gather(*tasks)
        statuses = [r.status_code for r in results]

        print("Concurrent accept statuses:", statuses)
        assert statuses.count(200) == 1, f"Expected exactly 1 success, got: {statuses}"
        assert all(code in (200, 404, 409) for code in statuses), f"Unexpected status code in {statuses}"
        print("PASS: Row-level lock prevented double assignment.")


if __name__ == "__main__":
    asyncio.run(test_concurrent_offer_accept_race())