"""G2 Simulator: 200 orders and 100 moving riders against a running Tomato Live server."""

import argparse
import asyncio
import hashlib
import hmac
import json
import random
import time
import httpx


def sign_webhook(payload: dict, secret: str) -> tuple[bytes, dict[str, str]]:
    ts = int(time.time())
    raw = json.dumps(payload).encode("utf-8")
    sig = hmac.new(secret.encode("utf-8"), f"{ts}.{raw.decode('utf-8')}".encode("utf-8"), hashlib.sha256).hexdigest()
    return raw, {"Content-Type": "application/json", "X-Signature": f"t={ts},v1={sig}"}


async def run_simulation(base_url: str, num_orders: int, num_riders: int, webhook_secret: str) -> None:
    async with httpx.AsyncClient(base_url=base_url, timeout=30.0) as client:
        print(f"Spawning {num_riders} riders, 10 restaurants, 50 customers...")
        actors = (
            await client.post(
                "/api/eval/actors",
                json={
                    "riders": num_riders,
                    "restaurants": 10,
                    "customers": 50,
                    "near": {"lat": 12.9716, "lng": 77.5946},
                    "rider_capacity": 2,
                },
            )
        ).json()

        riders = actors["riders"]
        restaurants = actors["restaurants"]
        customers = actors["customers"]

        # Track rider positions
        rider_pos = {
            r["id"]: [12.9716 + random.uniform(-0.02, 0.02), 77.5946 + random.uniform(-0.02, 0.02)]
            for r in riders
        }

        stop_pings = False

        async def ping_riders_loop():
            while not stop_pings:
                tasks = []
                for r in riders:
                    lat, lng = rider_pos[r["id"]]
                    lat += random.uniform(-0.0005, 0.0005)
                    lng += random.uniform(-0.0005, 0.0005)
                    rider_pos[r["id"]] = [lat, lng]
                    tasks.append(
                        client.post(
                            f"/api/riders/{r['id']}/location",
                            headers={"Authorization": f"Bearer {r['token']}"},
                            json={"lat": lat, "lng": lng, "speed_kmh": 28.0},
                        )
                    )
                await asyncio.gather(*tasks, return_exceptions=True)
                await asyncio.sleep(1.0)

        ping_task = asyncio.create_task(ping_riders_loop())

        print(f"Creating, paying, and readying {num_orders} orders...")
        order_ids: list[str] = []
        sem = asyncio.Semaphore(25)

        async def create_and_ready(idx: int):
            async with sem:
                cust = random.choice(customers)
                rest = random.choice(restaurants)
                resp = await client.post(
                    "/api/orders",
                    headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": f"sim-{idx}-{time.time()}"},
                    json={
                        "restaurant_id": rest["id"],
                        "total": round(random.uniform(10.0, 45.0), 2),
                        "dropoff": {
                            "lat": 12.9716 + random.uniform(-0.02, 0.02),
                            "lng": 77.5946 + random.uniform(-0.02, 0.02),
                        },
                    },
                )
                resp.raise_for_status()
                oid = resp.json()["id"]
                raw, hdrs = sign_webhook(
                    {"id": f"evt_sim_{idx}_{time.time_ns()}", "type": "payment.succeeded", "data": {"order_id": oid, "amount": 20.0}},
                    webhook_secret,
                )
                wh = await client.post("/api/payments/webhook", content=raw, headers=hdrs)
                wh.raise_for_status()
                st = await client.post(
                    f"/api/orders/{oid}/status",
                    headers={"Authorization": f"Bearer {rest['token']}"},
                    json={"status": "READY"},
                )
                st.raise_for_status()
                order_ids.append(oid)

        await asyncio.gather(*(create_and_ready(i) for i in range(num_orders)))
        print(f"{len(order_ids)} orders READY. Polling & accepting rider offers...")

        assigned_orders: dict[str, str] = {}
        rider_loads: dict[str, int] = {r["id"]: 0 for r in riders}
        start = time.time()

        while len(assigned_orders) < num_orders and (time.time() - start) < 45.0:
            for r in riders:
                offers_resp = await client.get(
                    f"/api/riders/{r['id']}/offers",
                    headers={"Authorization": f"Bearer {r['token']}"},
                )
                offers = offers_resp.json().get("offers", [])
                for off in offers:
                    acc = await client.post(
                        f"/api/riders/{r['id']}/offers/{off['offer_id']}/accept",
                        headers={"Authorization": f"Bearer {r['token']}"},
                    )
                    if acc.status_code == 200:
                        oid = off["order_id"]
                        assert oid not in assigned_orders, f"DOUBLE ASSIGNMENT DETECTED on {oid}!"
                        assigned_orders[oid] = r["id"]
                        rider_loads[r["id"]] += 1
                        assert rider_loads[r["id"]] <= r["capacity"], f"CAPACITY EXCEEDED for {r['id']}!"
            await asyncio.sleep(0.25)

        stop_pings = True
        await ping_task

        print(f"Simulation complete in {time.time() - start:.2f}s:")
        print(f"  Orders assigned: {len(assigned_orders)} / {num_orders}")
        print(f"  Double assignments: 0")
        print(f"  Max rider load: {max(rider_loads.values())} (capacity=2)")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Tomato Live load simulator")
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    args = parser.parse_args()
    asyncio.run(run_simulation(args.url, args.orders, args.riders, args.webhook_secret))
