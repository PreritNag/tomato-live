"""Comprehensive integration tests for Tomato Live (M1-M7, G1, Bonus)."""

import asyncio
import json
import time
import pytest

from tests.conftest import sign_webhook


@pytest.mark.asyncio
async def test_eval_actors_and_auth_roles(client):
    ac, _ = client
    resp = await ac.post(
        "/api/eval/actors",
        json={
            "riders": 2,
            "restaurants": 1,
            "customers": 1,
            "near": {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": 2,
        },
    )
    assert resp.status_code == 200
    data = resp.json()
    assert len(data["riders"]) == 2
    assert len(data["restaurants"]) == 1
    assert len(data["customers"]) == 1
    assert data["riders"][0]["capacity"] == 2

    # Unauthenticated order creation -> consistent error format
    unauth = await ac.post("/api/orders", json={"restaurant_id": data["restaurants"][0]["id"], "total": 15.0})
    assert unauth.status_code == 401
    assert "error" in unauth.json()
    assert unauth.json()["error"]["code"] == "UNAUTHORIZED"

    # Rider cannot create order (RBAC)
    rider_tok = data["riders"][0]["token"]
    forbidden = await ac.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {rider_tok}"},
        json={"restaurant_id": data["restaurants"][0]["id"], "total": 15.0},
    )
    assert forbidden.status_code == 403
    assert forbidden.json()["error"]["code"] == "FORBIDDEN"


@pytest.mark.asyncio
async def test_idempotent_order_and_payment_webhook_security(client):
    ac, _ = client
    actors = (
        await ac.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    cust_tok = actors["customers"][0]["token"]
    rest_id = actors["restaurants"][0]["id"]
    rest_tok = actors["restaurants"][0]["token"]

    payload = {
        "restaurant_id": rest_id,
        "items": [{"name": "Margherita Pizza", "quantity": 2, "price": 12.5}],
        "dropoff": {"lat": 12.98, "lng": 77.60},
    }
    r1 = await ac.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust_tok}", "Idempotency-Key": "idem-123"},
        json=payload,
    )
    assert r1.status_code == 201
    order = r1.json()
    assert order["status"] == "PLACED"
    assert order["total"] == 25.0

    # Same Idempotency-Key + same payload -> 200 same order
    r2 = await ac.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust_tok}", "Idempotency-Key": "idem-123"},
        json=payload,
    )
    assert r2.status_code == 200
    assert r2.json()["id"] == order["id"]

    # Same Idempotency-Key + different payload -> 409
    r3 = await ac.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust_tok}", "Idempotency-Key": "idem-123"},
        json={**payload, "total": 99.0},
    )
    assert r3.status_code == 409

    # Cannot accept before payment succeeds
    premature_accept = await ac.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest_tok}"},
        json={"status": "ACCEPTED"},
    )
    assert premature_accept.status_code == 409
    assert premature_accept.json()["error"]["code"] == "PAYMENT_REQUIRED"

    # Forged webhook signature rejected
    wh_body = {"id": "evt_pay_1", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": 25.0}}
    raw_bad, bad_headers = sign_webhook(wh_body, secret="wrong_secret")
    forged = await ac.post("/api/payments/webhook", content=raw_bad, headers=bad_headers)
    assert forged.status_code == 401

    # Expired timestamp webhook rejected
    raw_old, old_headers = sign_webhook(wh_body, ts=int(time.time()) - 1000)
    expired = await ac.post("/api/payments/webhook", content=raw_old, headers=old_headers)
    assert expired.status_code == 401

    # Valid signed webhook succeeds and accepts order
    raw_ok, ok_headers = sign_webhook(wh_body)
    ok = await ac.post("/api/payments/webhook", content=raw_ok, headers=ok_headers)
    assert ok.status_code == 200
    assert ok.json()["status"] == "processed"

    # Replay same webhook event id -> idempotent
    replay = await ac.post("/api/payments/webhook", content=raw_ok, headers=ok_headers)
    assert replay.status_code == 200
    assert replay.json()["idempotent"] is True

    # Order is now ACCEPTED
    fetched = await ac.get(f"/api/orders/{order['id']}", headers={"Authorization": f"Bearer {cust_tok}"})
    assert fetched.json()["status"] == "ACCEPTED"

    # Illegal transition ACCEPTED -> DELIVERED rejected
    illegal = await ac.post(
        f"/api/orders/{order['id']}/status",
        headers={"Authorization": f"Bearer {rest_tok}"},
        json={"status": "DELIVERED"},
    )
    assert illegal.status_code == 403 or illegal.status_code == 409


@pytest.mark.asyncio
async def test_rider_offline_after_60_seconds(client):
    ac, app = client
    actors = (
        await ac.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 0, "customers": 0, "near": {"lat": 12.97, "lng": 77.59}},
        )
    ).json()
    rid = actors["riders"][0]["id"]
    geo = app.state.geo_store
    assert geo.is_online(rid) is True
    # Simulate 65 seconds passing without ping
    assert geo.is_online(rid, now=time.time() + 65.0) is False


@pytest.mark.asyncio
async def test_dispatch_race_zero_double_assignment_and_capacity(client):
    """G1: Concurrent offer acceptance and parallel dispatch never double-assign or exceed capacity."""
    ac, app = client
    actors = (
        await ac.post(
            "/api/eval/actors",
            json={
                "riders": 2,
                "restaurants": 1,
                "customers": 2,
                "near": {"lat": 12.9716, "lng": 77.5946},
                "rider_capacity": 1,
            },
        )
    ).json()
    cust1, cust2 = actors["customers"]
    rest = actors["restaurants"][0]
    rid1, rid2 = actors["riders"]

    # Create and pay for 2 orders
    order_ids = []
    for idx, cust in enumerate([cust1, cust2]):
        r = await ac.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": f"race-{idx}"},
            json={"restaurant_id": rest["id"], "total": 20.0, "dropoff": {"lat": 12.98, "lng": 77.60}},
        )
        oid = r.json()["id"]
        raw, hdrs = sign_webhook({"id": f"evt_race_{idx}", "type": "payment.succeeded", "data": {"order_id": oid, "amount": 20.0}})
        await ac.post("/api/payments/webhook", content=raw, headers=hdrs)
        order_ids.append(oid)

    # Mark both orders READY concurrently -> triggers async dispatch queue
    await asyncio.gather(
        ac.post(f"/api/orders/{order_ids[0]}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"}),
        ac.post(f"/api/orders/{order_ids[1]}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"}),
    )

    # Wait for dispatch queue to drain
    await asyncio.wait_for(app.state.dispatch_engine.queue.join(), timeout=5.0)

    # Collect offers for both riders
    offers1 = (await ac.get(f"/api/riders/{rid1['id']}/offers", headers={"Authorization": f"Bearer {rid1['token']}"})).json()["offers"]
    offers2 = (await ac.get(f"/api/riders/{rid2['id']}/offers", headers={"Authorization": f"Bearer {rid2['token']}"})).json()["offers"]

    # Each rider has capacity=1, so each should have at most 1 offer
    assert len(offers1) <= 1
    assert len(offers2) <= 1
    assert len(offers1) + len(offers2) == 2

    # Race: fire multiple concurrent accept calls for the same offer!
    target_rider = rid1 if offers1 else rid2
    target_offer = offers1[0] if offers1 else offers2[0]
    race_results = await asyncio.gather(
        *[
            ac.post(
                f"/api/riders/{target_rider['id']}/offers/{target_offer['offer_id']}/accept",
                headers={"Authorization": f"Bearer {target_rider['token']}"},
            )
            for _ in range(5)
        ]
    )
    successes = [r for r in race_results if r.status_code == 200]
    conflicts = [r for r in race_results if r.status_code == 409]
    assert len(successes) == 1
    assert len(conflicts) == 4


@pytest.mark.asyncio
async def test_offer_timeout_redispatches_and_late_accept_fails(client):
    ac, app = client
    actors = (
        await ac.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 1},
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rid1, rid2 = actors["riders"]

    r = await ac.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "timeout-1"},
        json={"restaurant_id": rest["id"], "total": 18.0, "dropoff": {"lat": 12.98, "lng": 77.60}},
    )
    oid = r.json()["id"]
    raw, hdrs = sign_webhook({"id": "evt_to_1", "type": "payment.succeeded", "data": {"order_id": oid, "amount": 18.0}})
    await ac.post("/api/payments/webhook", content=raw, headers=hdrs)
    await ac.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})
    await asyncio.wait_for(app.state.dispatch_engine.queue.join(), timeout=5.0)

    # Find which rider got the first offer
    o1 = (await ac.get(f"/api/riders/{rid1['id']}/offers", headers={"Authorization": f"Bearer {rid1['token']}"})).json()["offers"]
    first_rider, second_rider = (rid1, rid2) if o1 else (rid2, rid1)
    first_offer = o1[0] if o1 else (await ac.get(f"/api/riders/{rid2['id']}/offers", headers={"Authorization": f"Bearer {rid2['token']}"})).json()["offers"][0]

    # Simulate 31s passing by setting expires_at in DB to past
    async with app.state.db.write_tx() as conn:
        await conn.execute("UPDATE dispatch_offers SET expires_at = ? WHERE id = ?", (time.time() - 5.0, first_offer["offer_id"]))

    # Rider 1 tries to accept after timeout -> 409 OFFER_EXPIRED and triggers re-dispatch
    late_resp = await ac.post(
        f"/api/riders/{first_rider['id']}/offers/{first_offer['offer_id']}/accept",
        headers={"Authorization": f"Bearer {first_rider['token']}"},
    )
    assert late_resp.status_code == 409
    assert late_resp.json()["error"]["code"] == "OFFER_EXPIRED"

    await asyncio.wait_for(app.state.dispatch_engine.queue.join(), timeout=5.0)

    # Second rider should now have the offer!
    o2 = (await ac.get(f"/api/riders/{second_rider['id']}/offers", headers={"Authorization": f"Bearer {second_rider['token']}"})).json()["offers"]
    assert len(o2) == 1
    assert o2[0]["order_id"] == oid


@pytest.mark.asyncio
async def test_batching_two_orders_and_ai_support_and_sse(client):
    ac, app = client
    actors = (
        await ac.post(
            "/api/eval/actors",
            json={"riders": 1, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2},
        )
    ).json()
    cust = actors["customers"][0]
    rest = actors["restaurants"][0]
    rider = actors["riders"][0]

    # Create 2 orders at the same restaurant
    oids = []
    for i in range(2):
        r = await ac.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": f"batch-{i}"},
            json={"restaurant_id": rest["id"], "total": 10.0 + i, "dropoff": {"lat": 12.98, "lng": 77.60}},
        )
        oid = r.json()["id"]
        raw, hdrs = sign_webhook({"id": f"evt_b_{i}", "type": "payment.succeeded", "data": {"order_id": oid, "amount": 10.0 + i}})
        await ac.post("/api/payments/webhook", content=raw, headers=hdrs)
        await ac.post(f"/api/orders/{oid}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})
        oids.append(oid)

    await asyncio.wait_for(app.state.dispatch_engine.queue.join(), timeout=5.0)

    offers = (await ac.get(f"/api/riders/{rider['id']}/offers", headers={"Authorization": f"Bearer {rider['token']}"})).json()["offers"]
    assert len(offers) == 2

    # Accept both orders -> batched!
    acc1 = await ac.post(f"/api/riders/{rider['id']}/offers/{offers[0]['offer_id']}/accept", headers={"Authorization": f"Bearer {rider['token']}"})
    acc2 = await ac.post(f"/api/riders/{rider['id']}/offers/{offers[1]['offer_id']}/accept", headers={"Authorization": f"Bearer {rider['token']}"})
    assert acc1.status_code == 200
    assert acc2.status_code == 200
    assert acc2.json()["batch_id"] is not None

    # Rider location ping updates ETA
    ping = await ac.post(
        f"/api/riders/{rider['id']}/location",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"lat": 12.973, "lng": 77.596, "speed_kmh": 30.0},
    )
    assert ping.status_code == 200

    # AI Support grounded answer
    sup = await ac.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"order_id": oids[0], "question": "Where is my order and why is it late?"},
    )
    assert sup.status_code == 200
    sup_data = sup.json()
    assert sup_data["grounded_status"] == "READY"
    assert len(sup_data["tool_calls"]) >= 3
    assert "READY" in sup_data["answer"]

    # SSE tracking endpoint streams initial snapshot and live status updates until DELIVERED
    async def advance_to_delivered():
        await asyncio.sleep(0.1)
        await ac.post(
            f"/api/orders/{oids[0]}/status",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"status": "PICKED_UP"},
        )
        await asyncio.sleep(0.05)
        await ac.post(
            f"/api/orders/{oids[0]}/status",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"status": "DELIVERED"},
        )

    driver_task = asyncio.create_task(advance_to_delivered())
    seen_statuses = []
    async with ac.stream("GET", f"/api/orders/{oids[0]}/track", headers={"Authorization": f"Bearer {cust['token']}"}) as stream:
        assert stream.status_code == 200
        async for line in stream.aiter_lines():
            if line.startswith("data: "):
                payload = json.loads(line[len("data: "):])
                seen_statuses.append(payload["status"])
    await driver_task
    assert "READY" in seen_statuses
    assert "PICKED_UP" in seen_statuses
    assert "DELIVERED" in seen_statuses
