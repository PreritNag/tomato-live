"""Order state machine, idempotent creation, and event logging."""

import hashlib
import json
import time
from typing import Any
import uuid

from app.auth import CurrentUser
from app.db import Database
from app.errors import AppError
from app.geo import GeoLocationStore, estimate_eta_seconds
from app.realtime import TrackingHub
from app.schemas import CreateOrderRequest

# Legal state transitions
LEGAL_TRANSITIONS: dict[str, set[str]] = {
    "PLACED": {"ACCEPTED", "CANCELLED"},
    "ACCEPTED": {"READY", "CANCELLED"},
    "READY": {"PICKED_UP", "CANCELLED"},
    "PICKED_UP": {"DELIVERED"},
    "DELIVERED": set(),
    "CANCELLED": set(),
}


def compute_request_hash(req: CreateOrderRequest) -> str:
    canonical = json.dumps(req.model_dump(mode="json"), sort_keys=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def serialize_order(
    row: Any,
    geo_store: GeoLocationStore,
) -> dict[str, Any]:
    items = json.loads(row["items_json"]) if row["items_json"] else []
    rider_loc = geo_store.get_location(row["rider_id"]) if row["rider_id"] else None
    eta = estimate_eta_seconds(
        status=row["status"],
        pickup_lat=row["pickup_lat"],
        pickup_lng=row["pickup_lng"],
        dropoff_lat=row["dropoff_lat"],
        dropoff_lng=row["dropoff_lng"],
        rider_loc=rider_loc,
        surge_multiplier=row["surge_multiplier"],
    )
    return {
        "id": row["id"],
        "customer_id": row["customer_id"],
        "restaurant_id": row["restaurant_id"],
        "rider_id": row["rider_id"],
        "status": row["status"],
        "payment_status": row["payment_status"],
        "total": row["total"],
        "items": items,
        "pickup": {"lat": row["pickup_lat"], "lng": row["pickup_lng"]},
        "dropoff": {"lat": row["dropoff_lat"], "lng": row["dropoff_lng"]},
        "surge_multiplier": row["surge_multiplier"],
        "batch_id": row["batch_id"],
        "eta_seconds": eta,
        "rider_location": (
            {
                "lat": rider_loc.lat,
                "lng": rider_loc.lng,
                "online": rider_loc.online,
                "updated_at": rider_loc.updated_at,
            }
            if rider_loc
            else None
        ),
        "created_at": row["created_at"],
        "updated_at": row["updated_at"],
    }


async def record_order_event(
    conn: Any,
    order_id: str,
    event_type: str,
    from_status: str | None,
    to_status: str | None,
    actor_id: str | None,
    actor_role: str | None,
    metadata: dict[str, Any] | None = None,
    now: float | None = None,
) -> None:
    ts = now if now is not None else time.time()
    await conn.execute(
        """
        INSERT INTO order_events (id, order_id, event_type, from_status, to_status, actor_id, actor_role, metadata_json, created_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        """,
        (
            f"evt_{uuid.uuid4().hex[:16]}",
            order_id,
            event_type,
            from_status,
            to_status,
            actor_id,
            actor_role,
            json.dumps(metadata or {}),
            ts,
        ),
    )


async def compute_surge_multiplier(db: Database, geo_store: GeoLocationStore) -> float:
    """Surge-aware multiplier based on active READY unassigned orders vs online riders."""
    row = await db.fetchone(
        "SELECT COUNT(*) AS cnt FROM orders WHERE status = 'READY' AND rider_id IS NULL"
    )
    pending_ready = int(row["cnt"]) if row else 0
    online_riders = max(1, geo_store.count_online())
    ratio = pending_ready / online_riders
    if ratio <= 0.5:
        return 1.0
    if ratio <= 1.0:
        return 1.25
    if ratio <= 2.0:
        return 1.5
    return 2.0


async def create_order(
    db: Database,
    geo_store: GeoLocationStore,
    user: CurrentUser,
    req: CreateOrderRequest,
    idempotency_key: str | None,
) -> tuple[dict[str, Any], bool]:
    """Create a new order idempotently. Returns (order_dict, created_new)."""
    req_hash = compute_request_hash(req)

    if idempotency_key:
        existing = await db.fetchone(
            "SELECT * FROM orders WHERE customer_id = ? AND idempotency_key = ?",
            (user.id, idempotency_key),
        )
        if existing is not None:
            if existing["request_hash"] != req_hash:
                raise AppError(
                    "IDEMPOTENCY_CONFLICT",
                    "Idempotency-Key was already used with a different request payload",
                    status_code=409,
                )
            return serialize_order(existing, geo_store), False

    restaurant = await db.fetchone(
        "SELECT id, role, lat, lng FROM users WHERE id = ?",
        (req.restaurant_id,),
    )
    if restaurant is None or restaurant["role"] != "restaurant":
        raise AppError("RESTAURANT_NOT_FOUND", f"Restaurant '{req.restaurant_id}' not found", status_code=404)

    pickup_lat = req.pickup.lat if req.pickup else (restaurant["lat"] if restaurant["lat"] is not None else 12.9716)
    pickup_lng = req.pickup.lng if req.pickup else (restaurant["lng"] if restaurant["lng"] is not None else 77.5946)

    if req.dropoff:
        dropoff_lat, dropoff_lng = req.dropoff.lat, req.dropoff.lng
    elif req.dropoff_lat is not None and req.dropoff_lng is not None:
        dropoff_lat, dropoff_lng = req.dropoff_lat, req.dropoff_lng
    elif req.lat is not None and req.lng is not None:
        dropoff_lat, dropoff_lng = req.lat, req.lng
    else:
        dropoff_lat, dropoff_lng = pickup_lat + 0.01, pickup_lng + 0.01

    total = req.total if req.total is not None else round(sum(i.price * i.quantity for i in req.items), 2)
    items_json = json.dumps([i.model_dump() for i in req.items])
    surge = await compute_surge_multiplier(db, geo_store)

    order_id = f"ord_{uuid.uuid4().hex[:16]}"
    now = time.time()

    async with db.write_tx() as conn:
        if idempotency_key:
            existing = await db.fetchone(
                "SELECT * FROM orders WHERE customer_id = ? AND idempotency_key = ?",
                (user.id, idempotency_key),
            )
            if existing is not None:
                if existing["request_hash"] != req_hash:
                    raise AppError(
                        "IDEMPOTENCY_CONFLICT",
                        "Idempotency-Key was already used with a different request payload",
                        status_code=409,
                    )
                return serialize_order(existing, geo_store), False

        await conn.execute(
            """
            INSERT INTO orders (
                id, customer_id, restaurant_id, rider_id, status, payment_status, total,
                items_json, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng,
                surge_multiplier, idempotency_key, request_hash, created_at, updated_at
            ) VALUES (?, ?, ?, NULL, 'PLACED', 'PENDING', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                order_id,
                user.id,
                req.restaurant_id,
                total,
                items_json,
                pickup_lat,
                pickup_lng,
                dropoff_lat,
                dropoff_lng,
                surge,
                idempotency_key,
                req_hash,
                now,
                now,
            ),
        )
        await record_order_event(
            conn,
            order_id=order_id,
            event_type="ORDER_PLACED",
            from_status=None,
            to_status="PLACED",
            actor_id=user.id,
            actor_role=user.role,
            metadata={"total": total, "surge_multiplier": surge},
            now=now,
        )

    row = await db.fetchone("SELECT * FROM orders WHERE id = ?", (order_id,))
    return serialize_order(row, geo_store), True


async def transition_order_status(
    db: Database,
    geo_store: GeoLocationStore,
    tracking_hub: TrackingHub,
    dispatch_queue: Any,
    order_id: str,
    target_status: str,
    actor: CurrentUser,
) -> dict[str, Any]:
    now = time.time()
    should_enqueue_dispatch = False

    async with db.write_tx() as conn:
        async with conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)) as cur:
            order = await cur.fetchone()
        if order is None:
            raise AppError("ORDER_NOT_FOUND", f"Order '{order_id}' not found", status_code=404)

        current_status = order["status"]

        # Role authorization checks
        if actor.role == "customer":
            if order["customer_id"] != actor.id:
                raise AppError("FORBIDDEN", "You do not own this order", status_code=403)
            if target_status != "CANCELLED":
                raise AppError("FORBIDDEN", "Customers can only cancel orders", status_code=403)
        elif actor.role == "restaurant":
            if order["restaurant_id"] != actor.id:
                raise AppError("FORBIDDEN", "Order belongs to another restaurant", status_code=403)
            if target_status not in ("ACCEPTED", "READY", "CANCELLED"):
                raise AppError("FORBIDDEN", f"Restaurants cannot transition orders to {target_status}", status_code=403)
        elif actor.role == "rider":
            if order["rider_id"] != actor.id:
                raise AppError("FORBIDDEN", "Order is not assigned to this rider", status_code=403)
            if target_status not in ("PICKED_UP", "DELIVERED"):
                raise AppError("FORBIDDEN", f"Riders cannot transition orders to {target_status}", status_code=403)

        # Idempotent ACCEPTED if payment already succeeded and webhook already moved it to ACCEPTED
        if current_status == "ACCEPTED" and target_status == "ACCEPTED" and order["payment_status"] == "SUCCEEDED":
            return serialize_order(order, geo_store)

        allowed = LEGAL_TRANSITIONS.get(current_status, set())
        if target_status not in allowed:
            raise AppError(
                "INVALID_STATE_TRANSITION",
                f"Cannot transition order from {current_status} to {target_status}",
                status_code=409,
                details={"from": current_status, "to": target_status},
            )

        if target_status == "ACCEPTED" and order["payment_status"] != "SUCCEEDED":
            raise AppError(
                "PAYMENT_REQUIRED",
                "Order cannot be accepted before payment succeeds",
                status_code=409,
            )

        timestamp_col = {
            "ACCEPTED": "accepted_at",
            "READY": "ready_at",
            "PICKED_UP": "picked_up_at",
            "DELIVERED": "delivered_at",
            "CANCELLED": "cancelled_at",
        }.get(target_status)

        if timestamp_col:
            await conn.execute(
                f"UPDATE orders SET status = ?, updated_at = ?, {timestamp_col} = ? WHERE id = ?",
                (target_status, now, now, order_id),
            )
        else:
            await conn.execute(
                "UPDATE orders SET status = ?, updated_at = ? WHERE id = ?",
                (target_status, now, order_id),
            )

        if target_status == "CANCELLED":
            await conn.execute(
                "UPDATE dispatch_offers SET status = 'CANCELLED', responded_at = ? WHERE order_id = ? AND status = 'PENDING'",
                (now, order_id),
            )

        await record_order_event(
            conn,
            order_id=order_id,
            event_type=f"ORDER_{target_status}",
            from_status=current_status,
            to_status=target_status,
            actor_id=actor.id,
            actor_role=actor.role,
            now=now,
        )

        if target_status == "READY" and order["rider_id"] is None:
            should_enqueue_dispatch = True

    updated = await db.fetchone("SELECT * FROM orders WHERE id = ?", (order_id,))
    result = serialize_order(updated, geo_store)

    tracking_hub.publish(
        order_id,
        "status_changed",
        {
            "status": result["status"],
            "rider_id": result["rider_id"],
            "eta_seconds": result["eta_seconds"],
            "rider_location": result["rider_location"],
        },
    )

    if should_enqueue_dispatch:
        await dispatch_queue.put(order_id)

    return result
