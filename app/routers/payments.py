"""Payment webhook verification (HMAC-SHA256 + timestamp + idempotency)."""

import hashlib
import hmac
import json
import time
from typing import Any
from fastapi import APIRouter, Header, Request

from app.config import get_settings
from app.errors import AppError
from app.geo import estimate_eta_seconds
from app.orders_service import record_order_event

router = APIRouter(prefix="/api/payments", tags=["payments"])


def _parse_signature_header(header_val: str) -> tuple[int, str]:
    parts: dict[str, str] = {}
    for segment in header_val.split(","):
        segment = segment.strip()
        if "=" in segment:
            k, v = segment.split("=", 1)
            parts[k.strip()] = v.strip()

    if "t" not in parts or "v1" not in parts:
        raise AppError("INVALID_SIGNATURE_HEADER", "X-Signature must contain t=<ts>,v1=<hex>", status_code=401)
    try:
        ts = int(parts["t"])
    except ValueError:
        raise AppError("INVALID_SIGNATURE_HEADER", "Invalid timestamp in X-Signature", status_code=401)
    return ts, parts["v1"]


@router.post("/webhook")
async def payment_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
) -> dict[str, Any]:
    if not x_signature:
        raise AppError("MISSING_SIGNATURE", "Missing X-Signature header", status_code=401)

    raw_body = await request.body()
    ts, provided_sig = _parse_signature_header(x_signature)
    settings = get_settings()

    now = time.time()
    if abs(now - ts) > settings.webhook_tolerance_seconds:
        raise AppError(
            "WEBHOOK_TIMESTAMP_EXPIRED",
            "Webhook timestamp is outside the allowed tolerance window",
            status_code=401,
        )

    signed_payload = f"{ts}.{raw_body.decode('utf-8')}"
    expected_sig = hmac.new(
        settings.webhook_secret.encode("utf-8"),
        signed_payload.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()

    if not hmac.compare_digest(expected_sig, provided_sig.lower()):
        raise AppError("INVALID_SIGNATURE", "Webhook HMAC signature verification failed", status_code=401)

    try:
        payload = json.loads(raw_body)
    except json.JSONDecodeError:
        raise AppError("INVALID_JSON", "Malformed JSON webhook body", status_code=400)

    event_id = payload.get("id")
    event_type = payload.get("type")
    data = payload.get("data") or {}
    order_id = data.get("order_id")

    if not event_id or not event_type or not order_id:
        raise AppError("VALIDATION_ERROR", "Webhook payload must include id, type, and data.order_id", status_code=422)

    db = request.app.state.db
    geo_store = request.app.state.geo_store
    tracking_hub = request.app.state.tracking_hub

    status_changed_payload: dict[str, Any] | None = None

    async with db.write_tx() as conn:
        async with conn.execute(
            "SELECT event_id FROM processed_webhooks WHERE event_id = ?",
            (event_id,),
        ) as cur:
            if await cur.fetchone() is not None:
                return {"status": "already_processed", "idempotent": True, "event_id": event_id}

        async with conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)) as cur:
            order = await cur.fetchone()
        if order is None:
            raise AppError("ORDER_NOT_FOUND", f"Order '{order_id}' not found", status_code=404)

        await conn.execute(
            "INSERT INTO processed_webhooks (event_id, event_type, order_id, processed_at) VALUES (?, ?, ?, ?)",
            (event_id, event_type, order_id, now),
        )

        if event_type == "payment.succeeded":
            new_status = "ACCEPTED" if order["status"] == "PLACED" else order["status"]
            accepted_at = now if order["status"] == "PLACED" else order["accepted_at"]

            await conn.execute(
                """
                UPDATE orders
                SET payment_status = 'SUCCEEDED', status = ?, accepted_at = ?, updated_at = ?
                WHERE id = ?
                """,
                (new_status, accepted_at, now, order_id),
            )
            await record_order_event(
                conn,
                order_id=order_id,
                event_type="PAYMENT_SUCCEEDED",
                from_status=order["status"],
                to_status=new_status,
                actor_id="payment_webhook",
                actor_role="system",
                metadata={"event_id": event_id, "amount": data.get("amount")},
                now=now,
            )
            if order["status"] == "PLACED":
                rider_loc = geo_store.get_location(order["rider_id"]) if order["rider_id"] else None
                eta = estimate_eta_seconds(
                    status=new_status,
                    pickup_lat=order["pickup_lat"],
                    pickup_lng=order["pickup_lng"],
                    dropoff_lat=order["dropoff_lat"],
                    dropoff_lng=order["dropoff_lng"],
                    rider_loc=rider_loc,
                    surge_multiplier=order["surge_multiplier"],
                )
                status_changed_payload = {
                    "status": new_status,
                    "rider_id": order["rider_id"],
                    "eta_seconds": eta,
                    "payment_status": "SUCCEEDED",
                }
        elif event_type == "payment.failed":
            await conn.execute(
                "UPDATE orders SET payment_status = 'FAILED', updated_at = ? WHERE id = ?",
                (now, order_id),
            )
            await record_order_event(
                conn,
                order_id=order_id,
                event_type="PAYMENT_FAILED",
                from_status=order["status"],
                to_status=order["status"],
                actor_id="payment_webhook",
                actor_role="system",
                metadata={"event_id": event_id},
                now=now,
            )

    if status_changed_payload is not None:
        tracking_hub.publish(order_id, "status_changed", status_changed_payload)

    return {"status": "processed", "event_id": event_id, "order_id": order_id}
