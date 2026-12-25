"""AI Support endpoint: grounded answers via tool calls and ops delay classification."""

import json
import time
from typing import Any
from fastapi import APIRouter, Depends, Request
import httpx

from app.auth import CurrentUser, get_current_user
from app.config import get_settings
from app.errors import AppError
from app.orders_service import serialize_order
from app.schemas import SupportAskRequest

router = APIRouter(prefix="/api/support", tags=["support"])


async def _tool_get_order_details(db: Any, geo_store: Any, order_id: str) -> dict[str, Any]:
    row = await db.fetchone("SELECT * FROM orders WHERE id = ?", (order_id,))
    if row is None:
        return {"found": False, "order_id": order_id}
    data = serialize_order(row, geo_store)
    data["found"] = True
    data["accepted_at"] = row["accepted_at"]
    data["ready_at"] = row["ready_at"]
    data["picked_up_at"] = row["picked_up_at"]
    data["delivered_at"] = row["delivered_at"]
    data["cancelled_at"] = row["cancelled_at"]
    return data


async def _tool_get_order_events(db: Any, order_id: str) -> list[dict[str, Any]]:
    rows = await db.fetchall(
        "SELECT event_type, from_status, to_status, actor_id, actor_role, metadata_json, created_at FROM order_events WHERE order_id = ? ORDER BY created_at ASC",
        (order_id,),
    )
    return [
        {
            "event_type": r["event_type"],
            "from_status": r["from_status"],
            "to_status": r["to_status"],
            "actor_role": r["actor_role"],
            "metadata": json.loads(r["metadata_json"]) if r["metadata_json"] else {},
            "created_at": r["created_at"],
        }
        for r in rows
    ]


async def _tool_get_dispatch_offers(db: Any, order_id: str) -> list[dict[str, Any]]:
    rows = await db.fetchall(
        "SELECT id, rider_id, status, distance_km, expires_at, created_at, responded_at FROM dispatch_offers WHERE order_id = ? ORDER BY created_at ASC",
        (order_id,),
    )
    return [dict(r) for r in rows]


def _classify_delay(
    order: dict[str, Any],
    events: list[dict[str, Any]],
    offers: list[dict[str, Any]],
    now: float,
) -> dict[str, Any]:
    status = order["status"]
    if status == "DELIVERED":
        return {"code": "DELIVERED", "reason": "Order has already been delivered."}
    if status == "CANCELLED":
        return {"code": "CANCELLED", "reason": "Order was cancelled."}

    if status == "PLACED" and order["payment_status"] != "SUCCEEDED":
        return {
            "code": "PAYMENT_PENDING",
            "reason": f"Payment is currently {order['payment_status']}; order cannot be accepted until payment succeeds.",
        }

    if status == "ACCEPTED":
        elapsed = now - (order.get("accepted_at") or order["created_at"])
        if elapsed > 600:
            return {
                "code": "RESTAURANT_PREP_DELAY",
                "reason": f"Restaurant has been preparing the order for {int(elapsed // 60)} minutes.",
            }
        return {"code": "ON_TIME", "reason": "Restaurant is currently preparing your order."}

    if status == "READY":
        if order.get("rider_id") is None:
            expired_offers = [o for o in offers if o["status"] == "EXPIRED"]
            if expired_offers:
                return {
                    "code": "RIDER_OFFER_TIMEOUT",
                    "reason": f"{len(expired_offers)} rider dispatch offer(s) timed out after 30s; re-dispatching.",
                }
            if not offers:
                return {
                    "code": "NO_RIDER_AVAILABLE",
                    "reason": "Order is ready and queued for dispatch; waiting for a nearby available rider.",
                }
            return {
                "code": "AWAITING_RIDER_ACCEPTANCE",
                "reason": "Order is ready and an offer is currently pending rider acceptance.",
            }
        elapsed_ready = now - (order.get("ready_at") or order["updated_at"])
        if elapsed_ready > 420:
            return {
                "code": "RIDER_PICKUP_DELAY",
                "reason": f"Rider {order['rider_id']} is assigned but pickup has taken {int(elapsed_ready // 60)} minutes.",
            }
        return {"code": "ON_TIME", "reason": f"Rider {order['rider_id']} is on the way to pick up your order."}

    if status == "PICKED_UP":
        elapsed_transit = now - (order.get("picked_up_at") or order["updated_at"])
        loc = order.get("rider_location")
        if loc and not loc.get("online", True):
            return {
                "code": "RIDER_SIGNAL_LOST",
                "reason": "Rider location signal went offline (>60s without ping).",
            }
        if elapsed_transit > 1200:
            return {
                "code": "TRANSIT_DELAY",
                "reason": f"Order has been in transit for {int(elapsed_transit // 60)} minutes.",
            }
        return {"code": "ON_TIME", "reason": "Rider is en route to your dropoff location."}

    return {"code": "ON_TIME", "reason": "Order is progressing normally."}


def _synthesize_grounded_answer(
    question: str,
    order: dict[str, Any],
    delay: dict[str, Any],
) -> str:
    status = order["status"]
    eta = order.get("eta_seconds")
    eta_text = f" Estimated arrival in ~{max(1, round(eta / 60))} minute(s) ({eta}s)." if eta and eta > 0 else ""
    rider_text = f" Assigned rider: {order['rider_id']}." if order.get("rider_id") else " No rider assigned yet."

    if status in ("DELIVERED", "CANCELLED"):
        return f"Order {order['id']} is currently {status}. {delay['reason']}"

    return (
        f"Order {order['id']} is currently {status} (payment: {order['payment_status']})."
        f"{rider_text}{eta_text} "
        f"Ops assessment [{delay['code']}]: {delay['reason']}"
    )


@router.post("/ask")
async def ask_support(
    req: SupportAskRequest,
    request: Request,
    user: CurrentUser = Depends(get_current_user),
) -> dict[str, Any]:
    db = request.app.state.db
    geo_store = request.app.state.geo_store
    settings = get_settings()

    # Execute grounded tool calls
    tool_calls_log: list[dict[str, Any]] = []

    order = await _tool_get_order_details(db, geo_store, req.order_id)
    tool_calls_log.append({"tool": "get_order_details", "args": {"order_id": req.order_id}, "found": order["found"]})
    if not order["found"]:
        raise AppError("ORDER_NOT_FOUND", f"Order '{req.order_id}' not found", status_code=404)

    if user.role not in ("admin",) and user.id not in (order["customer_id"], order["restaurant_id"], order.get("rider_id")):
        raise AppError("FORBIDDEN", "You are not authorized to query support for this order", status_code=403)

    events = await _tool_get_order_events(db, req.order_id)
    tool_calls_log.append({"tool": "get_order_events", "args": {"order_id": req.order_id}, "count": len(events)})

    offers = await _tool_get_dispatch_offers(db, req.order_id)
    tool_calls_log.append({"tool": "get_dispatch_offers", "args": {"order_id": req.order_id}, "count": len(offers)})

    now = time.time()
    delay = _classify_delay(order, events, offers, now)
    tool_calls_log.append({"tool": "classify_delay", "args": {"order_id": req.order_id}, "result": delay})

    answer = _synthesize_grounded_answer(req.question, order, delay)

    # Optional LLM phrasing when OPENAI_API_KEY is configured, strictly grounded in tool outputs
    if settings.openai_api_key:
        try:
            async with httpx.AsyncClient(timeout=8.0) as client:
                resp = await client.post(
                    "https://api.openai.com/v1/chat/completions",
                    headers={"Authorization": f"Bearer {settings.openai_api_key}"},
                    json={
                        "model": settings.openai_model,
                        "temperature": 0.0,
                        "messages": [
                            {
                                "role": "system",
                                "content": (
                                    "You are Tomato Live support. Answer ONLY using the provided tool outputs. "
                                    "Never invent or guess an order status, rider, or ETA."
                                ),
                            },
                            {
                                "role": "user",
                                "content": json.dumps(
                                    {
                                        "question": req.question,
                                        "order": order,
                                        "delay_classification": delay,
                                        "recent_events": events[-5:],
                                    }
                                ),
                            },
                        ],
                    },
                )
                if resp.status_code == 200:
                    data = resp.json()
                    content = data["choices"][0]["message"]["content"]
                    if content:
                        answer = content
        except Exception:
            pass

    return {
        "order_id": req.order_id,
        "question": req.question,
        "answer": answer,
        "grounded_status": order["status"],
        "eta_seconds": order.get("eta_seconds"),
        "delay_classification": delay,
        "tool_calls": tool_calls_log,
    }
