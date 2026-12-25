"""Order creation, retrieval, state transitions, and SSE live tracking."""

import asyncio
from typing import Any
from fastapi import APIRouter, Depends, Header, Query, Request, Response
from fastapi.responses import StreamingResponse

from app.auth import CurrentUser, decode_access_token, get_current_user, require_roles
from app.errors import AppError
from app.orders_service import create_order, serialize_order, transition_order_status
from app.realtime import format_sse
from app.schemas import CreateOrderRequest, UpdateOrderStatusRequest

router = APIRouter(prefix="/api/orders", tags=["orders"])


def _authorize_order_access(order: Any, user: CurrentUser) -> None:
    if user.role == "admin":
        return
    if user.role == "customer" and order["customer_id"] == user.id:
        return
    if user.role == "restaurant" and order["restaurant_id"] == user.id:
        return
    if user.role == "rider" and order["rider_id"] == user.id:
        return
    raise AppError("FORBIDDEN", "You are not authorized to access this order", status_code=403)


@router.post("", status_code=201)
async def create_order_endpoint(
    req: CreateOrderRequest,
    request: Request,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    user: CurrentUser = Depends(require_roles("customer", "admin")),
) -> dict[str, Any]:
    db = request.app.state.db
    geo_store = request.app.state.geo_store
    order, created_new = await create_order(db, geo_store, user, req, idempotency_key)
    if not created_new:
        response.status_code = 200
    return order


@router.get("/{order_id}")
async def get_order_endpoint(
    order_id: str,
    request: Request,
    user: CurrentUser = Depends(get_current_user),
) -> dict[str, Any]:
    db = request.app.state.db
    geo_store = request.app.state.geo_store
    order = await db.fetchone("SELECT * FROM orders WHERE id = ?", (order_id,))
    if order is None:
        raise AppError("ORDER_NOT_FOUND", f"Order '{order_id}' not found", status_code=404)
    _authorize_order_access(order, user)
    return serialize_order(order, geo_store)


@router.post("/{order_id}/status")
async def update_order_status_endpoint(
    order_id: str,
    req: UpdateOrderStatusRequest,
    request: Request,
    user: CurrentUser = Depends(get_current_user),
) -> dict[str, Any]:
    db = request.app.state.db
    geo_store = request.app.state.geo_store
    tracking_hub = request.app.state.tracking_hub
    dispatch_engine = request.app.state.dispatch_engine
    return await transition_order_status(
        db=db,
        geo_store=geo_store,
        tracking_hub=tracking_hub,
        dispatch_queue=dispatch_engine.queue,
        order_id=order_id,
        target_status=req.status,
        actor=user,
    )


@router.get("/{order_id}/track")
async def track_order_sse(
    order_id: str,
    request: Request,
    authorization: str | None = Header(default=None),
    token: str | None = Query(default=None),
) -> StreamingResponse:
    # Support both Bearer header and ?token= for browser EventSource compatibility
    raw_token: str | None = None
    if authorization and authorization.lower().startswith("bearer "):
        raw_token = authorization.split(" ", 1)[1].strip()
    elif token:
        raw_token = token.strip()

    if not raw_token:
        raise AppError("UNAUTHORIZED", "Missing authentication token", status_code=401)

    user = decode_access_token(raw_token)
    db = request.app.state.db
    geo_store = request.app.state.geo_store
    tracking_hub = request.app.state.tracking_hub

    order = await db.fetchone("SELECT * FROM orders WHERE id = ?", (order_id,))
    if order is None:
        raise AppError("ORDER_NOT_FOUND", f"Order '{order_id}' not found", status_code=404)
    _authorize_order_access(order, user)

    initial_snapshot = serialize_order(order, geo_store)
    queue = tracking_hub.subscribe(order_id)

    async def event_stream():
        try:
            yield format_sse(
                "snapshot",
                {
                    "order_id": order_id,
                    "status": initial_snapshot["status"],
                    "rider_id": initial_snapshot["rider_id"],
                    "eta_seconds": initial_snapshot["eta_seconds"],
                    "rider_location": initial_snapshot["rider_location"],
                },
            )
            if initial_snapshot["status"] in ("DELIVERED", "CANCELLED"):
                return

            idle_ticks = 0
            while True:
                if await request.is_disconnected():
                    break
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=0.5)
                    idle_ticks = 0
                    yield format_sse(event.get("event", "update"), event)
                    if event.get("status") in ("DELIVERED", "CANCELLED"):
                        break
                except asyncio.TimeoutError:
                    idle_ticks += 1
                    if idle_ticks >= 30:
                        idle_ticks = 0
                        yield ": keepalive\n\n"
        finally:
            tracking_hub.unsubscribe(order_id, queue)

    return StreamingResponse(
        event_stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )
