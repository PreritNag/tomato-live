"""Rider location ingestion, active offers lookup, and offer acceptance."""

import time
from typing import Any
from fastapi import APIRouter, Depends, Request

from app.auth import CurrentUser, require_roles
from app.errors import AppError
from app.geo import estimate_eta_seconds
from app.schemas import RiderLocationRequest

router = APIRouter(prefix="/api/riders", tags=["riders"])


def _authorize_rider(rider_id: str, user: CurrentUser) -> None:
    if user.role != "admin" and user.id != rider_id:
        raise AppError("FORBIDDEN", "You cannot act on behalf of another rider", status_code=403)


@router.post("/{rider_id}/location")
async def update_rider_location(
    rider_id: str,
    req: RiderLocationRequest,
    request: Request,
    user: CurrentUser = Depends(require_roles("rider", "admin")),
) -> dict[str, Any]:
    _authorize_rider(rider_id, user)
    geo_store = request.app.state.geo_store
    db = request.app.state.db
    tracking_hub = request.app.state.tracking_hub

    loc = geo_store.update_location(
        rider_id=rider_id,
        lat=req.lat,
        lng=req.lng,
        heading=req.heading,
        speed_kmh=req.speed_kmh,
    )

    # Fan-out live location + updated ETA to any active orders assigned to this rider
    active_orders = await db.fetchall(
        "SELECT id, status, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng, surge_multiplier FROM orders WHERE rider_id = ? AND status IN ('READY', 'PICKED_UP')",
        (rider_id,),
    )
    for ord_row in active_orders:
        eta = estimate_eta_seconds(
            status=ord_row["status"],
            pickup_lat=ord_row["pickup_lat"],
            pickup_lng=ord_row["pickup_lng"],
            dropoff_lat=ord_row["dropoff_lat"],
            dropoff_lng=ord_row["dropoff_lng"],
            rider_loc=loc,
            surge_multiplier=ord_row["surge_multiplier"],
        )
        tracking_hub.publish(
            ord_row["id"],
            "location_update",
            {
                "status": ord_row["status"],
                "rider_id": rider_id,
                "eta_seconds": eta,
                "rider_location": {
                    "lat": loc.lat,
                    "lng": loc.lng,
                    "heading": loc.heading,
                    "speed_kmh": loc.speed_kmh,
                    "updated_at": loc.updated_at,
                },
            },
        )

    return {
        "rider_id": rider_id,
        "lat": loc.lat,
        "lng": loc.lng,
        "online": loc.online,
        "updated_at": loc.updated_at,
    }


@router.get("/{rider_id}/offers")
async def get_rider_offers(
    rider_id: str,
    request: Request,
    user: CurrentUser = Depends(require_roles("rider", "admin")),
) -> dict[str, list[dict[str, str]]]:
    _authorize_rider(rider_id, user)
    db = request.app.state.db
    now = time.time()
    rows = await db.fetchall(
        """
        SELECT id AS offer_id, order_id
        FROM dispatch_offers
        WHERE rider_id = ? AND status = 'PENDING' AND expires_at > ?
        ORDER BY created_at ASC
        """,
        (rider_id, now),
    )
    return {
        "offers": [
            {"offer_id": row["offer_id"], "order_id": row["order_id"]}
            for row in rows
        ]
    }


@router.post("/{rider_id}/offers/{offer_id}/accept")
async def accept_rider_offer(
    rider_id: str,
    offer_id: str,
    request: Request,
    user: CurrentUser = Depends(require_roles("rider", "admin")),
) -> dict[str, Any]:
    _authorize_rider(rider_id, user)
    dispatch_engine = request.app.state.dispatch_engine
    return await dispatch_engine.accept_offer(rider_id=rider_id, offer_id=offer_id)
