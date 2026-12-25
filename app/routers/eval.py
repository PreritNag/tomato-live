"""Automated evaluation test hook for spawning actors near a coordinate."""

import random
import time
import uuid
from typing import Any
from fastapi import APIRouter, Request

from app.auth import create_access_token
from app.config import get_settings
from app.errors import AppError
from app.schemas import EvalActorsRequest

router = APIRouter(prefix="/api/eval", tags=["eval"])


@router.post("/actors")
async def create_eval_actors(req: EvalActorsRequest, request: Request) -> dict[str, Any]:
    settings = get_settings()
    if not settings.enable_eval_hooks:
        raise AppError("NOT_FOUND", "Eval hooks are disabled", status_code=404)

    db = request.app.state.db
    geo_store = request.app.state.geo_store
    now = time.time()

    riders_out: list[dict[str, Any]] = []
    restaurants_out: list[dict[str, Any]] = []
    customers_out: list[dict[str, Any]] = []

    async with db.write_tx() as conn:
        for i in range(req.riders):
            rid = f"rid_{uuid.uuid4().hex[:12]}"
            lat = req.near.lat + random.uniform(-0.008, 0.008)
            lng = req.near.lng + random.uniform(-0.008, 0.008)
            name = f"Eval Rider {i + 1}"
            await conn.execute(
                """
                INSERT INTO users (id, role, name, email, password_hash, lat, lng, capacity, created_at)
                VALUES (?, 'rider', ?, ?, NULL, ?, ?, ?, ?)
                """,
                (rid, name, f"{rid}@eval.local", lat, lng, req.rider_capacity, now),
            )
            geo_store.update_location(rid, lat=lat, lng=lng, speed_kmh=28.0, now=now)
            token = create_access_token(user_id=rid, role="rider", name=name)
            riders_out.append({"id": rid, "token": token, "capacity": req.rider_capacity})

        for i in range(req.restaurants):
            rest_id = f"res_{uuid.uuid4().hex[:12]}"
            lat = req.near.lat + random.uniform(-0.005, 0.005)
            lng = req.near.lng + random.uniform(-0.005, 0.005)
            name = f"Eval Restaurant {i + 1}"
            await conn.execute(
                """
                INSERT INTO users (id, role, name, email, password_hash, lat, lng, capacity, created_at)
                VALUES (?, 'restaurant', ?, ?, NULL, ?, ?, 1, ?)
                """,
                (rest_id, name, f"{rest_id}@eval.local", lat, lng, now),
            )
            token = create_access_token(user_id=rest_id, role="restaurant", name=name)
            restaurants_out.append({"id": rest_id, "token": token})

        for i in range(req.customers):
            cid = f"cus_{uuid.uuid4().hex[:12]}"
            name = f"Eval Customer {i + 1}"
            await conn.execute(
                """
                INSERT INTO users (id, role, name, email, password_hash, lat, lng, capacity, created_at)
                VALUES (?, 'customer', ?, ?, NULL, ?, ?, 1, ?)
                """,
                (cid, name, f"{cid}@eval.local", req.near.lat, req.near.lng, now),
            )
            token = create_access_token(user_id=cid, role="customer", name=name)
            customers_out.append({"id": cid, "token": token})

    return {
        "riders": riders_out,
        "restaurants": restaurants_out,
        "customers": customers_out,
    }
