"""Async queue-driven dispatch engine, offer timeout reaper, and atomic offer acceptance."""

import asyncio
import time
from typing import Any
import uuid

from app.config import get_settings
from app.db import Database
from app.errors import AppError
from app.geo import GeoLocationStore, estimate_eta_seconds, haversine_km
from app.orders_service import record_order_event
from app.realtime import TrackingHub


class DispatchEngine:
    """Manages async dispatch workers and 30s offer expiration."""

    def __init__(
        self,
        db: Database,
        geo_store: GeoLocationStore,
        tracking_hub: TrackingHub,
    ) -> None:
        self.db = db
        self.geo_store = geo_store
        self.tracking_hub = tracking_hub
        self.queue: asyncio.Queue[str] = asyncio.Queue()
        self._tasks: list[asyncio.Task] = []
        self._running = False

    async def start(self) -> None:
        if self._running:
            return
        self._running = True
        settings = get_settings()
        for idx in range(settings.dispatch_worker_count):
            self._tasks.append(asyncio.create_task(self._worker_loop(idx), name=f"dispatch-worker-{idx}"))
        self._tasks.append(asyncio.create_task(self._reaper_loop(), name="dispatch-reaper"))

    async def stop(self) -> None:
        self._running = False
        for task in self._tasks:
            task.cancel()
        if self._tasks:
            await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()

    async def enqueue(self, order_id: str) -> None:
        await self.queue.put(order_id)

    async def _worker_loop(self, _worker_id: int) -> None:
        while self._running:
            try:
                order_id = await self.queue.get()
            except asyncio.CancelledError:
                break
            try:
                await self.dispatch_order(order_id)
            except Exception:
                # Keep worker alive on unexpected transient errors
                pass
            finally:
                self.queue.task_done()

    async def _reaper_loop(self) -> None:
        """Periodically marks silent riders offline and expires timed-out offers."""
        while self._running:
            try:
                await asyncio.sleep(1.0)
                now = time.time()
                self.geo_store.mark_offline_stale(now=now)
                expired_orders = await self.expire_timed_out_offers(now=now)
                for order_id in expired_orders:
                    await self.queue.put(order_id)
            except asyncio.CancelledError:
                break
            except Exception:
                pass

    async def expire_timed_out_offers(self, now: float | None = None) -> list[str]:
        ts = now if now is not None else time.time()
        requeue_order_ids: list[str] = []

        async with self.db.write_tx() as conn:
            async with conn.execute(
                "SELECT id, order_id, rider_id FROM dispatch_offers WHERE status = 'PENDING' AND expires_at <= ?",
                (ts,),
            ) as cur:
                expired = await cur.fetchall()

            if not expired:
                return []

            for row in expired:
                await conn.execute(
                    "UPDATE dispatch_offers SET status = 'EXPIRED', responded_at = ? WHERE id = ? AND status = 'PENDING'",
                    (ts, row["id"]),
                )
                await record_order_event(
                    conn,
                    order_id=row["order_id"],
                    event_type="OFFER_EXPIRED",
                    from_status="READY",
                    to_status="READY",
                    actor_id=row["rider_id"],
                    actor_role="rider",
                    metadata={"offer_id": row["id"]},
                    now=ts,
                )
                requeue_order_ids.append(row["order_id"])

        return list(dict.fromkeys(requeue_order_ids))

    async def dispatch_order(self, order_id: str) -> str | None:
        """Find the nearest eligible rider and create a 30s PENDING offer."""
        settings = get_settings()
        now = time.time()

        order = await self.db.fetchone("SELECT * FROM orders WHERE id = ?", (order_id,))
        if order is None or order["status"] != "READY" or order["rider_id"] is not None:
            return None

        # Surge-aware radius expansion: if surge > 1.0, widen search radius slightly
        radius_km = settings.dispatch_radius_km * (1.5 if order["surge_multiplier"] > 1.0 else 1.0)
        nearby = self.geo_store.find_nearest_riders(
            order["pickup_lat"],
            order["pickup_lng"],
            radius_km=radius_km,
            now=now,
        )
        if not nearby:
            return None

        # Fetch riders who already expired/declined/have pending offer for this order
        prior_rows = await self.db.fetchall(
            "SELECT rider_id, status FROM dispatch_offers WHERE order_id = ?",
            (order_id,),
        )
        excluded_riders = {
            r["rider_id"] for r in prior_rows if r["status"] in ("PENDING", "EXPIRED", "DECLINED", "ACCEPTED")
        }

        # Fetch rider capacities and current load (active orders + pending offers)
        rider_rows = await self.db.fetchall("SELECT id, capacity FROM users WHERE role = 'rider'")
        capacity_map = {r["id"]: int(r["capacity"]) for r in rider_rows}

        active_rows = await self.db.fetchall(
            "SELECT rider_id, pickup_lat, pickup_lng, dropoff_lat, dropoff_lng FROM orders WHERE rider_id IS NOT NULL AND status IN ('READY', 'PICKED_UP')"
        )
        active_by_rider: dict[str, list[Any]] = {}
        for r in active_rows:
            active_by_rider.setdefault(r["rider_id"], []).append(r)

        pending_rows = await self.db.fetchall(
            "SELECT rider_id, COUNT(*) AS cnt FROM dispatch_offers WHERE status = 'PENDING' AND expires_at > ? GROUP BY rider_id",
            (now,),
        )
        pending_map = {r["rider_id"]: int(r["cnt"]) for r in pending_rows}

        best_candidate: tuple[str, float, float] | None = None  # (rider_id, score, dist_km)

        for loc, dist_km in nearby:
            rid = loc.rider_id
            if rid in excluded_riders:
                continue
            cap = capacity_map.get(rid, 0)
            if cap <= 0:
                continue

            active_orders = active_by_rider.get(rid, [])
            in_flight = len(active_orders) + pending_map.get(rid, 0)
            if in_flight >= cap:
                continue

            # Batching check: if rider already has 1 active order, check route detour
            score = dist_km
            if len(active_orders) > 0:
                first_ord = active_orders[0]
                detour_km = haversine_km(
                    first_ord["pickup_lat"],
                    first_ord["pickup_lng"],
                    order["pickup_lat"],
                    order["pickup_lng"],
                )
                if detour_km > settings.batching_max_detour_km:
                    continue
                # Slight preference for idle riders unless pickup is at the exact same restaurant
                score = dist_km + (0.0 if detour_km < 0.2 else 1.5)

            if best_candidate is None or score < best_candidate[1]:
                best_candidate = (rid, score, dist_km)

        if best_candidate is None:
            return None

        chosen_rider_id, score, dist_km = best_candidate
        offer_id = f"off_{uuid.uuid4().hex[:16]}"
        expires_at = now + settings.offer_timeout_seconds

        async with self.db.write_tx() as conn:
            # Re-verify inside atomic write transaction
            async with conn.execute("SELECT status, rider_id FROM orders WHERE id = ?", (order_id,)) as cur:
                fresh_order = await cur.fetchone()
            if fresh_order is None or fresh_order["status"] != "READY" or fresh_order["rider_id"] is not None:
                return None

            async with conn.execute(
                "SELECT id FROM dispatch_offers WHERE order_id = ? AND status = 'PENDING' AND expires_at > ?",
                (order_id, now),
            ) as cur:
                if await cur.fetchone() is not None:
                    return None

            # Re-verify rider capacity inside the atomic transaction
            async with conn.execute("SELECT capacity FROM users WHERE id = ?", (chosen_rider_id,)) as cur:
                r_row = await cur.fetchone()
            rider_cap = int(r_row["capacity"]) if r_row else 0
            async with conn.execute(
                "SELECT COUNT(*) AS cnt FROM orders WHERE rider_id = ? AND status IN ('READY', 'PICKED_UP')",
                (chosen_rider_id,),
            ) as cur:
                active_cnt = int((await cur.fetchone())["cnt"])
            async with conn.execute(
                "SELECT COUNT(*) AS cnt FROM dispatch_offers WHERE rider_id = ? AND status = 'PENDING' AND expires_at > ?",
                (chosen_rider_id, now),
            ) as cur:
                pending_cnt = int((await cur.fetchone())["cnt"])
            if active_cnt + pending_cnt >= rider_cap:
                await self.queue.put(order_id)
                return None

            await conn.execute(
                """
                INSERT INTO dispatch_offers (id, order_id, rider_id, status, score, distance_km, expires_at, created_at)
                VALUES (?, ?, ?, 'PENDING', ?, ?, ?, ?)
                """,
                (offer_id, order_id, chosen_rider_id, score, dist_km, expires_at, now),
            )
            await record_order_event(
                conn,
                order_id=order_id,
                event_type="OFFER_SENT",
                from_status="READY",
                to_status="READY",
                actor_id=chosen_rider_id,
                actor_role="rider",
                metadata={"offer_id": offer_id, "distance_km": round(dist_km, 3), "expires_at": expires_at},
                now=now,
            )

        return offer_id

    async def accept_offer(self, rider_id: str, offer_id: str) -> dict[str, Any]:
        """Atomically accept a dispatch offer, preventing double-assignment and over-capacity."""
        now = time.time()
        requeue_order_id: str | None = None
        accepted_order_id: str | None = None

        try:
            async with self.db.write_tx() as conn:
                async with conn.execute(
                    "SELECT * FROM dispatch_offers WHERE id = ? AND rider_id = ?",
                    (offer_id, rider_id),
                ) as cur:
                    offer = await cur.fetchone()

                if offer is None:
                    raise AppError("OFFER_NOT_FOUND", f"Offer '{offer_id}' not found for rider", status_code=404)

                if offer["status"] != "PENDING":
                    raise AppError(
                        "OFFER_NOT_ACTIVE",
                        f"Offer is no longer active (status={offer['status']})",
                        status_code=409,
                    )

                if offer["expires_at"] <= now:
                    await conn.execute(
                        "UPDATE dispatch_offers SET status = 'EXPIRED', responded_at = ? WHERE id = ?",
                        (now, offer_id),
                    )
                    await record_order_event(
                        conn,
                        order_id=offer["order_id"],
                        event_type="OFFER_EXPIRED",
                        from_status="READY",
                        to_status="READY",
                        actor_id=rider_id,
                        actor_role="rider",
                        metadata={"offer_id": offer_id, "reason": "accepted_after_timeout"},
                        now=now,
                    )
                    requeue_order_id = offer["order_id"]
                else:
                    async with conn.execute("SELECT * FROM orders WHERE id = ?", (offer["order_id"],)) as cur:
                        order = await cur.fetchone()

                    if order is None or order["status"] != "READY" or order["rider_id"] is not None:
                        await conn.execute(
                            "UPDATE dispatch_offers SET status = 'CANCELLED', responded_at = ? WHERE id = ?",
                            (now, offer_id),
                        )
                        raise AppError(
                            "ORDER_ALREADY_ASSIGNED",
                            "Order is already assigned or no longer ready for pickup",
                            status_code=409,
                        )

                    async with conn.execute("SELECT capacity FROM users WHERE id = ?", (rider_id,)) as cur:
                        rider_row = await cur.fetchone()
                    capacity = int(rider_row["capacity"]) if rider_row else 0

                    async with conn.execute(
                        "SELECT id, batch_id FROM orders WHERE rider_id = ? AND status IN ('READY', 'PICKED_UP')",
                        (rider_id,),
                    ) as cur:
                        active_orders = await cur.fetchall()

                    if len(active_orders) >= capacity:
                        raise AppError(
                            "RIDER_AT_CAPACITY",
                            f"Rider has reached maximum capacity ({capacity})",
                            status_code=409,
                        )

                    batch_id = None
                    if active_orders:
                        batch_id = active_orders[0]["batch_id"] or f"batch_{active_orders[0]['id'][:10]}"
                        await conn.execute(
                            "UPDATE orders SET batch_id = ? WHERE id = ? AND batch_id IS NULL",
                            (batch_id, active_orders[0]["id"]),
                        )

                    await conn.execute(
                        "UPDATE dispatch_offers SET status = 'ACCEPTED', responded_at = ? WHERE id = ?",
                        (now, offer_id),
                    )
                    await conn.execute(
                        "UPDATE orders SET rider_id = ?, batch_id = ?, updated_at = ? WHERE id = ?",
                        (rider_id, batch_id, now, order["id"]),
                    )
                    await conn.execute(
                        "UPDATE dispatch_offers SET status = 'CANCELLED', responded_at = ? WHERE order_id = ? AND id != ? AND status = 'PENDING'",
                        (now, order["id"], offer_id),
                    )
                    await record_order_event(
                        conn,
                        order_id=order["id"],
                        event_type="RIDER_ASSIGNED",
                        from_status="READY",
                        to_status="READY",
                        actor_id=rider_id,
                        actor_role="rider",
                        metadata={"offer_id": offer_id, "batch_id": batch_id},
                        now=now,
                    )
                    accepted_order_id = order["id"]
        finally:
            if requeue_order_id:
                await self.queue.put(requeue_order_id)

        if requeue_order_id:
            raise AppError(
                "OFFER_EXPIRED",
                "Offer expired after 30s timeout and has been re-dispatched",
                status_code=409,
            )

        order_row = await self.db.fetchone("SELECT * FROM orders WHERE id = ?", (accepted_order_id,))
        rider_loc = self.geo_store.get_location(rider_id)
        eta = estimate_eta_seconds(
            status=order_row["status"],
            pickup_lat=order_row["pickup_lat"],
            pickup_lng=order_row["pickup_lng"],
            dropoff_lat=order_row["dropoff_lat"],
            dropoff_lng=order_row["dropoff_lng"],
            rider_loc=rider_loc,
            surge_multiplier=order_row["surge_multiplier"],
        )
        self.tracking_hub.publish(
            accepted_order_id,
            "rider_assigned",
            {
                "status": order_row["status"],
                "rider_id": rider_id,
                "eta_seconds": eta,
                "batch_id": order_row["batch_id"],
                "rider_location": (
                    {"lat": rider_loc.lat, "lng": rider_loc.lng} if rider_loc else None
                ),
            },
        )
        return {
            "offer_id": offer_id,
            "order_id": accepted_order_id,
            "rider_id": rider_id,
            "status": "ACCEPTED",
            "batch_id": order_row["batch_id"],
            "eta_seconds": eta,
        }
