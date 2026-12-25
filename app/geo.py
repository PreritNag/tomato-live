"""Geospatial utilities, ETA calculation, and high-throughput rider location store."""

from collections import defaultdict
from dataclasses import dataclass
import math
import time


EARTH_RADIUS_KM = 6371.0
GRID_CELL_DEG = 0.02  # ~2.2 km per cell


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Great-circle distance between two WGS84 coordinates in kilometers."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlambda = math.radians(lng2 - lng1)
    a = math.sin(dphi / 2.0) ** 2 + math.cos(phi1) * math.cos(phi2) * math.sin(dlambda / 2.0) ** 2
    return 2.0 * EARTH_RADIUS_KM * math.atan2(math.sqrt(a), math.sqrt(1.0 - a))


@dataclass
class RiderLocation:
    rider_id: str
    lat: float
    lng: float
    heading: float | None
    speed_kmh: float | None
    updated_at: float
    online: bool = True


class GeoLocationStore:
    """
    In-memory spatial-grid location store modeled after Redis GEO + TTL.
    - O(1) location writes (no DB round-trip per 5s ping)
    - Fast spatial-grid nearest-rider queries
    - Automatic 60-second silent-rider offline detection
    """

    def __init__(self, offline_seconds: int = 60) -> None:
        self.offline_seconds = offline_seconds
        self._locations: dict[str, RiderLocation] = {}
        self._grid: dict[tuple[int, int], set[str]] = defaultdict(set)
        self._rider_cell: dict[str, tuple[int, int]] = {}

    @staticmethod
    def _cell(lat: float, lng: float) -> tuple[int, int]:
        return (int(math.floor(lat / GRID_CELL_DEG)), int(math.floor(lng / GRID_CELL_DEG)))

    def update_location(
        self,
        rider_id: str,
        lat: float,
        lng: float,
        heading: float | None = None,
        speed_kmh: float | None = None,
        now: float | None = None,
    ) -> RiderLocation:
        ts = now if now is not None else time.time()
        new_cell = self._cell(lat, lng)
        old_cell = self._rider_cell.get(rider_id)
        if old_cell is not None and old_cell != new_cell:
            self._grid[old_cell].discard(rider_id)
            if not self._grid[old_cell]:
                self._grid.pop(old_cell, None)

        self._grid[new_cell].add(rider_id)
        self._rider_cell[rider_id] = new_cell

        loc = RiderLocation(
            rider_id=rider_id,
            lat=lat,
            lng=lng,
            heading=heading,
            speed_kmh=speed_kmh,
            updated_at=ts,
            online=True,
        )
        self._locations[rider_id] = loc
        return loc

    def get_location(self, rider_id: str, now: float | None = None) -> RiderLocation | None:
        loc = self._locations.get(rider_id)
        if loc is None:
            return None
        ts = now if now is not None else time.time()
        if ts - loc.updated_at > self.offline_seconds:
            loc.online = False
        return loc

    def is_online(self, rider_id: str, now: float | None = None) -> bool:
        loc = self.get_location(rider_id, now=now)
        return bool(loc and loc.online)

    def mark_offline_stale(self, now: float | None = None) -> list[str]:
        ts = now if now is not None else time.time()
        went_offline: list[str] = []
        for rider_id, loc in self._locations.items():
            if loc.online and (ts - loc.updated_at > self.offline_seconds):
                loc.online = False
                went_offline.append(rider_id)
        return went_offline

    def find_nearest_riders(
        self,
        lat: float,
        lng: float,
        radius_km: float = 10.0,
        now: float | None = None,
    ) -> list[tuple[RiderLocation, float]]:
        ts = now if now is not None else time.time()
        cell_radius = max(1, int(math.ceil(radius_km / 2.0)) + 1)
        center_x, center_y = self._cell(lat, lng)

        candidates: list[tuple[RiderLocation, float]] = []
        seen: set[str] = set()

        for dx in range(-cell_radius, cell_radius + 1):
            for dy in range(-cell_radius, cell_radius + 1):
                for rider_id in self._grid.get((center_x + dx, center_y + dy), ()):
                    if rider_id in seen:
                        continue
                    seen.add(rider_id)
                    loc = self._locations.get(rider_id)
                    if loc is None:
                        continue
                    if ts - loc.updated_at > self.offline_seconds:
                        loc.online = False
                        continue
                    if not loc.online:
                        continue
                    dist = haversine_km(lat, lng, loc.lat, loc.lng)
                    if dist <= radius_km:
                        candidates.append((loc, dist))

        # Fallback full scan if grid radius missed due to high-latitude distortion
        if not candidates and self._locations:
            for rider_id, loc in self._locations.items():
                if ts - loc.updated_at > self.offline_seconds:
                    loc.online = False
                    continue
                if not loc.online:
                    continue
                dist = haversine_km(lat, lng, loc.lat, loc.lng)
                if dist <= radius_km:
                    candidates.append((loc, dist))

        candidates.sort(key=lambda item: item[1])
        return candidates

    def count_online(self, now: float | None = None) -> int:
        ts = now if now is not None else time.time()
        count = 0
        for loc in self._locations.values():
            if ts - loc.updated_at <= self.offline_seconds:
                loc.online = True
                count += 1
            else:
                loc.online = False
        return count


def estimate_eta_seconds(
    status: str,
    pickup_lat: float,
    pickup_lng: float,
    dropoff_lat: float,
    dropoff_lng: float,
    rider_loc: RiderLocation | None = None,
    surge_multiplier: float = 1.0,
) -> int | None:
    """Compute a realistic ETA in seconds based on order stage and live rider coordinates."""
    if status in ("DELIVERED", "CANCELLED"):
        return 0

    # Effective city speed (km/h); slightly slower during surge
    default_speed_kmh = max(15.0, 28.0 / max(1.0, min(surge_multiplier, 1.5)))
    speed_kmh = (
        rider_loc.speed_kmh
        if (rider_loc and rider_loc.speed_kmh and rider_loc.speed_kmh >= 5.0)
        else default_speed_kmh
    )
    km_per_sec = speed_kmh / 3600.0

    pickup_to_dropoff_km = haversine_km(pickup_lat, pickup_lng, dropoff_lat, dropoff_lng)
    delivery_leg_sec = pickup_to_dropoff_km / km_per_sec

    if status == "PICKED_UP":
        if rider_loc:
            rem_km = haversine_km(rider_loc.lat, rider_loc.lng, dropoff_lat, dropoff_lng)
            return max(30, int(rem_km / km_per_sec))
        return max(60, int(delivery_leg_sec))

    # PLACED / ACCEPTED / READY
    prep_buffer = 420 if status == "PLACED" else (300 if status == "ACCEPTED" else 60)
    if rider_loc:
        to_pickup_km = haversine_km(rider_loc.lat, rider_loc.lng, pickup_lat, pickup_lng)
        pickup_leg_sec = to_pickup_km / km_per_sec
        return max(60, int(pickup_leg_sec + delivery_leg_sec + (60 if status == "READY" else prep_buffer)))

    return max(120, int(prep_buffer + delivery_leg_sec))
