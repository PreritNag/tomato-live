"""Realtime pub/sub hub for SSE order tracking."""

import asyncio
from collections import defaultdict
import json
import time
from typing import Any


class TrackingHub:
    """In-memory per-order event broadcaster for Server-Sent Events."""

    def __init__(self) -> None:
        self._subscribers: dict[str, set[asyncio.Queue[dict[str, Any]]]] = defaultdict(set)

    def subscribe(self, order_id: str) -> asyncio.Queue[dict[str, Any]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=100)
        self._subscribers[order_id].add(q)
        return q

    def unsubscribe(self, order_id: str, q: asyncio.Queue[dict[str, Any]]) -> None:
        subs = self._subscribers.get(order_id)
        if subs:
            subs.discard(q)
            if not subs:
                self._subscribers.pop(order_id, None)

    def publish(self, order_id: str, event_type: str, data: dict[str, Any]) -> None:
        subs = self._subscribers.get(order_id)
        if not subs:
            return
        payload = {
            "event": event_type,
            "order_id": order_id,
            "timestamp": time.time(),
            **data,
        }
        for q in list(subs):
            if q.full():
                try:
                    q.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            try:
                q.put_nowait(payload)
            except asyncio.QueueFull:
                pass


def format_sse(event: str, data: dict[str, Any]) -> str:
    return f"event: {event}\ndata: {json.dumps(data)}\n\n"
