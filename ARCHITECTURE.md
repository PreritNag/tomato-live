# Architecture — Tomato Live

## System Overview

```
Client / Simulator / Webhook
        │
        ▼
  FastAPI Gateway (JWT RBAC, Pydantic v2, Rate Limiter)
   ├── POST /api/orders (Idempotency-Key) ──► SQLite (WAL + BEGIN IMMEDIATE)
   ├── POST /api/orders/:id/status ─────────► State Machine ──► asyncio.Queue
   ├── POST /api/payments/webhook ──────────► HMAC-SHA256 + processed_webhooks
   ├── POST /api/riders/:id/location ───────► GeoLocationStore (O(1) spatial grid)
   ├── GET  /api/orders/:id/track (SSE) ◄─── TrackingHub (per-order pub/sub)
   └── POST /api/support/ask ───────────────► Grounded Tool Calls + Delay Classifier
                                                    ▲
  Async Dispatch Workers (4x) + 1s Reaper ──────────┘
```

## Data Model

- **`users`**: `id`, `role` (`customer|restaurant|rider|admin`), `lat`, `lng`, `capacity`.
- **`orders`**: `id`, `customer_id`, `restaurant_id`, `rider_id`, `status` (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED | CANCELLED`), `payment_status`, `total`, `surge_multiplier`, `batch_id`, `UNIQUE(customer_id, idempotency_key)`.
- **`dispatch_offers`**: `id`, `order_id`, `rider_id`, `status` (`PENDING|ACCEPTED|EXPIRED|CANCELLED`), `expires_at`, plus partial unique index `idx_one_accepted_offer_per_order ON dispatch_offers(order_id) WHERE status = 'ACCEPTED'`.
- **`order_events`**: immutable audit trail of transitions, offers, expirations, and assignments (queried by AI Support).
- **`processed_webhooks`**: `event_id` primary key for idempotent webhook processing.

## Key Trade-Offs

1. **In-Memory Spatial Grid (`GeoLocationStore`) vs. DB Writes per Ping**:
   - Writing 5s pings from thousands of riders directly to SQLite would cause write lock contention. `GeoLocationStore` keeps $O(1)$ writes and 60s TTL offline detection in memory, while DB transactions are reserved for order state transitions and offer acceptance.
   - *Next step*: Swap `GeoLocationStore` and `asyncio.Queue` for Redis `GEOADD` + Redis Streams for multi-instance horizontal scaling.
2. **Serialized `BEGIN IMMEDIATE` + Partial Unique Index**:
   - Guarantees zero double-assignments and strict rider capacity enforcement under parallel dispatch workers and concurrent `/accept` races, without needing distributed locks on a single deployable.
   - *Next step*: Move to PostgreSQL `SELECT ... FOR UPDATE SKIP LOCKED` when scaling across multiple API replicas.
3. **SSE (`GET /api/orders/:id/track`) over WebSockets**:
   - Order tracking is unidirectional server-to-client; SSE works natively over HTTP with automatic reconnects and simple auth via `Authorization` header or `?token=`.
