# Tomato Live — Order Dispatch & Live Tracking Backend

High-throughput backend for real-time food delivery order dispatch, 5-second rider location ingestion, SSE live tracking with dynamic ETA, HMAC-signed payment webhooks, and grounded AI support.

## Architecture

- **Order API (`app/routers/orders.py`, `app/orders_service.py`)**: FastAPI + Pydantic v2, JWT RBAC (`customer`, `restaurant`, `rider`, `admin`), idempotent order creation (`Idempotency-Key` + request hash), and strict state machine (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`, plus `CANCELLED` rules).
- **Async Dispatch Engine (`app/dispatch.py`)**: Driven by an `asyncio.Queue` with background worker tasks and a 1s timeout reaper—**never executed inside the HTTP request**.
- **Location Store (`app/geo.py`)**: Spatial-grid in-memory index (`GeoLocationStore`) for $O(1)$ location writes and fast nearest-rider queries, with automatic 60-second silent-rider offline detection.
- **Realtime Gateway (`app/realtime.py`)**: Per-order pub/sub hub streaming Server-Sent Events (`GET /api/orders/:id/track`) with initial snapshot, status transitions, rider assignment, and live location + ETA updates.
- **Payment Webhook (`app/routers/payments.py`)**: Verifies `X-Signature: t=<unix>,v1=<hex HMAC-SHA256>` with constant-time comparison, 300s replay-window tolerance, and `processed_webhooks` idempotency. Only allows `PLACED → ACCEPTED` after `payment.succeeded`.
- **AI Support (`app/routers/support.py`)**: `POST /api/support/ask` executes real tool calls (`get_order_details`, `get_order_events`, `get_dispatch_offers`, `classify_delay`) against the live DB/location store and never invents an order status.
- **Bonus Features**:
  - **2-Order Route Batching**: Riders with `capacity >= 2` can be offered a second nearby order along their route (`batch_id` linked).
  - **Surge-Aware Assignment**: Computes `surge_multiplier` from `READY` unassigned demand vs. online riders and expands dispatch radius during surge.
  - **Rate Limiting (`app/middleware.py`)**: Sliding-window per-client rate limiter with `429` + `Retry-After`.

## Walkthrough Q&A

1. **How double assignment is prevented**:
   - **Database constraint**: Partial unique index `idx_one_accepted_offer_per_order ON dispatch_offers(order_id) WHERE status = 'ACCEPTED'`.
   - **Atomic transaction**: `accept_offer` acquires `Database.write_tx()` (`asyncio.Lock` + `BEGIN IMMEDIATE`) and atomically verifies `offer.status == 'PENDING'`, `offer.expires_at > now`, `order.status == 'READY'`, `order.rider_id IS NULL`, and `active_orders < rider.capacity` before updating the offer, assigning `rider_id`, and cancelling competing offers.
   - **Parallel dispatch safety**: `dispatch_order` re-verifies `active_orders + pending_offers < rider.capacity` inside `write_tx()` before inserting a `PENDING` offer.
2. **What happens when a rider accepts after the 30s timeout**:
   - The background reaper marks expired `PENDING` offers as `EXPIRED` and re-enqueues the `order_id`.
   - If a rider calls `/accept` before the reaper runs on an offer whose `expires_at <= now`, `accept_offer` marks it `EXPIRED`, re-enqueues the `order_id` for the next nearest rider, and returns `409 OFFER_EXPIRED`.
3. **How location writes scale**:
   - `POST /api/riders/:id/location` writes in $O(1)$ to the in-memory spatial-grid `GeoLocationStore` (no SQLite write per 5s ping), avoiding DB lock contention at 50,000+ orders/day. Only active assigned orders trigger lightweight SSE fan-out.

## Quickstart

```bash
uv venv .venv
uv pip install --python .venv/Scripts/python.exe -e ".[dev]"
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

- OpenAPI / Swagger UI: `http://localhost:8000/docs`
- Health check: `http://localhost:8000/health`

## Environment Variables

| Variable | Default | Description |
| --- | --- | --- |
| `WEBHOOK_SECRET` | `whsec_aiopen_r2_test` | HMAC-SHA256 secret for `POST /api/payments/webhook` |
| `ENABLE_EVAL_HOOKS` | `true` | Enables `POST /api/eval/actors` |
| `RIDER_OFFLINE_SECONDS` | `60` | Seconds of silence before a rider is marked offline |
| `OFFER_TIMEOUT_SECONDS` | `30` | Dispatch offer expiration window |
| `RATE_LIMIT_ENABLED` | `true` | Enables sliding-window rate limiter |
| `OPENAI_API_KEY` | `""` | Optional LLM key for `/api/support/ask` phrasing |

## Running Tests & Simulator

```bash
# Integration & dispatch race tests
pytest -v

# G2 Simulator (200 orders, 100 moving riders)
python scripts/simulate.py --url http://127.0.0.1:8000 --orders 200 --riders 100
```
