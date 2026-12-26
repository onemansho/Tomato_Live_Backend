# Tomato Live — Food Delivery Backend

High-concurrency backend API for **Tomato Live**, designed for 50,000+ orders/day in a single city. Built with **FastAPI**, **PostgreSQL** (SQLAlchemy async), and **Redis** (GEO indexing, TTL presence, dispatch queue, rate limiting, and webhook idempotency).

- **Live API:** https://tomato-live-backend-06jc.onrender.com
- **OpenAPI / Swagger Docs:** https://tomato-live-backend-06jc.onrender.com/docs
- **Health Check:** https://tomato-live-backend-06jc.onrender.com/health
- **Architecture Deep Dive:** [ARCHITECTURE.md](./ARCHITECTURE.md)

---

## Architecture Overview

- **PostgreSQL (`app/db/database.py`):** Durable source of truth for `orders`, `riders`, `offers`, and `restaurants`. Enforces row-level locking (`SELECT ... FOR UPDATE`) for state transitions and offer acceptance.
- **Redis:** Low-latency hot path for:
  - `riders:geo` (`GEOADD` / `GEOSEARCH`) for nearest-rider discovery
  - `rider:loc:{rider_id}` with a **60-second TTL** for automatic offline detection
  - `dispatch:queue` for non-blocking async dispatch
  - `webhook:event:{id}` (`SET NX EX 86400`) for payment webhook idempotency
  - `offer:surge:{order_id}:{rider_id}` and `offer:batch:{order_id}:{rider_id}` metadata
- **Background Dispatch Worker (`app/services/dispatch.py`):** Runs inside FastAPI's `lifespan` (`dispatch_worker_loop()`), consuming `dispatch:queue` and sweeping unassigned `READY` orders every second. Never blocks HTTP requests.

---

## Core & Bonus Features

### Mandatory (M1–M7)
- **M1 — Auth & Roles:** JWT authentication across `customer`, `restaurant`, `rider`, and `admin` roles with Pydantic validation.
- **M2 — Order State Machine & Idempotency:** Strict transitions (`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` + cancellation rules) guarded with `FOR UPDATE`. `POST /api/orders` honors the `Idempotency-Key` header.
- **M3 — Rider Locations:** High-frequency 5s pings written to Redis GEO + 60s TTL keys. Silent riders expire automatically and are pruned from `riders:geo` via `ZREM`.
- **M4 — Concurrency-Safe Dispatch:** 30-second offer expiry (`expires_at`), automatic re-dispatch excluding riders who already received an offer, capacity checks against active orders, and zero double assignment via row locking.
- **M5 — Live Tracking & ETA (SSE):** Real-time updates with Haversine ETA calculation from live Redis coordinates.
  - `GET /api/orders/{order_id}/track` — returns JSON snapshot, or streams SSE when `Accept: text/event-stream` is sent.
  - `GET /api/orders/{order_id}/stream` — dedicated SSE endpoint.
  - Each SSE tick opens a fresh `AsyncSessionLocal()` session so updates always reflect committed DB state.
- **M6 — Payment Webhooks:** `POST /api/payments/webhook` verifies `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw_body>")>` with constant-time `hmac.compare_digest`, 5-minute timestamp tolerance, and atomic Redis replay protection. Transitions `PLACED → ACCEPTED` on `payment.succeeded`.
- **M7 — Grounded AI Support:** `POST /api/support/ask` runs deterministic tool calls (`get_order_snapshot` + `classify_delay_reason`) against PostgreSQL and Redis to answer status/delay questions without inventing statuses.

### Good-to-Have & Bonus
- **G1 — Concurrency Tests:** `tests/test_dispatch_races.py` verifies parallel accept requests never double-assign an order.
- **G2 — Simulator:** `scripts/simulator.py` simulates moving riders and high-volume orders.
- **Rate Limiting:** HTTP middleware (`app/core/rate_limit.py`) registered in `app/main.py`.
- **Surge-Aware Assignment:** Computes `pending_ready_orders / online_riders` in `_get_surge_context()`, widening search radius (`10km → 15km → 20km`) and caching surge multipliers (`1.0x / 1.25x / 1.5x`).
- **2-Order Route Batching:** `_find_batchable_rider()` prioritizes online riders with `1` active order from the same restaurant and `capacity >= 2` before falling back to nearest-rider `GEOSEARCH`.

---

## API Contract & Test Hooks

| Method | Endpoint | Purpose |
| :--- | :--- | :--- |
| `POST` | `/api/orders` | Create order (supports `Idempotency-Key` header) |
| `GET` | `/api/orders/{id}` | Fetch order (`id`, `status`, `total`) |
| `POST` / `PATCH` | `/api/orders/{id}/status` | Update order status (enforces state machine) |
| `GET` | `/api/orders/{id}/track` | JSON tracking snapshot, or SSE with `Accept: text/event-stream` |
| `GET` | `/api/orders/{id}/stream` | Dedicated SSE live tracking stream with ETA |
| `POST` | `/api/riders/{id}/location` | Ingest rider GPS ping (Redis GEO + 60s TTL) |
| `GET` | `/api/riders/{id}/offers` | Returns `{"offers": [{"offer_id", "order_id"}]}` |
| `POST` | `/api/riders/{id}/offers/{offerId}/accept` | Accept dispatch offer (race-condition safe) |
| `POST` | `/api/payments/webhook` | HMAC-SHA256 signed payment webhook |
| `POST` | `/api/support/ask` | Grounded order status & delay reason support |
| `POST` | `/api/eval/actors` | Seed test actors (enabled via env flag) |
| `GET` | `/health` | PostgreSQL and Redis connectivity check |

---

## Environment Variables

```env
DATABASE_URL=postgresql+asyncpg://user:password@host:5432/tomato
REDIS_URL=redis://host:6379/0
WEBHOOK_SECRET=whsec_aiopen_r2_test
```

---

## Local Setup & Running

```bash
# 1. Clone the repository
git clone https://github.com/onemansho/Tomato_Live_Backend.git
cd Tomato_Live_Backend

# 2. Create and activate a virtual environment
python -m venv .venv
# Windows (PowerShell):
.venv\Scripts\Activate.ps1
# Mac/Linux:
# source .venv/bin/activate

# 3. Install dependencies
pip install -r requirements.txt

# 4. Configure environment variables
cp .env.example .env
# Edit .env with your DATABASE_URL, REDIS_URL, and WEBHOOK_SECRET

# 5. Apply PostgreSQL schema
python -m app.db.init_db

# 6. Start the API server
uvicorn app.main:app --reload
```

Once running locally, open `http://127.0.0.1:8000/docs` for Swagger UI.

---

## Running Tests & Simulator

```bash
# Run concurrency / race-condition tests
pytest tests/test_dispatch_races.py

# Run rider & order load simulator
python scripts/simulator.py
```