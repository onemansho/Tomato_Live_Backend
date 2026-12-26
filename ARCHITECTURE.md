# Tomato Live API — System Architecture

## 1. Overview
**Tomato Live API** is an asynchronous food-delivery backend built with **FastAPI**, **PostgreSQL (`asyncpg` + SQLAlchemy)**, and **Redis**. It is designed to handle high-throughput restaurant browsing, order placement, real-time driver location tracking, and concurrent dispatch matching without double-assigning drivers.

- **Live Base URL:** `https://tomato-live-backend-06jc.onrender.com`
- **Interactive API Docs:** `https://tomato-live-backend-06jc.onrender.com/docs`
- **Hosting:** Render (Web Service + Render PostgreSQL + Managed Redis)

---

## 2. Project Structure
```text
Tomato_Live_Backend/
├── app/
│   ├── db/
│   │   ├── database.py      # Async SQLAlchemy engine & SSL context configuration
│   │   ├── init_db.py       # One-time schema bootstrap script
│   │   └── schema.sql       # PostgreSQL tables & constraints
│   ├── services/
│   │   └── dispatch.py      # Offer creation, matching, and assignment logic
│   └── workers/
│       └── main.py          # Background dispatch & offer-expiration worker loop
├── scripts/
│   └── simulator.py         # Traffic / driver ping simulator
├── tests/
│   └── test_dispatch_race*  # Concurrency & race-condition tests
├── requirements.txt
├── README.md
└── ARCHITECTURE.md