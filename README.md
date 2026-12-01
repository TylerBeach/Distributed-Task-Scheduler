# Distributed Task Scheduler & Worker Lease Engine

![Python](https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-Async-009688?logo=fastapi&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)
![Redis](https://img.shields.io/badge/Redis-7-DC382D?logo=redis&logoColor=white)
![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?logo=docker&logoColor=white)

A fault-tolerant, asynchronous job orchestration engine built with **Python (`FastAPI`, `asyncio`)**, **PostgreSQL**, and **Redis**. Designed to guarantee **at-least-once task execution** across concurrent workers with idempotent ingestion, priority queuing, and lease-based crash recovery.

---

## Table of Contents

- [Architecture Overview](#architecture-overview)
- [Core Engineering Highlights](#core-engineering-highlights)
- [Repository Structure](#repository-structure)
- [Prerequisites](#prerequisites)
- [Quick Start](#quick-start)
- [API Reference](#api-reference)
- [Usage & Verification](#usage--verification)
- [Operations & Debugging](#operations--debugging)

---

## Architecture Overview

```text
                       ┌───────────────────────────────┐
                       │   PostgreSQL 16 (Durable)     │
                       │  • Source of Truth & State    │
                       │  • Fencing Tokens & Leases    │
                       └───────────────▲───────────────┘
                                       │
[ Client ] ──(REST / HTTP)──> [ Scheduler API ] ──> [ Redis 7 (Broker) ]
                               (FastAPI / Async)     • Priority Queues
                                       ▲             • Delayed ZSET
                                       │                     │
                      ┌────────────────┼─────────────────────┤
                      │                │                     │
             ┌────────┴───────┐ ┌──────┴─────────┐ ┌─────────┴──────┐
             │ Worker Node 1  │ │ Worker Node 2  │ │ Worker Node 3  │
             │ (Async Loop)   │ │ (Async Loop)   │ │ (Async Loop)   │
             └────────────────┘ └────────────────┘ └────────────────┘
```

### Design Philosophy
- **PostgreSQL as Source of Truth:** Guarantees ACID durability, strict state transitions (`PENDING` → `LEASED` → `RUNNING` → `COMPLETED` / `FAILED` / `DEAD_LETTER`), and monotonic fencing tokens.
- **Redis as High-Speed Broker:** Decouples task dispatch from database polling via in-memory priority lists and sorted sets for delayed execution.

---

## Core Engineering Highlights

- **Idempotent Task Ingestion:** Enforces unique `idempotency_key` constraints (`ON CONFLICT DO NOTHING`) so client network retries never schedule duplicate work.
- **Lock-Free Concurrent Claiming:** Uses PostgreSQL row-level locking (`SELECT ... FOR UPDATE SKIP LOCKED`) so parallel workers claim distinct tasks without blocking each other.
- **Fencing Tokens & Time-Bound Leases:** Grants time-bound leases paired with monotonically increasing `fencing_token` values, rejecting late results from partitioned or stalled workers (`HTTP 409`).
- **Partial Indexing:** Indexes only active rows (`WHERE status = 'PENDING'`) to keep queue lookups fast even as historical task logs grow.

---

## Repository Structure

```text
distributed-task-scheduler/
├── docker-compose.yml       # PostgreSQL 16 & Redis 7 infrastructure with healthchecks
├── db/
│   └── schema.sql           # Task state ENUM, tables, partial indexes, and constraints
├── scheduler/
│   └── main.py              # FastAPI service, connection pool, and atomic SQL queries
├── worker/
│   └── main.py              # Concurrent async worker pool & verification harness
└── README.md
```

---

## Prerequisites

- **Docker** & **Docker Compose** (`v2.0+`)
- **Python 3.11+**

---

## Quick Start

### 1. Start Infrastructure Services
Launch PostgreSQL and Redis in the background via Docker Compose. On first boot, `db/schema.sql` is automatically executed:

```bash
docker compose up -d
```

Confirm both services are healthy:

```bash
docker compose ps
```

### 2. Configure Python Environment
Create an isolated virtual environment and install dependencies:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install "fastapi[standard]" asyncpg "redis[hiredis]" httpx
```

### 3. Launch the Scheduler API
Start the FastAPI development server:

```bash
fastapi dev scheduler/main.py
```

Interactive OpenAPI documentation is available at **[http://localhost:8000/docs](http://localhost:8000/docs)**.

---

## API Reference

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/tasks` | Submit a new task with an `idempotency_key`, `task_type`, `payload`, and `priority` (`0`–`2`). |
| `GET` | `/tasks/{task_id}` | Retrieve current task status, attempt count, lease metadata, and execution result. |
| `POST` | `/tasks/claim` | Atomically claim the highest-priority `PENDING` task and issue a time-bound lease. |
| `POST` | `/tasks/{task_id}/complete` | Commit task output using a valid `worker_id` and `fencing_token`. |

---

## Usage & Verification

### 1. Test Idempotent Task Submission
Submit a high-priority task (`priority: 2`):

```bash
curl -X POST http://localhost:8000/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "job-101",
    "task_type": "prime_check",
    "payload": {"n": 999983},
    "priority": 2
  }'
```

Re-running the exact same request returns the original task UUID with `"created": false` without creating a duplicate row.

### 2. Manually Claim a Task
Simulate a worker acquiring a 15-second lease:

```bash
curl -X POST http://localhost:8000/tasks/claim \
  -H "Content-Type: application/json" \
  -d '{
    "worker_id": "worker-1",
    "lease_seconds": 15
  }'
```

### 3. Run the Multi-Worker Concurrency Test
With the Scheduler running in Terminal 1, execute the verification harness in Terminal 2 to submit 200 tasks and process them across 3 concurrent async workers:

```bash
python worker/main.py
```

---

## Operations & Debugging

```bash
# Inspect task distribution by status in PostgreSQL
docker compose exec postgres psql -U scheduler_user -d scheduler_db \
  -c "SELECT status, COUNT(*) FROM tasks GROUP BY status;"

# Open an interactive Redis CLI session
docker compose exec redis redis-cli

# Stop containers while preserving persistent volumes
docker compose down

# Stop containers and wipe all database volumes for a clean reset
docker compose down -v
```
