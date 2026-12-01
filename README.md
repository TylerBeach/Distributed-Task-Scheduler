Distributed Task Scheduler & Worker Lease EngineA fault-tolerant, asynchronous job orchestration engine built with Python (FastAPI, asyncio), PostgreSQL, and Redis. Designed to guarantee at-least-once task execution across concurrent workers with idempotent ingestion, priority queuing, and lease-based crash recovery.Table of ContentsArchitecture OverviewCore Engineering HighlightsRepository StructurePrerequisitesQuick StartAPI ReferenceUsage & VerificationOperations & DebuggingProject RoadmapArchitecture Overview                       ┌───────────────────────────────┐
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
Design PhilosophyPostgreSQL as Source of Truth: Guarantees ACID durability, strict state transitions (PENDING $\rightarrow$ LEASED $\rightarrow$ RUNNING $\rightarrow$ COMPLETED / FAILED / DEAD_LETTER), and monotonic fencing tokens.Redis as High-Speed Broker: Decouples task dispatch from database polling via in-memory priority lists and sorted sets for delayed execution.Core Engineering HighlightsIdempotent Task Ingestion: Enforces unique idempotency_key constraints (ON CONFLICT DO NOTHING) so client network retries never schedule duplicate work.Lock-Free Concurrent Claiming: Uses PostgreSQL row-level locking (SELECT ... FOR UPDATE SKIP LOCKED) so parallel workers claim distinct tasks without blocking each other.Fencing Tokens & Time-Bound Leases: Grants time-bound leases paired with monotonically increasing fencing_token values, rejecting late results from partitioned or stalled workers (HTTP 409).Partial Indexing: Indexes only active rows (WHERE status = 'PENDING') to keep queue lookups fast even as historical task logs grow.Repository Structuredistributed-task-scheduler/
├── docker-compose.yml       # PostgreSQL 16 & Redis 7 infrastructure with healthchecks
├── db/
│   └── schema.sql           # Task state ENUM, tables, partial indexes, and constraints
├── scheduler/
│   └── main.py              # FastAPI service, connection pool, and atomic SQL queries
├── worker/
│   └── main.py              # Concurrent async worker pool & verification harness
└── README.md
PrerequisitesDocker & Docker Compose (v2.0+)Python 3.11+Quick Start1. Start Infrastructure ServicesLaunch PostgreSQL and Redis in the background via Docker Compose. On first boot, db/schema.sql is automatically executed:docker compose up -d
Confirm both services are healthy:docker compose ps
2. Configure Python EnvironmentCreate an isolated virtual environment and install dependencies:python3 -m venv .venv
source .venv/bin/activate
pip install "fastapi[standard]" asyncpg "redis[hiredis]" httpx
3. Launch the Scheduler APIStart the FastAPI development server:fastapi dev scheduler/main.py
Interactive OpenAPI documentation is available at http://localhost:8000/docs.API ReferenceMethodEndpointDescriptionPOST/tasksSubmit a new task with an idempotency_key, task_type, payload, and priority (0–2).GET/tasks/{task_id}Retrieve current task status, attempt count, lease metadata, and execution result.POST/tasks/claimAtomically claim the highest-priority PENDING task and issue a time-bound lease.POST/tasks/{task_id}/completeCommit task output using a valid worker_id and fencing_token.Usage & Verification1. Test Idempotent Task SubmissionSubmit a high-priority task (priority: 2):curl -X POST http://localhost:8000/tasks \
  -H "Content-Type: application/json" \
  -d '{
    "idempotency_key": "job-101",
    "task_type": "prime_check",
    "payload": {"n": 999983},
    "priority": 2
  }'
Re-running the exact same request returns the original task UUID with "created": false without creating a duplicate row.2. Manually Claim a TaskSimulate a worker acquiring a 15-second lease:curl -X POST http://localhost:8000/tasks/claim \
  -H "Content-Type: application/json" \
  -d '{
    "worker_id": "worker-1",
    "lease_seconds": 15
  }'
3. Run the Multi-Worker Concurrency TestWith the Scheduler running in Terminal 1, execute the verification harness in Terminal 2 to submit 200 tasks and process them across 3 concurrent async workers:python worker/main.py
Operations & Debugging# Inspect task distribution by status in PostgreSQL
docker compose exec postgres psql -U scheduler_user -d scheduler_db \
  -c "SELECT status, COUNT(*) FROM tasks GROUP BY status;"

# Open an interactive Redis CLI session
docker compose exec redis redis-cli

# Stop containers while preserving persistent volumes
docker compose down

# Stop containers and wipe all database volumes for a clean reset
docker compose down -v
Project Roadmap[x] Milestone 1: PostgreSQL state machine, idempotent REST API, FOR UPDATE SKIP LOCKED claiming, and multi-worker concurrency verification.[ ] Milestone 2: Redis priority queues (LPUSH/BRPOP), delayed task promotion via atomic Lua scripts, and exponential backoff with jitter.[ ] Milestone 3: gRPC worker heartbeats, background lease reaper daemon, and Docker SIGKILL chaos-testing harness.[ ] Milestone 4: Prometheus metrics, Grafana dashboards, and k6/Locust throughput benchmarking.