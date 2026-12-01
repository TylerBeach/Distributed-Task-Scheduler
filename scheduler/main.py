from contextlib import asynccontextmanager
from typing import Any
from uuid import UUID
import json
import asyncpg
from fastapi import FastAPI, HTTPException, status
from pydantic import BaseModel, Field

DATABASE_URL = "postgresql://scheduler_user:scheduler_pass@localhost:5432/scheduler_db"
pool: asyncpg.Pool | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global pool
    pool = await asyncpg.create_pool(DATABASE_URL, min_size=5, max_size=20)
    yield
    await pool.close()


app = FastAPI(title="Distributed Task Scheduler", lifespan=lifespan)


class TaskCreate(BaseModel):
    idempotency_key: str = Field(..., min_length=1, max_length=255)
    task_type: str
    payload: dict[str, Any] = Field(default_factory=dict)
    priority: int = Field(default=1, ge=0, le=2)
    max_retries: int = Field(default=3, ge=0, le=10)


class ClaimRequest(BaseModel):
    worker_id: str
    lease_seconds: int = Field(default=15, ge=5, le=300)


class CompleteRequest(BaseModel):
    worker_id: str
    fencing_token: int
    result: dict[str, Any] = Field(default_factory=dict)


@app.post("/tasks", status_code=status.HTTP_201_CREATED)
async def create_task(task: TaskCreate):
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            WITH inserted AS (
                INSERT INTO tasks (idempotency_key, task_type, payload, priority, max_retries)
                VALUES ($1, $2, $3::jsonb, $4, $5)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING id, status, attempt_count, created_at
            )
            SELECT id, status, attempt_count, created_at, TRUE AS created FROM inserted
            UNION ALL
            SELECT id, status, attempt_count, created_at, FALSE AS created
            FROM tasks WHERE idempotency_key = $1
            LIMIT 1;
            """,
            task.idempotency_key,
            task.task_type,
            json.dumps(task.payload),
            task.priority,
            task.max_retries,
        )
        return dict(row)


@app.post("/tasks/claim")
async def claim_task(req: ClaimRequest):
    async with pool.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
                """
                WITH next_task AS (
                    SELECT id
                    FROM tasks
                    WHERE status = 'PENDING'
                    ORDER BY priority DESC, created_at ASC
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE tasks t
                SET status = 'LEASED',
                    worker_id = $1,
                    fencing_token = t.fencing_token + 1,
                    attempt_count = t.attempt_count + 1,
                    lease_expires_at = NOW() + ($2 || ' seconds')::interval,
                    updated_at = NOW()
                FROM next_task
                WHERE t.id = next_task.id
                RETURNING t.id, t.task_type, t.payload, t.fencing_token, t.lease_expires_at;
                """,
                req.worker_id,
                str(req.lease_seconds),
            )
            if not row:
                return {"task": None}
            data = dict(row)
            data["payload"] = json.loads(data["payload"])
            return {"task": data}


@app.post("/tasks/{task_id}/complete")
async def complete_task(task_id: UUID, req: CompleteRequest):
    async with pool.acquire() as conn:
        row = await conn.fetchrow(
            """
            UPDATE tasks
            SET status = 'COMPLETED',
                result = $1::jsonb,
                lease_expires_at = NULL,
                updated_at = NOW()
            WHERE id = $2
              AND worker_id = $3
              AND fencing_token = $4
              AND status IN ('LEASED', 'RUNNING')
            RETURNING id, status;
            """,
            json.dumps(req.result),
            task_id,
            req.worker_id,
            req.fencing_token,
        )
        if not row:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Stale fencing token, wrong worker, or task lease expired.",
            )
        return dict(row)


@app.get("/tasks/{task_id}")
async def get_task(task_id: UUID):
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM tasks WHERE id = $1;", task_id)
        if not row:
            raise HTTPException(status_code=404, detail="Task not found")
        return dict(row)
