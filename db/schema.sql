CREATE TYPE task_status AS ENUM (
    'PENDING',
    'LEASED',
    'RUNNING',
    'COMPLETED',
    'FAILED',
    'DEAD_LETTER'
);

CREATE TABLE IF NOT EXISTS tasks (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key VARCHAR(255) UNIQUE NOT NULL,
    task_type VARCHAR(100) NOT NULL,
    payload JSONB NOT NULL DEFAULT '{}'::jsonb,
    priority SMALLINT NOT NULL DEFAULT 1, -- 0: low, 1: normal, 2: high
    status task_status NOT NULL DEFAULT 'PENDING',
    worker_id VARCHAR(100),
    fencing_token BIGINT NOT NULL DEFAULT 0,
    lease_expires_at TIMESTAMPTZ,
    attempt_count INT NOT NULL DEFAULT 0,
    max_retries INT NOT NULL DEFAULT 3,
    result JSONB,
    error_message TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_tasks_claimable 
    ON tasks (priority DESC, created_at ASC) 
    WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_tasks_expired_leases 
    ON tasks (lease_expires_at) 
    WHERE status IN ('LEASED', 'RUNNING');
