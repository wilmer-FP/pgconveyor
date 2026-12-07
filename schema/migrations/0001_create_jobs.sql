CREATE TYPE conveyor.job_state AS ENUM (
    'available',
    'running',
    'succeeded',
    'cancelled',
    'discarded'
);

CREATE TABLE conveyor.jobs (
    id               bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    queue            text NOT NULL,
    kind             text NOT NULL,
    args             jsonb NOT NULL DEFAULT '{}'::jsonb,
    state            conveyor.job_state NOT NULL DEFAULT 'available',
    priority         smallint NOT NULL DEFAULT 0,
    run_at           timestamptz NOT NULL DEFAULT now(),
    attempt          integer NOT NULL DEFAULT 0,
    max_attempts     integer NOT NULL DEFAULT 5,
    lease_expires_at timestamptz,
    worker_id        text,
    idempotency_key  text,
    errors           jsonb NOT NULL DEFAULT '[]'::jsonb,
    created_at       timestamptz NOT NULL DEFAULT now(),
    finished_at      timestamptz,

    -- Queue names become part of the NOTIFY channel (conveyor_<queue>), which
    -- is an identifier limited to 63 bytes, so they are kept short and unquoted.
    CONSTRAINT jobs_queue_format
        CHECK (queue ~ '^[a-z][a-z0-9_]{0,47}$'),
    CONSTRAINT jobs_kind_length
        CHECK (length(kind) BETWEEN 1 AND 255),
    CONSTRAINT jobs_args_is_object
        CHECK (jsonb_typeof(args) = 'object'),
    CONSTRAINT jobs_max_attempts_positive
        CHECK (max_attempts >= 1),
    CONSTRAINT jobs_attempt_in_range
        CHECK (attempt BETWEEN 0 AND max_attempts),
    CONSTRAINT jobs_errors_is_array
        CHECK (jsonb_typeof(errors) = 'array'),
    CONSTRAINT jobs_idempotency_key_length
        CHECK (idempotency_key IS NULL OR length(idempotency_key) BETWEEN 1 AND 255),
    CONSTRAINT jobs_lease_iff_running
        CHECK ((state = 'running') = (lease_expires_at IS NOT NULL)),
    CONSTRAINT jobs_finished_iff_terminal
        CHECK ((state IN ('succeeded', 'cancelled', 'discarded')) = (finished_at IS NOT NULL))
);

-- Claim path. Finished jobs are outside the index, so their number does not
-- affect claim latency.
CREATE INDEX jobs_claim_idx
    ON conveyor.jobs (queue, priority DESC, run_at, id)
    WHERE state IN ('available', 'running');

-- An idempotency key is held only while the job is unfinished.
CREATE UNIQUE INDEX jobs_idempotency_key_idx
    ON conveyor.jobs (queue, idempotency_key)
    WHERE idempotency_key IS NOT NULL AND state IN ('available', 'running');

-- Workers get EXECUTE on the protocol functions (added by later migrations)
-- and no direct access to the table. Roles are global to the cluster, so two
-- databases migrated at the same time can race to create it.
DO $$
BEGIN
    CREATE ROLE conveyor_worker NOLOGIN;
EXCEPTION
    WHEN duplicate_object OR unique_violation THEN NULL;
END
$$;

REVOKE ALL ON SCHEMA conveyor FROM PUBLIC;
GRANT USAGE ON SCHEMA conveyor TO conveyor_worker;
REVOKE ALL ON ALL TABLES IN SCHEMA conveyor FROM PUBLIC;
ALTER DEFAULT PRIVILEGES IN SCHEMA conveyor REVOKE EXECUTE ON FUNCTIONS FROM PUBLIC;
