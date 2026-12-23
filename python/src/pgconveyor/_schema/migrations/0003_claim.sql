-- claim hands up to batch_size jobs of one queue to a worker. A job can be
-- claimed when it is available and due, or when it is running and its lease
-- has expired (its worker died or stalled). Claiming increments attempt, the
-- fencing token checked by heartbeat, complete and fail.
--
-- FOR UPDATE SKIP LOCKED lets concurrent workers take disjoint jobs without
-- waiting for each other. A running job whose lease expired after its last
-- allowed attempt is discarded instead of claimed, so no separate process is
-- needed to clean it up. Every expired lease is recorded in errors.
--
-- Times come from now(), the start of the transaction: call claim in its own
-- short transaction.
CREATE FUNCTION conveyor.claim(
    queue      text,
    worker_id  text,
    batch_size integer,
    lease      interval
) RETURNS TABLE (
    id               bigint,
    kind             text,
    args             jsonb,
    priority         smallint,
    attempt          integer,
    max_attempts     integer,
    lease_expires_at timestamptz
)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_column
BEGIN
    IF claim.worker_id IS NULL OR length(claim.worker_id) NOT BETWEEN 1 AND 255 THEN
        RAISE EXCEPTION 'conveyor.claim: worker_id must be 1 to 255 characters'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF claim.batch_size IS NULL OR claim.batch_size NOT BETWEEN 1 AND 1000 THEN
        RAISE EXCEPTION 'conveyor.claim: batch_size must be between 1 and 1000'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;
    IF claim.lease IS NULL OR claim.lease <= interval '0' THEN
        RAISE EXCEPTION 'conveyor.claim: lease must be positive'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    WITH exhausted AS (
        SELECT j.id
        FROM conveyor.jobs AS j
        WHERE j.queue = claim.queue
          AND j.state = 'running'
          AND j.lease_expires_at <= now()
          AND j.attempt >= j.max_attempts
        FOR UPDATE SKIP LOCKED
    )
    UPDATE conveyor.jobs AS j
    SET state            = 'discarded',
        finished_at      = now(),
        lease_expires_at = NULL,
        errors           = j.errors || jsonb_build_array(jsonb_build_object(
                               'attempt', j.attempt, 'at', now(), 'message', 'lease expired'))
    FROM exhausted AS e
    WHERE j.id = e.id;

    RETURN QUERY
    WITH candidates AS (
        SELECT j.id
        FROM conveyor.jobs AS j
        WHERE j.queue = claim.queue
          AND j.state IN ('available', 'running')
          AND ((j.state = 'available' AND j.run_at <= now())
            OR (j.state = 'running' AND j.lease_expires_at <= now() AND j.attempt < j.max_attempts))
        ORDER BY j.priority DESC, j.run_at, j.id
        LIMIT claim.batch_size
        FOR UPDATE SKIP LOCKED
    ),
    claimed AS (
        UPDATE conveyor.jobs AS j
        SET state            = 'running',
            attempt          = j.attempt + 1,
            lease_expires_at = now() + claim.lease,
            worker_id        = claim.worker_id,
            errors           = CASE
                WHEN j.state = 'running' THEN j.errors || jsonb_build_array(jsonb_build_object(
                    'attempt', j.attempt, 'at', now(), 'message', 'lease expired'))
                ELSE j.errors
            END
        FROM candidates AS c
        WHERE j.id = c.id
        RETURNING j.id, j.kind, j.args, j.priority, j.run_at, j.attempt, j.max_attempts, j.lease_expires_at
    )
    SELECT c.id, c.kind, c.args, c.priority, c.attempt, c.max_attempts, c.lease_expires_at
    FROM claimed AS c
    ORDER BY c.priority DESC, c.run_at, c.id;
END
$$;

REVOKE ALL ON FUNCTION conveyor.claim(text, text, integer, interval) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION conveyor.claim(text, text, integer, interval) TO conveyor_worker;
