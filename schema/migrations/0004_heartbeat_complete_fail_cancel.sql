-- heartbeat, complete and fail take the attempt number returned by claim and
-- act only while the job is still running with that attempt. Once a lease
-- has expired and another worker has claimed the job, the attempt has moved
-- on, so a worker that stalled past its lease cannot extend, complete or fail
-- a job it no longer owns (ADR 0002). A worker whose lease expired but whose
-- job nobody has reclaimed yet still owns it.

-- heartbeat extends the lease. false means the worker lost the job (it was
-- reclaimed or cancelled) and must stop working on it.
CREATE FUNCTION conveyor.heartbeat(
    job_id  bigint,
    attempt integer,
    lease   interval
) RETURNS boolean
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_column
BEGIN
    IF heartbeat.lease IS NULL OR heartbeat.lease <= interval '0' THEN
        RAISE EXCEPTION 'conveyor.heartbeat: lease must be positive'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    UPDATE conveyor.jobs AS j
    SET lease_expires_at = now() + heartbeat.lease
    WHERE j.id = heartbeat.job_id
      AND j.state = 'running'
      AND j.attempt = heartbeat.attempt;
    RETURN FOUND;
END
$$;

-- complete marks the job succeeded. Calling it in the same transaction as the
-- handler's own writes makes those writes and the completion atomic.
CREATE FUNCTION conveyor.complete(
    job_id  bigint,
    attempt integer
) RETURNS boolean
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_column
BEGIN
    UPDATE conveyor.jobs AS j
    SET state            = 'succeeded',
        finished_at      = now(),
        lease_expires_at = NULL
    WHERE j.id = complete.job_id
      AND j.state = 'running'
      AND j.attempt = complete.attempt;
    RETURN FOUND;
END
$$;

-- fail records the error and either schedules a retry after retry_in or, on
-- the last attempt, discards the job. It returns the job's new state, or NULL
-- when the attempt is stale and nothing changed. Messages are truncated to
-- 2000 characters so that large payloads do not end up in the table.
CREATE FUNCTION conveyor.fail(
    job_id   bigint,
    attempt  integer,
    message  text,
    retry_in interval DEFAULT NULL
) RETURNS conveyor.job_state
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_column
DECLARE
    delay     interval := coalesce(fail.retry_in, interval '0');
    new_state conveyor.job_state;
    job_queue text;
BEGIN
    IF delay < interval '0' THEN
        RAISE EXCEPTION 'conveyor.fail: retry_in must not be negative'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    UPDATE conveyor.jobs AS j
    SET state            = CASE WHEN j.attempt < j.max_attempts
                                THEN 'available'::conveyor.job_state
                                ELSE 'discarded'::conveyor.job_state END,
        run_at           = CASE WHEN j.attempt < j.max_attempts THEN now() + delay ELSE j.run_at END,
        finished_at      = CASE WHEN j.attempt < j.max_attempts THEN NULL ELSE now() END,
        lease_expires_at = NULL,
        errors           = j.errors || jsonb_build_array(jsonb_build_object(
                               'attempt', j.attempt,
                               'at', now(),
                               'message', left(coalesce(fail.message, ''), 2000)))
    WHERE j.id = fail.job_id
      AND j.state = 'running'
      AND j.attempt = fail.attempt
    RETURNING j.state, j.queue INTO new_state, job_queue;

    IF new_state = 'available' AND delay = interval '0' THEN
        PERFORM pg_notify('conveyor_' || job_queue, '');
    END IF;
    RETURN new_state;
END
$$;

-- cancel stops an unfinished job. A worker running it finds out at its next
-- heartbeat, which returns false. Returns false if the job does not exist or
-- has already finished.
CREATE FUNCTION conveyor.cancel(
    job_id bigint
) RETURNS boolean
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_column
BEGIN
    UPDATE conveyor.jobs AS j
    SET state            = 'cancelled',
        finished_at      = now(),
        lease_expires_at = NULL
    WHERE j.id = cancel.job_id
      AND j.state IN ('available', 'running');
    RETURN FOUND;
END
$$;

REVOKE ALL ON FUNCTION conveyor.heartbeat(bigint, integer, interval) FROM PUBLIC;
REVOKE ALL ON FUNCTION conveyor.complete(bigint, integer) FROM PUBLIC;
REVOKE ALL ON FUNCTION conveyor.fail(bigint, integer, text, interval) FROM PUBLIC;
REVOKE ALL ON FUNCTION conveyor.cancel(bigint) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION conveyor.heartbeat(bigint, integer, interval) TO conveyor_worker;
GRANT EXECUTE ON FUNCTION conveyor.complete(bigint, integer) TO conveyor_worker;
GRANT EXECUTE ON FUNCTION conveyor.fail(bigint, integer, text, interval) TO conveyor_worker;
GRANT EXECUTE ON FUNCTION conveyor.cancel(bigint) TO conveyor_worker;
