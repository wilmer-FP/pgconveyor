-- retry makes a discarded job available again, for an operator who has fixed
-- what made it fail. It returns false if the job does not exist or is not
-- discarded, and wakes the queue's workers otherwise.
--
-- attempt keeps counting instead of going back to zero: it is the fencing
-- token, and a worker that stalled during an old attempt would own the job
-- again if its number were reused. The limit is raised instead, so that at
-- least `attempts` more are allowed. A job discarded before its limit keeps
-- the attempts it had left when those are more.
--
-- If an unfinished job has taken the idempotency key in the meantime, it
-- raises unique_violation and changes nothing.
--
-- conveyor_worker is not granted EXECUTE: workers never need it.
CREATE FUNCTION conveyor.retry(
    job_id   bigint,
    attempts integer DEFAULT NULL
) RETURNS boolean
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_column
DECLARE
    more      integer := coalesce(retry.attempts, 1);
    job_queue text;
BEGIN
    IF more < 1 THEN
        RAISE EXCEPTION 'conveyor.retry: attempts must be at least 1'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    UPDATE conveyor.jobs AS j
    SET state        = 'available',
        run_at       = now(),
        finished_at  = NULL,
        max_attempts = greatest(j.max_attempts, j.attempt + more)
    WHERE j.id = retry.job_id
      AND j.state = 'discarded'
    RETURNING j.queue INTO job_queue;

    IF job_queue IS NULL THEN
        RETURN false;
    END IF;
    PERFORM pg_notify('conveyor_' || job_queue, '');
    RETURN true;
END
$$;

REVOKE ALL ON FUNCTION conveyor.retry(bigint, integer) FROM PUBLIC;
