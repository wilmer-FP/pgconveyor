-- Adds discard to fail, so a handler can give up on a job that would fail
-- again however often it is retried. A new parameter changes the function's
-- signature, so the old function is replaced; calls with four arguments keep
-- working through the default.
DROP FUNCTION conveyor.fail(bigint, integer, text, interval);

CREATE FUNCTION conveyor.fail(
    job_id   bigint,
    attempt  integer,
    message  text,
    retry_in interval DEFAULT NULL,
    discard  boolean DEFAULT false
) RETURNS conveyor.job_state
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_column
DECLARE
    delay     interval := coalesce(fail.retry_in, interval '0');
    give_up   boolean := coalesce(fail.discard, false);
    new_state conveyor.job_state;
    job_queue text;
BEGIN
    IF delay < interval '0' THEN
        RAISE EXCEPTION 'conveyor.fail: retry_in must not be negative'
            USING ERRCODE = 'invalid_parameter_value';
    END IF;

    UPDATE conveyor.jobs AS j
    SET state            = CASE WHEN j.attempt < j.max_attempts AND NOT give_up
                                THEN 'available'::conveyor.job_state
                                ELSE 'discarded'::conveyor.job_state END,
        run_at           = CASE WHEN j.attempt < j.max_attempts AND NOT give_up
                                THEN now() + delay ELSE j.run_at END,
        finished_at      = CASE WHEN j.attempt < j.max_attempts AND NOT give_up
                                THEN NULL ELSE now() END,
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

REVOKE ALL ON FUNCTION conveyor.fail(bigint, integer, text, interval, boolean) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION conveyor.fail(bigint, integer, text, interval, boolean) TO conveyor_worker;
