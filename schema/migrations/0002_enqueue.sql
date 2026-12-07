-- enqueue inserts an available job in the caller's transaction and returns
-- its id. When an unfinished job in the same queue already holds the
-- idempotency key, it returns that job's id and inserts nothing.
--
-- Workers are woken with NOTIFY conveyor_<queue>; PostgreSQL delivers it only
-- if the transaction commits, so a rolled-back enqueue wakes nobody. The
-- payload is empty so that many enqueues in one transaction collapse into a
-- single notification.
--
-- NULL for args, run_at, priority or max_attempts means the default.
-- Under REPEATABLE READ or SERIALIZABLE, a concurrent enqueue with the same
-- key can raise serialization_failure; the caller retries the transaction.
CREATE FUNCTION conveyor.enqueue(
    queue           text,
    kind            text,
    args            jsonb DEFAULT NULL,
    run_at          timestamptz DEFAULT NULL,
    priority        smallint DEFAULT NULL,
    max_attempts    integer DEFAULT NULL,
    idempotency_key text DEFAULT NULL
) RETURNS bigint
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
#variable_conflict use_column
DECLARE
    job_id bigint;
    starts timestamptz := coalesce(enqueue.run_at, now());
BEGIN
    -- A key holder can finish between the conflict and the lookup; retrying
    -- then inserts. Two rounds cover that; a third would mean a bug.
    FOR round IN 1..3 LOOP
        INSERT INTO conveyor.jobs AS j (queue, kind, args, run_at, priority, max_attempts, idempotency_key)
        VALUES (
            enqueue.queue,
            enqueue.kind,
            coalesce(enqueue.args, '{}'::jsonb),
            starts,
            coalesce(enqueue.priority, 0),
            coalesce(enqueue.max_attempts, 5),
            enqueue.idempotency_key
        )
        ON CONFLICT (queue, idempotency_key)
            WHERE idempotency_key IS NOT NULL AND state IN ('available', 'running')
            DO NOTHING
        RETURNING j.id INTO job_id;

        IF job_id IS NOT NULL THEN
            IF starts <= now() THEN
                PERFORM pg_notify('conveyor_' || enqueue.queue, '');
            END IF;
            RETURN job_id;
        END IF;

        SELECT j.id INTO job_id
        FROM conveyor.jobs AS j
        WHERE j.queue = enqueue.queue
          AND j.idempotency_key = enqueue.idempotency_key
          AND j.state IN ('available', 'running');

        IF job_id IS NOT NULL THEN
            RETURN job_id;
        END IF;
    END LOOP;

    RAISE EXCEPTION 'conveyor.enqueue: could not resolve idempotency key % in queue %',
        enqueue.idempotency_key, enqueue.queue;
END
$$;

REVOKE ALL ON FUNCTION conveyor.enqueue(text, text, jsonb, timestamptz, smallint, integer, text) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION conveyor.enqueue(text, text, jsonb, timestamptz, smallint, integer, text) TO conveyor_worker;
