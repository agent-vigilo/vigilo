-- A preparing run needs its canonical release until it has a verified cell copy.
CREATE TABLE evaluator_package_preparations (
    run_id uuid NOT NULL REFERENCES run_plans(run_id) ON DELETE RESTRICT,
    evaluator_id uuid NOT NULL REFERENCES evaluators(id),
    PRIMARY KEY (run_id, evaluator_id)
);

CREATE INDEX evaluator_package_preparation_refs
    ON evaluator_package_preparations (evaluator_id);

-- Versions own their extraction keys. Leave the release record and exact
-- archive in place even after the queue entry has been processed.
CREATE TABLE evaluator_package_retirements (
    attempt_id uuid PRIMARY KEY REFERENCES evaluator_package_releases(attempt_id),
    storage_binding text NOT NULL CHECK (storage_binding ~ '^[0-9a-f]{64}$'),
    next_at timestamptz NOT NULL
);

CREATE INDEX evaluator_package_retirements_due
    ON evaluator_package_retirements (storage_binding, next_at, attempt_id);

ALTER TABLE evaluator_package_preparations ENABLE ROW LEVEL SECURITY;
ALTER TABLE evaluator_package_retirements ENABLE ROW LEVEL SECURITY;

INSERT INTO evaluator_package_preparations
SELECT DISTINCT p.run_id, e.id
FROM run_plans p
JOIN runs r ON (r.tenant_id, r.id) = (p.tenant_id, p.run_id)
CROSS JOIN LATERAL jsonb_array_elements(p.execution_plan->'evaluators') AS plan(evaluator)
JOIN evaluators e ON e.id = (plan.evaluator->>'evaluator_id')::uuid
WHERE p.status = 'preparing' AND r.status = 'creating';

INSERT INTO evaluator_package_retirements
SELECT r.attempt_id, r.descriptor->>'storage_binding', e.updated_at + interval '720 hours'
FROM evaluator_package_releases r
JOIN evaluators e ON e.id = r.attempt_id
WHERE e.state = 'removed';

CREATE FUNCTION vigilo_pin_package_preparations()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET row_security = off
AS $$
DECLARE
    pinned bigint;
    expected bigint;
BEGIN
    -- FOR SHARE serializes with the update to removed. If removal wins,
    -- an already resolved but not yet durable plan must fail to begin.
    WITH requested AS MATERIALIZED (
        SELECT DISTINCT (item->>'evaluator_id')::uuid AS id
        FROM jsonb_array_elements(NEW.execution_plan->'evaluators') AS entries(item)
    ), usable AS MATERIALIZED (
        SELECT e.id FROM requested JOIN evaluators e USING (id)
        WHERE e.state <> 'removed'
        ORDER BY e.id
        FOR SHARE OF e
    ), inserted AS (
        INSERT INTO evaluator_package_preparations (run_id, evaluator_id)
        SELECT NEW.run_id, id FROM usable RETURNING 1
    )
    SELECT (SELECT count(*) FROM inserted), (SELECT count(*) FROM requested)
      INTO pinned, expected;
    IF pinned <> expected THEN
        RAISE EXCEPTION 'run preparation evaluator is no longer available';
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION vigilo_unpin_package_preparations()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET row_security = off
AS $$
BEGIN
    IF TG_TABLE_NAME = 'runs' THEN
        DELETE FROM evaluator_package_preparations WHERE run_id = NEW.id;
    ELSE
        DELETE FROM evaluator_package_preparations WHERE run_id = NEW.run_id;
    END IF;
    RETURN NEW;
END;
$$;

CREATE FUNCTION vigilo_enqueue_package_retirement()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET row_security = off
AS $$
BEGIN
    IF OLD.state = 'removed' THEN
        RAISE EXCEPTION 'removed evaluator cannot become available again';
    END IF;
    INSERT INTO evaluator_package_retirements (attempt_id, storage_binding, next_at)
    SELECT attempt_id, descriptor->>'storage_binding', clock_timestamp() + interval '720 hours'
    FROM evaluator_package_releases
    WHERE attempt_id = NEW.id;
    RETURN NEW;
END;
$$;

DO $$
BEGIN
    EXECUTE format(
        'ALTER FUNCTION vigilo_pin_package_preparations() SET search_path TO pg_catalog, %I, pg_temp',
        current_schema()
    );
    EXECUTE format(
        'ALTER FUNCTION vigilo_unpin_package_preparations() SET search_path TO pg_catalog, %I, pg_temp',
        current_schema()
    );
    EXECUTE format(
        'ALTER FUNCTION vigilo_enqueue_package_retirement() SET search_path TO pg_catalog, %I, pg_temp',
        current_schema()
    );
END;
$$;

REVOKE ALL ON FUNCTION vigilo_pin_package_preparations() FROM PUBLIC;
REVOKE ALL ON FUNCTION vigilo_unpin_package_preparations() FROM PUBLIC;
REVOKE ALL ON FUNCTION vigilo_enqueue_package_retirement() FROM PUBLIC;

CREATE TRIGGER pin_package_preparations
    AFTER INSERT ON run_plans
    FOR EACH ROW WHEN (jsonb_array_length(NEW.execution_plan->'evaluators') > 0)
    EXECUTE FUNCTION vigilo_pin_package_preparations();

CREATE TRIGGER unpin_ready_package_preparations
    AFTER UPDATE OF status ON run_plans
    FOR EACH ROW WHEN (OLD.status = 'preparing' AND NEW.status = 'ready')
    EXECUTE FUNCTION vigilo_unpin_package_preparations();

CREATE TRIGGER unpin_terminal_package_preparations
    AFTER UPDATE OF status ON runs
    FOR EACH ROW WHEN (OLD.status = 'creating' AND NEW.status IN ('completed', 'failed', 'cancelled'))
    EXECUTE FUNCTION vigilo_unpin_package_preparations();

CREATE TRIGGER enqueue_package_retirement
    AFTER UPDATE OF state ON evaluators
    FOR EACH ROW WHEN (OLD.state IS DISTINCT FROM NEW.state
                       AND (OLD.state = 'removed' OR NEW.state = 'removed'))
    EXECUTE FUNCTION vigilo_enqueue_package_retirement();
