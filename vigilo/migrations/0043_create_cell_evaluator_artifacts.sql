CREATE TABLE cell_evaluator_artifacts (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    binding_hash text NOT NULL CHECK (binding_hash ~ '^[0-9a-f]{64}$'),
    storage_alias text NOT NULL,
    digest text NOT NULL CHECK (digest ~ '^[0-9a-f]{64}$'),
    byte_count bigint NOT NULL CHECK (byte_count BETWEEN 1 AND 67108864),
    state text NOT NULL CHECK (state IN ('staging', 'ready', 'evicting')),
    idle_after timestamptz,
    write_until timestamptz NOT NULL,
    UNIQUE (tenant_id, id)
);

CREATE UNIQUE INDEX cell_evaluator_current_digest
    ON cell_evaluator_artifacts (tenant_id, binding_hash, digest)
    WHERE state <> 'evicting';

CREATE INDEX cell_evaluator_due
    ON cell_evaluator_artifacts (binding_hash, idle_after, id)
    WHERE idle_after IS NOT NULL;

CREATE TABLE cell_evaluator_pins (
    tenant_id uuid NOT NULL,
    run_id uuid NOT NULL,
    artifact_id uuid NOT NULL,
    PRIMARY KEY (tenant_id, run_id, artifact_id),
    FOREIGN KEY (tenant_id, run_id) REFERENCES runs (tenant_id, id) ON DELETE RESTRICT,
    FOREIGN KEY (tenant_id, artifact_id) REFERENCES cell_evaluator_artifacts (tenant_id, id)
);

CREATE INDEX cell_evaluator_pin_owners ON cell_evaluator_pins (tenant_id, artifact_id);

ALTER TABLE cell_evaluator_artifacts ENABLE ROW LEVEL SECURITY;
ALTER TABLE cell_evaluator_pins ENABLE ROW LEVEL SECURITY;

-- The run is locked before its artifacts, in the same order as preparation.
-- Freeze search_path in the installation schema, including on custom schemas.
CREATE FUNCTION vigilo_release_cell_evaluator_pins()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND (OLD.status = NEW.status
                            OR NEW.status NOT IN ('completed', 'failed', 'cancelled')) THEN
        RETURN NEW;
    END IF;

    PERFORM a.id
      FROM cell_evaluator_pins p
      JOIN cell_evaluator_artifacts a ON (a.tenant_id, a.id) = (p.tenant_id, p.artifact_id)
     WHERE p.tenant_id = OLD.tenant_id AND p.run_id = OLD.id
     ORDER BY a.digest
     FOR UPDATE OF a;

    -- Read surviving pins in a statement after obtaining the artifact locks.
    -- Exclude the releasing run because the modifying CTE shares the snapshot.
    WITH released AS (
        DELETE FROM cell_evaluator_pins
         WHERE tenant_id = OLD.tenant_id AND run_id = OLD.id
        RETURNING artifact_id
    )
    UPDATE cell_evaluator_artifacts a
       SET idle_after = clock_timestamp() + interval '24 hours'
     WHERE a.tenant_id = OLD.tenant_id AND a.id IN (SELECT artifact_id FROM released)
       AND NOT EXISTS (
           SELECT 1 FROM cell_evaluator_pins p
            WHERE p.tenant_id = a.tenant_id AND p.artifact_id = a.id
              AND p.run_id <> OLD.id
       );
    IF TG_OP = 'DELETE' THEN
        RETURN OLD;
    END IF;
    RETURN NEW;
END;
$$;

DO $$
BEGIN
    EXECUTE format(
        'ALTER FUNCTION vigilo_release_cell_evaluator_pins() SET search_path TO pg_catalog, %I, pg_temp',
        current_schema()
    );
END;
$$;

REVOKE ALL ON FUNCTION vigilo_release_cell_evaluator_pins() FROM PUBLIC;

CREATE TRIGGER release_cell_evaluator_pins_on_terminal
    AFTER UPDATE OF status ON runs
    FOR EACH ROW WHEN (OLD.status IS DISTINCT FROM NEW.status
                       AND NEW.status IN ('completed', 'failed', 'cancelled'))
    EXECUTE FUNCTION vigilo_release_cell_evaluator_pins();

CREATE TRIGGER release_cell_evaluator_pins_on_delete
    BEFORE DELETE ON runs FOR EACH ROW EXECUTE FUNCTION vigilo_release_cell_evaluator_pins();
