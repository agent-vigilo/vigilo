-- Visibility belongs to a shared registry version. A caller's tenant and
-- actor identify who acted, not a new owner for the published package.
ALTER TABLE evaluators ADD COLUMN visibility_revision bigint NOT NULL DEFAULT 0
    CHECK (visibility_revision >= 0);

CREATE TABLE evaluator_visibility_events (
    evaluator_id uuid NOT NULL REFERENCES evaluators(id) ON DELETE RESTRICT,
    revision bigint NOT NULL CHECK (revision > 0),
    previous_state evaluator_state NOT NULL,
    resulting_state evaluator_state NOT NULL,
    tenant_id uuid,
    actor_id uuid,
    database_user name NOT NULL,
    changed_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    reason text NOT NULL CHECK (octet_length(reason) BETWEEN 1 AND 4096 AND reason ~ '[^[:space:]]'),
    PRIMARY KEY (evaluator_id, revision),
    CHECK ((previous_state = 'removed') <> (resulting_state = 'removed')),
    CHECK ((actor_id IS NULL) = (tenant_id IS NULL))
);

ALTER TABLE evaluator_visibility_events ENABLE ROW LEVEL SECURITY;
CREATE TRIGGER retain_event BEFORE UPDATE OR DELETE OR TRUNCATE ON evaluator_visibility_events
    FOR EACH STATEMENT EXECUTE FUNCTION vigilo_reject_record_change();

CREATE INDEX evaluator_visible_versions ON evaluators(namespace, name, version DESC)
    WHERE state <> 'removed';

-- The caller's UPDATE runs under its own evaluator policies. Only this
-- trigger appends history. Serializing on the evaluator makes each revision
-- unique and lets a restore use the last removal even after an actor leaves.
CREATE FUNCTION vigilo_evaluator_visibility() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET row_security = off AS $$
DECLARE
    actor uuid := NULLIF(current_setting('vigilo.actor_id', true), '')::uuid;
    prior evaluator_state;
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.visibility_revision <> 0 OR NEW.state = 'removed' THEN
            RAISE EXCEPTION 'invalid initial evaluator visibility' USING ERRCODE = '42501';
        END IF;
        RETURN NEW;
    END IF;

    IF NEW.visibility_revision = OLD.visibility_revision THEN
        IF (OLD.state = 'removed') <> (NEW.state = 'removed') THEN
            RAISE EXCEPTION 'visibility requires an audited transition' USING ERRCODE = '42501';
        END IF;
        RETURN NEW;
    END IF;

    IF NEW.visibility_revision <> OLD.visibility_revision + 1
       OR NEW.state <> 'removed' OR NEW.state_reason IS DISTINCT FROM OLD.state_reason
       OR NEW.publisher_compromised_at IS DISTINCT FROM OLD.publisher_compromised_at THEN
        RAISE EXCEPTION 'invalid evaluator visibility change' USING ERRCODE = '42501';
    END IF;

    IF OLD.state = 'removed' THEN
        SELECT previous_state INTO STRICT prior FROM evaluator_visibility_events
         WHERE evaluator_id = OLD.id AND revision = OLD.visibility_revision AND resulting_state = 'removed';
        NEW.state := CASE WHEN OLD.publisher_compromised_at IS NULL THEN prior
                          ELSE 'disabled'::evaluator_state END;
    END IF;

    INSERT INTO evaluator_visibility_events
        (evaluator_id, revision, previous_state, resulting_state, tenant_id, actor_id, database_user, reason)
    VALUES (OLD.id, NEW.visibility_revision, OLD.state, NEW.state,
        CASE WHEN actor IS NOT NULL THEN NULLIF(current_setting('vigilo.tenant_id', true), '')::uuid END,
        actor, session_user, current_setting('vigilo.visibility_reason', true));
    RETURN NEW;
END;
$$;

DO $$
BEGIN
    EXECUTE format('ALTER FUNCTION vigilo_evaluator_visibility() SET search_path TO pg_catalog, %I, pg_temp', current_schema());
END;
$$;
REVOKE ALL ON FUNCTION vigilo_evaluator_visibility() FROM PUBLIC;

CREATE TRIGGER evaluator_visibility BEFORE INSERT OR UPDATE OF state, visibility_revision ON evaluators
    FOR EACH ROW EXECUTE FUNCTION vigilo_evaluator_visibility();
