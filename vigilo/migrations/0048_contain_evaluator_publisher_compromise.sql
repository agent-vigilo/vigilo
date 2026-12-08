ALTER TABLE evaluators
    ADD COLUMN publisher_compromised_at timestamptz,
    ADD CHECK (publisher_compromised_at IS NULL OR (
        state IN ('disabled', 'removed') AND state_reason IS NOT NULL
        AND octet_length(state_reason) BETWEEN 1 AND 65536
    ));

COMMENT ON COLUMN evaluators.publisher_compromised_at IS
    'A publisher compromise permanently fences this version and retains its original incident reason.';

CREATE FUNCTION vigilo_preserve_evaluator_compromise() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $function$
BEGIN
    RAISE EXCEPTION 'evaluator compromise evidence is immutable' USING ERRCODE = '55000';
END;
$function$;
REVOKE ALL ON FUNCTION vigilo_preserve_evaluator_compromise() FROM PUBLIC;

CREATE TRIGGER vigilo_preserve_evaluator_compromise BEFORE UPDATE ON evaluators
    FOR EACH ROW WHEN (OLD.publisher_compromised_at IS NOT NULL AND (
        NEW.publisher_compromised_at IS DISTINCT FROM OLD.publisher_compromised_at
        OR NEW.state_reason IS DISTINCT FROM OLD.state_reason
    )) EXECUTE FUNCTION vigilo_preserve_evaluator_compromise();

-- First acceptance serializes with containment on the actual frozen evaluator
-- rows. A hosted run role only needs its existing evaluator read authority.
DO $install$
DECLARE installation_schema text := current_schema();
BEGIN
    EXECUTE format($definition$
CREATE FUNCTION %1$I.vigilo_check_run_evaluator_compromise() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
SET row_security = off
AS $function$
BEGIN
    IF EXISTS (
        WITH locked AS MATERIALIZED (
            SELECT e.publisher_compromised_at
            FROM %1$I.evaluators e
            WHERE e.id IN (
                SELECT evaluator_id FROM jsonb_to_recordset(OLD.execution_plan->'evaluators') AS frozen(evaluator_id uuid)
            )
            ORDER BY e.id
            FOR SHARE OF e
        )
        SELECT FROM locked WHERE publisher_compromised_at IS NOT NULL
    ) THEN
        RAISE EXCEPTION 'run plan contains an evaluator disabled after publisher key compromise' USING ERRCODE = '55000';
    END IF;
    RETURN NEW;
END;
$function$;
$definition$, installation_schema);
    EXECUTE format('REVOKE ALL ON FUNCTION %I.vigilo_check_run_evaluator_compromise() FROM PUBLIC', installation_schema);
END;
$install$;

CREATE TRIGGER vigilo_check_run_evaluator_compromise BEFORE UPDATE OF accepted_manifest ON run_plans
    FOR EACH ROW WHEN (OLD.accepted_manifest IS NULL AND NEW.accepted_manifest IS NOT NULL)
    EXECUTE FUNCTION vigilo_check_run_evaluator_compromise();
