-- A local UUID can never stand in for a publication ID. Verify the pair
-- while acquiring the existing preparation pins, before staging any bytes.
-- Release identities and the resulting plan are immutable. First acceptance
-- independently rechecks caller grants, version state and signing authority.
DO $install$
BEGIN
    EXECUTE format($ddl$
CREATE OR REPLACE FUNCTION %1$I.vigilo_pin_package_preparations()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp SET row_security = off AS $body$
DECLARE
    expected integer := jsonb_array_length(NEW.execution_plan->'evaluators');
    pinned integer;
BEGIN
    IF expected NOT BETWEEN 1 AND 256 THEN
        RAISE EXCEPTION 'invalid run evaluator count';
    END IF;
    WITH usable AS MATERIALIZED (
        SELECT e.id
        FROM jsonb_to_recordset(NEW.execution_plan->'evaluators')
            AS d(evaluator_id uuid,evaluator_ref text,publication_id text)
        JOIN %1$I.evaluators e ON e.id=d.evaluator_id AND e.registry_ref=d.evaluator_ref
        JOIN %1$I.evaluator_package_releases r
          ON r.attempt_id=e.id AND r.registry_ref=e.registry_ref AND r.publication_id=d.publication_id
        WHERE e.state <> 'removed'
        ORDER BY e.id FOR SHARE OF e
    )
    INSERT INTO %1$I.evaluator_package_preparations(run_id,evaluator_id)
        SELECT NEW.run_id,id FROM usable;
    GET DIAGNOSTICS pinned=ROW_COUNT;
    IF pinned <> expected THEN
        RAISE EXCEPTION 'run preparation evaluator is no longer available';
    END IF;
    RETURN NEW;
END
$body$;
$ddl$, current_schema());
END
$install$;
