-- An installed official evaluator retains a signed catalog pin. Only locally
-- uploaded suites own registry volumes and need activation of receipt pages.
DROP TRIGGER activate_suite ON evaluator_package_releases;
CREATE TRIGGER activate_suite AFTER INSERT ON evaluator_package_releases
FOR EACH ROW WHEN (NEW.suite IS NOT NULL AND NEW.official_manifest_digest IS NULL)
EXECUTE FUNCTION vigilo_activate_suite();

-- Resolve pins under caller RLS before requesting these locks. A dataset
-- writer needs no evaluator UPDATE privileges. Return no hidden row data.
DO $install$
BEGIN
    EXECUTE format($ddl$
CREATE FUNCTION %1$I.vigilo_lock_case_sources(ids uuid[]) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp SET row_security = off AS $body$
DECLARE n int;
BEGIN
    IF cardinality(ids) NOT BETWEEN 1 AND 64 THEN
        RAISE EXCEPTION 'invalid release count';
    END IF;
    PERFORM e.id FROM %1$I.evaluators e
        WHERE e.id=ANY(ids) AND e.state IN ('active','deprecated','yanked')
        AND e.publisher_compromised_at IS NULL ORDER BY e.id FOR SHARE;
    GET DIAGNOSTICS n=ROW_COUNT;
    IF n<>cardinality(ids) THEN RAISE EXCEPTION 'unavailable case source'; END IF;
END
$body$;
$ddl$,current_schema());
END
$install$;
REVOKE ALL ON FUNCTION vigilo_lock_case_sources(uuid[]) FROM PUBLIC;
