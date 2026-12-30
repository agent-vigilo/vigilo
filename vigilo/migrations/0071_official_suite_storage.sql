-- An official archive can predate local case storage. The signed release stays
-- immutable. Its one local stage is independently claimed and never replaced.
CREATE TABLE evaluator_official_suites (
    release_id uuid PRIMARY KEY REFERENCES evaluator_package_releases(attempt_id),
    attempt_id uuid NOT NULL UNIQUE REFERENCES evaluator_suite_stages(attempt_id)
        REFERENCES evaluator_package_claims(attempt_id)
);
ALTER TABLE evaluator_official_suites ENABLE ROW LEVEL SECURITY;
CREATE TRIGGER retain_official_suite BEFORE UPDATE OR DELETE OR TRUNCATE ON evaluator_official_suites
    FOR EACH STATEMENT EXECUTE FUNCTION vigilo_reject_record_change();

-- Resolve only after reading the release under caller policies. Direct table
-- filtering must never turn a hidden local stage into an external fallback.
DO $install$
BEGIN
    EXECUTE format($ddl$
CREATE FUNCTION %1$I.vigilo_official_suite(release uuid) RETURNS uuid
LANGUAGE sql STABLE STRICT SECURITY DEFINER
SET search_path = pg_catalog, pg_temp SET row_security = off AS $body$
    SELECT attempt_id FROM %1$I.evaluator_official_suites WHERE release_id=release
$body$;
$ddl$,current_schema());
    -- PostgreSQL checks EXECUTE on every function in a query, even inside
    -- an unused CASE branch. Resolve the privileged call only for official
    -- releases, with the caller's own grants. Publisher pages use the release.
    EXECUTE format($ddl$
CREATE FUNCTION %1$I.vigilo_suite_stage(id uuid, official boolean) RETURNS uuid
LANGUAGE plpgsql STABLE STRICT SECURITY INVOKER
SET search_path = pg_catalog, pg_temp AS $body$
BEGIN
    IF official THEN
        RETURN %1$I.vigilo_official_suite(id);
    END IF;
    RETURN id;
END
$body$;
$ddl$,current_schema());
END
$install$;
REVOKE ALL ON FUNCTION vigilo_official_suite(uuid) FROM PUBLIC;

-- Both kinds of release use the same sealed pages and retention schedule.
-- A separate attachment must never adopt another release's stage.
CREATE OR REPLACE FUNCTION vigilo_activate_suite() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET row_security = off AS $$
DECLARE
    stage evaluator_suite_stages;
    owner evaluator_package_releases;
    now_s bigint;
    n integer;
BEGIN
    IF TG_TABLE_NAME='evaluator_official_suites' THEN
        PERFORM vigilo_lock_case_sources(ARRAY[NEW.release_id]);
        SELECT * INTO STRICT owner FROM evaluator_package_releases
         WHERE attempt_id=NEW.release_id AND official_manifest_digest IS NOT NULL AND suite IS NOT NULL;
        IF EXISTS (SELECT FROM evaluator_package_releases WHERE attempt_id=NEW.attempt_id AND attempt_id<>NEW.release_id)
        OR NOT EXISTS (SELECT FROM evaluator_package_claims WHERE attempt_id=NEW.attempt_id AND published)
        THEN RAISE EXCEPTION 'invalid official suite claim'; END IF;
    ELSE
        owner := NEW;
    END IF;
    SELECT * INTO STRICT stage FROM evaluator_suite_stages WHERE attempt_id=NEW.attempt_id FOR UPDATE;
    now_s := floor(extract(epoch FROM clock_timestamp()));
    IF stage.publish_before<=now_s OR stage.case_count<>(SELECT sum((c->>'case_count')::bigint)
        FROM jsonb_array_elements(owner.suite->'collections') c)
    THEN RAISE EXCEPTION 'invalid evaluator suite activation'; END IF;
    -- The insert guard enforces exact page lengths and range. With unique
    -- ordinals an index-only count proves coverage without reading case JSON.
    IF (SELECT count(*) FROM evaluator_suite_pages WHERE attempt_id=NEW.attempt_id)
        <> (stage.case_count-1)/256 + (stage.object_count-1)/16 + 2
    THEN RAISE EXCEPTION 'incomplete evaluator suite'; END IF;
    INSERT INTO storage_retention(source,owner_id,binding,object_key,version_id,byte_count,retain_until,check_at)
    SELECT 'release',owner.attempt_id,o#>>'{revision,binding}',o->>'key',o#>>'{revision,id}',
           (o->>'bytes')::bigint,(o#>>'{revision,retain_until}')::bigint,
           greatest(now_s,(o#>>'{revision,retain_until}')::bigint-30*86400)
      FROM evaluator_suite_pages p CROSS JOIN LATERAL jsonb_array_elements(p.items) o
     WHERE p.attempt_id=NEW.attempt_id AND p.kind='objects' AND o#>>'{revision,mode}'='governance'
       AND (o#>>'{revision,retain_until}')::bigint>=now_s+86400
       AND o#>>'{revision,binding}'=owner.descriptor#>>'{archive,revision,binding}';
    GET DIAGNOSTICS n=ROW_COUNT;
    IF n<>stage.object_count THEN RAISE EXCEPTION 'missing evaluator suite retention'; END IF;
    RETURN NULL;
END $$;
DO $$
BEGIN
    EXECUTE format('ALTER FUNCTION vigilo_activate_suite() SET search_path TO pg_catalog, %I, pg_temp',current_schema());
END $$;
CREATE TRIGGER activate_official_suite AFTER INSERT ON evaluator_official_suites
    FOR EACH ROW EXECUTE FUNCTION vigilo_activate_suite();
