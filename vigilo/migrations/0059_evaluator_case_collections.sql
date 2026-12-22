-- An attempt owns immutable batches. Only a committed release makes them readable.
ALTER TABLE evaluators ADD COLUMN collection_count integer NOT NULL DEFAULT 0 CHECK (collection_count BETWEEN 0 AND 64),
                       ADD COLUMN case_count integer NOT NULL DEFAULT 0 CHECK (case_count >= collection_count);
CREATE TRIGGER retain_suite_totals BEFORE UPDATE OF collection_count,case_count ON evaluators
FOR EACH ROW EXECUTE FUNCTION vigilo_reject_record_change();

ALTER TABLE evaluator_package_releases ADD COLUMN suite jsonb,
    ADD COLUMN cursor_secret uuid NOT NULL DEFAULT gen_random_uuid();

CREATE TABLE evaluator_suite_stages (
    attempt_id uuid PRIMARY KEY,
    scope text NOT NULL,
    tenant_id uuid,
    actor_id uuid,
    publish_before bigint NOT NULL,
    reclaim_after bigint NOT NULL CHECK (reclaim_after > publish_before),
    object_count integer NOT NULL CHECK (object_count BETWEEN 2 AND 8193),
    case_count integer NOT NULL CHECK (case_count > 0)
);
CREATE INDEX evaluator_suite_resume ON evaluator_suite_stages(scope,publish_before DESC);

-- Case pages hold only UUID and task type. Receipt pages pin exact storage versions.
CREATE TABLE evaluator_suite_pages (
    attempt_id uuid NOT NULL REFERENCES evaluator_suite_stages,
    kind text NOT NULL CHECK (kind IN ('cases','objects')),
    page integer NOT NULL CHECK (page >= 0),
    items jsonb NOT NULL CHECK (jsonb_array_length(items) BETWEEN 1 AND 256),
    PRIMARY KEY(attempt_id,kind,page)
);
ALTER TABLE evaluator_suite_stages ENABLE ROW LEVEL SECURITY;
ALTER TABLE evaluator_suite_pages ENABLE ROW LEVEL SECURITY;

CREATE FUNCTION vigilo_guard_suite_stage() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET row_security = off AS $$
DECLARE
    expected integer;
BEGIN
    IF TG_OP='DELETE' THEN
        IF NOT EXISTS (SELECT FROM evaluator_package_claims WHERE attempt_id=OLD.attempt_id AND NOT published) THEN
            RAISE EXCEPTION 'cleanup requires an abandoned evaluator attempt';
        END IF;
        RETURN OLD;
    END IF;
    IF TG_TABLE_NAME='evaluator_suite_pages' THEN
        SELECT CASE NEW.kind WHEN 'cases' THEN least(256,case_count-NEW.page*256)
                             ELSE least(16,object_count-NEW.page*16) END
          INTO expected FROM evaluator_suite_stages WHERE attempt_id=NEW.attempt_id
           AND clock_timestamp()<to_timestamp(publish_before) FOR UPDATE;
        IF NOT FOUND OR expected<>jsonb_array_length(NEW.items) THEN
            RAISE EXCEPTION 'expired evaluator suite or invalid page span';
        END IF;
    END IF;
    IF EXISTS (SELECT FROM evaluator_package_claims WHERE attempt_id=NEW.attempt_id) THEN
        RAISE EXCEPTION 'sealed evaluator attempt';
    END IF;
    RETURN NEW;
END $$;

-- Schedule all companion pins in the activation transaction. No retention jobs
-- own abandoned attempts, and missing or short pages prevent activation.
CREATE FUNCTION vigilo_activate_suite() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET row_security = off AS $$
DECLARE
    stage evaluator_suite_stages;
    now_s bigint := floor(extract(epoch FROM clock_timestamp()));
    n integer;
BEGIN
    SELECT * INTO STRICT stage FROM evaluator_suite_stages WHERE attempt_id=NEW.attempt_id FOR UPDATE;
    IF stage.publish_before<=now_s OR stage.case_count<>(SELECT sum((c->>'case_count')::bigint)
        FROM jsonb_array_elements(NEW.suite->'collections') c)
    THEN RAISE EXCEPTION 'invalid evaluator suite activation'; END IF;
    -- The insert guard enforces exact page lengths and range. With unique
    -- ordinals an index-only count proves coverage without reading case JSON.
    IF (SELECT count(*) FROM evaluator_suite_pages WHERE attempt_id=NEW.attempt_id)
        <> (stage.case_count-1)/256 + (stage.object_count-1)/16 + 2
    THEN RAISE EXCEPTION 'incomplete evaluator suite'; END IF;
    INSERT INTO storage_retention(source,owner_id,binding,object_key,version_id,byte_count,retain_until,check_at)
    SELECT 'release',NEW.attempt_id,o#>>'{revision,binding}',o->>'key',o#>>'{revision,id}',
           (o->>'bytes')::bigint,(o#>>'{revision,retain_until}')::bigint,
           greatest(now_s,(o#>>'{revision,retain_until}')::bigint-30*86400)
      FROM evaluator_suite_pages p CROSS JOIN LATERAL jsonb_array_elements(p.items) o
     WHERE p.attempt_id=NEW.attempt_id AND p.kind='objects' AND o#>>'{revision,mode}'='governance'
       AND (o#>>'{revision,retain_until}')::bigint>=now_s+86400
       AND o#>>'{revision,binding}'=NEW.descriptor#>>'{archive,revision,binding}';
    GET DIAGNOSTICS n=ROW_COUNT;
    IF n<>stage.object_count THEN RAISE EXCEPTION 'missing evaluator suite retention'; END IF;
    RETURN NULL;
END $$;
DO $$
DECLARE t text;
BEGIN
    EXECUTE format('ALTER FUNCTION vigilo_guard_suite_stage() SET search_path TO pg_catalog, %I, pg_temp',current_schema());
    EXECUTE format('ALTER FUNCTION vigilo_activate_suite() SET search_path TO pg_catalog, %I, pg_temp',current_schema());
    FOREACH t IN ARRAY ARRAY['evaluator_suite_stages','evaluator_suite_pages'] LOOP
        EXECUTE format('CREATE TRIGGER retain_suite BEFORE UPDATE OR TRUNCATE ON %I FOR EACH STATEMENT EXECUTE FUNCTION vigilo_reject_record_change()',t);
        EXECUTE format('CREATE TRIGGER guard_suite BEFORE INSERT OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION vigilo_guard_suite_stage()',t);
    END LOOP;
END $$;
REVOKE ALL ON FUNCTION vigilo_guard_suite_stage(),vigilo_activate_suite() FROM PUBLIC;
CREATE TRIGGER activate_suite AFTER INSERT ON evaluator_package_releases
FOR EACH ROW WHEN (NEW.suite IS NOT NULL) EXECUTE FUNCTION vigilo_activate_suite();
