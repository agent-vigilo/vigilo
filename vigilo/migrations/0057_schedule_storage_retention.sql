-- One placement-local checkpoint per owned version. Publication activates
-- staged rows by making the indexed parent visible, without rewriting a
-- large dataset at commit. The immutable receipt keeps its original deadline.
CREATE TABLE storage_retention (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    source text NOT NULL CHECK (source IN ('dataset','plan','response','release','copy','artifact')),
    owner_id uuid NOT NULL,
    binding text NOT NULL CHECK (binding ~ '^[0-9a-f]{64}$'),
    object_key text NOT NULL CHECK (octet_length(object_key) BETWEEN 1 AND 1024),
    version_id text NOT NULL CHECK (octet_length(version_id) BETWEEN 1 AND 1024 AND version_id <> 'null'),
    byte_count bigint NOT NULL CHECK (byte_count >= 0),
    retain_until bigint NOT NULL CHECK (retain_until > 0),
    check_at bigint NOT NULL,
    claim uuid,
    UNIQUE (binding,object_key,version_id,source,owner_id)
);
CREATE INDEX storage_retention_due ON storage_retention(binding,check_at,id);
CREATE INDEX storage_retention_claims ON storage_retention(claim) WHERE claim IS NOT NULL;
CREATE INDEX storage_retention_discovery ON storage_retention(check_at,binding);
CREATE INDEX storage_retention_coverage ON storage_retention(source,owner_id,retain_until);
CREATE TRIGGER retain_record BEFORE DELETE ON storage_retention
FOR EACH ROW EXECUTE FUNCTION vigilo_reject_record_change();
CREATE TRIGGER retain_truncate BEFORE TRUNCATE ON storage_retention
FOR EACH STATEMENT EXECUTE FUNCTION vigilo_reject_record_change();
CREATE TRIGGER retain_identity BEFORE UPDATE OF id,source,owner_id,binding,object_key,version_id,byte_count
ON storage_retention FOR EACH ROW EXECUTE FUNCTION vigilo_reject_record_change();
CREATE TRIGGER retain_deadline BEFORE UPDATE OF retain_until ON storage_retention
FOR EACH ROW WHEN (NEW.retain_until < OLD.retain_until) EXECUTE FUNCTION vigilo_reject_record_change();

-- Restricted publishers cannot access the maintenance queue directly.
-- A bounded ledger group (including packed assets) enters in one statement.
CREATE FUNCTION vigilo_schedule_retention() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER AS $$
DECLARE
    origin text := TG_ARGV[0];
    objects jsonb;
    earliest bigint;
    now_s bigint := floor(extract(epoch FROM clock_timestamp()));
BEGIN
    CASE origin
    WHEN 'dataset' THEN
        SELECT jsonb_agg(jsonb_build_array(upload_id,obj)) INTO objects
        FROM receipts CROSS JOIN LATERAL jsonb_array_elements(
            jsonb_build_array(reference) || coalesce(asset_members,'[]'::jsonb)) obj
        WHERE acknowledged AND NOT cleaned AND kind <> 'probe';
    WHEN 'plan' THEN
        SELECT jsonb_agg(jsonb_build_array(run_id,reference)) INTO objects
        FROM receipts WHERE acknowledged AND kind <> 'probe';
    WHEN 'copy' THEN
        SELECT jsonb_agg(jsonb_build_array(run_id,reference)) INTO objects FROM receipts;
    WHEN 'response' THEN
        -- One pack can settle many attempts together.
        SELECT jsonb_agg(DISTINCT jsonb_build_array(response_evidence #> '{location,upload_id}',
                                                   response_evidence #> '{location,object}'))
        INTO objects FROM receipts WHERE response_evidence #>> '{location,object,revision,id}' IS NOT NULL;
    WHEN 'release' THEN
        SELECT jsonb_agg(jsonb_build_array(NEW.attempt_id,obj)) INTO objects
        FROM jsonb_array_elements(jsonb_build_array(NEW.descriptor->'archive',NEW.descriptor->'wasm')
            || coalesce((SELECT jsonb_agg(value) FROM jsonb_each(NEW.descriptor->'files')),'[]'::jsonb)) obj;
    WHEN 'artifact' THEN
        SELECT jsonb_agg(jsonb_build_array(id,jsonb_build_object(
            'key',format('evaluators/%s/%s/%s.wasm',tenant_id,digest,id),
            'byte_count',byte_count,'revision',revision))) INTO objects
        FROM receipts WHERE state='ready' AND revision IS NOT NULL;
    END CASE;
    IF objects IS NULL THEN RETURN NULL; END IF;

    -- A reused immutable pin can predate its latest verified extension.
    WITH pins AS (
        SELECT (item->>0)::uuid AS owner, o->>'key' AS k, o #>> '{revision,binding}' AS b, o #>> '{revision,id}' AS v,
               coalesce(o->>'byte_count',o->>'bytes')::bigint AS n,
               CASE WHEN o #>> '{revision,mode}'='governance'
                    THEN (o #>> '{revision,retain_until}')::bigint END AS until_s
        FROM jsonb_array_elements(objects) item CROSS JOIN LATERAL (SELECT item->1 AS o) ref WHERE jsonb_typeof(o->'revision')='object'
    ), deadlines AS (
        SELECT *, CASE WHEN until_s < now_s + 86400 THEN greatest(until_s,(
            SELECT max(r.retain_until) FROM storage_retention r
            WHERE (r.binding,r.object_key,r.version_id,r.byte_count)=(b,k,v,n)))
            ELSE until_s END AS deadline FROM pins
    ), added AS (
        INSERT INTO storage_retention(source,owner_id,binding,object_key,version_id,byte_count,retain_until,check_at)
        SELECT origin,owner,b,k,v,n,deadline,greatest(now_s,deadline-30*86400) FROM deadlines
        ON CONFLICT DO NOTHING RETURNING retain_until
    ) SELECT min(retain_until) INTO earliest FROM added;
    -- Replication of existing settled evidence must preserve even overdue
    -- receipts and immediately schedule recovery on the new placement.
    IF earliest < now_s + 86400 AND NOT (origin='response' AND TG_OP='INSERT') THEN
        RAISE EXCEPTION 'insufficient storage retention for publication';
    END IF;
    RETURN NULL;
END $$;

CREATE FUNCTION vigilo_check_publication_coverage() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER AS $$
DECLARE owner uuid;
BEGIN
    IF TG_ARGV[0]='dataset' THEN owner := NEW.id; ELSE owner := NEW.run_id; END IF;
    IF EXISTS (SELECT FROM storage_retention WHERE source=TG_ARGV[0] AND owner_id=owner
               AND retain_until < floor(extract(epoch FROM clock_timestamp()))+86400) THEN
        RAISE EXCEPTION 'insufficient storage retention for publication';
    END IF;
    RETURN NULL;
END $$;

DO $$ BEGIN
    EXECUTE format('ALTER FUNCTION vigilo_schedule_retention() SET search_path TO pg_catalog, %I, pg_temp',current_schema());
    EXECUTE format('ALTER FUNCTION vigilo_check_publication_coverage() SET search_path TO pg_catalog, %I, pg_temp',current_schema());
END $$;
REVOKE ALL ON FUNCTION vigilo_schedule_retention(),vigilo_check_publication_coverage() FROM PUBLIC;

CREATE TRIGGER check_coverage AFTER INSERT ON dataset_catalog
FOR EACH ROW EXECUTE FUNCTION vigilo_check_publication_coverage('dataset');
CREATE TRIGGER check_coverage AFTER UPDATE OF status ON run_plans
FOR EACH ROW WHEN (NEW.status='ready') EXECUTE FUNCTION vigilo_check_publication_coverage('plan');
CREATE TRIGGER schedule_retention AFTER INSERT ON evaluator_package_releases
FOR EACH ROW EXECUTE FUNCTION vigilo_schedule_retention('release');

-- Use transition tables for batched writes. In particular a settlement or
-- gate batch performs one queue insert regardless of member count.
CREATE TRIGGER schedule_retention_insert AFTER INSERT ON dataset_upload_objects
REFERENCING NEW TABLE AS receipts FOR EACH STATEMENT EXECUTE FUNCTION vigilo_schedule_retention('dataset');
CREATE TRIGGER schedule_retention_update AFTER UPDATE ON dataset_upload_objects
REFERENCING NEW TABLE AS receipts FOR EACH STATEMENT EXECUTE FUNCTION vigilo_schedule_retention('dataset');
CREATE TRIGGER schedule_retention_insert AFTER INSERT ON run_plan_objects
REFERENCING NEW TABLE AS receipts FOR EACH STATEMENT EXECUTE FUNCTION vigilo_schedule_retention('plan');
CREATE TRIGGER schedule_retention_update AFTER UPDATE ON run_plan_objects
REFERENCING NEW TABLE AS receipts FOR EACH STATEMENT EXECUTE FUNCTION vigilo_schedule_retention('plan');
CREATE TRIGGER schedule_retention_insert AFTER INSERT ON run_storage_versions
REFERENCING NEW TABLE AS receipts FOR EACH STATEMENT EXECUTE FUNCTION vigilo_schedule_retention('copy');
CREATE TRIGGER schedule_retention_insert AFTER INSERT ON execution_attempts
REFERENCING NEW TABLE AS receipts FOR EACH STATEMENT EXECUTE FUNCTION vigilo_schedule_retention('response');
CREATE TRIGGER schedule_retention_update AFTER UPDATE ON execution_attempts
REFERENCING NEW TABLE AS receipts FOR EACH STATEMENT EXECUTE FUNCTION vigilo_schedule_retention('response');
CREATE TRIGGER schedule_retention_update AFTER UPDATE ON cell_evaluator_artifacts
REFERENCING NEW TABLE AS receipts FOR EACH STATEMENT EXECUTE FUNCTION vigilo_schedule_retention('artifact');
