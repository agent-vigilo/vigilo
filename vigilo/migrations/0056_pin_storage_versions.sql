-- Version evidence is attached once, in the transaction acknowledging a
-- verified write. All planned fields and the order of pack members stay fixed.
ALTER TABLE dataset_segments ADD COLUMN revision jsonb;
ALTER TABLE cell_evaluator_artifacts ADD COLUMN revision jsonb;

CREATE FUNCTION vigilo_pin_matches(plan jsonb, written jsonb) RETURNS boolean
LANGUAGE sql IMMUTABLE SET search_path=pg_catalog AS $$
    SELECT plan = written OR (
        plan->'revision' = 'null'::jsonb AND plan-'revision' = written-'revision'
        AND written #>> '{revision,mode}' = 'compliance'
        AND written #>> '{revision,binding}' ~ '^[0-9a-f]{64}$'
        AND length(written #>> '{revision,id}') BETWEEN 1 AND 1024
        AND written #>> '{revision,id}' <> 'null'
        AND (written #>> '{revision,retain_until}')::bigint > 0)
$$;

DROP TRIGGER retain_facts ON dataset_upload_objects;
CREATE TRIGGER retain_facts BEFORE UPDATE OF tenant_id,upload_id,object_key,kind,level,range_start,
    range_end,reference,first_case_id,end_case_id ON dataset_upload_objects FOR EACH ROW
WHEN ((OLD.tenant_id,OLD.upload_id,OLD.object_key,OLD.kind,OLD.level,OLD.range_start,OLD.range_end,
       OLD.first_case_id,OLD.end_case_id) IS DISTINCT FROM
      (NEW.tenant_id,NEW.upload_id,NEW.object_key,NEW.kind,NEW.level,NEW.range_start,NEW.range_end,
       NEW.first_case_id,NEW.end_case_id)
    OR (OLD.reference IS DISTINCT FROM NEW.reference AND
        (OLD.acknowledged OR NOT NEW.acknowledged OR vigilo_pin_matches(OLD.reference,NEW.reference) IS NOT TRUE)))
EXECUTE FUNCTION vigilo_reject_record_change();

CREATE FUNCTION vigilo_pin_members(plan jsonb, written jsonb) RETURNS boolean
LANGUAGE sql IMMUTABLE SET search_path FROM CURRENT AS $$
    SELECT jsonb_array_length(plan)=jsonb_array_length(written) AND NOT EXISTS (
        SELECT FROM jsonb_array_elements(plan) WITH ORDINALITY AS p(value,n)
        WHERE vigilo_pin_matches(p.value,written->(p.n::int-1)) IS NOT TRUE)
$$;
DROP TRIGGER retain_members ON dataset_upload_objects;
CREATE TRIGGER retain_members BEFORE UPDATE OF asset_members ON dataset_upload_objects FOR EACH ROW
WHEN (NEW.asset_members IS DISTINCT FROM OLD.asset_members
    AND (OLD.acknowledged OR NOT NEW.acknowledged OR vigilo_pin_members(OLD.asset_members,NEW.asset_members) IS NOT TRUE))
EXECUTE FUNCTION vigilo_guard_upload_cleanup();

-- Each physical copy has its own version. A transfer never rewrites the
-- original immutable evidence. Copy receipts commit with the page checkpoint.
CREATE TABLE run_storage_versions (
    tenant_id uuid NOT NULL,
    run_id uuid NOT NULL,
    binding text NOT NULL CHECK(binding ~ '^[0-9a-f]{64}$'),
    object_key text NOT NULL CHECK(octet_length(object_key) BETWEEN 1 AND 1024),
    reference jsonb NOT NULL CHECK(octet_length(reference::text)<=8192),
    PRIMARY KEY (tenant_id,run_id,binding,object_key),
    FOREIGN KEY (tenant_id,run_id) REFERENCES runs(tenant_id,id) ON DELETE RESTRICT,
    CHECK ((reference->>'key'=object_key AND reference #>> '{revision,binding}'=binding
        AND reference #>> '{revision,mode}'='compliance') IS TRUE)
);
CREATE TRIGGER retain_record BEFORE UPDATE OR DELETE ON run_storage_versions
FOR EACH ROW EXECUTE FUNCTION vigilo_reject_record_change();
CREATE TRIGGER retain_truncate BEFORE TRUNCATE ON run_storage_versions
FOR EACH STATEMENT EXECUTE FUNCTION vigilo_reject_record_change();
