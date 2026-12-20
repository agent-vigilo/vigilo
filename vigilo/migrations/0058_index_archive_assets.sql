-- Materialize only the graph reached from a verified publication. One
-- immutable inventory is shared by its runs, transfer retries and restores.
-- Never admit this table as a source of cleanup or publication authority.
CREATE TABLE dataset_archive_objects (
    upload_id uuid NOT NULL REFERENCES dataset_catalog(id) ON DELETE RESTRICT,
    object_key text NOT NULL CHECK (octet_length(object_key) BETWEEN 1 AND 1024),
    reference jsonb NOT NULL CHECK (octet_length(reference::text) <= 8192
        AND (reference->>'key' = object_key) IS TRUE),
    prefix text CHECK (prefix ~ '^[0-9a-f]{0,8}$'),
    -- All index levels precede the shared packs they discovered.
    level integer GENERATED ALWAYS AS (coalesce(length(prefix),9)) STORED,
    PRIMARY KEY (upload_id,object_key)
);
CREATE INDEX dataset_archive_walk ON dataset_archive_objects(upload_id,level,object_key);
CREATE TRIGGER retain_record BEFORE UPDATE OR DELETE ON dataset_archive_objects
FOR EACH ROW EXECUTE FUNCTION vigilo_reject_record_change();
CREATE TRIGGER retain_truncate BEFORE TRUNCATE ON dataset_archive_objects
FOR EACH STATEMENT EXECUTE FUNCTION vigilo_reject_record_change();
