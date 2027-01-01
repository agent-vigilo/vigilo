-- One stable authority for the fixed official directory in this registry.
-- Even before the first online observation, offline publication needs a row
-- it can lock against concurrent establishment of a newer policy.
CREATE TABLE evaluator_official_checkpoint (
    directory text PRIMARY KEY CHECK (directory = 'agent-vigilo/directory'),
    generation numeric(20,0) CHECK (generation BETWEEN 1 AND 18446744073709551615),
    manifest_sha256 bytea CHECK (octet_length(manifest_sha256) = 32),
    root_blake3 bytea CHECK (octet_length(root_blake3) = 32),
    CHECK (num_nonnulls(generation, manifest_sha256, root_blake3) IN (0, 3))
);
INSERT INTO evaluator_official_checkpoint (directory) VALUES ('agent-vigilo/directory');
ALTER TABLE evaluator_official_checkpoint ENABLE ROW LEVEL SECURITY;
CREATE TRIGGER retain_official_checkpoint BEFORE DELETE OR TRUNCATE ON evaluator_official_checkpoint
    FOR EACH STATEMENT EXECUTE FUNCTION vigilo_reject_record_change();

-- Exact replay is read-only. A retry must never replace an accepted pin at
-- the same generation, even if another signer authenticates the same root.
CREATE FUNCTION vigilo_guard_official_checkpoint() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF NEW.generation IS NULL OR NEW.generation <= OLD.generation THEN
        RAISE EXCEPTION 'official directory checkpoint must advance' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER advance_official_checkpoint BEFORE UPDATE ON evaluator_official_checkpoint
    FOR EACH ROW EXECUTE FUNCTION vigilo_guard_official_checkpoint();
