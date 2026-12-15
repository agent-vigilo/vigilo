-- Local upload authority stays on the database that issued it. It is
-- neither part of a shard copy nor owned by a cascading run foreign key.
-- Settlement consumes a pending row in the attempt transaction. Once a
-- cleanup claim exists no transition can ever publish this object.
CREATE TABLE response_uploads (
    upload_id UUID PRIMARY KEY,
    tenant_id UUID NOT NULL,
    run_id UUID NOT NULL,
    run_shard SMALLINT NOT NULL CHECK (run_shard BETWEEN 0 AND 127),
    chunk_id UUID NOT NULL,
    lease_token UUID NOT NULL,
    write_epoch BIGINT NOT NULL CHECK (write_epoch > 0),
    binding TEXT NOT NULL CHECK (binding ~ '^[0-9a-f]{64}$'),
    digest TEXT NOT NULL CHECK (digest ~ '^[0-9a-f]{64}$'),
    byte_count BIGINT NOT NULL CHECK (byte_count BETWEEN 1 AND 20971520),
    eligible_at TIMESTAMPTZ NOT NULL,
    cleanup_token UUID
);

-- A writer must never be able to turn a committed key back into a
-- cleanup candidate by presenting its known upload ID in a new row.
CREATE FUNCTION protect_response_upload() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        IF NEW.upload_id IS NOT NULL OR NEW.cleanup_token IS NOT NULL THEN
            RAISE EXCEPTION 'response upload identity must be issued by the database';
        END IF;
        NEW.upload_id := gen_random_uuid();
    ELSIF (NEW.upload_id, NEW.tenant_id, NEW.run_id, NEW.run_shard, NEW.chunk_id,
           NEW.lease_token, NEW.write_epoch, NEW.binding, NEW.digest, NEW.byte_count)
           IS DISTINCT FROM
          (OLD.upload_id, OLD.tenant_id, OLD.run_id, OLD.run_shard, OLD.chunk_id,
           OLD.lease_token, OLD.write_epoch, OLD.binding, OLD.digest, OLD.byte_count)
          OR (OLD.cleanup_token IS NOT NULL AND NEW.cleanup_token IS NULL) THEN
        RAISE EXCEPTION 'response upload ownership is immutable';
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER protect_response_upload
BEFORE INSERT OR UPDATE ON response_uploads
FOR EACH ROW EXECUTE FUNCTION protect_response_upload();

CREATE INDEX response_uploads_cleanup
    ON response_uploads (tenant_id, binding, eligible_at, upload_id);

COMMENT ON TABLE response_uploads IS
    'Placement-local unpublished response objects. Settlement consumes a reservation in the same transaction that commits its references.';
