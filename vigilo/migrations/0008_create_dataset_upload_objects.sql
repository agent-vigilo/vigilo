-- Each control placement owns its storage namespace. This row serializes
-- adoption and deletion of one content-addressed key in that namespace.
CREATE TABLE dataset_segments (
    tenant_id UUID NOT NULL,
    object_key TEXT NOT NULL CHECK (octet_length(object_key) BETWEEN 1 AND 1024),
    claim_count BIGINT NOT NULL DEFAULT 0 CHECK (claim_count >= 0),
    verified BOOLEAN NOT NULL DEFAULT false,
    retiring_upload_id UUID,
    delete_retry_after TIMESTAMPTZ,
    CHECK ((retiring_upload_id IS NULL) = (delete_retry_after IS NULL)),
    CHECK (retiring_upload_id IS NULL OR claim_count = 1),
    PRIMARY KEY (tenant_id, object_key)
);

CREATE TABLE dataset_upload_objects (
    tenant_id UUID NOT NULL DEFAULT NULLIF(current_setting('vigilo.tenant_id', true), '')::uuid,
    upload_id UUID NOT NULL,
    object_key TEXT NOT NULL CHECK (octet_length(object_key) BETWEEN 1 AND 1024),
    kind TEXT NOT NULL CHECK (kind IN ('segment','index','source','manifest','probe')),
    level SMALLINT NOT NULL DEFAULT 0 CHECK (level BETWEEN 0 AND 7),
    range_start INTEGER CHECK (range_start >= 0),
    range_end INTEGER,
    reference JSONB NOT NULL CHECK (octet_length(reference::text) <= 8192),
    acknowledged BOOLEAN NOT NULL DEFAULT false,
    cleaned BOOLEAN NOT NULL DEFAULT false,
    PRIMARY KEY (upload_id, object_key),
    UNIQUE (upload_id, kind, level, range_start),
    CHECK ((range_start IS NULL AND range_end IS NULL AND kind = 'probe') OR
           (range_start IS NOT NULL AND range_end > range_start AND kind <> 'probe')),
    FOREIGN KEY (tenant_id, upload_id) REFERENCES dataset_uploads(tenant_id, id) ON DELETE RESTRICT
);

CREATE INDEX dataset_upload_pending_cleanup ON dataset_upload_objects (upload_id, object_key)
    WHERE NOT cleaned;

COMMENT ON TABLE dataset_upload_objects IS 'Exact object claims recorded before remote I/O. Finalized segment claims protect dataset versions and runs.';
