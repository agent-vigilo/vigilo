-- The original binding is part of immutable document and response identities.
-- Only completed-run recovery may change the physical read location.
ALTER TABLE run_plans
    ADD COLUMN recovered_binding_hash TEXT CHECK (recovered_binding_hash ~ '^[0-9a-f]{64}$'),
    ADD COLUMN storage_version BIGINT NOT NULL DEFAULT 1 CHECK (storage_version > 0);

CREATE TABLE run_storage_transfers (
    tenant_id UUID NOT NULL,
    run_id UUID NOT NULL,
    operation_id UUID NOT NULL,
    intent JSONB NOT NULL CHECK (octet_length(intent::text) <= 4096),
    checkpoint JSONB NOT NULL CHECK (octet_length(checkpoint::text) <= 16384),
    PRIMARY KEY (tenant_id, run_id, operation_id),
    FOREIGN KEY (tenant_id, run_id) REFERENCES runs(tenant_id, id) ON DELETE RESTRICT
);

-- Walk members in pack order without sorting or materializing the run.
CREATE UNIQUE INDEX execution_attempts_response_members ON execution_attempts (
    run_id, run_shard, ((response_evidence #>> '{location,upload_id}')::uuid),
    ((response_evidence #>> '{location,offset}')::bigint)
) WHERE response_evidence ? 'location';
