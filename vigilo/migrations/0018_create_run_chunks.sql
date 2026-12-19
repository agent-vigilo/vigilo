CREATE TABLE run_chunks (
    tenant_id UUID NOT NULL DEFAULT NULLIF(current_setting('vigilo.tenant_id', true), '')::uuid,
    execution_control execution_control NOT NULL DEFAULT 'enabled',
    control_revision BIGINT NOT NULL DEFAULT 0 CHECK (control_revision >= 0),
    id UUID NOT NULL,
    run_id UUID NOT NULL,
    run_shard SMALLINT NOT NULL CHECK (run_shard >= 0 AND run_shard < 128),
    dataset_version_id UUID NOT NULL,
    profile_group_id TEXT NOT NULL,
    ordinal_start INTEGER NOT NULL CHECK (ordinal_start >= 0),
    ordinal_end INTEGER NOT NULL CHECK (ordinal_end > ordinal_start),
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'leased', 'completed', 'failed', 'cancelled')),
    dispatched_at TIMESTAMPTZ,
    lease_token UUID,
    leased_until TIMESTAMPTZ,
    recovery_count INTEGER NOT NULL DEFAULT 0 CHECK (recovery_count >= 0),
    last_recovered_at TIMESTAMPTZ,
    deferred_wakeup_id UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT fk_run_chunks_run_dataset
        FOREIGN KEY (run_id, dataset_version_id)
        REFERENCES runs(id, dataset_version_id)
        ON DELETE RESTRICT,

    CONSTRAINT chk_run_chunks_lease_state CHECK (
        (status = 'leased' AND lease_token IS NOT NULL AND leased_until IS NOT NULL)
        OR (status <> 'leased' AND lease_token IS NULL AND leased_until IS NULL)
    ),
    CONSTRAINT pk_run_chunks PRIMARY KEY (run_id, run_shard, id),
    CONSTRAINT fk_run_chunks_owner FOREIGN KEY (tenant_id, run_id) REFERENCES runs(tenant_id, id) ON DELETE RESTRICT
) PARTITION BY LIST (run_shard);

DO $$
DECLARE
    partition_index INTEGER;
BEGIN
    FOR partition_index IN 0..127 LOOP
        EXECUTE format(
            'CREATE TABLE %I PARTITION OF run_chunks FOR VALUES IN (%s)',
            'run_chunks_p' || lpad(partition_index::text, 3, '0'),
            partition_index
        );
    END LOOP;
END $$;

CREATE INDEX idx_run_chunks_run_status_leased_until
    ON run_chunks(run_id, run_shard, status, leased_until);

CREATE INDEX idx_run_chunks_planned_order
    ON run_chunks(run_id, run_shard, ordinal_start, id);

CREATE INDEX idx_run_chunks_undispatched
    ON run_chunks(run_id, run_shard, ordinal_start, id)
    WHERE status = 'pending' AND dispatched_at IS NULL;

CREATE INDEX idx_run_chunks_expired_leases
    ON run_chunks(leased_until, run_id, run_shard, recovery_count)
    WHERE status = 'leased';

COMMENT ON TABLE run_chunks IS
    'Chunk-level scheduling units for run processing, list partitioned by run_shard so large runs can spread across 128 logical shards while workers stay chunk-local.';

COMMENT ON COLUMN run_chunks.id IS
    'Unique chunk identifier used in work dispatch and worker claiming.';

COMMENT ON COLUMN run_chunks.run_id IS
    'Owning run for this chunk.';

COMMENT ON COLUMN run_chunks.run_shard IS
    'Logical shard for this chunk. All execution, attempt, aggregate, and evaluator-result rows produced from the chunk carry the same shard key.';

COMMENT ON COLUMN run_chunks.dataset_version_id IS
    'Dataset version identifier used to resolve chunk case membership.';

COMMENT ON COLUMN run_chunks.profile_group_id IS
    'Chunk scheduling label. Per-case profile group routing is resolved from the stored case group and run profile matching during worker execution.';

COMMENT ON COLUMN run_chunks.ordinal_start IS
    'Inclusive starting dataset ordinal for this chunk.';

COMMENT ON COLUMN run_chunks.ordinal_end IS
    'Exclusive ending dataset ordinal for this chunk.';

COMMENT ON COLUMN run_chunks.status IS
    'Chunk processing lifecycle status.';

COMMENT ON COLUMN run_chunks.dispatched_at IS
    'Timestamp when the coordinator first made this chunk visible to workers by enqueueing a run.chunk.ready event. NULL means the chunk has not been dispatched yet.';

COMMENT ON COLUMN run_chunks.lease_token IS
    'Opaque claim-generation token. Heartbeats extend the deadline without changing this token; recovery or reassignment replaces it so stale workers cannot write.';

COMMENT ON COLUMN run_chunks.leased_until IS
    'Lease expiration timestamp for worker ownership of this chunk.';

COMMENT ON COLUMN run_chunks.recovery_count IS
    'Number of times an expired worker lease has been recovered and requeued by the coordinator.';

COMMENT ON COLUMN run_chunks.last_recovered_at IS
    'Timestamp of the most recent coordinator recovery for an expired worker lease.';

COMMENT ON COLUMN run_chunks.created_at IS
    'Timestamp when this chunk was created.';

COMMENT ON COLUMN run_chunks.updated_at IS
    'Timestamp of the last state update for this chunk.';

COMMENT ON INDEX idx_run_chunks_expired_leases IS
    'Hot index for coordinator recovery scans over expired leased chunks.';

-- Discover bounded expired work and retain movement admission in the caller's
-- transaction. Recovery writes use a subsequent statement/fresh snapshot.
DO $install$
DECLARE installation_schema TEXT := current_schema();
BEGIN
    EXECUTE format($definition$
CREATE FUNCTION %1$I.vigilo_claim_chunk_recovery(p_max_recoveries integer, p_batch_size bigint)
RETURNS TABLE(run_id uuid, run_shard smallint, tenant_id uuid)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE candidate record;
BEGIN
    IF p_max_recoveries IS NULL OR p_max_recoveries < 0 OR p_max_recoveries > 10000
       OR p_batch_size IS NULL OR p_batch_size < 1 OR p_batch_size > 1000000 THEN
        RAISE EXCEPTION 'invalid chunk recovery limits' USING ERRCODE = '22023';
    END IF;
    -- Keep a bounded reserve for candidates skipped by the movement fence or
    -- the later chunk row claim. Recovery writes still use p_batch_size.
    FOR candidate IN
        SELECT DISTINCT c.run_id, c.run_shard, c.tenant_id FROM (
            (SELECT rc.run_id, rc.run_shard, rc.tenant_id FROM %1$I.run_chunks rc
             WHERE rc.status = 'leased' AND rc.leased_until < now()
               AND rc.recovery_count < p_max_recoveries
             ORDER BY rc.leased_until, rc.run_id, rc.id LIMIT p_batch_size + 32)
            UNION ALL
            (SELECT rc.run_id, rc.run_shard, rc.tenant_id FROM %1$I.run_chunks rc
             WHERE rc.status = 'leased' AND rc.leased_until < now()
               AND rc.recovery_count >= p_max_recoveries
             ORDER BY rc.leased_until, rc.run_id, rc.id LIMIT p_batch_size + 32)
        ) c ORDER BY c.run_id, c.run_shard
    LOOP
        IF pg_try_advisory_xact_lock_shared(
            hashtextextended(candidate.run_id::text, candidate.run_shard::bigint)
        ) THEN
            run_id := candidate.run_id;
            run_shard := candidate.run_shard;
            tenant_id := candidate.tenant_id;
            RETURN NEXT;
        END IF;
    END LOOP;
END;
$function$;
$definition$, installation_schema);
    EXECUTE format(
        'REVOKE ALL ON FUNCTION %I.vigilo_claim_chunk_recovery(integer,bigint) FROM PUBLIC',
        installation_schema
    );
END;
$install$;

-- Verify queue hints against accepted local work before protected worker reads.
DO $install$
DECLARE installation_schema TEXT := current_schema();
BEGIN
    EXECUTE format($definition$
CREATE FUNCTION %1$I.vigilo_verify_worker_identity(p_run_id uuid, p_run_shard smallint, p_chunk_id uuid, p_tenant_id uuid, p_plan_digest text)
RETURNS TABLE(tenant_id uuid, run_id uuid)
LANGUAGE plpgsql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
BEGIN
    IF p_run_id IS NULL OR p_run_shard IS NULL OR p_run_shard < 0 OR p_run_shard >= 128
       OR p_chunk_id IS NULL OR p_tenant_id IS NULL OR p_plan_digest IS NULL
       OR length(p_plan_digest) < 1 OR length(p_plan_digest) > 256 THEN
        RETURN;
    END IF;
    PERFORM pg_advisory_xact_lock_shared(hashtextextended(p_run_id::text, p_run_shard::bigint));
    RETURN QUERY
    SELECT c.tenant_id, c.run_id
    FROM %1$I.run_chunks c
    JOIN %1$I.run_snapshots s ON s.tenant_id=c.tenant_id AND s.run_id=c.run_id AND s.run_shard=c.run_shard
    WHERE c.run_id=p_run_id AND c.run_shard=p_run_shard AND c.id=p_chunk_id
      AND c.tenant_id=p_tenant_id
      AND s.config_snapshot #>> '{run_plan,digest}'=p_plan_digest;
END;
$function$;
$definition$, installation_schema);
    EXECUTE format('REVOKE ALL ON FUNCTION %I.vigilo_verify_worker_identity(uuid,smallint,uuid,uuid,text) FROM PUBLIC', installation_schema);
END;
$install$;
