-- Retention has no expiry. Restrictive foreign keys protect dependencies,
-- while row guards also protect leaves and records with no remaining children.
CREATE FUNCTION vigilo_reject_record_change() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    RAISE EXCEPTION 'cannot % retained records in %', TG_OP, TG_TABLE_NAME
        USING ERRCODE = '42501';
END;
$$;

-- A destination under preparation contains replaceable replicas. Check the
-- transaction's claim against the locked admission, never a session flag alone.
-- Runtime roles must not have authority to prepare admissions.
CREATE FUNCTION vigilo_prepared_replica(owner_id uuid, owned_run uuid, shard smallint)
RETURNS boolean LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM local_shard_admissions a
    WHERE a.tenant_id = owner_id AND a.run_id = owned_run AND a.run_shard = shard
      AND a.state = 'prepared' AND a.move_claim_token::text = current_setting('vigilo.move_claim', true)
    FOR SHARE;
    RETURN FOUND;
END;
$$;
REVOKE ALL ON FUNCTION vigilo_prepared_replica(uuid, uuid, smallint) FROM PUBLIC;

CREATE FUNCTION vigilo_guard_shard_record() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    -- Cancellation delivery can finish after the scoring outcome has settled.
    IF TG_ARGV[0] = 'attempt' AND TG_OP = 'UPDATE' THEN
        IF OLD.invocation_cancel_at IS NOT NULL AND OLD.invocation_cancel_result IS NULL
           AND OLD.invocation_status IN ('cancelled','timed_out')
           AND NEW.invocation_cancel_attempts >= OLD.invocation_cancel_attempts
           AND (to_jsonb(OLD) - ARRAY['invocation_claim','invocation_claim_until','invocation_cancel_at',
                                     'invocation_cancel_attempts','invocation_cancel_result'])
              = (to_jsonb(NEW) - ARRAY['invocation_claim','invocation_claim_until','invocation_cancel_at',
                                     'invocation_cancel_attempts','invocation_cancel_result']) THEN
            RETURN NEW;
        END IF;
    END IF;
    IF NULLIF(current_setting('vigilo.move_claim', true), '') IS NOT NULL THEN
        IF vigilo_prepared_replica(OLD.tenant_id, OLD.run_id, OLD.run_shard) THEN
            IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
            IF (NEW.tenant_id, NEW.run_id, NEW.run_shard) =
               (OLD.tenant_id, OLD.run_id, OLD.run_shard) THEN RETURN NEW; END IF;
        END IF;
    END IF;
    RAISE EXCEPTION 'cannot % retained shard records in %', TG_OP, TG_TABLE_NAME
        USING ERRCODE = '42501';
END;
$$;

-- Aggregates are recalculated during evaluation. Once the execution has
-- settled only a fenced destination may replace its projection.
CREATE FUNCTION vigilo_guard_aggregate() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF (OLD.tenant_id,OLD.run_id,OLD.run_shard,OLD.execution_id) =
       (NEW.tenant_id,NEW.run_id,NEW.run_shard,NEW.execution_id) THEN
        PERFORM 1 FROM executions e
        WHERE e.run_id=OLD.run_id AND e.run_shard=OLD.run_shard AND e.id=OLD.execution_id
          AND e.status NOT IN ('completed','failed','cancelled','timed_out')
        FOR SHARE;
        IF FOUND THEN RETURN NEW; END IF;
        IF NULLIF(current_setting('vigilo.move_claim', true), '') IS NOT NULL THEN
            IF vigilo_prepared_replica(OLD.tenant_id, OLD.run_id, OLD.run_shard) THEN RETURN NEW; END IF;
        END IF;
    END IF;
    RAISE EXCEPTION 'cannot replace settled aggregate' USING ERRCODE='42501';
END;
$$;

DO $$
DECLARE
    name text;
    child regclass;
    routed text[] := ARRAY['run_chunks','run_snapshots','executions','execution_attempts',
        'execution_aggregates','evaluator_results','evaluator_diagnostics',
        'run_chunk_settlements','run_chunk_settlement_consumptions','run_shard_summaries'];
    fixed text[] := ARRAY['dataset_versions','dataset_catalog','run_plan_shards',
        'run_scorecards','evaluator_package_releases','evaluator_official_manifests',
        'evaluator_package_registry','evaluator_package_claims'];
BEGIN
    EXECUTE format('ALTER FUNCTION vigilo_prepared_replica(uuid, uuid, smallint) SET search_path TO pg_catalog, %I, pg_temp', current_schema());
    EXECUTE format('ALTER FUNCTION vigilo_guard_shard_record() SET search_path TO pg_catalog, %I, pg_temp', current_schema());
    EXECUTE format('ALTER FUNCTION vigilo_guard_aggregate() SET search_path TO pg_catalog, %I, pg_temp', current_schema());
    FOREACH name IN ARRAY routed || fixed || ARRAY['runs','run_plans','run_plan_objects',
        'dataset_uploads','dataset_upload_objects','evaluators','evaluator_publisher_keys',
        'outbox_events','run_storage_transfers','shard_placements','local_shard_admissions',
        'run_control_deliveries','shard_move_operations','shard_rebalance_operations','shard_rebalance_items'] LOOP
        EXECUTE format('CREATE TRIGGER retain_record BEFORE DELETE ON %I
            FOR EACH ROW EXECUTE FUNCTION %I()', name,
            CASE WHEN name=ANY(routed) THEN 'vigilo_guard_shard_record' ELSE 'vigilo_reject_record_change' END);
        -- Row triggers propagate to partitions. Statement triggers do not.
        FOR child IN SELECT name::regclass UNION ALL
                     SELECT inhrelid::regclass FROM pg_inherits WHERE inhparent=name::regclass LOOP
            EXECUTE format('CREATE TRIGGER retain_table BEFORE TRUNCATE ON %s
                FOR EACH STATEMENT EXECUTE FUNCTION vigilo_reject_record_change()', child);
        END LOOP;
    END LOOP;
    FOREACH name IN ARRAY fixed LOOP
        EXECUTE format('CREATE TRIGGER retain_facts BEFORE UPDATE ON %I
            FOR EACH ROW WHEN (OLD.* IS DISTINCT FROM NEW.*)
            EXECUTE FUNCTION vigilo_reject_record_change()', name);
    END LOOP;
    FOREACH name IN ARRAY ARRAY['evaluator_results','evaluator_diagnostics'] LOOP
        EXECUTE format('CREATE TRIGGER retain_facts BEFORE UPDATE ON %I
            FOR EACH ROW WHEN (OLD.* IS DISTINCT FROM NEW.*)
            EXECUTE FUNCTION vigilo_guard_shard_record()', name);
    END LOOP;
END;
$$;

CREATE TRIGGER retain_facts BEFORE UPDATE OF id,tenant_id,run_key,dataset_id,dataset_version_id,
    dataset_version,evaluation_profile_id,evaluation_profile_version,profile_version_id,profile_hash,
    aggregation_policy_id,aggregation_policy_version,aggregation_policy_hash,agent_provider,agent_name,
    agent_version,prompt_config_id,prompt_config_version,created_at,config_snapshot,status,gate_status,
    expected_execution_count,error_message,started_at,completed_at,terminal_execution_count,
    passed_execution_count,failed_execution_count,errored_execution_count,summary ON runs FOR EACH ROW
WHEN (
    (OLD.id, OLD.tenant_id, OLD.run_key, OLD.dataset_id, OLD.dataset_version_id, OLD.dataset_version,
     OLD.evaluation_profile_id, OLD.evaluation_profile_version, OLD.profile_version_id, OLD.profile_hash,
     OLD.aggregation_policy_id, OLD.aggregation_policy_version, OLD.aggregation_policy_hash,
     OLD.agent_provider, OLD.agent_name, OLD.agent_version, OLD.prompt_config_id, OLD.prompt_config_version,
     OLD.created_at)
    IS DISTINCT FROM
    (NEW.id, NEW.tenant_id, NEW.run_key, NEW.dataset_id, NEW.dataset_version_id, NEW.dataset_version,
     NEW.evaluation_profile_id, NEW.evaluation_profile_version, NEW.profile_version_id, NEW.profile_hash,
     NEW.aggregation_policy_id, NEW.aggregation_policy_version, NEW.aggregation_policy_hash,
     NEW.agent_provider, NEW.agent_name, NEW.agent_version, NEW.prompt_config_id, NEW.prompt_config_version,
     NEW.created_at)
    OR (OLD.status <> 'creating' AND NEW.config_snapshot IS DISTINCT FROM OLD.config_snapshot)
    OR (OLD.status IN ('completed','cancelled','failed') AND (
        (OLD.status,OLD.gate_status,OLD.expected_execution_count,OLD.error_message,OLD.started_at,OLD.completed_at)
        IS DISTINCT FROM
        (NEW.status,NEW.gate_status,NEW.expected_execution_count,NEW.error_message,NEW.started_at,NEW.completed_at)
        OR (
        (OLD.terminal_execution_count, OLD.passed_execution_count, OLD.failed_execution_count,
         OLD.errored_execution_count, OLD.summary)
        IS DISTINCT FROM
        (NEW.terminal_execution_count, NEW.passed_execution_count, NEW.failed_execution_count,
         NEW.errored_execution_count, NEW.summary)
        -- Cancellation seals its counts after draining the execution placements.
        AND (OLD.status='cancelled' AND OLD.summary->'cancellation_pending'='true'::jsonb
             AND NEW.summary->'cancellation_pending'='false'::jsonb) IS NOT TRUE
        )
    ))
)
EXECUTE FUNCTION vigilo_reject_record_change();

-- Allocation retries may refresh the operational timestamp only.
CREATE TRIGGER retain_facts BEFORE UPDATE ON executions FOR EACH ROW
WHEN ((OLD.status IN ('completed','cancelled','failed','timed_out') AND OLD.* IS DISTINCT FROM NEW.*)
   OR (OLD.id,OLD.tenant_id,OLD.run_id,OLD.run_shard,OLD.chunk_id,OLD.case_id)
      IS DISTINCT FROM (NEW.id,NEW.tenant_id,NEW.run_id,NEW.run_shard,NEW.chunk_id,NEW.case_id))
EXECUTE FUNCTION vigilo_guard_shard_record();

CREATE TRIGGER retain_facts BEFORE UPDATE ON execution_attempts FOR EACH ROW
WHEN ((OLD.tenant_id, OLD.run_id, OLD.run_shard, OLD.execution_id, OLD.id, OLD.attempt_no)
      IS DISTINCT FROM (NEW.tenant_id, NEW.run_id, NEW.run_shard, NEW.execution_id, NEW.id, NEW.attempt_no)
   OR (OLD.status NOT IN ('pending','running','awaiting_agent','ready_to_score')
       AND OLD.* IS DISTINCT FROM NEW.*)
   OR (OLD.response_evidence IS NOT NULL AND OLD.response_evidence IS DISTINCT FROM NEW.response_evidence))
EXECUTE FUNCTION vigilo_guard_shard_record('attempt');

CREATE TRIGGER retain_facts BEFORE UPDATE ON execution_aggregates FOR EACH ROW
WHEN (OLD.* IS DISTINCT FROM NEW.*) EXECUTE FUNCTION vigilo_guard_aggregate();

CREATE TRIGGER retain_facts BEFORE UPDATE ON dataset_uploads FOR EACH ROW
WHEN (OLD.status='finalized' AND OLD.* IS DISTINCT FROM NEW.*)
EXECUTE FUNCTION vigilo_reject_record_change();

CREATE TRIGGER retain_facts BEFORE UPDATE OF status,manifest,accepted_manifest,tenant_id,run_id,
    dataset_upload_id,storage_binding_hash,assignments,execution_plan,limits ON run_plans FOR EACH ROW
WHEN ((OLD.status='ready' AND (OLD.status,OLD.manifest) IS DISTINCT FROM (NEW.status,NEW.manifest))
   OR (OLD.accepted_manifest IS NOT NULL AND OLD.accepted_manifest IS DISTINCT FROM NEW.accepted_manifest)
   OR (OLD.tenant_id,OLD.run_id,OLD.dataset_upload_id,OLD.storage_binding_hash,OLD.assignments,OLD.execution_plan,OLD.limits)
      IS DISTINCT FROM
      (NEW.tenant_id,NEW.run_id,NEW.dataset_upload_id,NEW.storage_binding_hash,NEW.assignments,NEW.execution_plan,NEW.limits))
EXECUTE FUNCTION vigilo_reject_record_change();

CREATE TRIGGER retain_facts BEFORE UPDATE ON run_plan_objects FOR EACH ROW
WHEN (OLD.acknowledged AND OLD.* IS DISTINCT FROM NEW.*)
EXECUTE FUNCTION vigilo_reject_record_change();

CREATE TRIGGER retain_facts BEFORE UPDATE ON evaluator_publisher_keys FOR EACH ROW
WHEN ((OLD.namespace,OLD.key_id,OLD.public_key_der,OLD.registered_at)
      IS DISTINCT FROM (NEW.namespace,NEW.key_id,NEW.public_key_der,NEW.registered_at)
      OR (OLD.revoked_at IS NOT NULL AND OLD.revoked_at IS DISTINCT FROM NEW.revoked_at))
EXECUTE FUNCTION vigilo_reject_record_change();

CREATE TRIGGER retain_facts BEFORE UPDATE ON outbox_events FOR EACH ROW
WHEN ((OLD.id,OLD.tenant_id,OLD.aggregate_id,OLD.aggregate_type,OLD.event_type,OLD.payload,OLD.dedupe_key)
      IS DISTINCT FROM (NEW.id,NEW.tenant_id,NEW.aggregate_id,NEW.aggregate_type,NEW.event_type,NEW.payload,NEW.dedupe_key))
EXECUTE FUNCTION vigilo_reject_record_change();

CREATE TRIGGER retain_facts BEFORE UPDATE ON run_snapshots FOR EACH ROW
WHEN ((
    OLD.tenant_id, OLD.run_id, OLD.run_shard,
    OLD.run_key, OLD.dataset_id, OLD.dataset_version_id,
    OLD.dataset_version, OLD.evaluation_profile_id, OLD.evaluation_profile_version,
    OLD.profile_version_id, OLD.profile_hash, OLD.aggregation_policy_id,
    OLD.aggregation_policy_version, OLD.aggregation_policy_hash, OLD.agent_provider,
    OLD.agent_name, OLD.agent_version, OLD.prompt_config_id,
    OLD.prompt_config_version, OLD.config_snapshot, OLD.created_at
) IS DISTINCT FROM (
    NEW.tenant_id, NEW.run_id, NEW.run_shard,
    NEW.run_key, NEW.dataset_id, NEW.dataset_version_id,
    NEW.dataset_version, NEW.evaluation_profile_id, NEW.evaluation_profile_version,
    NEW.profile_version_id, NEW.profile_hash, NEW.aggregation_policy_id,
    NEW.aggregation_policy_version, NEW.aggregation_policy_hash, NEW.agent_provider,
    NEW.agent_name, NEW.agent_version, NEW.prompt_config_id,
    NEW.prompt_config_version, NEW.config_snapshot, NEW.created_at
))
EXECUTE FUNCTION vigilo_guard_shard_record();

CREATE TRIGGER retain_facts BEFORE UPDATE ON evaluators FOR EACH ROW
WHEN ((
    OLD.id, OLD.namespace, OLD.name,
    OLD.version, OLD.content_hash,
    OLD.wasm_size_bytes, OLD.interface_name, OLD.interface_version,
    OLD.wit_world, OLD.abi_contract_hash, OLD.abi_adapter,
    OLD.runtime, OLD.runtime_version, OLD.runtime_fingerprint,
    OLD.created_at
) IS DISTINCT FROM (
    NEW.id, NEW.namespace, NEW.name,
    NEW.version, NEW.content_hash,
    NEW.wasm_size_bytes, NEW.interface_name, NEW.interface_version,
    NEW.wit_world, NEW.abi_contract_hash, NEW.abi_adapter,
    NEW.runtime, NEW.runtime_version, NEW.runtime_fingerprint,
    NEW.created_at
))
EXECUTE FUNCTION vigilo_reject_record_change();

CREATE TRIGGER retain_facts BEFORE UPDATE OF tenant_id,run_id,run_shard,id,dataset_version_id,
    profile_group_id,ordinal_start,ordinal_end ON run_chunks FOR EACH ROW
WHEN ((OLD.tenant_id,OLD.run_id,OLD.run_shard,OLD.id,OLD.dataset_version_id,
       OLD.profile_group_id,OLD.ordinal_start,OLD.ordinal_end)
    IS DISTINCT FROM
      (NEW.tenant_id,NEW.run_id,NEW.run_shard,NEW.id,NEW.dataset_version_id,
       NEW.profile_group_id,NEW.ordinal_start,NEW.ordinal_end))
EXECUTE FUNCTION vigilo_guard_shard_record();

CREATE TRIGGER retain_facts BEFORE UPDATE ON run_chunk_settlement_consumptions FOR EACH ROW
WHEN ((OLD.tenant_id,OLD.run_id,OLD.run_shard,OLD.chunk_id,OLD.ordinal_start)
      IS DISTINCT FROM (NEW.tenant_id,NEW.run_id,NEW.run_shard,NEW.chunk_id,NEW.ordinal_start)
      OR (OLD.consumed AND NOT NEW.consumed))
EXECUTE FUNCTION vigilo_guard_shard_record();

CREATE TRIGGER retain_facts BEFORE UPDATE ON run_storage_transfers FOR EACH ROW
WHEN ((OLD.tenant_id,OLD.run_id,OLD.operation_id,OLD.intent)
      IS DISTINCT FROM (NEW.tenant_id,NEW.run_id,NEW.operation_id,NEW.intent))
EXECUTE FUNCTION vigilo_reject_record_change();

-- Checkpoint acknowledgement never needs to read the upload parent.
CREATE TRIGGER retain_facts BEFORE UPDATE OF tenant_id,upload_id,object_key,kind,level,range_start,
    range_end,reference,first_case_id,end_case_id ON dataset_upload_objects FOR EACH ROW
WHEN ((OLD.tenant_id,OLD.upload_id,OLD.object_key,OLD.kind,OLD.level,OLD.range_start,OLD.range_end,
       OLD.reference,OLD.first_case_id,OLD.end_case_id)
      IS DISTINCT FROM
      (NEW.tenant_id,NEW.upload_id,NEW.object_key,NEW.kind,NEW.level,NEW.range_start,NEW.range_end,
       NEW.reference,NEW.first_case_id,NEW.end_case_id))
EXECUTE FUNCTION vigilo_reject_record_change();

-- Only abandoned uploads may trim an asset group or release its claim.
CREATE FUNCTION vigilo_guard_upload_cleanup() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM 1 FROM dataset_uploads u WHERE u.id=OLD.upload_id AND u.tenant_id=OLD.tenant_id
        AND u.status IN ('expired','aborted') FOR SHARE;
    IF FOUND THEN RETURN NEW; END IF;
    RAISE EXCEPTION 'cannot release published dataset claims' USING ERRCODE='42501';
END;
$$;
DO $$
BEGIN
    EXECUTE format('ALTER FUNCTION vigilo_guard_upload_cleanup() SET search_path TO pg_catalog, %I, pg_temp', current_schema());
END;
$$;

CREATE TRIGGER retain_claim BEFORE UPDATE ON dataset_upload_objects FOR EACH ROW
WHEN ((OLD.acknowledged AND NOT NEW.acknowledged)
    OR (OLD.kind <> 'probe' AND NEW.cleaned IS DISTINCT FROM OLD.cleaned)
)
EXECUTE FUNCTION vigilo_guard_upload_cleanup();

CREATE TRIGGER retain_members BEFORE UPDATE OF asset_members ON dataset_upload_objects FOR EACH ROW
WHEN (NEW.asset_members IS DISTINCT FROM OLD.asset_members)
EXECUTE FUNCTION vigilo_guard_upload_cleanup();
