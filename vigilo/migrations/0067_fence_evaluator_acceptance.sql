-- First acceptance is a single client statement. The run owner is locked
-- by the update. Bracket the existing privileged version and signer locks
-- with caller-visible reads. A volatile trigger's separate SQL commands see
-- fresh snapshots after a lock wait at READ COMMITTED.
DO $install$
BEGIN
    EXECUTE format($ddl$
CREATE FUNCTION %1$I.vigilo_authorize_run_evaluators() RETURNS trigger
LANGUAGE plpgsql VOLATILE SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $body$
DECLARE
    dependencies jsonb := OLD.execution_plan->'evaluators';
    expected integer := jsonb_array_length(dependencies);
    matched integer;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'run acceptance requires read committed isolation' USING ERRCODE='25000';
    END IF;
    IF expected IS NULL OR expected > 256 THEN
        RAISE EXCEPTION 'invalid run evaluator count' USING ERRCODE='23514';
    END IF;
    IF expected = 0 THEN RETURN NEW; END IF;

    -- Keep a fixed table order for cooperating access policies. Each
    -- provider protects its mutable scope through transaction completion.
    -- Probe each unique UUID before comparing metadata. Keep policy
    -- evaluation scoped to the requested keys even for small batches.
    SELECT count(DISTINCT e.id) INTO matched
    FROM jsonb_to_recordset(dependencies) AS d(
        evaluator_id uuid, evaluator_ref text, content_hash text, wasm_size_bytes bigint,
        abi jsonb, runtime text, runtime_version text, runtime_fingerprint text)
    CROSS JOIN LATERAL (
        SELECT id,registry_ref,state,publisher_compromised_at,content_hash,wasm_size_bytes,
               interface_name,interface_version,wit_world,abi_contract_hash,abi_adapter,
               runtime,runtime_version,runtime_fingerprint
        FROM %1$I.evaluators WHERE id=d.evaluator_id LIMIT 1
    ) e
    WHERE e.registry_ref=d.evaluator_ref
      AND e.state IN ('active','deprecated','yanked') AND e.publisher_compromised_at IS NULL
      AND (e.content_hash,e.wasm_size_bytes,e.interface_name,e.interface_version,
           e.wit_world,e.abi_contract_hash,e.abi_adapter,e.runtime,e.runtime_version,e.runtime_fingerprint)
        = (d.content_hash,d.wasm_size_bytes,(d.abi->>'package') || '/' || (d.abi->>'interface'),
           d.abi->>'version',d.abi->>'world',d.abi->>'contract_hash',d.abi->>'adapter',
           d.runtime,d.runtime_version,d.runtime_fingerprint);
    IF matched <> expected THEN
        RAISE EXCEPTION 'run evaluator unavailable' USING ERRCODE='42501';
    END IF;

    -- A release is immutable and has exactly one original signing authority.
    -- The UUID alone does not establish caller access to that release.
    SELECT count(*) INTO matched
    FROM jsonb_to_recordset(dependencies) AS d(evaluator_id uuid, evaluator_ref text)
    CROSS JOIN LATERAL (
        SELECT registry_ref FROM %1$I.evaluator_package_releases
        WHERE attempt_id=d.evaluator_id LIMIT 1
    ) r
    WHERE r.registry_ref=d.evaluator_ref;
    IF matched <> expected THEN
        RAISE EXCEPTION 'run evaluator unavailable' USING ERRCODE='42501';
    END IF;
    RETURN NEW;
END
$body$;
$ddl$, current_schema());
END
$install$;

REVOKE ALL ON FUNCTION vigilo_authorize_run_evaluators() FROM PUBLIC;
-- PostgreSQL runs BEFORE triggers alphabetically. Check caller visibility
-- before vigilo_check_run_evaluator_compromise takes privileged locks.
CREATE TRIGGER authorize_run_evaluators BEFORE UPDATE OF accepted_manifest ON run_plans
    FOR EACH ROW WHEN (OLD.accepted_manifest IS NULL AND NEW.accepted_manifest IS NOT NULL)
    EXECUTE FUNCTION vigilo_authorize_run_evaluators();
CREATE TRIGGER recheck_run_evaluators AFTER UPDATE OF accepted_manifest ON run_plans
    FOR EACH ROW WHEN (OLD.accepted_manifest IS NULL AND NEW.accepted_manifest IS NOT NULL)
    EXECUTE FUNCTION vigilo_authorize_run_evaluators();
