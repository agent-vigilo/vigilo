-- Both trust paths serialize on the original fingerprint. Keep incident
-- details private even from operators who can see a namespace's grants.
CREATE TABLE evaluator_signing_keys (
    key_id text PRIMARY KEY CHECK (key_id ~ '^[0-9a-f]{64}$'),
    compromised_at timestamptz
);
CREATE TABLE evaluator_signing_key_incidents (
    key_id text PRIMARY KEY REFERENCES evaluator_signing_keys(key_id),
    compromised_at timestamptz NOT NULL,
    recorded_by text NOT NULL,
    reason text NOT NULL CHECK (octet_length(reason) BETWEEN 1 AND 65536 AND reason ~ '[^[:space:]]')
);
ALTER TABLE evaluator_signing_keys ENABLE ROW LEVEL SECURITY;
ALTER TABLE evaluator_signing_key_incidents ENABLE ROW LEVEL SECURITY;
CREATE POLICY visible_grant ON evaluator_signing_keys FOR SELECT USING (
    EXISTS (SELECT FROM evaluator_publisher_keys k WHERE k.key_id=evaluator_signing_keys.key_id)
);
CREATE TRIGGER retain_facts BEFORE UPDATE OR DELETE OR TRUNCATE ON evaluator_signing_key_incidents
    FOR EACH STATEMENT EXECUTE FUNCTION vigilo_reject_record_change();
CREATE TRIGGER retain_keys BEFORE DELETE OR TRUNCATE ON evaluator_signing_keys
    FOR EACH STATEMENT EXECUTE FUNCTION vigilo_reject_record_change();
CREATE TRIGGER retain_status BEFORE UPDATE ON evaluator_signing_keys FOR EACH ROW
    WHEN (OLD.key_id IS DISTINCT FROM NEW.key_id OR OLD.compromised_at IS NOT NULL OR NEW.compromised_at IS NULL)
    EXECUTE FUNCTION vigilo_reject_record_change();

DO $install$
BEGIN
    EXECUTE format($ddl$
-- No namespace role receives this capability implicitly. Lock before reading
-- the result so concurrent retries return the same first incident.
CREATE FUNCTION %1$I.vigilo_contain_signing_key(fingerprint text, incident_reason text)
RETURNS SETOF %1$I.evaluator_signing_key_incidents
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp SET row_security = off AS $body$
DECLARE recorded timestamptz;
BEGIN
    SELECT compromised_at INTO recorded FROM %1$I.evaluator_signing_keys
        WHERE key_id=fingerprint FOR UPDATE;
    IF NOT FOUND THEN RETURN; END IF;
    IF recorded IS NULL THEN
        recorded := clock_timestamp();
        INSERT INTO %1$I.evaluator_signing_key_incidents
            VALUES (fingerprint,recorded,session_user,incident_reason);
        UPDATE %1$I.evaluator_signing_keys SET compromised_at=recorded WHERE key_id=fingerprint;
    END IF;
    RETURN QUERY SELECT * FROM %1$I.evaluator_signing_key_incidents WHERE key_id=fingerprint;
END
$body$;

-- Seed on grant or official proof, including when both use the same key.
CREATE FUNCTION %1$I.vigilo_check_signing_key() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp SET row_security = off AS $body$
DECLARE fingerprint text;
BEGIN
    IF TG_TABLE_NAME='evaluator_package_releases' THEN
        fingerprint := coalesce(NEW.publisher_key_id,NEW.official_signer_id);
    ELSE
        IF TG_TABLE_NAME='evaluator_publisher_keys' THEN
            fingerprint := NEW.key_id;
        ELSE
            fingerprint := NEW.signer_id;
        END IF;
        INSERT INTO %1$I.evaluator_signing_keys (key_id) VALUES (fingerprint) ON CONFLICT DO NOTHING;
    END IF;
    PERFORM FROM %1$I.evaluator_signing_keys WHERE key_id=fingerprint AND compromised_at IS NULL FOR SHARE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'signing key unavailable' USING ERRCODE='VGP02';
    END IF;
    RETURN NEW;
END
$body$;

CREATE OR REPLACE FUNCTION %1$I.vigilo_lock_evaluator_publisher_key(requested_namespace text, requested_key text)
RETURNS bytea LANGUAGE sql VOLATILE SECURITY DEFINER SET search_path = pg_catalog, pg_temp
AS $body$
    SELECT s.public_key_der FROM %1$I.evaluator_publisher_keys k
      JOIN %1$I.evaluator_publisher_signers s USING (owner_id,key_id)
      JOIN %1$I.evaluator_signing_keys f USING (key_id)
     WHERE k.namespace=requested_namespace AND k.key_id=requested_key
       AND k.revoked_at IS NULL AND f.compromised_at IS NULL
     FOR SHARE OF k,f;
$body$;

-- Called only inside existing definer boundaries after version locks.
-- Do not filter compromised rows before locking. A waiter must observe
-- a concurrent incident even when the statement began before its commit.
CREATE FUNCTION %1$I.vigilo_lock_release_signers(ids uuid[]) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $body$
BEGIN
    IF EXISTS (
        WITH locked AS MATERIALIZED (
            SELECT f.compromised_at FROM %1$I.evaluator_signing_keys f
            WHERE f.key_id IN (
                SELECT coalesce(r.publisher_key_id,r.official_signer_id)
                FROM %1$I.evaluator_package_releases r WHERE r.attempt_id=ANY(ids)
            ) ORDER BY f.key_id FOR SHARE
        )
        SELECT FROM locked WHERE compromised_at IS NOT NULL
    ) THEN
        RAISE EXCEPTION 'evaluator signing key compromised' USING ERRCODE='55000';
    END IF;
END
$body$;

CREATE OR REPLACE FUNCTION %1$I.vigilo_check_run_evaluator_compromise() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp SET row_security = off AS $body$
DECLARE ids uuid[];
BEGIN
    SELECT array_agg(evaluator_id) INTO ids
        FROM jsonb_to_recordset(OLD.execution_plan->'evaluators') AS frozen(evaluator_id uuid);
    IF EXISTS (
        WITH locked AS MATERIALIZED (
            SELECT e.publisher_compromised_at FROM %1$I.evaluators e
            WHERE e.id=ANY(ids) ORDER BY e.id FOR SHARE
        )
        SELECT FROM locked WHERE publisher_compromised_at IS NOT NULL
    ) THEN
        RAISE EXCEPTION 'run plan contains an evaluator disabled after publisher key compromise' USING ERRCODE='55000';
    END IF;
    PERFORM %1$I.vigilo_lock_release_signers(ids);
    RETURN NEW;
END
$body$;

CREATE OR REPLACE FUNCTION %1$I.vigilo_lock_case_sources(ids uuid[]) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp SET row_security = off AS $body$
DECLARE n int;
BEGIN
    IF cardinality(ids) NOT BETWEEN 1 AND 64 THEN
        RAISE EXCEPTION 'invalid release count';
    END IF;
    PERFORM e.id FROM %1$I.evaluators e
        WHERE e.id=ANY(ids) AND e.state IN ('active','deprecated','yanked')
        AND e.publisher_compromised_at IS NULL ORDER BY e.id FOR SHARE;
    GET DIAGNOSTICS n=ROW_COUNT;
    IF n<>cardinality(ids) THEN RAISE EXCEPTION 'unavailable case source'; END IF;
    PERFORM %1$I.vigilo_lock_release_signers(ids);
END
$body$;
$ddl$, current_schema());
END
$install$;
REVOKE ALL ON FUNCTION vigilo_contain_signing_key(text,text), vigilo_check_signing_key(),
    vigilo_lock_release_signers(uuid[]) FROM PUBLIC;

CREATE TRIGGER signing_key BEFORE INSERT ON evaluator_publisher_keys
    FOR EACH ROW EXECUTE FUNCTION vigilo_check_signing_key();
CREATE TRIGGER signing_key BEFORE INSERT ON evaluator_official_proofs
    FOR EACH ROW EXECUTE FUNCTION vigilo_check_signing_key();
CREATE TRIGGER signing_key BEFORE INSERT ON evaluator_package_releases
    FOR EACH ROW WHEN (NEW.publisher_key_id IS NOT NULL OR NEW.official_signer_id IS NOT NULL)
    EXECUTE FUNCTION vigilo_check_signing_key();

-- The admission join must never silently skip a signed release.
ALTER TABLE evaluator_publisher_keys ADD FOREIGN KEY (key_id) REFERENCES evaluator_signing_keys(key_id);
ALTER TABLE evaluator_official_proofs ADD FOREIGN KEY (signer_id) REFERENCES evaluator_signing_keys(key_id);
