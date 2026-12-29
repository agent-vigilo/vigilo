-- Install from the dev Compose PostgreSQL socket after the standard migrations.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;
SELECT pg_catalog.pg_advisory_xact_lock(387725062);

DO $dev$
BEGIN
    IF session_user <> 'postgres' OR pg_catalog.inet_client_addr() IS NOT NULL
       OR pg_catalog.current_database() <> 'agent_vigilo' THEN
        RAISE EXCEPTION 'bootstrap provisioning requires the dev PostgreSQL socket';
    END IF;
    IF to_regclass('public.evaluator_publisher_signers') IS NULL
       OR to_regclass('public.evaluator_publisher_keys') IS NULL
       OR to_regprocedure('public.vigilo_lock_evaluator_publisher_key(text,text)') IS NULL THEN
        RAISE EXCEPTION 'run local database setup before provisioning bootstrap';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'vigilo_local_bootstrap') THEN
        CREATE ROLE vigilo_local_bootstrap LOGIN NOINHERIT PASSWORD NULL;
    END IF;
    IF EXISTS (
        SELECT FROM pg_catalog.pg_authid r WHERE r.rolname = 'vigilo_local_bootstrap'
          AND (r.rolsuper OR r.rolbypassrls OR r.rolcreaterole OR r.rolcreatedb OR r.rolreplication
               OR r.rolinherit OR NOT r.rolcanlogin OR r.rolpassword IS NOT NULL
               OR EXISTS (SELECT FROM pg_catalog.pg_auth_members m WHERE m.member = r.oid))
    ) THEN
        RAISE EXCEPTION 'bootstrap login must be a dedicated passwordless peer role';
    END IF;
END;
$dev$;

CREATE SCHEMA IF NOT EXISTS vigilo_dev_bootstrap;
REVOKE ALL ON SCHEMA vigilo_dev_bootstrap FROM PUBLIC;
GRANT USAGE ON SCHEMA vigilo_dev_bootstrap, public TO vigilo_local_bootstrap;
GRANT SELECT ON public.evaluator_package_registry, public.evaluators TO vigilo_local_bootstrap;
GRANT INSERT ON public.evaluators, public.evaluator_package_claims TO vigilo_local_bootstrap;
GRANT SELECT (attempt_id) ON public.evaluator_package_claims TO vigilo_local_bootstrap;
GRANT SELECT, INSERT ON public.evaluator_package_releases TO vigilo_local_bootstrap;
GRANT EXECUTE ON FUNCTION public.vigilo_lock_evaluator_publisher_key(text,text),
    public.vigilo_evaluator_signer_der(text) TO vigilo_local_bootstrap;

DROP POLICY IF EXISTS dev_bootstrap_claim ON public.evaluator_package_claims;
CREATE POLICY dev_bootstrap_claim ON public.evaluator_package_claims FOR INSERT
    TO vigilo_local_bootstrap WITH CHECK (published AND tenant_id IS NULL AND actor_id IS NULL);
-- The registry's explicit ON CONFLICT target also checks SELECT visibility.
DROP POLICY IF EXISTS dev_bootstrap_claim_lookup ON public.evaluator_package_claims;
CREATE POLICY dev_bootstrap_claim_lookup ON public.evaluator_package_claims FOR SELECT
    TO vigilo_local_bootstrap USING (published AND tenant_id IS NULL AND actor_id IS NULL);
DROP POLICY IF EXISTS dev_bootstrap_release ON public.evaluator_package_releases;
CREATE POLICY dev_bootstrap_release ON public.evaluator_package_releases
    TO vigilo_local_bootstrap USING (namespace = 'local')
    WITH CHECK (namespace = 'local' AND tenant_id IS NULL
                AND publisher_key_id IS NOT NULL AND official_manifest_digest IS NULL);

-- Staging binds the supplied key to the claim even if session settings change
-- before the deferred trigger checks and retires the key.
CREATE TABLE IF NOT EXISTS vigilo_dev_bootstrap.staged_keys (
    attempt_id uuid PRIMARY KEY REFERENCES public.evaluator_package_claims(attempt_id) ON DELETE CASCADE,
    key_id text NOT NULL
);
REVOKE ALL ON TABLE vigilo_dev_bootstrap.staged_keys FROM PUBLIC, vigilo_local_bootstrap;

-- The client supplies the public key and fingerprint in startup options.
-- The publisher verifier checks the fingerprint against the registered DER.
CREATE OR REPLACE FUNCTION vigilo_dev_bootstrap.stage_key() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $dev$
DECLARE
    der bytea;
    fingerprint text := current_setting('vigilo_dev_bootstrap.key_id', true);
BEGIN
    IF inet_client_addr() IS NOT NULL THEN
        RAISE EXCEPTION 'bootstrap publication requires the dev PostgreSQL socket';
    END IF;
    IF length(current_setting('vigilo_dev_bootstrap.public_key', true)) NOT BETWEEN 2 AND 8192
       OR nullif(current_setting('vigilo_dev_bootstrap.public_key', true), '') IS NULL THEN
        RAISE EXCEPTION 'missing bootstrap publisher key';
    END IF;
    IF fingerprint IS NULL OR fingerprint !~ '^[0-9a-f]{64}$' THEN
        RAISE EXCEPTION 'invalid bootstrap publisher key ID';
    END IF;
    der := decode(current_setting('vigilo_dev_bootstrap.public_key'), 'hex');
    WITH signer AS (
        INSERT INTO public.evaluator_publisher_signers(key_id,public_key_der)
        VALUES (fingerprint, der) RETURNING key_id,owner_id
    )
    INSERT INTO public.evaluator_publisher_keys(namespace,key_id,owner_id)
    SELECT 'local',key_id,owner_id FROM signer;
    INSERT INTO vigilo_dev_bootstrap.staged_keys(attempt_id,key_id)
    VALUES (NEW.attempt_id, fingerprint);
    RETURN NEW;
END;
$dev$;

CREATE OR REPLACE FUNCTION vigilo_dev_bootstrap.guard_evaluator() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $dev$
BEGIN
    IF NEW.namespace <> 'local' OR NOT EXISTS (
        SELECT FROM public.evaluator_package_releases r
        WHERE r.attempt_id = NEW.id AND (r.namespace,r.name,r.version) = (NEW.namespace,NEW.name,NEW.version)
    ) THEN
        RAISE EXCEPTION 'bootstrap can only publish a local registry evaluator';
    END IF;
    RETURN NEW;
END;
$dev$;

-- A claim by itself cannot commit. Require the complete release and revoke its
-- signer before the publication becomes visible to other connections.
CREATE OR REPLACE FUNCTION vigilo_dev_bootstrap.retire_key() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $dev$
DECLARE fingerprint text;
BEGIN
    DELETE FROM vigilo_dev_bootstrap.staged_keys
    WHERE attempt_id = NEW.attempt_id
    RETURNING key_id INTO fingerprint;
    UPDATE public.evaluator_publisher_keys k SET revoked_at = clock_timestamp()
    WHERE k.namespace = 'local' AND k.key_id = fingerprint AND k.revoked_at IS NULL
      AND EXISTS (
          SELECT FROM public.evaluator_package_releases r JOIN public.evaluators e ON e.id=r.attempt_id
          WHERE r.attempt_id = NEW.attempt_id AND r.namespace='local' AND r.publisher_key_id = k.key_id
            AND (r.namespace,r.name,r.version) = (e.namespace,e.name,e.version)
      );
    IF NOT FOUND THEN
        RAISE EXCEPTION 'incomplete bootstrap publication';
    END IF;
    RETURN NEW;
END;
$dev$;

REVOKE ALL ON FUNCTION vigilo_dev_bootstrap.stage_key(), vigilo_dev_bootstrap.guard_evaluator(),
    vigilo_dev_bootstrap.retire_key() FROM PUBLIC;
DROP TRIGGER IF EXISTS dev_bootstrap_stage_key ON public.evaluator_package_claims;
CREATE TRIGGER dev_bootstrap_stage_key AFTER INSERT ON public.evaluator_package_claims
    FOR EACH ROW WHEN (session_user = 'vigilo_local_bootstrap')
    EXECUTE FUNCTION vigilo_dev_bootstrap.stage_key();
DROP TRIGGER IF EXISTS dev_bootstrap_guard_evaluator ON public.evaluators;
CREATE TRIGGER dev_bootstrap_guard_evaluator BEFORE INSERT ON public.evaluators
    FOR EACH ROW WHEN (session_user = 'vigilo_local_bootstrap')
    EXECUTE FUNCTION vigilo_dev_bootstrap.guard_evaluator();
DROP TRIGGER IF EXISTS dev_bootstrap_retire_key ON public.evaluator_package_claims;
CREATE CONSTRAINT TRIGGER dev_bootstrap_retire_key AFTER INSERT ON public.evaluator_package_claims
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (session_user = 'vigilo_local_bootstrap')
    EXECUTE FUNCTION vigilo_dev_bootstrap.retire_key();

CREATE OR REPLACE FUNCTION vigilo_dev_bootstrap.ready() RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog, pg_temp AS $dev$
    SELECT session_user = 'vigilo_local_bootstrap' AND inet_client_addr() IS NULL
       AND count(*) = 3
    FROM pg_trigger WHERE tgenabled = 'O' AND NOT tgisinternal AND (
        (tgrelid = 'public.evaluator_package_claims'::regclass AND tgname IN ('dev_bootstrap_stage_key','dev_bootstrap_retire_key'))
        OR (tgrelid = 'public.evaluators'::regclass AND tgname = 'dev_bootstrap_guard_evaluator')
    );
$dev$;
REVOKE ALL ON FUNCTION vigilo_dev_bootstrap.ready() FROM PUBLIC;
GRANT EXECUTE ON FUNCTION vigilo_dev_bootstrap.ready() TO vigilo_local_bootstrap;
COMMIT;
