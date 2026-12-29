-- The first signer establishes a registry-local owner. Signers are permanent,
-- so an owner survives retirement of every namespace grant.
CREATE TABLE evaluator_publisher_signers (
    key_id text PRIMARY KEY CHECK (key_id ~ '^[0-9a-f]{64}$'),
    owner_id uuid NOT NULL DEFAULT gen_random_uuid() CHECK (owner_id <> '00000000-0000-0000-0000-000000000000'),
    public_key_der bytea NOT NULL CHECK (octet_length(public_key_der) BETWEEN 1 AND 4096),
    UNIQUE (owner_id, key_id)
);

DROP TRIGGER retain_facts ON evaluator_publisher_keys;
ALTER TABLE evaluator_publisher_keys
    DROP COLUMN public_key_der,
    ADD COLUMN owner_id uuid NOT NULL,
    ADD FOREIGN KEY (owner_id,key_id) REFERENCES evaluator_publisher_signers(owner_id,key_id);

CREATE INDEX idx_publisher_active_grants ON evaluator_publisher_keys(key_id)
    WHERE revoked_at IS NULL;

CREATE TRIGGER retain_facts BEFORE UPDATE ON evaluator_publisher_keys FOR EACH ROW
WHEN ((OLD.namespace,OLD.key_id,OLD.owner_id,OLD.registered_at)
      IS DISTINCT FROM (NEW.namespace,NEW.key_id,NEW.owner_id,NEW.registered_at)
      OR (OLD.revoked_at IS NOT NULL AND OLD.revoked_at IS DISTINCT FROM NEW.revoked_at))
EXECUTE FUNCTION vigilo_reject_record_change();

ALTER TABLE evaluator_package_releases
    ADD COLUMN publication_id text CHECK (publication_id ~ '^v1:[0-9a-f]{64}$'),
    ADD CHECK ((publisher_key_id IS NULL) = (publication_id IS NULL));

CREATE TABLE evaluator_publisher_versions (
    owner_id uuid NOT NULL,
    name text NOT NULL,
    version text NOT NULL,
    publication_id text NOT NULL,
    key_id text NOT NULL,
    archive_blake3 text NOT NULL CHECK (archive_blake3 ~ '^[0-9a-f]{64}$'),
    first_attempt_id uuid NOT NULL REFERENCES evaluator_package_releases(attempt_id),
    PRIMARY KEY (owner_id,name,version),
    FOREIGN KEY (owner_id,key_id) REFERENCES evaluator_publisher_signers(owner_id,key_id)
);

ALTER TABLE evaluator_publisher_signers ENABLE ROW LEVEL SECURITY;
ALTER TABLE evaluator_publisher_versions ENABLE ROW LEVEL SECURITY;
CREATE TRIGGER retain_facts BEFORE UPDATE OR DELETE OR TRUNCATE ON evaluator_publisher_signers
    FOR EACH STATEMENT EXECUTE FUNCTION vigilo_reject_record_change();
CREATE TRIGGER retain_facts BEFORE UPDATE OR DELETE OR TRUNCATE ON evaluator_publisher_versions
    FOR EACH STATEMENT EXECUTE FUNCTION vigilo_reject_record_change();

-- Keep signer material and cross-namespace claims private to the control plane.
DO $install$
DECLARE
    installation_schema text := current_schema();
BEGIN
    EXECUTE format($definition$
CREATE OR REPLACE FUNCTION %1$I.vigilo_lock_evaluator_publisher_key(requested_namespace text, requested_key text)
RETURNS bytea
LANGUAGE sql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
    SELECT s.public_key_der
      FROM %1$I.evaluator_publisher_keys k
      JOIN %1$I.evaluator_publisher_signers s USING (owner_id,key_id)
     WHERE k.namespace = requested_namespace AND k.key_id = requested_key
       AND k.revoked_at IS NULL
     FOR SHARE OF k;
$function$;

-- Only a successfully inserted release can claim a version. A concurrent
-- alias waits on that version alone, then checks the committed winner.
CREATE FUNCTION %1$I.vigilo_bind_publisher_version() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
DECLARE
    publisher uuid;
    archive_digest text := NEW.descriptor #>> '{archive,blake3}';
BEGIN
    SELECT owner_id INTO STRICT publisher FROM %1$I.evaluator_publisher_keys
     WHERE namespace = NEW.namespace AND key_id = NEW.publisher_key_id
       AND revoked_at IS NULL FOR SHARE;

    INSERT INTO %1$I.evaluator_publisher_versions
        (owner_id,name,version,publication_id,key_id,archive_blake3,first_attempt_id)
    VALUES (publisher,NEW.name,NEW.version,NEW.publication_id,NEW.publisher_key_id,archive_digest,NEW.attempt_id)
    ON CONFLICT (owner_id,name,version) DO NOTHING;
    IF NOT FOUND AND NOT EXISTS (
        SELECT FROM %1$I.evaluator_publisher_versions
         WHERE owner_id = publisher AND name = NEW.name AND version = NEW.version
           AND publication_id = NEW.publication_id AND key_id = NEW.publisher_key_id
           AND archive_blake3 = archive_digest
    ) THEN
        RAISE EXCEPTION 'publisher version already bound to another publication' USING ERRCODE = 'VGP01';
    END IF;
    RETURN NULL;
END;
$function$;
$definition$, installation_schema);
END;
$install$;

REVOKE ALL ON FUNCTION vigilo_bind_publisher_version() FROM PUBLIC;
CREATE TRIGGER bind_publisher_version AFTER INSERT ON evaluator_package_releases
    FOR EACH ROW WHEN (NEW.publisher_key_id IS NOT NULL)
    EXECUTE FUNCTION vigilo_bind_publisher_version();
