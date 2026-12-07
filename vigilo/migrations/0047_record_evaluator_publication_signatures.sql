CREATE TABLE evaluator_official_manifests (
    digest text PRIMARY KEY CHECK (digest ~ '^[0-9a-f]{64}$'),
    manifest bytea NOT NULL CHECK (octet_length(manifest) BETWEEN 1 AND 4194304),
    signature bytea NOT NULL CHECK (octet_length(signature) BETWEEN 1 AND 8192)
);

ALTER TABLE evaluator_package_releases
    ADD COLUMN publisher_key_id text,
    ADD COLUMN official_manifest_digest text REFERENCES evaluator_official_manifests(digest),
    ADD FOREIGN KEY (namespace, publisher_key_id)
        REFERENCES evaluator_publisher_keys(namespace, key_id),
    ADD CHECK (publisher_key_id IS NULL OR official_manifest_digest IS NULL);

CREATE INDEX idx_evaluator_package_releases_publisher
    ON evaluator_package_releases(namespace, publisher_key_id)
    WHERE publisher_key_id IS NOT NULL;

-- A publisher can lock an active public key without key-management privileges.
DO $install$
DECLARE
    installation_schema text := current_schema();
BEGIN
    EXECUTE format($definition$
CREATE FUNCTION %1$I.vigilo_lock_evaluator_publisher_key(requested_namespace text, requested_key text)
RETURNS bytea
LANGUAGE sql VOLATILE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
    SELECT k.public_key_der
      FROM %1$I.evaluator_publisher_keys k
     WHERE k.namespace = requested_namespace AND k.key_id = requested_key
       AND k.revoked_at IS NULL
     FOR SHARE;
$function$;
$definition$, installation_schema);
    EXECUTE format('REVOKE ALL ON FUNCTION %I.vigilo_lock_evaluator_publisher_key(text,text) FROM PUBLIC', installation_schema);
END;
$install$;
