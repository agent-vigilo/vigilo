-- Manifest bytes are content-addressed. An authenticated statement also
-- depends on the actual signing key. Retain the first signature per pair.
ALTER TABLE evaluator_official_manifests DROP COLUMN signature;
CREATE TABLE evaluator_official_proofs (
    manifest_digest text NOT NULL REFERENCES evaluator_official_manifests(digest),
    signer_id text NOT NULL CHECK (signer_id ~ '^[0-9a-f]{64}$'),
    signature bytea NOT NULL CHECK (octet_length(signature) BETWEEN 1 AND 8192),
    PRIMARY KEY (manifest_digest, signer_id)
);
CREATE TRIGGER retain_facts BEFORE UPDATE OR DELETE OR TRUNCATE ON evaluator_official_proofs
    FOR EACH STATEMENT EXECUTE FUNCTION vigilo_reject_record_change();

-- Replace the publisher-only pin requirement from 0062. The exclusive
-- authority constraint from 0047 continues to apply.
ALTER TABLE evaluator_package_releases
    DROP CONSTRAINT evaluator_package_releases_check1,
    ADD COLUMN official_signer_id text,
    ADD FOREIGN KEY (official_manifest_digest, official_signer_id)
        REFERENCES evaluator_official_proofs(manifest_digest, signer_id) MATCH FULL,
    ADD CONSTRAINT evaluator_release_publication_id
        CHECK ((publisher_key_id IS NOT NULL OR official_manifest_digest IS NOT NULL)
               = (publication_id IS NOT NULL));
