ALTER TABLE evaluators DROP COLUMN wasm_bytes;

-- Publication inserts the release and its catalog identity in the same
-- transaction. Existing object-backed releases in a fresh schema start empty.
ALTER TABLE evaluator_package_releases
    ADD CONSTRAINT evaluator_package_catalog_identity
    FOREIGN KEY (attempt_id) REFERENCES evaluators(id) DEFERRABLE INITIALLY DEFERRED;

COMMENT ON TABLE evaluators IS
    'Metadata and lifecycle state of immutable evaluator releases. Package objects are stored separately.';
