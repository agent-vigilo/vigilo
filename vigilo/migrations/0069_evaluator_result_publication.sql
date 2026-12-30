-- Execution shards retain the verified identity without a registry join.
-- The publication is part of the immutable result, never its retry key.
ALTER TABLE evaluator_results
    ADD COLUMN publication_id text NOT NULL
    CONSTRAINT evaluator_result_publication_id CHECK (
        octet_length(publication_id) = 67
        AND publication_id COLLATE "C" ~ '^v1:[0-9a-f]{64}$'
    );

COMMENT ON COLUMN evaluator_results.publication_id IS
    'Canonical publication ID of the frozen dependency selected for this binding.';
