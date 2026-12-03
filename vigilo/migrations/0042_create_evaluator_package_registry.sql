CREATE TABLE evaluator_package_registry (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    id uuid NOT NULL DEFAULT gen_random_uuid()
);

INSERT INTO evaluator_package_registry DEFAULT VALUES;

-- Competing publication and cleanup claims serialize on the same attempt ID.
CREATE TABLE evaluator_package_claims (
    attempt_id uuid PRIMARY KEY,
    published boolean NOT NULL,
    tenant_id uuid,
    actor_id uuid,
    CHECK ((tenant_id IS NULL) = (actor_id IS NULL))
);

CREATE TABLE evaluator_package_releases (
    namespace text NOT NULL,
    name text NOT NULL,
    version text NOT NULL,
    attempt_id uuid NOT NULL UNIQUE REFERENCES evaluator_package_claims(attempt_id),
    tenant_id uuid,
    fingerprint text NOT NULL CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
    descriptor jsonb NOT NULL,
    PRIMARY KEY (namespace, name, version)
);

ALTER TABLE evaluator_package_claims ENABLE ROW LEVEL SECURITY;
ALTER TABLE evaluator_package_releases ENABLE ROW LEVEL SECURITY;
