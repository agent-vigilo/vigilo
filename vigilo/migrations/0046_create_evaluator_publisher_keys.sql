CREATE TABLE evaluator_publisher_keys (
    namespace text NOT NULL CHECK (namespace ~ '^[A-Za-z0-9._-]{1,128}$'),
    key_id text NOT NULL CHECK (key_id ~ '^[0-9a-f]{64}$'),
    public_key_der bytea NOT NULL CHECK (octet_length(public_key_der) BETWEEN 1 AND 4096),
    registered_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    revoked_at timestamptz CHECK (revoked_at >= registered_at),
    PRIMARY KEY (namespace, key_id)
);

ALTER TABLE evaluator_publisher_keys ENABLE ROW LEVEL SECURITY;

COMMENT ON TABLE evaluator_publisher_keys IS
    'Namespace-scoped ML-DSA-87 publisher verification keys. Revoked keys remain available for audit.';
