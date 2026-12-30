-- A scoped SELECT cannot distinguish a free key from a hidden collision.
-- Compare caller-visible attempts with the full registry in the same snapshot.
-- Return one decision for the set. No ownership data, locks or reservations.
DO $install$
BEGIN
    EXECUTE format($ddl$
CREATE FUNCTION %1$I.vigilo_evaluator_import_allowed(batch jsonb)
RETURNS boolean LANGUAGE plpgsql STABLE STRICT SECURITY DEFINER
SET search_path = pg_catalog, pg_temp SET row_security = off AS $body$
BEGIN
    IF jsonb_typeof(batch) <> 'array' OR jsonb_array_length(batch) NOT BETWEEN 1 AND 256
        OR pg_column_size(batch) > 8388608 THEN
        RETURN false;
    END IF;
    RETURN (
        WITH requested AS (
            SELECT x.*, %1$I.vigilo_evaluator_reference(ns,n,v) COLLATE "C" AS ref
            FROM jsonb_to_recordset(batch) AS x(ns text,n text,v text,pin text,
                signer text,official boolean,visible uuid)
        ), checked AS (
            SELECT q.*, k.owner_id, k.revoked_at, f.compromised_at,
                r.attempt_id, i.attempt_id AS pinned, e.id AS catalog_id,
                b.first_attempt_id AS bound,
                count(*) OVER (PARTITION BY k.owner_id,q.n,q.v) AS owner_versions
            FROM requested q
            LEFT JOIN %1$I.evaluator_publisher_keys k
                ON NOT q.official AND k.namespace=q.ns AND k.key_id=q.signer
            LEFT JOIN %1$I.evaluator_signing_keys f ON f.key_id=q.signer
            LEFT JOIN %1$I.evaluator_publisher_versions b
                ON ((k.owner_id::text || '/' || q.n || ':' || q.v) COLLATE "C")
                 = ((b.owner_id::text || '/' || b.name || ':' || b.version) COLLATE "C")
            LEFT JOIN %1$I.evaluator_package_releases r ON r.registry_ref=q.ref
            LEFT JOIN %1$I.evaluator_package_releases i ON i.publication_id=q.pin
            LEFT JOIN %1$I.evaluators e ON e.registry_ref=q.ref
        )
        SELECT bool_and((
            compromised_at IS NULL
            AND visible IS NOT DISTINCT FROM attempt_id
            AND visible IS NOT DISTINCT FROM pinned
            AND visible IS NOT DISTINCT FROM catalog_id
            AND (CASE WHEN official THEN ns='vigilo'
                 ELSE owner_id IS NOT NULL AND owner_versions=1
                  AND (visible IS NOT NULL OR revoked_at IS NULL)
                  AND visible IS NOT DISTINCT FROM bound END)
        ) IS TRUE) FROM checked
    );
END
$body$;
$ddl$, current_schema());
END
$install$;
REVOKE ALL ON FUNCTION vigilo_evaluator_import_allowed(jsonb) FROM PUBLIC;
