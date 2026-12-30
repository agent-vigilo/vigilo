-- The privileged check receives only IDs already visible to this caller.
-- A missing or inaccessible release must never be mistaken for a new one.
WITH scope AS MATERIALIZED (
    SELECT x.*, r.attempt_id AS visible
    FROM jsonb_to_recordset($1) AS x(ord int,ns text,n text,v text,pin text,signer text,official boolean,suite boolean)
    LEFT JOIN (evaluator_package_releases r JOIN evaluators e
        ON e.id=r.attempt_id AND e.registry_ref=r.registry_ref
        AND e.state IN ('active','deprecated','yanked') AND e.publisher_compromised_at IS NULL)
      ON r.registry_ref=vigilo_evaluator_reference(x.ns,x.n,x.v)
)
SELECT visible, CASE WHEN NOT official THEN vigilo_evaluator_signer_der(signer) END
FROM scope
WHERE (SELECT vigilo_evaluator_import_allowed(jsonb_agg(s)) FROM scope s)
  AND EXISTS (SELECT FROM evaluator_package_registry WHERE singleton)
  -- Existing immutable releases require read access. For fresh releases
  -- reject missing privileges up front. Row policies still apply at commit.
  AND (visible IS NOT NULL OR (
      has_table_privilege('evaluators','INSERT')
      AND has_table_privilege('evaluator_package_claims','INSERT')
      AND has_table_privilege('evaluator_package_releases','INSERT')
      AND CASE WHEN official THEN
          has_table_privilege('evaluator_official_manifests','INSERT')
          AND has_table_privilege('evaluator_official_proofs','INSERT')
      ELSE has_function_privilege('vigilo_lock_evaluator_publisher_key(text,text)','EXECUTE') END
  ))
  AND (NOT suite OR (
      has_table_privilege('evaluator_suite_pages','SELECT')
      AND (NOT official OR has_function_privilege('vigilo_official_suite(uuid)','EXECUTE'))
      AND (vigilo_suite_stage(visible,official) IS NOT NULL OR (
          has_table_privilege('evaluator_suite_stages','SELECT')
          AND has_table_privilege('evaluator_suite_stages','INSERT')
          AND has_table_privilege('evaluator_suite_pages','INSERT')
          AND has_table_privilege('evaluator_package_claims','INSERT')
          AND (NOT official OR has_table_privilege('evaluator_official_suites','INSERT'))
      ))
  ))
ORDER BY ord
