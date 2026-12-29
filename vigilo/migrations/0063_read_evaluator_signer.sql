-- Read only the immutable public key for a known fingerprint. This exposes
-- neither ownership nor namespace grants and cannot authorize fresh releases.
DO $install$
DECLARE
    installation_schema text := current_schema();
BEGIN
    EXECUTE format($definition$
CREATE FUNCTION %1$I.vigilo_evaluator_signer_der(fingerprint text)
RETURNS bytea
LANGUAGE sql STABLE STRICT SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
    SELECT public_key_der FROM %1$I.evaluator_publisher_signers WHERE key_id = fingerprint;
$function$;
$definition$, installation_schema);
END;
$install$;
REVOKE ALL ON FUNCTION vigilo_evaluator_signer_der(text) FROM PUBLIC;
