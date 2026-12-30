-- Full evaluator references can exceed a B-tree entry even on an otherwise
-- empty page. Hash exclusion rechecks exact text equality in PostgreSQL.
-- Only the immutable publication ID crosses registries.
CREATE FUNCTION vigilo_evaluator_reference(ns text, n text, v text)
RETURNS text LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
RETURN ns || '/' || n || ':' || v;

-- Admission checks SemVer. The database enforces unambiguous separators,
-- the alphabet used for ordering, and the byte budget even on direct writes.
CREATE FUNCTION vigilo_valid_reference(ns text, n text, v text)
RETURNS boolean LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
RETURN octet_length(ns) + octet_length(n) + octet_length(v) <= 4094
    AND ns COLLATE "C" ~ '^[a-zA-Z0-9._-]{1,128}$'
    AND n COLLATE "C" ~ '^[a-zA-Z0-9_-]+$'
    AND v COLLATE "C" ~ '^[a-zA-Z0-9.+-]+$';

-- '!' sorts below every name character. '~' sorts above every translated
-- version character so a longer version comes first even for prefix ties.
CREATE FUNCTION vigilo_evaluator_order(n text, v text)
RETURNS text LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
RETURN n || '!' || translate(v,
    '+-.0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz',
    reverse('+-.0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz')) || '~';

CREATE TABLE evaluator_order_groups (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    namespace text COLLATE "C" NOT NULL,
    head text COLLATE "C" NOT NULL,
    UNIQUE(namespace,head)
);
ALTER TABLE evaluator_order_groups ENABLE ROW LEVEL SECURITY;
CREATE TRIGGER retain_facts BEFORE UPDATE OR DELETE OR TRUNCATE ON evaluator_order_groups
    FOR EACH STATEMENT EXECUTE FUNCTION vigilo_reject_record_change();

DROP INDEX idx_evaluators_namespace_name;
DROP INDEX evaluator_visible_versions;
ALTER TABLE evaluators
    DROP CONSTRAINT uq_evaluators_namespace_name_version,
    ADD CHECK (vigilo_valid_reference(namespace,name,version)),
    ADD COLUMN registry_ref text COLLATE "C" GENERATED ALWAYS AS
        (vigilo_evaluator_reference(namespace,name,version)) STORED,
    ADD COLUMN order_head text COLLATE "C" GENERATED ALWAYS AS
        (left(vigilo_evaluator_order(name,version),2048)) STORED,
    ADD COLUMN order_tail text COLLATE "C" GENERATED ALWAYS AS
        (substr(vigilo_evaluator_order(name,version),2049)) STORED,
    ADD COLUMN order_group bigint REFERENCES evaluator_order_groups(id),
    ADD CHECK ((order_group IS NULL) = (order_tail = '')),
    ADD CONSTRAINT evaluator_reference EXCLUDE USING hash (registry_ref WITH =);

CREATE INDEX evaluator_short_order ON evaluators(namespace,order_head)
    WHERE state <> 'removed' AND order_group IS NULL;
CREATE INDEX evaluator_long_heads ON evaluators(namespace,order_head) INCLUDE (order_group)
    WHERE state <> 'removed' AND order_group IS NOT NULL;
CREATE INDEX evaluator_long_tails ON evaluators(order_group,order_tail)
    WHERE state <> 'removed' AND order_group IS NOT NULL;
CREATE INDEX evaluator_by_name ON evaluators USING hash (name) WHERE state <> 'removed';

ALTER TABLE evaluator_package_releases
    DROP CONSTRAINT evaluator_package_releases_pkey,
    ADD CHECK (vigilo_valid_reference(namespace,name,version)),
    ADD COLUMN registry_ref text COLLATE "C" GENERATED ALWAYS AS
        (vigilo_evaluator_reference(namespace,name,version)) STORED,
    ADD CONSTRAINT release_reference EXCLUDE USING hash (registry_ref WITH =);

-- A name and version must fit at least a one-byte namespace.
ALTER TABLE evaluator_publisher_versions
    DROP CONSTRAINT evaluator_publisher_versions_pkey,
    ADD CHECK (vigilo_valid_reference('x',name,version)),
    ADD CONSTRAINT publisher_version EXCLUDE USING hash
        (((owner_id::text || '/' || name || ':' || version) COLLATE "C") WITH =);

DO $install$
BEGIN
    EXECUTE format($ddl$
-- Only long keys need a private group. A losing insert re-reads the winner
-- in a fresh command. Never rewrite an existing group to retrieve its ID.
CREATE FUNCTION %1$I.vigilo_assign_evaluator_group() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $body$
DECLARE
    prefix text;
BEGIN
    IF NEW.order_group IS NOT NULL OR NOT %1$I.vigilo_valid_reference(NEW.namespace,NEW.name,NEW.version) THEN
        RAISE EXCEPTION 'invalid evaluator key' USING ERRCODE='23514';
    END IF;
    prefix := left(%1$I.vigilo_evaluator_order(NEW.name,NEW.version),2048);
    INSERT INTO %1$I.evaluator_order_groups(namespace,head) VALUES(NEW.namespace,prefix)
        ON CONFLICT (namespace,head) DO NOTHING RETURNING id INTO NEW.order_group;
    IF NOT FOUND THEN
        SELECT id INTO STRICT NEW.order_group FROM %1$I.evaluator_order_groups
         WHERE namespace=NEW.namespace AND head=prefix;
    END IF;
    RETURN NEW;
END
$body$;

-- The release is inserted before its catalog row. The existing deferred
-- UUID foreign key enforces existence. Check the exact identity as well.
CREATE FUNCTION %1$I.vigilo_check_release_reference() RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $body$
BEGIN
    IF NOT EXISTS (SELECT FROM %1$I.evaluators
                    WHERE id=NEW.attempt_id AND registry_ref=NEW.registry_ref) THEN
        RAISE EXCEPTION 'release and evaluator identities differ' USING ERRCODE='23503';
    END IF;
    RETURN NULL;
END
$body$;

-- Only a successfully inserted release can claim a version. A concurrent
-- alias cannot bind different content to the same owner and version.
CREATE OR REPLACE FUNCTION %1$I.vigilo_bind_publisher_version() RETURNS trigger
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
    ON CONFLICT ON CONSTRAINT publisher_version DO NOTHING;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'publisher version already bound to another publication' USING ERRCODE = 'VGP01';
    END IF;
    RETURN NULL;
END;
$function$;
$ddl$, current_schema());
END
$install$;

REVOKE ALL ON FUNCTION vigilo_assign_evaluator_group(),vigilo_check_release_reference() FROM PUBLIC;
CREATE TRIGGER assign_evaluator_group BEFORE INSERT ON evaluators FOR EACH ROW
    WHEN (NEW.order_group IS NOT NULL OR octet_length(NEW.name)+octet_length(NEW.version)>2046)
    EXECUTE FUNCTION vigilo_assign_evaluator_group();
CREATE TRIGGER retain_order_group BEFORE UPDATE OF order_group ON evaluators
    FOR EACH ROW EXECUTE FUNCTION vigilo_reject_record_change();
CREATE CONSTRAINT TRIGGER check_release_reference AFTER INSERT ON evaluator_package_releases
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION vigilo_check_release_reference();
