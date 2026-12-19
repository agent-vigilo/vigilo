CREATE TABLE shard_placements (
    tenant_id UUID NOT NULL DEFAULT NULLIF(current_setting('vigilo.tenant_id', true), '')::uuid,
    run_id UUID NOT NULL,
    run_shard SMALLINT NOT NULL CHECK (run_shard >= 0 AND run_shard < 128),
    database_alias TEXT NOT NULL REFERENCES database_placements(alias),
    status TEXT NOT NULL CHECK (status IN ('active', 'copying', 'draining', 'moving')),
    move_target_database_alias TEXT REFERENCES database_placements(alias),
    route_version BIGINT NOT NULL DEFAULT 1 CHECK (route_version > 0),
    write_epoch BIGINT NOT NULL DEFAULT 1 CHECK (write_epoch > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT pk_shard_placements PRIMARY KEY (run_id, run_shard),
    CONSTRAINT ck_shard_placements_move_target_lifecycle CHECK (
        (status = 'active' AND move_target_database_alias IS NULL)
        OR (
            status IN ('copying', 'draining', 'moving')
            AND move_target_database_alias IS NOT NULL
            AND move_target_database_alias <> database_alias
        )
    ),
    CONSTRAINT fk_shard_placements_owner FOREIGN KEY (tenant_id, run_id) REFERENCES runs(tenant_id, id) ON DELETE RESTRICT
);

CREATE INDEX idx_shard_placements_database_alias_status
    ON shard_placements(database_alias, status);

CREATE INDEX idx_shard_placements_inflight_move_target
    ON shard_placements(move_target_database_alias)
    WHERE status IN ('copying', 'draining', 'moving');

COMMENT ON TABLE shard_placements IS
    'Routing catalog for a run logical shard. Each row maps one run_id and run_shard pair to a database placement alias.';

COMMENT ON COLUMN shard_placements.run_id IS
    'Run whose logical shard is routed by this placement row.';

COMMENT ON COLUMN shard_placements.run_shard IS
    'Logical shard number for this run. Values are constrained to the 128 shard range used by run_chunks and execution tables.';

COMMENT ON COLUMN shard_placements.database_alias IS
    'Database placement alias that owns this run shard.';

COMMENT ON COLUMN shard_placements.status IS
    'Shard placement lifecycle. Active and copying are dispatchable, draining rejects new work while admitted work finishes, and moving freezes the source for final replay and activation.';

COMMENT ON COLUMN shard_placements.move_target_database_alias IS
    'Reserved target while a shard is copying, draining, or moving. Database drain and disable reject this incoming reference; move activation or abort clears it.';

COMMENT ON CONSTRAINT ck_shard_placements_move_target_lifecycle ON shard_placements IS
    'Active routes cannot retain a move target. Copying, draining, and moving routes require a target distinct from the current owner.';

COMMENT ON COLUMN shard_placements.route_version IS
    'Monotonic fencing token incremented whenever the route alias or lifecycle changes. Cached routes are valid only while alias, status, and route_version still match control metadata.';

COMMENT ON COLUMN shard_placements.write_epoch IS
    'Monotonic execution ownership generation. It changes only when local write ownership is closed, transferred, or restored.';

COMMENT ON INDEX idx_shard_placements_database_alias_status IS
    'Lookup index for routing and administrative scans grouped by database placement and dispatchability status.';

COMMENT ON INDEX idx_shard_placements_inflight_move_target IS
    'Lookup index used to prevent draining or disabling a database placement while an in-flight shard move targets it.';

-- Restricted scheduler read; aggregate/configuration output only.
DO $install$
DECLARE installation_schema TEXT := current_schema();
BEGIN
    EXECUTE format($definition$
CREATE FUNCTION %1$I.vigilo_execution_aliases()
RETURNS TABLE(alias text)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
SELECT DISTINCT dp.alias
        FROM %1$I.database_placements dp
        JOIN %1$I.shard_placements sp
          ON sp.database_alias = dp.alias
        WHERE dp.status IN ('active', 'draining')
          AND dp.role IN ('shard', 'control_and_shard')
        ORDER BY dp.alias
$function$;
$definition$, installation_schema);
    EXECUTE format('REVOKE ALL ON FUNCTION %I.vigilo_execution_aliases() FROM PUBLIC', installation_schema);
END;
$install$;

-- Restricted scheduler read; aggregate/configuration output only.
DO $install$
DECLARE installation_schema TEXT := current_schema();
BEGIN
    EXECUTE format($definition$
CREATE FUNCTION %1$I.vigilo_unserviceable_routes()
RETURNS bigint
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $function$
SELECT COUNT(*)::bigint
        FROM %1$I.shard_placements sp
        JOIN %1$I.database_placements dp
          ON dp.alias = sp.database_alias
        WHERE dp.status NOT IN ('active', 'draining')
$function$;
$definition$, installation_schema);
    EXECUTE format('REVOKE ALL ON FUNCTION %I.vigilo_unserviceable_routes() FROM PUBLIC', installation_schema);
END;
$install$;
