//! Database placement, run-shard, and rebalance administration commands.
//!
//! The public CLI exposes these resources at their ownership boundaries:
//! databases are global, run shards belong to runs, and rebalances span runs.
//! Stored control placements and resolved routes are distinct reads.

use std::num::NonZeroUsize;

use async_trait::async_trait;
use clap::{
    Args,
    Subcommand,
};
use serde_json::{
    Value,
    json,
};
use tracing::info;
use uuid::Uuid;

use super::{
    Executable,
    args::DatabaseOperationTimeoutOptions,
};
use crate::{
    context::Context,
    db::workflows::shard_admin,
    models::{
        database_placement::DatabasePlacement,
        shard_placement::ShardPlacement,
    },
};

const REBALANCE_LEASE_SECONDS: i32 = 300;

#[derive(Debug, Subcommand)]
/// Database placement operations.
pub(crate) enum DatabaseSubCommand {
    /// List database placements
    List,

    /// Register a shard database placement for readiness verification
    #[command(
        override_usage = "vigilo database <ALIAS> register [OPTIONS] --database-url-env <ENV>"
    )]
    Register {
        /// Environment variable containing this placement's database URL
        #[arg(long, value_name = "ENV", value_parser = nonblank)]
        database_url_env: String,

        /// Add the placement even when database_url_env is not set in this process
        #[arg(long, default_value_t = false)]
        defer_env_validation: bool,
    },

    /// Verify and activate a registered shard database placement
    #[command(override_usage = "vigilo database <ALIAS> activate [OPTIONS]")]
    Activate,

    /// Stop new ownership unless an in-flight move targets this placement
    #[command(override_usage = "vigilo database <ALIAS> drain [OPTIONS]")]
    Drain,

    /// Disable a non-control database placement
    ///
    /// The placement must be draining, own no routes, and be no move target.
    #[command(override_usage = "vigilo database <ALIAS> disable [OPTIONS]")]
    Disable,
}

#[derive(Debug, Subcommand)]
/// Bulk shard rebalance operations.
pub(crate) enum RebalanceSubCommand {
    /// Create a persisted rebalance plan
    Plan {
        /// Optional source placement to drain
        #[arg(long, value_parser = nonblank)]
        from: Option<String>,

        /// Target database placement alias
        #[arg(long = "to", alias = "target", value_parser = nonblank)]
        target: String,

        /// Maximum items to include in this plan
        #[arg(long, default_value = "100")]
        max_items: NonZeroUsize,

        /// Build and print the plan without persisting it
        #[arg(long, default_value_t = false)]
        dry_run: bool,
    },

    /// Apply pending items from a persisted rebalance plan
    #[command(override_usage = "vigilo rebalance <OPERATION_ID> apply [OPTIONS]")]
    Apply {
        /// Maximum pending items to apply in this pass
        #[arg(long, default_value = "25")]
        max_items: NonZeroUsize,

        /// Seconds before an interrupted item claim can be recovered
        #[arg(long, env = "VIGILO_REBALANCE_LEASE_SECONDS", default_value_t = REBALANCE_LEASE_SECONDS, value_parser = clap::value_parser!(i32).range(1..=86400))]
        lease_seconds: i32,

        /// Compatibility flag; active work is always protected by the shard write fence
        #[arg(long, default_value_t = false)]
        force: bool,
    },

    /// Verify completed items from a persisted rebalance plan
    #[command(override_usage = "vigilo rebalance <OPERATION_ID> verify [OPTIONS]")]
    Verify {
        /// Maximum completed items to verify in this pass
        #[arg(long, default_value = "25")]
        max_items: NonZeroUsize,
    },

    /// Cancel unapplied items in a persisted rebalance plan
    #[command(override_usage = "vigilo rebalance <OPERATION_ID> cancel [OPTIONS]")]
    Cancel,
}

#[derive(Debug, Args)]
/// Global database placement administration.
#[command(
    after_help = "Use --alias=<ALIAS> for names that match commands or flags. Tip: draining stops new ownership but does not move existing shards. Use `vigilo rebalance` to evacuate the database before disabling it."
)]
pub(crate) struct DatabaseCommand {
    /// Stable placement alias
    #[arg(value_parser = positional_alias)]
    alias: Option<String>,
    /// Select an alias that collides with a command or flag
    #[arg(long="alias", value_name="ALIAS", conflicts_with="alias",value_parser=nonblank)]
    explicit_alias: Option<String>,

    #[command(flatten)]
    pub(crate) database_operation_timeout: DatabaseOperationTimeoutOptions,

    #[command(subcommand)]
    pub(crate) command: DatabaseSubCommand,
}

#[derive(Debug, Subcommand)]
/// Operations on shards owned by one run.
pub(crate) enum RunShardSubCommand {
    #[command(override_usage = "vigilo run <RUN_ID> shard list [OPTIONS]")]
    /// List shard assignments for a run
    List,

    /// Show the resolved route for one run shard
    #[command(override_usage = "vigilo run <RUN_ID> shard <RUN_SHARD> show [OPTIONS]")]
    Show,

    /// Assign an empty or new run shard to a database
    #[command(
        override_usage = "vigilo run <RUN_ID> shard <RUN_SHARD> assign [OPTIONS] --to <TARGET>"
    )]
    Assign {
        /// Target database placement alias
        #[arg(long = "to", value_parser = nonblank)]
        target: String,
    },

    /// Move one run shard to another database
    #[command(
        override_usage = "vigilo run <RUN_ID> shard <RUN_SHARD> move [OPTIONS] --to <TARGET>"
    )]
    Move {
        /// Target database placement alias
        #[arg(long = "to", alias = "alias", value_parser = nonblank)]
        target: String,

        /// Validate and report the move plan without writing data
        #[arg(long, default_value_t = false, conflicts_with = "verify_only")]
        dry_run: bool,

        /// Verify source and target shard rows without copying or switching placement
        #[arg(long, default_value_t = false)]
        verify_only: bool,

        /// Compatibility flag; active work is always protected by the shard write fence
        #[arg(long, default_value_t = false)]
        force: bool,
    },

    /// Restore an in-progress move to its source database
    #[command(
        override_usage = "vigilo run <RUN_ID> shard <RUN_SHARD> abort-move [OPTIONS] --from <SOURCE> --to <TARGET>"
    )]
    AbortMove {
        /// Expected source database placement alias
        #[arg(long = "from", alias = "source", value_parser = nonblank)]
        source: String,

        /// Expected target database placement alias
        #[arg(long = "to", alias = "target", value_parser = nonblank)]
        target: String,
    },
    /// Inspect the stored placement without resolving a route
    #[command(override_usage = "vigilo run <RUN_ID> shard <RUN_SHARD> placement <COMMAND>")]
    Placement {
        #[command(subcommand)]
        command: PlacementCommand,
    },
}

#[derive(Debug, Subcommand)]
pub(crate) enum PlacementCommand {
    /// Read the stored control placement
    #[command(override_usage = "vigilo run <RUN_ID> shard <RUN_SHARD> placement show [OPTIONS]")]
    Show,
}

#[derive(Debug, Args)]
/// Run-shard routing administration.
#[command(
    after_help = "Tip: use `assign` only for an empty or new shard; use `move` when the shard owns data."
)]
pub(crate) struct RunShardCommand {
    /// Logical run shard (0 through 127)
    #[arg(value_parser = clap::value_parser!(i16).range(0..=127))]
    run_shard: Option<i16>,
    #[command(subcommand)]
    pub(crate) command: RunShardSubCommand,
}

#[derive(Debug, Args)]
/// Cross-run shard rebalance administration.
#[command(
    after_help = "Tip: use plan, apply, and verify to evacuate a draining database before disabling it."
)]
pub(crate) struct RebalanceCommand {
    /// UUID of a persisted rebalance plan
    operation_id: Option<Uuid>,
    #[command(subcommand)]
    pub(crate) command: RebalanceSubCommand,
}

fn nonblank(value: &str) -> Result<String, String> {
    if value.trim().is_empty() {
        return Err("expected a nonblank value".into());
    }
    Ok(value.to_owned())
}

fn positional_alias(value: &str) -> Result<String, String> {
    if matches!(
        value,
        "add" | "register" | "activate" | "disable" | "drain" | "list" | "help"
    ) || value.starts_with('-')
    {
        return Err(format!("use --alias={value} to select this database"));
    }
    nonblank(value)
}

impl DatabaseCommand {
    pub(super) fn validate(&self) -> anyhow::Result<()> {
        super::selector(
            self.alias.is_some() || self.explicit_alias.is_some(),
            !matches!(self.command, DatabaseSubCommand::List),
            "database alias",
        )
    }
}

#[async_trait]
impl Executable for DatabaseCommand {
    async fn exec(self, context: Context) -> anyhow::Result<()> {
        exec_database_command(context, self.alias.or(self.explicit_alias), self.command).await
    }
}

impl RunShardCommand {
    pub(super) fn validate(&self) -> anyhow::Result<()> {
        super::selector(
            self.run_shard.is_some(),
            !matches!(self.command, RunShardSubCommand::List),
            "shard number",
        )
    }

    pub(super) async fn exec(self, context: Context, run_id: Uuid) -> anyhow::Result<()> {
        let selected = || {
            self.run_shard
                .ok_or_else(|| anyhow::anyhow!("missing shard number"))
        };
        match self.command {
            RunShardSubCommand::List => exec_shard_list_command(context, run_id).await,
            RunShardSubCommand::Show => exec_route_command(context, run_id, selected()?).await,
            RunShardSubCommand::Placement {
                command: PlacementCommand::Show,
            } => exec_placement_command(context, run_id, selected()?).await,
            RunShardSubCommand::Assign { target } => {
                exec_shard_assign_command(context, run_id, selected()?, target).await
            }
            RunShardSubCommand::Move {
                target,
                dry_run,
                verify_only,
                force,
            } => {
                exec_move_command(
                    context,
                    run_id,
                    selected()?,
                    target,
                    dry_run,
                    verify_only,
                    force,
                )
                .await
            }
            RunShardSubCommand::AbortMove { source, target } => {
                exec_move_abort_command(context, run_id, selected()?, source, target).await
            }
        }
    }
}

impl RebalanceCommand {
    pub(super) fn validate(&self) -> anyhow::Result<()> {
        super::selector(
            self.operation_id.is_some(),
            !matches!(self.command, RebalanceSubCommand::Plan { .. }),
            "rebalance operation UUID",
        )
    }
}

#[async_trait]
impl Executable for RebalanceCommand {
    async fn exec(self, context: Context) -> anyhow::Result<()> {
        exec_rebalance_command(context, self.operation_id, self.command).await
    }
}

async fn exec_database_command(
    context: Context,
    alias: Option<String>,
    command: DatabaseSubCommand,
) -> anyhow::Result<()> {
    let database_router = context.dbr().await?;
    let control_db = database_router.control().await?;
    let out = context.out().await?;

    let selected = || {
        alias
            .as_deref()
            .ok_or_else(|| anyhow::anyhow!("missing database alias"))
    };
    match command {
        DatabaseSubCommand::List => {
            let placements = shard_admin::list_database_placements(control_db).await?;
            out.write_value(&database_list_payload(&placements))?;
        }
        DatabaseSubCommand::Register {
            database_url_env,
            defer_env_validation,
        } => {
            let placement = shard_admin::add_shard_database_placement(
                control_db,
                selected()?,
                &database_url_env,
                defer_env_validation,
            )
            .await?;
            info!(database_alias = %placement.alias, "registered shard database placement");
            out.write_value(&database_registered_payload(
                &placement,
                !defer_env_validation,
            ))?;
        }
        DatabaseSubCommand::Activate => {
            let outcome =
                shard_admin::activate_database_placement(database_router, selected()?).await?;
            info!(
                database_alias = %outcome.placement.alias,
                changed = outcome.changed,
                "activated shard database placement"
            );
            out.write_value(&database_activated_payload(&outcome))?;
        }
        DatabaseSubCommand::Disable => {
            let placement =
                shard_admin::disable_database_placement(database_router, selected()?).await?;
            info!(database_alias = %placement.alias, "disabled database placement");
            out.write_value(&database_disabled_payload(&placement))?;
        }
        DatabaseSubCommand::Drain => {
            let placement =
                shard_admin::drain_database_placement(database_router, selected()?).await?;
            info!(database_alias = %placement.alias, "started draining database placement");
            out.write_value(&database_draining_payload(&placement))?;
        }
    }

    Ok(())
}

async fn exec_move_command(
    context: Context,
    run_id: Uuid,
    run_shard: i16,
    alias: String,
    dry_run: bool,
    verify_only: bool,
    force: bool,
) -> anyhow::Result<()> {
    let database_router = context.dbr().await?;
    let out = context.out().await?;
    let outcome = shard_admin::move_shard_placement(
        database_router,
        run_id,
        run_shard,
        &alias,
        shard_admin::ShardMoveOptions {
            dry_run,
            verify_only,
            force,
        },
    )
    .await?;

    info!(
        run_id = %run_id,
        run_shard,
        source_database_alias = %outcome.source_database_alias,
        target_database_alias = %outcome.target_database_alias,
        moved = outcome.moved,
        "completed shard move workflow"
    );
    out.write_value(&move_payload(&outcome))?;
    Ok(())
}

async fn exec_move_abort_command(
    context: Context,
    run_id: Uuid,
    run_shard: i16,
    source: String,
    target: String,
) -> anyhow::Result<()> {
    let database_router = context.dbr().await?;
    let out = context.out().await?;
    let outcome =
        shard_admin::abort_shard_move(database_router, run_id, run_shard, &source, &target).await?;

    info!(
        run_id = %run_id,
        run_shard,
        source_database_alias = %outcome.source_database_alias,
        target_database_alias = %outcome.target_database_alias,
        aborted = outcome.aborted,
        "completed shard move abort workflow"
    );
    out.write_value(&move_abort_payload(&outcome))?;
    Ok(())
}

async fn exec_route_command(context: Context, run_id: Uuid, run_shard: i16) -> anyhow::Result<()> {
    let database_router = context.dbr().await?;
    let out = context.out().await?;
    let route = shard_admin::inspect_shard_route(database_router, run_id, run_shard).await?;

    info!(
        run_id = %run_id,
        run_shard,
        database_alias = %route.database_alias,
        placement_status = %route.shard_placement_status,
        routing_decision = route.routing_decision,
        "inspected shard route"
    );
    out.write_value(&route_payload(&route))?;
    Ok(())
}

async fn exec_shard_list_command(context: Context, run_id: Uuid) -> anyhow::Result<()> {
    let database_router = context.dbr().await?;
    let control_db = database_router.control().await?;
    let out = context.out().await?;
    let placements = shard_admin::list_shard_placements(control_db, run_id).await?;
    out.write_value(&placement_list_payload(run_id, &placements))?;
    Ok(())
}

async fn exec_shard_assign_command(
    context: Context,
    run_id: Uuid,
    run_shard: i16,
    target: String,
) -> anyhow::Result<()> {
    let database_router = context.dbr().await?;
    let out = context.out().await?;
    let outcome =
        shard_admin::set_shard_placement(database_router, run_id, run_shard, &target).await?;
    info!(
        run_id = %run_id,
        run_shard,
        database_alias = %outcome.placement.database_alias,
        "assigned run shard"
    );
    out.write_value(&shard_assignment_payload(&outcome))?;
    Ok(())
}

async fn exec_placement_command(
    context: Context,
    run_id: Uuid,
    run_shard: i16,
) -> anyhow::Result<()> {
    let database_router = context.dbr().await?;
    let control_db = database_router.control().await?;
    let out = context.out().await?;
    let placement = shard_admin::select_shard_placement(control_db, run_id, run_shard)
        .await?
        .ok_or_else(|| {
            anyhow::anyhow!(
                "shard placement for run {} shard {} was not found",
                run_id,
                run_shard
            )
        })?;
    out.write_value(&placement_show_payload(&placement))?;
    Ok(())
}

async fn exec_rebalance_command(
    context: Context,
    operation_id: Option<Uuid>,
    command: RebalanceSubCommand,
) -> anyhow::Result<()> {
    let database_router = context.dbr().await?;
    let out = context.out().await?;

    match command {
        RebalanceSubCommand::Plan {
            from,
            target,
            max_items,
            dry_run,
        } => {
            let outcome = shard_admin::plan_shard_rebalance(
                database_router,
                shard_admin::ShardRebalancePlanOptions {
                    source_database_alias: from,
                    target_database_alias: target,
                    max_items: max_items.get(),
                    dry_run,
                },
            )
            .await?;
            info!(
                operation_id = ?outcome.operation.as_ref().map(|operation| operation.id),
                planned_item_count = outcome.items.len(),
                dry_run = outcome.dry_run,
                "planned shard rebalance operation"
            );
            out.write_value(&rebalance_plan_payload(&outcome))?;
        }
        RebalanceSubCommand::Apply {
            max_items,
            lease_seconds,
            force,
        } => {
            let operation_id =
                operation_id.ok_or_else(|| anyhow::anyhow!("missing rebalance operation UUID"))?;
            let outcome = shard_admin::apply_shard_rebalance(
                database_router,
                operation_id,
                shard_admin::ShardRebalanceApplyOptions {
                    max_items: max_items.get(),
                    lease_seconds,
                    force,
                },
            )
            .await?;
            info!(
                operation_id = %outcome.operation.id,
                processed_item_count = outcome.processed_items.len(),
                operation_status = %outcome.operation.status,
                "applied shard rebalance operation"
            );
            out.write_value(&rebalance_apply_payload(&outcome))?;
        }
        RebalanceSubCommand::Verify { max_items } => {
            let operation_id =
                operation_id.ok_or_else(|| anyhow::anyhow!("missing rebalance operation UUID"))?;
            let outcome =
                shard_admin::verify_shard_rebalance(database_router, operation_id, max_items.get())
                    .await?;
            info!(
                operation_id = %outcome.operation.id,
                verified_item_count = outcome.items.len(),
                "verified shard rebalance operation"
            );
            out.write_value(&rebalance_verify_payload(&outcome))?;
        }
        RebalanceSubCommand::Cancel => {
            let operation_id =
                operation_id.ok_or_else(|| anyhow::anyhow!("missing rebalance operation UUID"))?;
            let operation =
                shard_admin::cancel_shard_rebalance(database_router, operation_id).await?;
            info!(
                operation_id = %operation.id,
                operation_status = %operation.status,
                "cancelled shard rebalance operation"
            );
            out.write_value(&rebalance_cancel_payload(&operation))?;
        }
    }

    Ok(())
}

fn database_list_payload(placements: &[DatabasePlacement]) -> Value {
    json!({
        "data": {
            "database_placements": placements,
        },
        "meta": {
            "count": placements.len(),
        }
    })
}

fn database_registered_payload(placement: &DatabasePlacement, env_validated: bool) -> Value {
    json!({
        "data": {
            "database_placement": placement,
        },
        "meta": {
            "created": true,
            "env_validated": env_validated,
            "activation_required": true,
        }
    })
}

fn database_activated_payload(outcome: &shard_admin::DatabasePlacementActivationOutcome) -> Value {
    json!({
        "data": {
            "database_placement": &outcome.placement,
        },
        "meta": {
            "changed": outcome.changed,
            "readiness_verified": outcome.readiness_verified,
            "migration_count": outcome.migration_count,
        }
    })
}

fn database_disabled_payload(placement: &DatabasePlacement) -> Value {
    json!({
        "data": {
            "database_placement": placement,
        },
        "meta": {
            "disabled": placement.status == "disabled",
        }
    })
}

fn database_draining_payload(placement: &DatabasePlacement) -> Value {
    json!({
        "data": {
            "database_placement": placement,
        },
        "meta": {
            "draining": placement.status == "draining",
        }
    })
}

fn placement_list_payload(run_id: Uuid, placements: &[ShardPlacement]) -> Value {
    json!({
        "data": {
            "run_id": run_id,
            "shard_placements": placements,
        },
        "meta": {
            "count": placements.len(),
        }
    })
}

fn placement_show_payload(placement: &ShardPlacement) -> Value {
    json!({
        "data": {
            "shard_placement": placement,
        }
    })
}

fn shard_assignment_payload(outcome: &shard_admin::ShardPlacementSetOutcome) -> Value {
    json!({
        "data": {
            "shard_placement": outcome.placement,
        },
        "meta": {
            "changed": outcome.changed,
            "previous_database_alias": outcome.previous_database_alias,
        }
    })
}

fn move_payload(outcome: &shard_admin::ShardMoveOutcome) -> Value {
    json!({
        "data": {
            "run_id": outcome.run_id,
            "run_shard": outcome.run_shard,
            "source_database_alias": outcome.source_database_alias,
            "target_database_alias": outcome.target_database_alias,
            "active_work_count": outcome.active_work_count,
            "placement": outcome.placement,
            "tables": outcome.tables,
        },
        "meta": {
            "dry_run": outcome.dry_run,
            "verify_only": outcome.verify_only,
            "forced": outcome.forced,
            "moved": outcome.moved,
            "verified": outcome.tables.iter().all(|table| table.verified),
        }
    })
}

fn move_abort_payload(outcome: &shard_admin::ShardMoveAbortOutcome) -> Value {
    json!({
        "data": {
            "run_id": outcome.run_id,
            "run_shard": outcome.run_shard,
            "source_database_alias": outcome.source_database_alias,
            "target_database_alias": outcome.target_database_alias,
            "placement": outcome.placement,
        },
        "meta": {
            "aborted": outcome.aborted,
        }
    })
}

fn rebalance_plan_payload(outcome: &shard_admin::ShardRebalancePlanOutcome) -> Value {
    json!({
        "data": {
            "operation": outcome.operation,
            "items": outcome.items,
        },
        "meta": {
            "dry_run": outcome.dry_run,
            "planned_item_count": outcome.items.len(),
            "persisted": outcome.operation.is_some(),
        }
    })
}

fn rebalance_apply_payload(outcome: &shard_admin::ShardRebalanceApplyOutcome) -> Value {
    json!({
        "data": {
            "operation": outcome.operation,
            "items": outcome.processed_items,
        },
        "meta": {
            "processed_item_count": outcome.processed_items.len(),
            "completed_item_count": outcome.operation.completed_item_count,
            "failed_item_count": outcome.operation.failed_item_count,
            "cancelled_item_count": outcome.operation.cancelled_item_count,
        }
    })
}

fn rebalance_verify_payload(outcome: &shard_admin::ShardRebalanceVerifyOutcome) -> Value {
    let verified = outcome.items.iter().all(|item| item.verified);
    json!({
        "data": {
            "operation": outcome.operation,
            "items": outcome.items,
        },
        "meta": {
            "verified": verified,
            "verified_item_count": outcome.items.len(),
        }
    })
}

fn rebalance_cancel_payload(operation: &shard_admin::ShardRebalanceOperation) -> Value {
    json!({
        "data": {
            "operation": operation,
        },
        "meta": {
            "cancelled": operation.status == "cancelled",
        }
    })
}

fn route_payload(route: &shard_admin::ShardRouteInspection) -> Value {
    json!({
        "data": {
            "run_id": route.run_id,
            "run_shard": route.run_shard,
            "database_alias": route.database_alias,
            "shard_placement_status": route.shard_placement_status,
            "move_target_database_alias": route.move_target_database_alias,
            "route_version": route.route_version,
            "database_role": route.database_role,
            "database_status": route.database_status,
            "database_url_env": route.database_url_env,
            "database_url_env_resolved": route.database_url_env_resolved,
            "dispatchable": route.dispatchable,
            "readable": route.readable,
            "routing_decision": route.routing_decision,
            "move_operation_id": route.move_operation_id,
            "move_phase": route.move_phase,
            "move_completed_page_count": route.move_completed_page_count,
            "move_copied_row_count": route.move_copied_row_count,
            "move_copied_byte_count": route.move_copied_byte_count,
        }
    })
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use clap::Parser;

    use super::*;
    use crate::models::{
        database_placement::{
            DATABASE_PLACEMENT_ROLE_SHARD,
            DATABASE_PLACEMENT_STATUS_ACTIVE,
            DATABASE_PLACEMENT_STATUS_DRAINING,
            DATABASE_PLACEMENT_STATUS_PROVISIONING,
        },
        shard_placement::SHARD_PLACEMENT_STATUS_ACTIVE,
    };

    #[derive(Debug, Parser)]
    struct TestCli {
        #[command(subcommand)]
        command: super::super::Command,
    }

    #[test]
    fn directional_flags_preserve_source_target_and_shard() {
        let id = Uuid::now_v7().to_string();
        for flags in [
            ["--from", "west", "--to", "east"],
            ["--source", "west", "--target", "east"],
        ] {
            let cli = TestCli::try_parse_from(
                ["vigilo", "run", &id, "shard", "4", "abort-move"]
                    .into_iter()
                    .chain(flags),
            )
            .unwrap();
            let super::super::Command::Run(run) = cli.command else {
                panic!()
            };
            let super::super::run::SubCommand::Shard(shard) = run.command else {
                panic!()
            };
            assert_eq!(shard.run_shard, Some(4));
            assert!(
                matches!(shard.command, RunShardSubCommand::AbortMove {source,target} if source=="west" && target=="east")
            );
        }
    }

    #[test]
    fn move_preserves_dry_run_and_direction() {
        for flag in ["--alias", "--to"] {
            let cli = TestCli::try_parse_from([
                "vigilo",
                "run",
                &Uuid::now_v7().to_string(),
                "shard",
                "127",
                "move",
                flag,
                "east",
                "--dry-run",
            ])
            .unwrap();
            cli.command.validate().unwrap();
            let super::super::Command::Run(run) = cli.command else {
                panic!()
            };
            let super::super::run::SubCommand::Shard(shard) = run.command else {
                panic!()
            };
            assert_eq!(shard.run_shard, Some(127));
            assert!(
                matches!(shard.command,RunShardSubCommand::Move{target,dry_run:true,verify_only:false,force:false} if target=="east")
            );
        }
    }

    #[test]
    fn plan_preserves_dry_run_and_destination() {
        let cli = TestCli::try_parse_from([
            "vigilo",
            "rebalance",
            "plan",
            "--from",
            "west",
            "--to",
            "east",
            "--max-items",
            "12",
            "--dry-run",
        ])
        .unwrap();
        cli.command.validate().unwrap();
        let super::super::Command::Rebalance(cmd) = cli.command else {
            panic!()
        };
        assert!(
            matches!(cmd.command,RebalanceSubCommand::Plan{from:Some(from),target,max_items,dry_run:true} if max_items.get()==12 && from=="west" && target=="east")
        );
    }

    #[test]
    fn explicit_database_selector_cannot_reverse_an_operation() {
        let cli =
            TestCli::try_parse_from(["vigilo", "database", "--alias=drain", "disable"]).unwrap();
        let super::super::Command::Database(db) = cli.command else {
            panic!()
        };
        assert!(matches!(db.command, DatabaseSubCommand::Disable));
        assert_eq!(db.explicit_alias.as_deref(), Some("drain"));
        assert!(db.alias.is_none());
    }

    #[test]
    fn rebalance_apply_keeps_lease_and_batch_settings() {
        let id = Uuid::now_v7();
        let cli = TestCli::try_parse_from([
            "vigilo",
            "rebalance",
            &id.to_string(),
            "apply",
            "--max-items",
            "4",
            "--lease-seconds",
            "90",
            "--force",
        ])
        .unwrap();
        let super::super::Command::Rebalance(cmd) = cli.command else {
            panic!()
        };
        assert_eq!(cmd.operation_id, Some(id));
        assert!(matches!(
            cmd.command,
            RebalanceSubCommand::Apply {
                max_items,
                lease_seconds: 90,
                force: true
            } if max_items.get() == 4
        ));
    }

    #[test]
    fn database_list_payload_reports_count() {
        let placement = DatabasePlacement {
            alias: "shard_001".to_string(),
            database_url_env: "VIGILO_SHARD_001_DATABASE_URL".to_string(),
            role: DATABASE_PLACEMENT_ROLE_SHARD.to_string(),
            status: DATABASE_PLACEMENT_STATUS_ACTIVE.to_string(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };

        let payload = database_list_payload(&[placement]);

        assert_eq!(payload["meta"]["count"], json!(1));
        assert_eq!(
            payload["data"]["database_placements"][0]["alias"],
            json!("shard_001")
        );
    }

    #[test]
    fn database_registered_payload_requires_activation() {
        let placement = DatabasePlacement {
            alias: "shard_001".to_string(),
            database_url_env: "VIGILO_SHARD_001_DATABASE_URL".to_string(),
            role: DATABASE_PLACEMENT_ROLE_SHARD.to_string(),
            status: DATABASE_PLACEMENT_STATUS_PROVISIONING.to_string(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };

        let payload = database_registered_payload(&placement, true);

        assert_eq!(payload["meta"]["activation_required"], json!(true));
        assert_eq!(
            payload["data"]["database_placement"]["status"],
            json!("provisioning")
        );
    }

    #[test]
    fn database_activated_payload_reports_verified_transition() {
        let outcome = shard_admin::DatabasePlacementActivationOutcome {
            placement: DatabasePlacement {
                alias: "shard_001".to_string(),
                database_url_env: "VIGILO_SHARD_001_DATABASE_URL".to_string(),
                role: DATABASE_PLACEMENT_ROLE_SHARD.to_string(),
                status: DATABASE_PLACEMENT_STATUS_ACTIVE.to_string(),
                created_at: Utc::now(),
                updated_at: Utc::now(),
            },
            changed: true,
            readiness_verified: true,
            migration_count: Some(25),
        };

        let payload = database_activated_payload(&outcome);

        assert_eq!(payload["meta"]["changed"], json!(true));
        assert_eq!(payload["meta"]["readiness_verified"], json!(true));
        assert_eq!(payload["meta"]["migration_count"], json!(25));
    }

    #[test]
    fn database_draining_payload_reports_lifecycle_state() {
        let placement = DatabasePlacement {
            alias: "shard_001".to_string(),
            database_url_env: "VIGILO_SHARD_001_DATABASE_URL".to_string(),
            role: DATABASE_PLACEMENT_ROLE_SHARD.to_string(),
            status: DATABASE_PLACEMENT_STATUS_DRAINING.to_string(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };

        let payload = database_draining_payload(&placement);

        assert_eq!(payload["meta"]["draining"], json!(true));
        assert_eq!(
            payload["data"]["database_placement"]["status"],
            json!("draining")
        );
    }

    #[test]
    fn shard_assignment_payload_reports_previous_alias() {
        let run_id = Uuid::now_v7();
        let placement = ShardPlacement {
            run_id,
            run_shard: 7,
            database_alias: "shard_002".to_string(),
            status: SHARD_PLACEMENT_STATUS_ACTIVE.to_string(),
            move_target_database_alias: None,
            route_version: 1,
            write_epoch: 1,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };
        let outcome = shard_admin::ShardPlacementSetOutcome {
            placement,
            previous_database_alias: Some("shard_001".to_string()),
            changed: true,
        };

        let payload = shard_assignment_payload(&outcome);

        assert_eq!(payload["meta"]["changed"], json!(true));
        assert_eq!(
            payload["meta"]["previous_database_alias"],
            json!("shard_001")
        );
        assert_eq!(
            payload["data"]["shard_placement"]["database_alias"],
            json!("shard_002")
        );
    }

    #[test]
    fn move_payload_reports_verification_state() {
        let run_id = Uuid::now_v7();
        let placement = ShardPlacement {
            run_id,
            run_shard: 4,
            database_alias: "shard_001".to_string(),
            status: SHARD_PLACEMENT_STATUS_ACTIVE.to_string(),
            move_target_database_alias: None,
            route_version: 2,
            write_epoch: 2,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };
        let outcome = shard_admin::ShardMoveOutcome {
            run_id,
            run_shard: 4,
            source_database_alias: "primary".to_string(),
            target_database_alias: "shard_001".to_string(),
            dry_run: false,
            verify_only: false,
            forced: false,
            active_work_count: 0,
            moved: true,
            placement,
            tables: vec![shard_admin::ShardMoveTableReport {
                table: "run_chunks",
                source_row_count: None,
                target_row_count: None,
                copied_row_count: 1,
                source_checksum: None,
                target_checksum: None,
                verification_mode: "checkpoint_and_replay",
                verified: true,
            }],
        };

        let payload = move_payload(&outcome);

        assert_eq!(payload["meta"]["moved"], json!(true));
        assert_eq!(payload["meta"]["verified"], json!(true));
        assert_eq!(payload["data"]["tables"][0]["table"], json!("run_chunks"));
        assert_eq!(
            payload["data"]["tables"][0]["verification_mode"],
            json!("checkpoint_and_replay")
        );
        assert!(payload["data"]["tables"][0]["source_row_count"].is_null());
    }

    #[test]
    fn move_abort_payload_reports_restored_source_route() {
        let run_id = Uuid::now_v7();
        let placement = ShardPlacement {
            run_id,
            run_shard: 4,
            database_alias: "primary".to_string(),
            status: SHARD_PLACEMENT_STATUS_ACTIVE.to_string(),
            move_target_database_alias: None,
            route_version: 4,
            write_epoch: 2,
            created_at: Utc::now(),
            updated_at: Utc::now(),
        };
        let outcome = shard_admin::ShardMoveAbortOutcome {
            run_id,
            run_shard: 4,
            source_database_alias: "primary".to_string(),
            target_database_alias: "shard_001".to_string(),
            aborted: true,
            placement,
        };

        let payload = move_abort_payload(&outcome);

        assert_eq!(payload["meta"]["aborted"], json!(true));
        assert_eq!(
            payload["data"]["placement"]["database_alias"],
            json!("primary")
        );
        assert_eq!(payload["data"]["placement"]["status"], json!("active"));
    }

    #[test]
    fn rebalance_plan_payload_reports_persisted_state() {
        let outcome = shard_admin::ShardRebalancePlanOutcome {
            operation: None,
            dry_run: true,
            items: vec![shard_admin::PlannedShardRebalanceItem {
                run_id: Uuid::now_v7(),
                run_shard: 4,
                source_database_alias: "primary".to_string(),
                target_database_alias: "shard_001".to_string(),
                planned_route_version: 1,
            }],
        };

        let payload = rebalance_plan_payload(&outcome);

        assert_eq!(payload["meta"]["dry_run"], json!(true));
        assert_eq!(payload["meta"]["persisted"], json!(false));
        assert_eq!(payload["meta"]["planned_item_count"], json!(1));
    }

    #[test]
    fn route_payload_excludes_secret_url_value() {
        let run_id = Uuid::now_v7();
        let route = shard_admin::ShardRouteInspection {
            run_id,
            run_shard: 4,
            database_alias: "shard_001".to_string(),
            shard_placement_status: "active".to_string(),
            move_target_database_alias: None,
            route_version: 7,
            database_role: "shard".to_string(),
            database_status: "active".to_string(),
            database_url_env: "VIGILO_SHARD_001_DATABASE_URL".to_string(),
            database_url_env_resolved: true,
            dispatchable: true,
            readable: true,
            routing_decision: "dispatchable",
            move_operation_id: None,
            move_phase: None,
            move_completed_page_count: None,
            move_copied_row_count: None,
            move_copied_byte_count: None,
        };

        let payload = route_payload(&route);

        assert_eq!(payload["data"]["run_id"], json!(run_id));
        assert_eq!(payload["data"]["run_shard"], json!(4));
        assert_eq!(payload["data"]["database_alias"], json!("shard_001"));
        assert_eq!(payload["data"]["route_version"], json!(7));
        assert_eq!(
            payload["data"]["database_url_env"],
            json!("VIGILO_SHARD_001_DATABASE_URL")
        );
        assert!(
            payload
                .to_string()
                .contains("VIGILO_SHARD_001_DATABASE_URL")
        );
        assert!(!payload.to_string().contains("postgres://"));
        assert_eq!(payload["data"]["routing_decision"], json!("dispatchable"));
    }
}
