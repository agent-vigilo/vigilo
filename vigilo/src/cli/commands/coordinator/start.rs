//! Long-running coordinator mode.
//!
//! Used by `vigilo coordinator start` to run coordinator cycles on a fixed tick
//! until process shutdown. The same coordinator id is reused across cycles, and
//! all durable leasing/finalization behavior is delegated to the shared cycle
//! implementation.

use super::*;
use crate::operations::retention;

/// Starts the long-running coordinator loop.
pub(super) async fn exec(context: Context, config: CoordinatorRuntimeConfig) -> anyhow::Result<()> {
    // One logical coordinator id is reused across loop iterations.
    let coordinator_id = Uuid::now_v7();
    let maintenance = maintenance(context.clone());
    let coordinator = ServiceRunner::new("coordinator")
        .tick_interval(Duration::from_secs(config.tick_seconds))
        .run_loop(move || {
            let context = context.clone();
            let config = config.clone();
            async move { run_coordinator_cycle(context, coordinator_id, &config).await }
        });
    // Shutdown drops in-flight I/O. Uncheckpointed claims expire independently.
    tokio::select! {
        result=coordinator=>result,
        result=maintenance=>result,
    }
}

/// Run independently of orchestration ticks and their database budgets.
async fn maintenance(context: Context) -> anyhow::Result<()> {
    loop {
        let start = tokio::time::Instant::now();
        let delay = match sweep(&context).await {
            Ok(true) => 86400,
            Ok(false) => 300,
            Err(error) => {
                tracing::error!(%error,"storage retention discovery failed");
                300
            }
        };
        tokio::time::sleep_until(start + Duration::from_secs(delay)).await;
    }
}

async fn sweep(context: &Context) -> anyhow::Result<bool> {
    let router = context.dbr().await?;
    let mut aliases = router.serviceable_outbox_database_aliases().await?;
    let control = router.control_database_alias();
    if !aliases.iter().any(|a| a == control) {
        aliases.push(control.to_owned());
    }
    let mut stores = BTreeMap::new();
    let mut healthy = true;
    for owner in [
        context.run_storage_owner(None).await,
        context.registry_storage_owner(None),
    ] {
        let Ok(owner) = owner else {
            // Some deployments have only one owner. Discovery below alerts
            // on any due work lacking an audited binding.
            continue;
        };
        let binding = owner.binding_hash()?;
        if stores.contains_key(&binding) {
            continue;
        }
        match retention::open_transport(&owner).await {
            Ok(store) => {
                stores.insert(binding, store);
            }
            Err(error) => {
                tracing::error!(%error,storage=owner.alias(),"storage retention audit failed");
                healthy = false;
            }
        }
    }
    for alias in aliases {
        let pool = if alias == control {
            router.control().await.cloned()
        } else {
            router.placement(&alias).await
        };
        let result = match pool {
            Ok(pool) => retention::sweep(&pool, &stores).await,
            Err(error) => Err(error),
        };
        match result {
            Ok(complete) => healthy &= complete,
            Err(error) => {
                tracing::error!(%alias, %error, "storage retention pass failed");
                healthy = false;
            }
        }
    }
    Ok(healthy)
}
