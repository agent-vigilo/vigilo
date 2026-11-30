//! Helpers for long-running async services.
//!
//! Coordinator and worker start commands use [`ServiceRunner`] to run a loop or
//! task until process shutdown, apply cooperative cancellation, and enforce a
//! bounded shutdown timeout. Service-specific work should be passed in as async
//! closures; this module should stay generic and avoid runtime-domain state.

use std::{
    future::Future,
    pin::Pin,
    time::Duration,
};

use anyhow::Context;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{
    error,
    info,
    warn,
};

/// Fluent runtime helper for long-running services.
///
/// Loop-style service usage (no explicit shutdown hook):
///
/// ```ignore
/// use std::time::Duration;
///
/// ServiceRunner::new("worker")
///     .shutdown_timeout(Duration::from_secs(55))
///     .tick_interval(Duration::from_secs(5))
///     .run_loop(|| async {
///         // Process one unit of work per tick.
///         process_one_job().await
///     })
///     .await
/// ```
///
/// Task-style service usage (with optional shutdown hook):
///
/// ```ignore
/// use std::time::Duration;
/// use tokio_util::sync::CancellationToken;
///
/// ServiceRunner::new("worker")
///     .shutdown_timeout(Duration::from_secs(55))
///     .on_shutdown(|| async {
///         // Best-effort cleanup after cancellation is requested.
///         release_current_job().await?;
///         flush_metrics().await?;
///         Ok(())
///     })
///     .run(|shutdown: CancellationToken| async move {
///         while !shutdown.is_cancelled() {
///             process_one_job().await?;
///         }
///
///         Ok(())
///     })
///     .await
/// ```
#[derive(Debug)]
pub struct ServiceRunner<ShutdownHook = NoShutdownHook> {
    service_name: &'static str,
    shutdown_timeout: Duration,
    tick_interval: Option<Duration>,
    shutdown_hook: ShutdownHook,
}

/// Marker hook used when no explicit shutdown callback is configured.
#[derive(Clone, Copy, Debug, Default)]
pub struct NoShutdownHook;

pub(crate) trait ShutdownCallback {
    fn call(self) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>>;
}

impl ShutdownCallback for NoShutdownHook {
    fn call(self) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>> {
        Box::pin(async { Ok(()) })
    }
}

impl<F, Fut> ShutdownCallback for F
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
{
    fn call(self) -> Pin<Box<dyn Future<Output = anyhow::Result<()>> + Send>> {
        Box::pin(self())
    }
}

impl ServiceRunner<NoShutdownHook> {
    /// Creates a runner with a default shutdown timeout of 30 seconds.
    pub fn new(service_name: &'static str) -> Self {
        Self {
            service_name,
            shutdown_timeout: Duration::from_secs(30),
            tick_interval: None,
            shutdown_hook: NoShutdownHook,
        }
    }

    /// Registers an optional hook that runs after cancellation is requested.
    ///
    /// The hook runs only after the runtime receives a shutdown signal and
    /// cancels the service token.
    ///
    /// ```ignore
    /// ServiceRunner::new("coordinator")
    ///     .on_shutdown(|| async {
    ///         persist_checkpoint().await?;
    ///         Ok(())
    ///     });
    /// ```
    #[allow(dead_code)]
    pub fn on_shutdown<Hook, HookFut>(self, shutdown_hook: Hook) -> ServiceRunner<Hook>
    where
        Hook: FnOnce() -> HookFut,
        HookFut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        ServiceRunner {
            service_name: self.service_name,
            shutdown_timeout: self.shutdown_timeout,
            tick_interval: self.tick_interval,
            shutdown_hook,
        }
    }
}

impl<ShutdownHook> ServiceRunner<ShutdownHook>
where
    ShutdownHook: ShutdownCallback,
{
    /// Sets the maximum time to wait for cooperative shutdown before aborting.
    #[allow(dead_code)]
    pub fn shutdown_timeout(mut self, shutdown_timeout: Duration) -> Self {
        self.shutdown_timeout = shutdown_timeout;
        self
    }

    /// Optionally throttles loop ticks to avoid hot-loop thrashing.
    ///
    /// Missed ticks are skipped to prevent burst execution after delays.
    pub fn tick_interval(mut self, interval: Duration) -> Self {
        self.tick_interval = Some(interval);
        self
    }

    /// Runs a service loop until process shutdown is requested.
    ///
    /// ```ignore
    /// use std::time::Duration;
    ///
    /// ServiceRunner::new("coordinator")
    ///     .tick_interval(Duration::from_secs(5))
    ///     .run_loop(|| async {
    ///         run_one_coordinator_cycle().await
    ///     })
    ///     .await?;
    ///
    /// # Ok::<(), anyhow::Error>(())
    /// ```
    pub async fn run_loop<Tick, TickFut>(self, mut tick: Tick) -> anyhow::Result<()>
    where
        Tick: FnMut() -> TickFut + Send + 'static,
        TickFut: Future<Output = anyhow::Result<()>> + Send,
    {
        let service_name = self.service_name;
        let tick_interval = self.tick_interval;

        self.run(move |shutdown| async move {
            let mut interval = tick_interval.map(tokio::time::interval);

            if let Some(interval) = &mut interval {
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            }

            loop {
                if let Some(interval) = &mut interval {
                    tokio::select! {
                        _ = shutdown.cancelled() => {
                            info!(service = service_name, "service stopping");
                            return Ok(());
                        }

                        _ = interval.tick() => {
                            tick().await?;
                        }
                    }
                } else {
                    tokio::select! {
                        _ = shutdown.cancelled() => {
                            info!(service = service_name, "service stopping");
                            return Ok(());
                        }

                        result = tick() => {
                            result?;
                        }
                    }
                }
            }
        })
        .await
    }

    /// Runs a long-lived service task and coordinates graceful shutdown.
    ///
    /// ```ignore
    /// use tokio_util::sync::CancellationToken;
    ///
    /// ServiceRunner::new("worker")
    ///     .run(|shutdown: CancellationToken| async move {
    ///         while !shutdown.is_cancelled() {
    ///             process_one_job().await?;
    ///         }
    ///
    ///         Ok(())
    ///     })
    ///     .await?;
    ///
    /// # Ok::<(), anyhow::Error>(())
    /// ```
    pub async fn run<Run, RunFut>(self, run: Run) -> anyhow::Result<()>
    where
        Run: FnOnce(CancellationToken) -> RunFut,
        RunFut: Future<Output = anyhow::Result<()>> + Send + 'static,
    {
        let shutdown = CancellationToken::new();

        info!(service = self.service_name, "service started");

        let mut service_task = tokio::spawn(run(shutdown.clone()));

        tokio::select! {
            join_result = &mut service_task => {
                let result = join_result
                    .with_context(|| format!("{} task panicked or was cancelled", self.service_name))?;

                match result {
                    Ok(()) => {
                        warn!(
                            service = self.service_name,
                            "service exited normally without shutdown signal"
                        );

                        anyhow::bail!("{} exited unexpectedly", self.service_name);
                    }

                    Err(err) => {
                        error!(
                            service = self.service_name,
                            error = ?err,
                            "service failed"
                        );

                        Err(err)
                    }
                }
            }

            _ = shutdown_signal() => {
                info!(service = self.service_name, "shutdown signal received");

                shutdown.cancel();
                // run caller-provided cleanup after cancellation is requested so
                // dependencies (queues, db pools, telemetry) can drain/flush first
                self.shutdown_hook.call().await?;

                info!(
                    service = self.service_name,
                    timeout_secs = self.shutdown_timeout.as_secs(),
                    "waiting for service task to stop"
                );

                wait_for_service_stop(self.service_name, &mut service_task, self.shutdown_timeout).await?;

                info!(service = self.service_name, "service shutdown complete");

                Ok(())
            }
        }
    }
}

/// Waits for the service task to stop and aborts it if timeout is reached.
async fn wait_for_service_stop(
    service_name: &'static str,
    service_task: &mut JoinHandle<anyhow::Result<()>>,
    timeout: Duration,
) -> anyhow::Result<()> {
    // wait only up to `timeout` for a cooperative shutdown. if the task keeps
    // running, force-stop it with `abort` so process shutdown can continue
    match tokio::time::timeout(timeout, &mut *service_task).await {
        Ok(join_result) => {
            join_result
                .with_context(|| format!("{service_name} task panicked or was cancelled"))??;

            Ok(())
        }

        Err(_) => {
            service_task.abort();
            anyhow::bail!("{service_name} did not stop within {:?}", timeout);
        }
    }
}

/// Resolves when a process termination signal is observed.
///
/// On Unix this waits for Ctrl-C or SIGTERM. On non-Unix platforms this waits
/// only for Ctrl-C.
pub(crate) async fn shutdown_signal() {
    // ctrl-C is always supported and is the cross-platform shutdown trigger
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl-C handler");
    };

    #[cfg(unix)]
    // On Unix, also listen for SIGTERM (common in containers/process managers).
    let terminate = async {
        tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("failed to install SIGTERM handler")
            .recv()
            .await;
    };

    #[cfg(not(unix))]
    // keep select! shape consistent when SIGTERM is unavailable
    let terminate = std::future::pending::<()>();

    // resolve once either shutdown trigger fires
    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}

#[cfg(test)]
mod tests {
    use std::{
        future,
        sync::{
            Arc,
            atomic::{
                AtomicUsize,
                Ordering,
            },
        },
    };

    use super::*;

    #[tokio::test]
    async fn runner_reports_an_unexpected_normal_exit() {
        let err = ServiceRunner::new("test-service")
            .run(|_| async { Ok(()) })
            .await
            .unwrap_err();

        assert_eq!(err.to_string(), "test-service exited unexpectedly");
    }

    #[tokio::test]
    async fn runner_preserves_service_failures() {
        let err = ServiceRunner::new("test-service")
            .run(|_| async { anyhow::bail!("tick failed") })
            .await
            .unwrap_err();

        assert_eq!(err.to_string(), "tick failed");
    }

    #[tokio::test]
    async fn runner_adds_service_context_to_task_panics() {
        let err = ServiceRunner::new("test-service")
            .run(|_| async { panic!("service panic") })
            .await
            .unwrap_err();

        assert!(
            err.to_string()
                .contains("test-service task panicked or was cancelled")
        );
    }

    #[tokio::test]
    async fn unthrottled_loop_stops_after_a_tick_failure() {
        let calls = Arc::new(AtomicUsize::new(0));
        let tick_calls = Arc::clone(&calls);

        let err = ServiceRunner::new("test-loop")
            .run_loop(move || {
                tick_calls.fetch_add(1, Ordering::SeqCst);
                async { anyhow::bail!("loop failed") }
            })
            .await
            .unwrap_err();

        assert_eq!(err.to_string(), "loop failed");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn throttled_loop_runs_its_first_tick_immediately() {
        let calls = Arc::new(AtomicUsize::new(0));
        let tick_calls = Arc::clone(&calls);

        let err = ServiceRunner::new("test-loop")
            .tick_interval(Duration::from_secs(60))
            .run_loop(move || {
                tick_calls.fetch_add(1, Ordering::SeqCst);
                async { anyhow::bail!("loop failed") }
            })
            .await
            .unwrap_err();

        assert_eq!(err.to_string(), "loop failed");
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn service_stop_wait_accepts_cooperative_completion() {
        let mut task = tokio::spawn(async { Ok(()) });

        wait_for_service_stop("test-service", &mut task, Duration::from_secs(1))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn service_stop_wait_preserves_cleanup_failures() {
        let mut task = tokio::spawn(async { anyhow::bail!("cleanup failed") });

        let err = wait_for_service_stop("test-service", &mut task, Duration::from_secs(1))
            .await
            .unwrap_err();

        assert_eq!(err.to_string(), "cleanup failed");
    }

    #[tokio::test]
    async fn service_stop_wait_aborts_a_task_after_timeout() {
        let mut task = tokio::spawn(async {
            future::pending::<()>().await;
            Ok(())
        });

        let err = wait_for_service_stop("test-service", &mut task, Duration::ZERO)
            .await
            .unwrap_err();

        assert_eq!(err.to_string(), "test-service did not stop within 0ns");
        assert!(task.await.unwrap_err().is_cancelled());
    }

    #[tokio::test]
    async fn runner_builders_preserve_configuration_and_callback() {
        let calls = Arc::new(AtomicUsize::new(0));
        let hook_calls = Arc::clone(&calls);
        let runner = ServiceRunner::new("test-service")
            .shutdown_timeout(Duration::from_secs(7))
            .tick_interval(Duration::from_secs(3))
            .on_shutdown(move || async move {
                hook_calls.fetch_add(1, Ordering::SeqCst);
                Ok(())
            });

        assert_eq!(runner.service_name, "test-service");
        assert_eq!(runner.shutdown_timeout, Duration::from_secs(7));
        assert_eq!(runner.tick_interval, Some(Duration::from_secs(3)));
        runner.shutdown_hook.call().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn default_shutdown_callback_is_a_noop() {
        NoShutdownHook.call().await.unwrap();
    }
}
