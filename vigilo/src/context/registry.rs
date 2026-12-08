//! Prepared evaluator registry cache context.
//!
//! Workers reuse Wasmtime components by artifact hash, immutable WIT contract
//! hash, and host adapter id. Values are weighted by approximate compiled image
//! size. One owned cold load per worker runtime admits bytes before reading
//! and runs compilation on the blocking pool. Waiters share that load across
//! cancellation, while cache hits bypass cold work.

use std::{
    future::Future,
    sync::Arc,
};

use moka::future::Cache;
use tokio::sync::{
    Mutex,
    OnceCell,
    watch,
};
use tracing::debug;

use crate::evaluator_abi::PreparedEvaluator;

type LoadResult<T> = Result<T, Arc<anyhow::Error>>;
type Completion<T> = watch::Receiver<Option<LoadResult<T>>>;

struct ColdLoad<T> {
    key: String,
    completion: Completion<T>,
}

/// The cache and cold-load slot belong to the long-lived worker runtime.
/// A slot covers both the storage read and the blocking compile.
pub(crate) struct Registry<T> {
    ready: Cache<String, T>,
    cold: Mutex<Option<ColdLoad<T>>>,
}

impl<T: Clone + Send + Sync + 'static> Registry<T> {
    fn new(ready: Cache<String, T>) -> Self {
        Self {
            ready,
            cold: Mutex::new(None),
        }
    }

    pub(crate) async fn get(&self, key: &str) -> Option<T> {
        self.ready.get(key).await
    }

    /// Join an in-flight load or wait for admission before reading a different
    /// artifact. The load is owned by the runtime even if its waiters cancel.
    pub(crate) async fn get_or_load<I>(
        self: &Arc<Self>,
        key: String,
        read: impl Future<Output = anyhow::Result<I>> + Send + 'static,
        compile: impl FnOnce(I) -> anyhow::Result<T> + Send + 'static,
    ) -> LoadResult<T>
    where
        I: Send + 'static,
    {
        if let Some(component) = self.get(&key).await {
            return Ok(component);
        }

        loop {
            let mut cold = self.cold.lock().await;
            // A previous owner may have published the component before releasing
            // the slot. Check again before electing a new owner.
            if let Some(component) = self.get(&key).await {
                return Ok(component);
            }
            if let Some(active) = cold.as_ref() {
                // A host can stop its async runtime while retaining this cache.
                // The slot can be reclaimed once every sender has dropped.
                if active.completion.has_changed().is_err() {
                    *cold = None;
                    continue;
                }
                let same_key = active.key == key;
                let completion = active.completion.clone();
                drop(cold);
                let result = Self::wait(completion).await;
                if same_key {
                    return result;
                }
                continue;
            }

            let (finished, completion) = watch::channel(None);
            *cold = Some(ColdLoad {
                key: key.clone(),
                completion: completion.clone(),
            });
            let registry = Arc::clone(self);
            // The supervising task observes read and compile panics and always
            // releases the slot. Neither task is owned by an individual chunk.
            let compiler = finished.clone();
            let load = tokio::spawn(async move {
                let input = read.await?;
                tokio::task::spawn_blocking(move || {
                    // A runtime shutdown can stop the supervisor before a
                    // blocking compile returns. Keep this slot live until then.
                    let _active = compiler;
                    compile(input)
                })
                .await?
            });
            tokio::spawn(async move {
                let result = load
                    .await
                    .map_err(anyhow::Error::from)
                    .and_then(|value| value);
                if let Ok(component) = &result {
                    registry.ready.insert(key, component.clone()).await;
                }
                let mut cold = registry.cold.lock().await;
                *cold = None;
                finished.send_replace(Some(result.map_err(Arc::new)));
            });
            drop(cold);
            return Self::wait(completion).await;
        }
    }

    async fn wait(mut completion: Completion<T>) -> LoadResult<T> {
        let result = completion
            .wait_for(Option::is_some)
            .await
            .map_err(|error| {
                Arc::new(anyhow::Error::new(error).context("evaluator load owner stopped"))
            })?;
        result.as_ref().expect("load completed").clone()
    }
}

pub struct Context {
    pub(crate) cell: OnceCell<Arc<Registry<PreparedEvaluator>>>,
}

impl Context {
    pub async fn get(&self) -> anyhow::Result<&Arc<Registry<PreparedEvaluator>>> {
        self.cell
            .get_or_try_init(|| async {
                debug!("initializing evaluators registry");

                let cache = Cache::builder()
                    .weigher(|_key: &String, evaluator: &PreparedEvaluator| {
                        let size = evaluator.approximate_size();
                        // The weigher returns u32; cap enormous modules at u32::MAX.
                        size.try_into().unwrap_or(u32::MAX)
                    })
                    .max_capacity(512 * 1024 * 1024)
                    .build();

                Ok(Arc::new(Registry::new(cache)))
            })
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::{
        sync::Arc,
        task::Poll,
        time::Duration,
    };

    use moka::future::Cache;
    use tokio::{
        sync::oneshot,
        time::timeout,
    };

    use super::Registry;

    #[tokio::test]
    async fn distinct_misses_wait_before_reading_their_artifact() {
        let registry = Arc::new(Registry::new(Cache::<String, usize>::new(8)));
        let (reading, first_reading) = oneshot::channel();
        let (release, ready) = oneshot::channel();
        let first = tokio::spawn({
            let registry = registry.clone();
            async move {
                registry
                    .get_or_load(
                        "first".into(),
                        async move {
                            reading.send(()).unwrap();
                            ready.await.unwrap();
                            Ok(1)
                        },
                        Ok,
                    )
                    .await
            }
        });
        timeout(Duration::from_secs(5), first_reading)
            .await
            .unwrap()
            .unwrap();

        let mut second = Box::pin(registry.get_or_load("second".into(), async { Ok(2) }, Ok));
        let wait = futures_util::poll!(&mut second);
        release.send(()).unwrap();
        assert_eq!(first.await.unwrap().unwrap(), 1);
        assert!(
            matches!(wait, Poll::Pending),
            "a distinct miss read an artifact before admission"
        );
        assert_eq!(second.await.unwrap(), 2);
    }

    #[tokio::test]
    async fn cancelling_a_waiter_preserves_the_compile_and_warm_progress() {
        let registry = Arc::new(Registry::new(Cache::<String, usize>::new(8)));
        registry
            .get_or_load("warm".into(), async { Ok(7) }, Ok)
            .await
            .unwrap();

        let (compiling, first_compiling) = oneshot::channel();
        let (release, compiled) = std::sync::mpsc::channel();
        let async_thread = std::thread::current().id();
        let first = tokio::spawn({
            let registry = registry.clone();
            async move {
                registry
                    .get_or_load("cold".into(), async { Ok(9) }, move |value| {
                        assert_ne!(std::thread::current().id(), async_thread);
                        compiling.send(()).unwrap();
                        compiled.recv_timeout(Duration::from_secs(5)).unwrap();
                        Ok(value)
                    })
                    .await
            }
        });
        timeout(Duration::from_secs(5), first_compiling)
            .await
            .unwrap()
            .unwrap();
        first.abort();
        assert!(first.await.unwrap_err().is_cancelled());

        let mut same = Box::pin(registry.get_or_load(
            "cold".into(),
            async { panic!("another waiter fetched the same artifact") },
            |_: ()| panic!("another waiter compiled the same artifact"),
        ));
        assert!(futures_util::poll!(&mut same).is_pending());
        let mut distinct = Box::pin(registry.get_or_load("other".into(), async { Ok(3) }, Ok));
        assert!(futures_util::poll!(&mut distinct).is_pending());

        assert_eq!(
            registry
                .get_or_load(
                    "warm".into(),
                    async { panic!("a cached evaluator started a new read") },
                    |_: ()| panic!("a cached evaluator started a new compile")
                )
                .await
                .unwrap(),
            7
        );
        release.send(()).unwrap();
        assert_eq!(
            timeout(Duration::from_secs(5), same)
                .await
                .unwrap()
                .unwrap(),
            9
        );
        assert_eq!(
            timeout(Duration::from_secs(5), distinct)
                .await
                .unwrap()
                .unwrap(),
            3
        );
    }

    #[tokio::test]
    async fn cold_load_failures_release_the_slot_and_can_retry() {
        let registry = Arc::new(Registry::new(Cache::<String, usize>::new(8)));
        let read_error = registry
            .get_or_load(
                "retry".into(),
                async { anyhow::bail!("artifact is unavailable") },
                |_: ()| panic!("failed reads cannot compile"),
            )
            .await
            .unwrap_err();
        assert!(read_error.to_string().contains("artifact is unavailable"));

        let compile_error = registry
            .get_or_load("retry".into(), async { Ok(()) }, |()| {
                anyhow::bail!("component is invalid")
            })
            .await
            .unwrap_err();
        assert!(compile_error.to_string().contains("component is invalid"));

        let panic_error = registry
            .get_or_load("retry".into(), async { Ok(()) }, |()| {
                panic!("compiler failed")
            })
            .await
            .unwrap_err();
        assert!(panic_error.to_string().contains("compiler failed"));

        assert_eq!(
            registry
                .get_or_load("retry".into(), async { Ok(4) }, Ok)
                .await
                .unwrap(),
            4
        );
    }

    #[tokio::test]
    async fn a_stopped_runtime_leaves_admission_owned_by_its_running_compile() {
        let registry = Arc::new(Registry::new(Cache::<String, usize>::new(8)));
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let (compiling, started) = oneshot::channel();
        let (release, blocked) = std::sync::mpsc::channel();
        runtime.spawn({
            let registry = registry.clone();
            async move {
                registry
                    .get_or_load("old".into(), async { Ok(1) }, move |value| {
                        compiling.send(()).unwrap();
                        blocked.recv_timeout(Duration::from_secs(5)).unwrap();
                        Ok(value)
                    })
                    .await
            }
        });
        timeout(Duration::from_secs(5), started)
            .await
            .unwrap()
            .unwrap();
        runtime.shutdown_background();

        let mut next = Box::pin(registry.get_or_load("new".into(), async { Ok(2) }, Ok));
        assert!(futures_util::poll!(&mut next).is_pending());
        release.send(()).unwrap();
        assert_eq!(
            timeout(Duration::from_secs(5), next)
                .await
                .unwrap()
                .unwrap(),
            2
        );
    }
}
