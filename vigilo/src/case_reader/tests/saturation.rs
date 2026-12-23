//! Hold verified asset reads at the transport boundary. Each wave must fill the
//! tightest budget, then release every reservation for the next wave.
use std::sync::atomic::{
    AtomicUsize,
    Ordering::SeqCst,
};

use tokio::sync::Semaphore;

use super::*;

pub(super) struct Gate {
    pub(super) resources: Arc<Resources>,
    entered: Semaphore,
    release: Semaphore,
    active: AtomicUsize,
    peak: AtomicUsize,
    delay: Duration,
    cases: usize,
}
struct Active<'a>(&'a AtomicUsize);
impl Drop for Active<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, SeqCst);
    }
}
impl Gate {
    pub(super) async fn enter(&self) {
        let n = self.active.fetch_add(1, SeqCst) + 1;
        let _guard = Active(&self.active);
        self.peak.fetch_max(n, SeqCst);
        self.entered.add_permits(1);
        self.release.acquire().await.unwrap().forget();
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
    }
    async fn wave(
        &self,
        assets: &media::Pinned,
        peak: usize,
        files: usize,
        abort: bool,
    ) -> Result<()> {
        let token = CancellationToken::new();
        let selection: &[(&str, &str)] = if files == 1 {
            &[("input", "sample"), ("expected", "answer")]
        } else {
            &[
                ("input", "a"),
                ("input", "b"),
                ("input", "c"),
                ("input", "d"),
            ]
        };
        let reads = self.cases * files;
        let read = || async {
            let prepared = assets.prepare(selection, &token).await?;
            drop(prepared);
            Ok::<_, anyhow::Error>(())
        };
        let batch = futures_util::future::join_all((0..self.cases).map(|_| read()));
        let controller = async {
            self.entered
                .acquire_many(peak as u32)
                .await
                .unwrap()
                .forget();
            if abort {
                token.cancel()
            } else {
                self.release.add_permits(reads)
            }
        };
        let (results, ()) = tokio::time::timeout(Duration::from_secs(45), async {
            tokio::join!(biased; batch,controller)
        })
        .await?;
        for result in results {
            if abort {
                assert!(result.unwrap_err().to_string().contains("cancelled"))
            } else {
                result?;
            }
        }
        assert_eq!(self.active.load(SeqCst), 0);
        assert_eq!(self.peak.swap(0, SeqCst), peak);
        assert_eq!(
            self.entered.available_permits(),
            if abort { 0 } else { reads - peak }
        );
        self.entered.forget_permits(reads);
        assert_eq!(self.release.available_permits(), 0);
        Ok(())
    }
}

#[tokio::test]
async fn saturated_reads_cancel_and_refill() -> Result<()> {
    let measure = std::env::var_os("VIGILO_E2E_ASSET_SATURATION").is_some();
    let size = if measure { 16 << 20 } else { 1 << 20 };
    let data = vec![7; size];
    for (attempts, transfers, spool, staging, ms, files) in [
        (1, 4, 8, 8, 0, 1),
        (8, 1, 8, 8, 0, 1),
        (4, 4, 8, 8, 0, 1),
        (8, 8, 8, 8, 0, 1),
        (8, 8, 2, 8, 0, 1),
        (8, 8, 8, 1, 0, 1),
        (8, 1, 8, 8, 40, 1),
        (8, 4, 8, 8, 40, 1),
        (8, 8, 8, 8, 40, 1),
        // One whole case fits, but staging holds just one file. The next
        // file must never wait on a transfer charge held by its own attempt.
        (8, 4, 4, 1, 0, 4),
        // Queue a seventeenth case behind the process-wide attempt ceiling.
        (16, 64, 64, 16, 0, 1),
    ] {
        let peak = attempts.min(transfers).min(spool / files).min(staging);
        let gate = Arc::new(Gate {
            resources: Resources::new(transfers, (staging * size) as u32, 256 << 10)?,
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            delay: Duration::from_millis(ms),
            cases: if attempts == 16 { 17 } else { 8 },
        });
        let mut limits = FormatLimits::default();
        limits.assets.max_file_bytes = size as u64;
        limits.assets.max_case_bytes = files.max(2) as u64 * size as u64;
        let budgets = media::Limits {
            max_media_attempts: attempts,
            spool_bytes: (spool * size) as u32,
            ..Default::default()
        };
        budgets.validate(limits.assets)?;
        let mut f = Fixture::build(
            1,
            0,
            limits,
            Memory(Default::default(), Default::default(), Some(gate.clone())),
            Some(pinned::Version {
                run: Uuid::from_u128(10),
                version: Uuid::from_u128(11),
                payload: if files == 1 {
                    pinned::Payload::Shared(&data)
                } else {
                    pinned::Payload::FourFiles(size)
                },
            }),
        )
        .await;
        f.reader.cache.as_mut().unwrap().cache = Arc::new(ReadCache::new(budgets));
        let assets = pinned::pinned(&f).await?;
        gate.wave(&assets, peak, files, true).await?;
        gate.wave(&assets, peak, files, false).await?;
        if measure {
            let mut times = vec![];
            for _ in 0..3 {
                let start = std::time::Instant::now();
                gate.wave(&assets, peak, files, false).await?;
                times.push(start.elapsed().as_millis());
            }
            println!(
                "asset_pressure={}",
                json!({"cases":gate.cases,"files":files,"attempts":attempts,"transfers":transfers,"spool_files":spool,"staging_files":staging,"delay_ms":ms,"peak":peak,"elapsed_ms":times})
            );
        }
    }
    Ok(())
}
