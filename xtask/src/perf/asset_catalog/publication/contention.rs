//! Measure two publishers sharing a dataset on disposable PostgreSQL and
//! Ceph. Storage keys use upload generations, independent of publication
//! order. A losing writer reloads the winning catalog and only uploads
//! remaining misses. Replay and a bounded storage audit verify every trial.

mod ledger;

use std::{
    sync::mpsc,
    thread,
    time::Duration,
};

use ledger::Outcome;
use postgres::{
    Client,
    NoTls,
};

use super::*;

const SIZE: usize = 4096;
const COUNT: usize = 128;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    Sequential,
    Race,
    Interrupted,
    Expired,
}

impl Mode {
    fn budget(self) -> (i64, [i64; 3]) {
        // Two reservations, two successful decisions and two head changes.
        // Failures add one reservation, fencing and cleanup transitions.
        match self {
            Self::Sequential => (4, [4, 4, 0]),
            Self::Race | Self::Interrupted => (8, [5, 7, 0]),
            Self::Expired => (10, [5, 8, 0]),
        }
    }
}

/// A and B both retain the first page and replace the second. The first
/// 32 replacements match, so the second successful upload needs half a pack.
struct Input {
    bytes: Vec<Vec<u8>>,
    keys: Vec<Hash>,
    request: Hash,
}
impl Input {
    fn new(writer: usize) -> Self {
        let bytes: Vec<_> = (0..COUNT)
            .map(|i| {
                let id = if writer == 2 && i >= 96 { i + COUNT } else { i };
                source(id, writer != 0 && i >= 64, SIZE)
            })
            .collect();
        let keys: Vec<_> = bytes.iter().map(|b| *blake3::hash(b).as_bytes()).collect();
        let request = *blake3::hash(keys.as_flattened()).as_bytes();
        Self {
            bytes,
            keys,
            request,
        }
    }
}

struct Staged {
    generation: i64,
    base: i64,
    request: Hash,
    root: Vec<u8>,
    binding: Vec<u8>,
}

struct Fixture<'a> {
    reader: &'a Reader,
    scope: &'a str,
    inputs: &'a [Input; 3],
}

impl Fixture<'_> {
    fn remote(&self, generation: i64) -> Remote<'_> {
        Remote {
            reader: self.reader,
            scope: self.scope,
            version: generation,
        }
    }

    fn stage(
        &self,
        db: &mut Client,
        generation: i64,
        writer: usize,
        interrupt: bool,
        io: &mut Io,
    ) -> Result<Option<Staged>> {
        let input = &self.inputs[writer];
        let (base, root, prior) =
            ledger::reserve(db, self.scope, generation, writer as i32, &input.request)?
                .context("refused upload reservation")?;
        let remote = self.remote(generation);
        let mut catalog = Index::load(&remote, &root, &input.keys, true, true, io)?;
        let new: Vec<_> = input
            .keys
            .iter()
            .zip(&input.bytes)
            .filter(|(key, _)| !catalog.known.contains_key(*key))
            .map(|(key, data)| (*key, data.clone()))
            .collect();
        ensure!(
            new.len()
                == match base {
                    0 => 128,
                    1 => 64,
                    2 => 32,
                    _ => anyhow::bail!("unexpected publication base"),
                },
            "incorrect reuse"
        );
        let added = index::upload(&remote, &new, SIZE, io)?;
        if interrupt {
            return Ok(None);
        }
        let root = catalog.append(&remote, added, io)?;
        let rows = input
            .keys
            .iter()
            .map(|key| catalog.known.get(key).cloned().context("missing member"))
            .collect::<Result<Vec<_>>>()?;
        let binding = index::bind(&remote, &prior, &rows, io)?;
        Ok(Some(Staged {
            generation,
            base,
            request: input.request,
            root,
            binding,
        }))
    }

    fn publish(&self, db: &mut Client, generation: i64, writer: usize, io: &mut Io) -> Result<()> {
        let staged = self
            .stage(db, generation, writer, false, io)?
            .context("unexpected interruption")?;
        ensure!(
            ledger::commit(db, self.scope, &staged)? == Outcome::Published,
            "publication refused"
        );
        Ok(())
    }

    /// The rendezvous happens outside transactions. A failed peer closes
    /// its channel and a slow peer cannot cause an unbounded barrier wait.
    fn race(&self, db: &mut Client, peer: &mut Client) -> Result<(usize, Io, Io)> {
        let (a, rx_a) = mpsc::channel();
        let (b, rx_b) = mpsc::channel();
        let run = |client: &mut Client,
                   writer: usize,
                   tx: mpsc::Sender<()>,
                   rx: mpsc::Receiver<()>|
         -> Result<_> {
            let mut io = Io::default();
            let attempt = self
                .stage(client, writer as i64 + 1, writer, false, &mut io)?
                .context("missing candidate")?;
            ensure!(attempt.base == 1, "writers did not share a base");
            tx.send(())?;
            rx.recv_timeout(Duration::from_secs(30))?;
            Ok((ledger::commit(client, self.scope, &attempt)?, io))
        };
        thread::scope(|s| {
            let other = s.spawn(|| run(peer, 2, b, rx_a));
            let first = run(db, 1, a, rx_b);
            let second = other
                .join()
                .map_err(|_| anyhow::anyhow!("publisher panicked"))?;
            let (left, l) = first?;
            let (right, r) = second?;
            let winner = match (left, right) {
                (Outcome::Published, Outcome::Conflict) => 1,
                (Outcome::Conflict, Outcome::Published) => 2,
                _ => anyhow::bail!("expected one conflict"),
            };
            Ok((winner, l, r))
        })
    }

    /// All writers are joined before reclamation. Expiry alone cannot
    /// establish that a remote PUT has drained in a distributed deployment.
    fn trial(&self, control: &mut Control, peer: &mut Client, mode: Mode) -> Result<Value> {
        control.reset()?;
        control.db.batch_execute("TRUNCATE staging")?;
        let mut seed = Io::default();
        self.publish(&mut control.db, 1, 0, &mut seed)?;
        seed.add(&mut control.totals);
        let sentinel = format!("{}/2/keep", self.scope);
        self.reader.put_fixture(&sentinel, b"keep".to_vec())?;
        // Include pending tuple counters from probes in the baseline even
        // when PostgreSQL has not yet flushed the peer's last transaction.
        peer.batch_execute("SELECT pg_stat_force_next_flush()")?;
        let baseline = control.before()?;
        let db = &mut control.db;
        let mut io = Io::default();
        let mut cleanup_ns = 0;
        let mut deletes = 0;
        let mut winner = 1;
        let start = Instant::now();
        let mut cleanup = |db: &mut Client, generation, interrupt| -> Result<()> {
            let now = Instant::now();
            deletes += ledger::cleanup(db, self.reader, self.scope, generation, interrupt)?;
            cleanup_ns += now.elapsed().as_nanos() as u64;
            Ok(())
        };
        let generations = match mode {
            Mode::Sequential => {
                self.publish(db, 2, 1, &mut io)?;
                self.publish(peer, 3, 2, &mut io)?;
                [1, 2, 3]
            }
            Mode::Race => {
                let (first, left, right) = self.race(db, peer)?;
                winner = first;
                io.merge(left);
                io.merge(right);
                let loser = 3 - winner;
                cleanup(db, loser as i64 + 1, false)?;
                self.publish(db, 4, loser, &mut io)?;
                [1, first as i64 + 1, 4]
            }
            Mode::Interrupted | Mode::Expired => {
                let candidate = self.stage(db, 2, 1, mode == Mode::Interrupted, &mut io)?;
                ledger::expire(peer, 2)?;
                if let Some(ref staged) = candidate {
                    ensure!(
                        ledger::commit(db, self.scope, staged)? == Outcome::Fenced,
                        "expired lease accepted"
                    );
                    cleanup(peer, 2, true)?;
                }
                cleanup(peer, 2, false)?;
                self.publish(peer, 3, 1, &mut io)?;
                self.publish(db, 4, 2, &mut io)?;
                [1, 3, 4]
            }
        };
        let ns = start.elapsed().as_nanos() as u64;
        let (calls, changes) = mode.budget();
        let sql = control.measure(baseline, Some(peer), calls, changes)?;
        let expected = match mode {
            Mode::Sequential => (10, 0),
            Mode::Interrupted => (11, 5),
            Mode::Race => (15, 5),
            Mode::Expired => (15, 6),
        };
        ensure!((io.puts, deletes) == expected, "incorrect transfer budget");
        io.add(&mut control.totals);
        self.audit(control, generations, winner, sentinel)?;
        Ok(
            json!({"mode":format!("{mode:?}"),"winner":winner,"ns":ns,"cleanup_ns":cleanup_ns,"sql":sql,"io":io,"delete_requests":deletes}),
        )
    }

    fn audit(
        &self,
        control: &mut Control,
        generations: [i64; 3],
        winner: usize,
        sentinel: String,
    ) -> Result<()> {
        let mut keys = BTreeSet::from([sentinel.clone()]);
        let mut expected = BTreeSet::new();
        let remote = self.remote(4);
        let (version, root) = control.head()?;
        ensure!(version == 3, "wrong final version");
        for (i, generation) in generations.into_iter().enumerate() {
            let input = &self.inputs[[0, winner, 3 - winner][i]];
            let version = i as i64 + 1;
            ensure!(
                ledger::receipt(&mut control.db, self.scope, generation, &input.request)?
                    == Some(version),
                "receipt mismatch"
            );
            ensure!(
                ledger::receipt(&mut control.db, self.scope, generation, &[0; 32])?.is_none(),
                "changed request accepted"
            );
            ensure!(
                ledger::claim(&mut control.db, self.scope, generation)?.is_none(),
                "committed cleanup"
            );
            replay(control, &remote, version, &input.keys, SIZE)?;
            expected.extend(input.keys.iter().copied());
            keys.extend(ledger::inventory(self.scope, generation));
        }
        let mut io = Io::default();
        let index = Index::load(&remote, &root, &[], false, false, &mut io)?;
        io.add(&mut control.totals);
        ensure!(
            index.known.keys().eq(expected.iter()),
            "retained catalog differs"
        );
        ensure!(
            self.reader.fixture_keys(self.scope)? == keys,
            "unexpected storage inventory"
        );
        ensure!(
            self.reader.get_fixture(&sentinel, 4)? == b"keep",
            "foreign object deleted"
        );
        control.totals.puts += 1;
        control.totals.gets += 1;
        control.totals.written += 4;
        control.totals.read += 4;
        Ok(())
    }
}

/// Probe live ownership, cross-scope cleanup and late completion independently
/// of the measured trials, with an already committed replacement generation.
fn guards(f: &Fixture<'_>, control: &mut Control, peer: &mut Client) -> Result<()> {
    control.reset()?;
    let db = &mut control.db;
    let mut io = Io::default();
    f.publish(db, 1, 0, &mut io)?;
    let old = f
        .stage(db, 2, 1, false, &mut io)?
        .context("missing candidate")?;
    ensure!(ledger::claim(peer, f.scope, 2)?.is_none(), "live cleanup");
    ledger::expire(peer, 2)?;
    ensure!(
        ledger::claim(peer, "foreign", 2)?.is_none(),
        "wrong scope cleanup"
    );
    ledger::cleanup(peer, f.reader, f.scope, 2, false)?;
    ensure!(
        ledger::reserve(peer, f.scope, 3, 1, &f.inputs[2].request)?.is_none(),
        "changed retry accepted"
    );
    f.publish(peer, 3, 1, &mut io)?;
    ensure!(
        ledger::reserve(peer, f.scope, 4, 1, &f.inputs[1].request)?.is_none(),
        "published request repeated"
    );
    ensure!(
        ledger::commit(db, f.scope, &old)? == Outcome::Fenced,
        "stale generation committed"
    );
    ensure!(
        ledger::claim(peer, f.scope, 2)?.is_none(),
        "reclaimed completed cleanup"
    );
    ensure!(control.head()?.0 == 2, "late publication");
    replay(control, &f.remote(3), 2, &f.inputs[1].keys, SIZE)?;
    Ok(())
}

fn campaign(services: &mut ServiceHarness) -> Result<Value> {
    let (mut control, url) = Control::open(services)?;
    let mut peer = Client::connect(&url, NoTls)?;
    peer.batch_execute("SET statement_timeout='30s'; SET lock_timeout='5s'")?;
    ledger::setup(&mut control.db)?;
    let reader = services.storage_reader()?;
    reader.probe()?;
    let inputs = std::array::from_fn(Input::new);
    let fixture = Fixture {
        reader: &reader,
        scope: "guards",
        inputs: &inputs,
    };
    guards(&fixture, &mut control, &mut peer)?;
    let calibration = calibrate(services, &reader)?;
    let gap = byte_gap(&calibration)?;
    let baseline = services.storage_counters()?;
    control.totals = Totals::default();
    let mut samples = Vec::new();
    let mut modes = [
        Mode::Sequential,
        Mode::Race,
        Mode::Interrupted,
        Mode::Expired,
    ];
    for round in 0..=ROUNDS {
        for mode in modes {
            let scope = format!("contention/{round}/{mode:?}");
            let trial = Fixture {
                reader: &reader,
                scope: &scope,
                inputs: &inputs,
            };
            let mut sample = trial
                .trial(&mut control, &mut peer, mode)
                .with_context(|| format!("{mode:?} round {round}"))?;
            if round > 0 {
                sample["round"] = json!(round);
                samples.push(sample);
            }
        }
        modes.rotate_left(1);
        eprintln!("Verified publication contention round {round}");
    }
    let delta = storage_counter_delta(&services.storage_counters()?, &baseline)?;
    control
        .totals
        .check_with_deletes(&delta, gap, 16 * (ROUNDS as u64 + 1))?;
    Ok(
        json!({"schema":"asset-contention/v1","debug_assertions":cfg!(debug_assertions),
        "samples":samples,"gateway":delta,"calibration":calibration}),
    )
}

pub(in crate::perf) fn execute() -> Result<u8> {
    crate::perf::storage::asset_campaign(
        "asset-contention",
        &[
            include_bytes!("contention.rs"),
            include_bytes!("contention/ledger.rs"),
            include_bytes!("index.rs"),
            include_bytes!("../publication.rs"),
            include_bytes!("../database.rs"),
            include_bytes!("../../asset_catalog.rs"),
        ],
        campaign,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn publishers_share_half_the_edits_in_either_order() {
        let [base, a, b] = std::array::from_fn(Input::new);
        assert_ne!(a.request, b.request);
        assert_eq!(a.keys[..64], base.keys[..64]);
        assert_eq!(a.keys[..96], b.keys[..96]);
        for (first, second) in [(&a, &b), (&b, &a)] {
            let mut seen: BTreeSet<_> = base.keys.iter().collect();
            assert_eq!(seen.len(), 128);
            seen.extend(first.keys.iter());
            assert_eq!(seen.len(), 192);
            seen.extend(second.keys.iter());
            assert_eq!(seen.len(), 224);
        }
    }
}
