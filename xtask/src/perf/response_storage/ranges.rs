//! Paired whole-object and byte-range reads of identical immutable packs.
//! Every response belongs to one tenant, run and shard. The database lookup
//! uses that scope and checks the returned locations before any storage I/O.
//! These fixture checks do not model a deployment's credential permissions.

use rand::{
    SeedableRng,
    rngs::StdRng,
    seq::SliceRandom,
};

use super::*;

const COUNT: usize = 100;
const SEED: u64 = 20261213;

#[derive(Clone, Copy)]
struct Scope {
    tenant: i32,
    run: i32,
    shard: i32,
}
impl Scope {
    fn prefix(self) -> String {
        format!(
            "tenants/{}/runs/{}/shards/{}/responses",
            self.tenant, self.run, self.shard
        )
    }
    fn check(self, batch: &Batch) -> Result<()> {
        let prefix = self.prefix();
        for (i, object) in batch.objects.iter().enumerate() {
            ensure!(
                object.key == format!("{prefix}/{i}"),
                "pack outside expected scope"
            );
        }
        Ok(())
    }
}

struct PackSet<'a> {
    scope: Scope,
    batch: Batch,
    bodies: &'a [Body],
    hashes: Vec<blake3::Hash>,
}

struct Member {
    id: usize,
    object: usize,
    offset: usize,
    length: usize,
}

impl<'a> PackSet<'a> {
    fn new(scope: Scope, bodies: &'a [Body], width: usize) -> Result<Self> {
        ensure!(
            bodies.len() == COUNT && matches!(width, 10 | 100),
            "invalid pack dimensions"
        );
        let batch = Batch::build(&scope.prefix(), bodies, width);
        scope.check(&batch)?;
        let hashes = batch
            .objects
            .iter()
            .map(|o| blake3::hash(&o.bytes))
            .collect();
        Ok(Self {
            scope,
            batch,
            bodies,
            hashes,
        })
    }

    fn install(&self, db: &mut Client, reader: &Reader, totals: &mut Totals) -> Result<()> {
        let objects = self.batch.objects.iter().collect::<Vec<_>>();
        transfer(reader, &objects, true)?;
        for obj in objects {
            totals.puts += 1;
            totals.gets += 1;
            totals.written += obj.bytes.len() as u64;
            totals.read += obj.bytes.len() as u64;
        }
        let scope = self.scope;
        let lens = self
            .bodies
            .iter()
            .map(|b| b.bytes.len() as i32)
            .collect::<Vec<_>>();
        let hashes = self.bodies.iter().map(|b| &b.hash).collect::<Vec<_>>();
        let inserted=db.execute(
            "INSERT INTO locations
             SELECT $1,$2,$3,ordinality-1,key,off,n,digest FROM
             unnest($4::text[],$5::int[],$6::int[],$7::bytea[]) WITH ORDINALITY AS u(key,off,n,digest,ordinality)",
            &[&scope.tenant,&scope.run,&scope.shard,&self.batch.keys,&self.batch.offsets,&lens,&hashes])?;
        ensure!(inserted == COUNT as u64, "incomplete response index");
        Ok(())
    }

    fn lookup(&self, db: &mut Client, scope: Scope, ids: &[i32]) -> Result<Vec<Member>> {
        let rows = db.query(
            "SELECT id,key,off,n,digest FROM unnest($4::int[]) WITH ORDINALITY AS wanted(id,pos)
             JOIN locations USING(id) WHERE tenant=$1 AND run=$2 AND shard=$3 ORDER BY pos",
            &[&scope.tenant, &scope.run, &scope.shard, &ids],
        )?;
        ensure!(rows.len() == ids.len(), "incomplete scoped lookup");
        let objects = self
            .batch
            .objects
            .iter()
            .enumerate()
            .map(|(i, o)| (o.key.as_str(), i))
            .collect::<BTreeMap<_, _>>();
        rows.iter()
            .zip(ids)
            .map(|(row, &expected)| {
                let id = row.get::<_, i32>(0);
                ensure!(id == expected, "response order changed");
                let id = usize::try_from(id)?;
                let body = self.bodies.get(id).context("unknown response")?;
                let key: &str = row.get(1);
                let offset = row.get::<_, i32>(2);
                let length = usize::try_from(row.get::<_, i32>(3))?;
                ensure!(
                    Some(key) == self.batch.keys[id].as_deref()
                        && offset == self.batch.offsets[id]
                        && length == body.bytes.len()
                        && row.get::<_, &[u8]>(4) == body.hash,
                    "response owner, range or digest mismatch"
                );
                Ok(Member {
                    id,
                    object: *objects.get(key).context("unknown pack")?,
                    offset: usize::try_from(offset)?,
                    length,
                })
            })
            .collect()
    }

    fn read(
        &self,
        db: &mut Client,
        reader: &Reader,
        ids: &[i32],
        range: bool,
        totals: &mut Totals,
    ) -> Result<Value> {
        let start = Instant::now();
        let members = self.lookup(db, self.scope, ids)?;
        let mut locations = BTreeMap::new();
        for member in &members {
            let next = locations.len();
            locations.entry(member.object).or_insert(next);
        }
        let mut indexes = vec![0; locations.len()];
        for (&obj, &slot) in &locations {
            indexes[slot] = obj;
        }
        let count = if range { members.len() } else { indexes.len() };
        let downloaded = parallel(count, |i| {
            if range {
                let m = &members[i];
                let obj = &self.batch.objects[m.object];
                reader.get_range(
                    &obj.key,
                    obj.bytes.len() as u64,
                    m.offset as u64,
                    m.length as u64,
                )
            } else {
                let index = indexes[i];
                let obj = &self.batch.objects[index];
                let bytes = reader.get_fixture(&obj.key, obj.bytes.len() as u64)?;
                ensure!(
                    blake3::hash(&bytes) == self.hashes[index],
                    "wrong pack digest"
                );
                Ok(bytes)
            }
        })?;
        let mut logical = 0;
        for (i, m) in members.iter().enumerate() {
            let bytes = if range {
                &downloaded[i][..]
            } else {
                downloaded[locations[&m.object]]
                    .get(m.offset..m.offset + m.length)
                    .context("truncated pack")?
            };
            let body = &self.bodies[m.id];
            verify(bytes, body, &body.hash)?;
            logical += m.length;
        }
        let received = downloaded.iter().map(Vec::len).sum::<usize>();
        ensure!(
            if range {
                received == logical
            } else {
                received >= logical
            },
            "wrong transfer length"
        );
        let ns = start.elapsed().as_nanos() as u64;
        totals.gets += count as u64;
        totals.read += received as u64;
        Ok(json!({"ns":ns,"gets":count,"object_bytes":received,"logical_bytes":logical}))
    }
}

const LARGE_IDS: [i32; 2] = [49, 99];

fn selections(round: usize, mixed: bool) -> Vec<(&'static str, Vec<i32>)> {
    let all = (0..COUNT as i32).collect::<Vec<_>>();
    let mut random = all.clone();
    random.shuffle(&mut StdRng::seed_from_u64(SEED + round as u64));
    let mut queries = vec![
        ("individual", vec![37]),
        ("random", random[..10].to_vec()),
        ("scan", all),
    ];
    if mixed {
        // Preserve the unbiased random sample. Measure one large item plus
        // nine random small items separately, alternating the large identity.
        random.retain(|id| !LARGE_IDS.contains(id));
        random.truncate(9);
        random.insert(round % 10, LARGE_IDS[round % 2]);
        queries.push(("with_large", random));
    }
    queries
}

fn campaign(services: &mut ServiceHarness) -> Result<Value> {
    let mut db = Client::connect(&services.create_database("ranges")?, NoTls)?;
    db.batch_execute(
        "SET statement_timeout='30s'; SET lock_timeout='5s';
        CREATE TABLE locations(tenant int,run int,shard int,id int,key text NOT NULL,
          off int NOT NULL,n int NOT NULL,digest bytea NOT NULL,PRIMARY KEY(tenant,run,shard,id))",
    )?;
    let reader = services.storage_reader()?;
    reader.probe()?;
    let probes = calibrate(services, &reader)?;
    let gap = byte_gap(&probes)?;
    let baseline = services.storage_counters()?;
    let mut totals = Totals::default();
    let mut samples = Vec::new();
    let mut mixed = vec![1024; COUNT];
    mixed[LARGE_IDS[0] as usize] = 5 * MIB;
    mixed[LARGE_IDS[1] as usize] = 8 * MIB;
    let workloads = [
        ("1k", vec![1024; COUNT]),
        ("4k", vec![4096; COUNT]),
        ("16k", vec![16384; COUNT]),
        ("64k", vec![65536; COUNT]),
        ("mixed", mixed),
    ];
    for (index, (name, sizes)) in workloads.into_iter().enumerate() {
        let bodies = fixture(&sizes);
        let mut sets = Vec::new();
        for width in [10, 100] {
            let scope = Scope {
                tenant: 1,
                run: index as i32 + 1,
                shard: width,
            };
            let set = PackSet::new(scope, &bodies, width as usize)?;
            set.install(&mut db, &reader, &mut totals)?;
            sets.push(set);
        }
        // Same response IDs exist in both shards. A foreign location must
        // fail even when its slice would contain the identical bytes.
        let scope = sets[0].scope;
        let other_tenant = Scope { tenant: 2, ..scope };
        let other_run = Scope { run: 99, ..scope };
        if index == 0 {
            // Equal ordinals and content under different owners must still
            // resolve to disjoint physical objects.
            for foreign in [other_tenant, other_run] {
                let other = PackSet::new(foreign, &bodies, 10)?;
                other.install(&mut db, &reader, &mut totals)?;
                other.lookup(&mut db, foreign, &[37])?;
            }
        }
        for foreign in [other_tenant, other_run, sets[1].scope] {
            match sets[0].lookup(&mut db, foreign, &[37]) {
                Err(error) if error.downcast_ref::<postgres::Error>().is_none() => {}
                Err(error) => return Err(error),
                Ok(_) => anyhow::bail!("accepted foreign response index"),
            }
        }
        for round in 0..=ROUNDS {
            for (kind, ids) in selections(round, name == "mixed") {
                for step in 0..2 {
                    let set = &sets[(round + step) % 2];
                    let mut data = json!({"workload":name,"width":set.scope.shard,"round":round,"query":kind,"ids":ids});
                    for range in [round % 2 == 0, round % 2 != 0] {
                        let label = if range { "range" } else { "whole" };
                        data[label] = set.read(&mut db, &reader, &ids, range, &mut totals)?;
                    }
                    if round != 0 {
                        samples.push(data);
                    }
                }
            }
        }
        eprintln!("Verified paired {name} range and whole-object trials");
    }
    let delta = storage_counter_delta(&services.storage_counters()?, &baseline)?;
    totals.check(&delta, gap)?;
    Ok(
        json!({"samples":samples,"gateway":delta,"calibration":probes,"gap_per_get":gap,"rounds":ROUNDS,"parallel":PARALLEL,"pack_bytes":PACK_BYTES,"seed":SEED}),
    )
}

pub(in crate::perf) fn execute() -> Result<u8> {
    run("response-ranges", campaign)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn response_ranges_never_cross_tenant_run_or_shard() -> Result<()> {
        let s = Scope {
            tenant: 1,
            run: 2,
            shard: 3,
        };
        let bodies = fixture(&[16; COUNT]);
        let mut set = PackSet::new(s, &bodies, 10)?;
        for other in [
            Scope { tenant: 2, ..s },
            Scope { run: 3, ..s },
            Scope { shard: 4, ..s },
        ] {
            assert!(other.check(&set.batch).is_err());
        }
        set.batch.objects.swap(1, 2);
        assert!(s.check(&set.batch).is_err());
        Ok(())
    }
    #[test]
    fn response_ranges_pair_repeatable_distinct_lookups() {
        for round in 1..=ROUNDS {
            let queries = selections(round, true);
            assert_eq!(queries[3].1.len(), 10);
            assert_eq!(
                queries[3]
                    .1
                    .iter()
                    .filter(|id| LARGE_IDS.contains(id))
                    .count(),
                1
            );
            assert_eq!(queries[..3], selections(round, false));
            assert_eq!(queries, selections(round, true));
            assert_ne!(queries[1], selections(round - 1, true)[1]);
            assert_eq!(
                queries[1]
                    .1
                    .iter()
                    .collect::<std::collections::BTreeSet<_>>()
                    .len(),
                10
            );
            assert_eq!(queries[2].1, (0..100).collect::<Vec<_>>());
        }
    }
}
