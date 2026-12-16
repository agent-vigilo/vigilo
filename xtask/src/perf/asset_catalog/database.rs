//! Database half of the catalog comparison. One isolated control placement
//! holds the head, publications and optional registry. A separate observer
//! reads statement counters outside the measured database. Lock snapshots
//! are restricted to discarded warmups so observation cannot skew timings.

use postgres::{
    Client,
    NoTls,
};

use super::*;
use crate::perf::service::statement_epoch;

pub(super) struct Control {
    pub(super) db: Client,
    observer: Client,
    pid: i32,
    dbid: u32,
    execution: u32,
    pub(super) totals: Totals,
}

pub(super) struct Baseline {
    writes: [i64; 3],
    epoch: (String, i64),
    lsn: String,
}

impl Control {
    pub(super) fn new(services: &mut ServiceHarness) -> Result<Self> {
        Ok(Self::open(services)?.0)
    }

    /// Return the disposable control URL for campaigns with a second writer.
    pub(super) fn open(services: &mut ServiceHarness) -> Result<(Self, String)> {
        let url = services.create_database("catalog")?;
        let mut db = Client::connect(&url, NoTls)?;
        let mut observer = Client::connect(&services.create_database("observer")?, NoTls)?;
        let execution = services.create_database("execution")?;
        let execution = services.owned_database_name(&execution)?;
        observer
            .batch_execute("SET statement_timeout='30s'; CREATE EXTENSION pg_stat_statements")?;
        let execution = observer
            .query_one(
                "SELECT oid FROM pg_database WHERE datname=$1",
                &[&execution],
            )?
            .get(0);
        db.batch_execute("SET statement_timeout='30s'; SET lock_timeout='5s';
            CREATE TABLE head(scope integer PRIMARY KEY,version bigint NOT NULL,root bytea NOT NULL);
            CREATE TABLE publications(version bigint PRIMARY KEY,root bytea NOT NULL,membership bytea NOT NULL);
            CREATE TABLE registry(scope integer NOT NULL,entry bytea NOT NULL, PRIMARY KEY(scope,entry))")?;
        let row = db.query_one(
            "SELECT pg_backend_pid(), oid, current_setting('pg_stat_statements.track_utility'),
                    current_setting('pg_stat_statements.track')
             FROM pg_database WHERE datname=current_database()",
            &[],
        )?;
        ensure!(
            row.get::<_, String>(2) == "on" && row.get::<_, String>(3) == "top",
            "statement tracking disabled"
        );
        Ok((
            Self {
                db,
                observer,
                pid: row.get(0),
                dbid: row.get(1),
                execution,
                totals: Totals::default(),
            },
            url,
        ))
    }

    pub(super) fn reset(&mut self) -> Result<()> {
        self.db.batch_execute(
            "TRUNCATE head,publications,registry;
            INSERT INTO head VALUES(1,0,''::bytea);
            INSERT INTO registry VALUES(2,decode(repeat('00',40),'hex'))",
        )?;
        Ok(())
    }

    /// Fail the campaign if another scope can supply hits or a stale publisher
    /// can advance the head. Both checks run outside the collector interval.
    pub(super) fn check_guards(&mut self) -> Result<()> {
        ensure!(
            self.lookup(&[[0; ENTRY]])?.is_empty(),
            "foreign asset reused"
        );
        let stale = self.commit(-1, &[], &[], &[], false);
        ensure!(
            matches!(stale, Err(e) if e.to_string()=="stale publication"),
            "unexpected stale publisher outcome"
        );
        ensure!(self.head()? == (0, Vec::new()), "stale root change");
        Ok(())
    }

    pub(super) fn head(&mut self) -> Result<(i64, Vec<u8>)> {
        let row = self
            .db
            .query_one("SELECT version,root FROM head WHERE scope=1", &[])?;
        Ok((row.get(0), row.get(1)))
    }

    /// Pin catalog and binding references from one consistent snapshot.
    pub(super) fn publication_head(&mut self) -> Result<(i64, Vec<u8>, Vec<u8>)> {
        let row = self.db.query_one(
            "SELECT h.version,h.root,coalesce(p.membership,''::bytea)
            FROM head h LEFT JOIN publications p USING(version) WHERE h.scope=1",
            &[],
        )?;
        Ok((row.get(0), row.get(1), row.get(2)))
    }

    /// Read an immutable binding reference independently of the current head.
    pub(super) fn binding(&mut self, version: i64) -> Result<Vec<u8>> {
        Ok(self
            .db
            .query_one(
                "SELECT membership FROM publications WHERE version=$1",
                &[&version],
            )?
            .get(0))
    }

    pub(super) fn lookup(&mut self, requested: &[Record]) -> Result<Vec<Record>> {
        let mut found = Vec::new();
        for chunk in requested.chunks(BATCH) {
            let keys: Vec<_> = chunk.iter().map(|r| r.as_slice()).collect();
            for row in self.db.query(
                "SELECT entry FROM registry WHERE scope=1 AND entry=ANY($1::bytea[])",
                &[&keys],
            )? {
                found.push(row.get::<_, &[u8]>(0).try_into()?);
            }
        }
        Ok(found)
    }

    pub(super) fn all(&mut self) -> Result<Vec<Record>> {
        let mut records = Vec::new();
        for row in self.db.query(
            "SELECT entry FROM registry WHERE scope=1 ORDER BY entry LIMIT 4098",
            &[],
        )? {
            records.push(row.get::<_, &[u8]>(0).try_into()?);
        }
        Ok(records)
    }

    pub(super) fn commit(
        &mut self,
        version: i64,
        root: &[u8],
        membership: &[u8],
        inserts: &[Record],
        probe: bool,
    ) -> Result<Option<i64>> {
        let mut tx = self.db.transaction()?;
        ensure!(
            tx.execute(
                "UPDATE head SET root=$1, version=version+1 WHERE scope=1 AND version=$2",
                &[&root, &version]
            )? == 1,
            "stale publication"
        );
        for chunk in inserts.chunks(BATCH) {
            let rows: Vec<_> = chunk.iter().map(|r| r.as_slice()).collect();
            ensure!(
                tx.execute(
                    "INSERT INTO registry SELECT 1,unnest($1::bytea[])",
                    &[&rows]
                )? == rows.len() as u64,
                "incomplete registry batch"
            );
        }
        tx.execute(
            "INSERT INTO publications VALUES($1,$2,$3)",
            &[&(version + 1), &root, &membership],
        )?;
        let locks = if probe {
            let row = self.observer.query_one(
                "SELECT count(*) FILTER (WHERE granted AND locktype='relation'
                                               AND mode='RowExclusiveLock'),
                        count(*) FILTER (WHERE NOT granted)
                 FROM pg_locks WHERE pid=$1",
                &[&self.pid],
            )?;
            let held: i64 = row.get(0);
            ensure!(
                held > 0 && row.get::<_, i64>(1) == 0,
                "unexpected lock snapshot"
            );
            Some(held)
        } else {
            None
        };
        tx.commit()?;
        Ok(locks)
    }

    pub(super) fn verify(&mut self, version: i64, root: &[u8], membership: &[u8]) -> Result<()> {
        let (current, actual) = self.head()?;
        let row = self.db.query_one(
            "SELECT root,membership FROM publications WHERE version=$1",
            &[&current],
        )?;
        ensure!(
            version + 1 == current
                && actual == root
                && row.get::<_, &[u8]>(0) == root
                && row.get::<_, &[u8]>(1) == membership,
            "committed publication mismatch"
        );
        Ok(())
    }

    fn writes(&mut self) -> Result<[i64; 3]> {
        self.db.batch_execute("SELECT pg_stat_force_next_flush()")?;
        let row = self.db.query_one(
            "SELECT sum(n_tup_ins)::bigint, sum(n_tup_upd)::bigint, sum(n_tup_del)::bigint
             FROM pg_stat_user_tables WHERE relname IN ('head','registry','publications','staging','worker_runs')",
            &[],
        )?;
        Ok([row.get(0), row.get(1), row.get(2)])
    }

    pub(super) fn before(&mut self) -> Result<Baseline> {
        let writes = self.writes()?;
        self.observer
            .batch_execute("SELECT pg_stat_statements_reset()")?;
        let epoch = statement_epoch(&mut self.observer)?;
        let lsn = self
            .observer
            .query_one("SELECT pg_current_wal_insert_lsn()::text", &[])?
            .get(0);
        Ok(Baseline { writes, epoch, lsn })
    }

    pub(super) fn after(&mut self, b: Baseline, registry: Option<Scenario>) -> Result<Value> {
        let (extra, added) = match registry {
            Some(case) => (
                case.count.div_ceil(BATCH) + case.misses.div_ceil(BATCH),
                case.misses,
            ),
            None => (0, 0),
        };
        self.measure(b, None, 5 + extra as i64, [1 + added as i64, 1, 0])
    }

    /// Sample SQL before forcing each writer to flush physical tuple counters.
    pub(super) fn measure(
        &mut self,
        b: Baseline,
        peer: Option<&mut Client>,
        expected: i64,
        changes: [i64; 3],
    ) -> Result<Value> {
        let wal: i64 = self
            .observer
            .query_one(
                "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),$1::text::pg_lsn)::bigint",
                &[&b.lsn],
            )?
            .get(0);
        let row = self.observer.query_one(
            "SELECT coalesce(sum(calls) FILTER (WHERE dbid=$1),0)::bigint,
            coalesce(sum(calls) FILTER (WHERE dbid=$2),0)::bigint,
            coalesce(sum(wal_bytes) FILTER (WHERE dbid=$1),0)::bigint
            FROM pg_stat_statements WHERE toplevel",
            &[&self.dbid, &self.execution],
        )?;
        ensure!(
            statement_epoch(&mut self.observer)? == b.epoch,
            "statement counters changed"
        );
        let calls: i64 = row.get(0);
        let execution: i64 = row.get(1);
        let sql_wal: i64 = row.get(2);
        if let Some(peer) = peer {
            peer.batch_execute("SELECT pg_stat_force_next_flush()")?;
        }
        let writes = self.writes()?;
        let delta = [
            writes[0] - b.writes[0],
            writes[1] - b.writes[1],
            writes[2] - b.writes[2],
        ];
        ensure!(
            calls == expected && execution == 0,
            "unexpected statement counts: control={calls}, execution={execution}, expected {expected}"
        );
        ensure!(delta == changes, "unexpected row writes: {delta:?}");
        ensure!(wal > 0 && sql_wal > 0, "missing WAL measurements");
        Ok(
            json!({"calls":calls,"execution_calls":execution,"inserted":delta[0],"updated":delta[1],"deleted":delta[2],"wal_bytes":wal,"statement_wal_bytes":sql_wal}),
        )
    }
}
