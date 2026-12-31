//! The Syncing Engine's ledger (`mrsm:engine_ledger`) on SQL instances: compaction in one
//! statement, and the move of ledgers that earlier releases kept in a compressed TimescaleDB
//! hypertable to plain, uncompressed rows.
//!
//! A ledger entry is needed while a consumer's edge cursor has not read it
//! (`seq > MIN(cursor.seq)`). Each parent keeps its newest entry, which carries its sequence
//! high-water mark, so a new entry never restarts the sequence below a cursor. Only a parent
//! without consumer edges and without stored cursors loses entries by age (`unread_since`): a
//! consumer without a cursor reads the ledger from its start on its first run.

use chrono::{DateTime, Utc};
use meerschaum_connector::{ConnectorResult, InstanceConnector};

use crate::driver::params::{SqlParam, placeholder};
use crate::flavor::Flavor;
use crate::pipe::SqlPipe;

use super::SqlConnector;

fn be(error: impl std::fmt::Display) -> meerschaum_connector::ConnectorError {
    meerschaum_connector::ConnectorError::Backend(error.to_string())
}

/// Which ledger entries a compaction may delete (besides each parent's newest entry). The
/// cursors table is `None` when it does not exist.
#[derive(Clone, Copy, Debug)]
pub enum LedgerScope<'a> {
    /// One parent (`$1`), through sequence number `$2` and its lowest stored cursor.
    Through(Option<&'a str>),
    /// One parent (`$1`) without consumer edges or stored cursors: entries created before `$2`.
    Unread(Option<&'a str>),
    /// Every parent, through its lowest stored cursor.
    All(&'a str),
}

/// The `DELETE` compacting the ledger table `ledger`; `None` for flavors without it.
///
/// PostgreSQL reads each parent's newest entry and lowest cursor once, not once per entry: in a
/// hypertable, finding the newest entry can walk the whole `seq` index of every chunk without
/// entries of that parent.
pub fn compact_ledger_query(flavor: Flavor, ledger: &str, scope: LedgerScope) -> Option<String> {
    let postgres = matches!(
        flavor,
        Flavor::Postgresql
            | Flavor::Timescaledb
            | Flavor::TimescaledbHa
            | Flavor::Postgis
            | Flavor::Citus
    );
    if !postgres && !matches!(flavor, Flavor::Sqlite | Flavor::Geopackage) {
        return None;
    }
    if postgres && let LedgerScope::All(cursors) = scope {
        return Some(format!(
            "WITH lowest AS MATERIALIZED (\
             SELECT c.parent_ref, MIN(c.seq) AS seq FROM {cursors} c GROUP BY c.parent_ref), \
             newest AS MATERIALIZED (\
             SELECT m.pipe_ref, MAX(m.seq) AS seq FROM {ledger} m \
             WHERE m.pipe_ref IN (SELECT parent_ref FROM lowest) GROUP BY m.pipe_ref) \
             DELETE FROM {ledger} AS l USING lowest, newest \
             WHERE l.pipe_ref = lowest.parent_ref AND l.pipe_ref = newest.pipe_ref \
             AND l.seq < newest.seq AND l.seq <= lowest.seq"
        ));
    }
    let first = placeholder(flavor, 1);
    // `?` cannot be used twice.
    let this = if postgres { &first } else { "l.pipe_ref" };
    let lowest_cursor = |cursors: &str| {
        format!("l.seq <= (SELECT MIN(c.seq) FROM {cursors} c WHERE c.parent_ref = {this})")
    };
    let no_cursor = |cursors: &str| {
        format!(
            "NOT EXISTS (SELECT 1 FROM {cursors} c WHERE c.parent_ref = {this} \
             AND c.seq IS NOT NULL)"
        )
    };
    let parent = format!("l.pipe_ref = {first} AND ");
    let second = placeholder(flavor, 2);
    let (parent, needed) = match scope {
        LedgerScope::Through(None) => (parent, format!("l.seq <= {second}")),
        LedgerScope::Through(Some(cursors)) => (
            parent,
            format!(
                "l.seq <= {second} AND ({} OR {})",
                no_cursor(cursors),
                lowest_cursor(cursors)
            ),
        ),
        LedgerScope::Unread(cursors) => {
            let created = if postgres {
                format!("l.created < {second}")
            } else {
                format!("datetime(l.created) < datetime({second})")
            };
            match cursors {
                None => (parent, created),
                Some(cursors) => (parent, format!("{} AND {created}", no_cursor(cursors))),
            }
        }
        LedgerScope::All(cursors) => (String::new(), lowest_cursor(cursors)),
    };
    Some(format!(
        "DELETE FROM {ledger} AS l WHERE {parent}l.seq < \
         (SELECT MAX(m.seq) FROM {ledger} m WHERE m.pipe_ref = {this}) AND {needed}"
    ))
}

fn since_param(flavor: Flavor, since: DateTime<Utc>) -> SqlParam {
    if matches!(flavor, Flavor::Sqlite | Flavor::Geopackage) {
        SqlParam::Text(since.format("%Y-%m-%d %H:%M:%S%.6f").to_string())
    } else {
        SqlParam::TimestampTz(since)
    }
}

impl SqlConnector {
    /// [`InstanceConnector::compact_engine_ledger`]: one `DELETE` on PostgreSQL flavors and
    /// SQLite files; `None` elsewhere.
    pub async fn compact_engine_ledger_rows(
        &self,
        instance_keys: &str,
        parent_ref: &str,
        through_seq: Option<i64>,
        unread_since: DateTime<Utc>,
    ) -> ConnectorResult<Option<u64>> {
        if compact_ledger_query(self.flavor, "", LedgerScope::Through(None)).is_none() {
            return Ok(None);
        }
        let Some(ledger) = self.ledger_pipe(instance_keys, "engine_ledger").await? else {
            return Ok(None);
        };
        if !self.table_exists_sp(&ledger).await? {
            return Ok(Some(0));
        }
        let cursors = self.cursors_table(instance_keys).await?;
        let (scope, last) = match through_seq {
            Some(seq) => (LedgerScope::Through(cursors.as_deref()), SqlParam::Int(seq)),
            None => (
                LedgerScope::Unread(cursors.as_deref()),
                since_param(self.flavor, unread_since),
            ),
        };
        let query = compact_ledger_query(self.flavor, &self.pipe_table_name(&ledger), scope)
            .expect("the flavor was checked above");
        self.compact(&query, &[SqlParam::Text(parent_ref.to_string()), last])
            .await
            .map(Some)
    }

    /// Run a compaction. On PostgreSQL the server itself ends it after a few seconds, also when
    /// this process is gone, and only one runs at a time: it is housekeeping, and the next run
    /// tries again.
    async fn compact(&self, query: &str, params: &[SqlParam]) -> ConnectorResult<u64> {
        if matches!(self.flavor, Flavor::Sqlite | Flavor::Geopackage) {
            return self.exec_params_checked(query, params).await.map_err(be);
        }
        self.log(query);
        let mut tx = self.driver.begin_write().await.map_err(be)?;
        for limit in ["statement_timeout = '10s'", "lock_timeout = '1s'"] {
            tx.exec(&format!("SET LOCAL {limit}")).await.map_err(be)?;
        }
        tx.advisory_xact_lock(self.flavor, "engine-ledger-compaction")
            .await
            .map_err(be)?;
        let deleted = tx.exec_with(query, params).await.map_err(be)?;
        tx.commit().await.map_err(be)?;
        Ok(deleted)
    }

    /// The edge cursors table of `instance_keys`, when it exists.
    async fn cursors_table(&self, instance_keys: &str) -> ConnectorResult<Option<String>> {
        Ok(
            match self.ledger_pipe(instance_keys, "engine_cursors").await? {
                Some(c) if self.table_exists_sp(&c).await? => Some(self.pipe_table_name(&c)),
                _ => None,
            },
        )
    }

    async fn ledger_pipe(
        &self,
        instance_keys: &str,
        metric_key: &str,
    ) -> ConnectorResult<Option<SqlPipe>> {
        match InstanceConnector::engine_state_pipe(self, instance_keys, metric_key).await? {
            Some(pipe) => self.sql_pipe(&pipe).map(Some).map_err(be),
            None => Ok(None),
        }
    }

    async fn table_exists_sp(&self, sp: &SqlPipe) -> ConnectorResult<bool> {
        self.table_exists_checked(&sp.target, self.get_pipe_schema(sp).as_deref())
            .await
    }

    /// Once per process, after the first write into an existing ledger table: compact every
    /// parent through its lowest stored cursor, so the ledgers of pipes that no longer sync
    /// shrink too. A stale cursor only holds entries back. Failures are logged.
    pub(crate) async fn compact_engine_ledger_once(&self, sp: &SqlPipe) {
        if sp.pipe().metric_key() != "engine_ledger" {
            return;
        }
        let result = async {
            let Some(cursors) = self.cursors_table(sp.pipe().instance_keys()).await? else {
                return Ok(0);
            };
            let Some(query) = compact_ledger_query(
                self.flavor,
                &self.pipe_table_name(sp),
                LedgerScope::All(&cursors),
            ) else {
                return Ok(0);
            };
            self.compact(&query, &[]).await
        }
        .await;
        match result {
            Ok(deleted) if deleted > 0 => {
                tracing::info!("Compacted {deleted} consumed engine ledger entries.");
            }
            Ok(_) => {}
            Err(error) => tracing::warn!("Could not compact the engine ledger: {error}"),
        }
    }

    /// Once per process, before the first write into an existing ledger table on TimescaleDB:
    /// drop the compression policy earlier releases installed and decompress its chunks,
    /// so reads by sequence number and compaction never decompress old chunks. A hypertable
    /// keeps working as one (an older release still reads and writes it). Failures are logged
    /// and return `false`, so the next write retries.
    pub(crate) async fn upgrade_engine_ledger(&self, sp: &SqlPipe) -> bool {
        if !self.flavor.is_timescaledb()
            || sp.pipe().metric_key() != "engine_ledger"
            || !self.is_hypertable(sp).await
        {
            return true;
        }
        let table = self.pipe_table_name(sp).replace('\'', "''");
        for query in [
            format!("SELECT public.remove_compression_policy('{table}', if_exists => true)"),
            format!(
                "SELECT count(public.decompress_chunk(c, true)) FROM public.show_chunks('{table}') c"
            ),
        ] {
            self.log(&query);
            if let Err(error) = self.driver.exec(&query).await {
                tracing::warn!("Could not uncompress the engine ledger {table}: {error}");
                return false;
            }
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compaction_keeps_the_newest_entry_and_what_cursors_need() {
        let newest = "l.seq < (SELECT MAX(m.seq) FROM \"l\" m WHERE m.pipe_ref = $1)";
        let no_cursor = "NOT EXISTS (SELECT 1 FROM \"c\" c WHERE c.parent_ref = $1 \
                         AND c.seq IS NOT NULL)";
        let lowest = "l.seq <= (SELECT MIN(c.seq) FROM \"c\" c WHERE c.parent_ref = $1)";
        let q =
            compact_ledger_query(Flavor::Timescaledb, "\"l\"", LedgerScope::Through(None)).unwrap();
        assert_eq!(
            q,
            format!("DELETE FROM \"l\" AS l WHERE l.pipe_ref = $1 AND {newest} AND l.seq <= $2")
        );
        // Stored cursors cap the engine's floor.
        let q = compact_ledger_query(
            Flavor::Postgresql,
            "\"l\"",
            LedgerScope::Through(Some("\"c\"")),
        )
        .unwrap();
        assert!(
            q.ends_with(&format!("AND l.seq <= $2 AND ({no_cursor} OR {lowest})")),
            "{q}"
        );
        let q = compact_ledger_query(Flavor::Sqlite, "\"l\"", LedgerScope::Unread(None)).unwrap();
        assert!(q.contains("l.pipe_ref = ? AND "), "{q}");
        assert!(q.ends_with("AND datetime(l.created) < datetime(?)"), "{q}");
        // A stored cursor turns the unread window off.
        let q = compact_ledger_query(
            Flavor::Postgresql,
            "\"l\"",
            LedgerScope::Unread(Some("\"c\"")),
        )
        .unwrap();
        assert!(
            q.ends_with(&format!("AND {no_cursor} AND l.created < $2")),
            "{q}"
        );

        let q =
            compact_ledger_query(Flavor::Postgresql, "\"l\"", LedgerScope::All("\"c\"")).unwrap();
        assert!(
            q.ends_with("AND l.seq < newest.seq AND l.seq <= lowest.seq"),
            "{q}"
        );
        // Nothing is looked up once per entry.
        assert!(!q.contains("$1") && !q.contains("(SELECT MAX"), "{q}");
        let q = compact_ledger_query(Flavor::Sqlite, "\"l\"", LedgerScope::All("\"c\"")).unwrap();
        assert!(q.contains("m.pipe_ref = l.pipe_ref) AND l.seq <= "), "{q}");

        assert!(compact_ledger_query(Flavor::Mysql, "l", LedgerScope::Through(None)).is_none());
        assert!(compact_ledger_query(Flavor::Mssql, "l", LedgerScope::Unread(None)).is_none());
    }
}
