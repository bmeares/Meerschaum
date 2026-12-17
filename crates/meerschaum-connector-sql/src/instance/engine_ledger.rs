//! The Syncing Engine's ledger (`mrsm:engine_ledger`) on SQL instances: compaction in one
//! statement, and the move of ledgers that earlier releases kept in a compressed TimescaleDB
//! hypertable to plain, uncompressed rows.
//!
//! A ledger entry is needed while a consumer's edge cursor has not read it
//! (`seq > MIN(cursor.seq)`). Each parent keeps its newest entry, which carries its sequence
//! high-water mark, so a new entry never restarts the sequence below a cursor. A parent whose
//! consumers have no cursor keeps the entries written since `unread_since`: a child's first run
//! plans from watermarks and records its cursor when it ends.

use chrono::{DateTime, Utc};
use meerschaum_connector::{ConnectorResult, InstanceConnector};

use crate::driver::params::{SqlParam, placeholder};
use crate::flavor::Flavor;
use crate::pipe::SqlPipe;

use super::SqlConnector;

fn be(error: impl std::fmt::Display) -> meerschaum_connector::ConnectorError {
    meerschaum_connector::ConnectorError::Backend(error.to_string())
}

/// Which ledger entries a compaction may delete (besides each parent's newest entry).
#[derive(Clone, Copy, Debug)]
pub enum LedgerScope<'a> {
    /// One parent (`$1`), through sequence number `$2`.
    Through,
    /// One parent (`$1`) without a consumer cursor: entries created before `$2`.
    Unread,
    /// Every parent, against the cursors table (`None`: it does not exist): through each
    /// parent's lowest cursor, or, without a cursor, created before `$1`.
    All(Option<&'a str>),
}

/// The `DELETE` compacting the ledger table `ledger`; `None` for flavors without it.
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
    let created = |n: usize| {
        let since = placeholder(flavor, n);
        if postgres {
            format!("l.created < {since}")
        } else {
            format!("datetime(l.created) < datetime({since})")
        }
    };
    let parent = format!("l.pipe_ref = {} AND ", placeholder(flavor, 1));
    let (parent, needed) = match scope {
        LedgerScope::Through => (parent, format!("l.seq <= {}", placeholder(flavor, 2))),
        LedgerScope::Unread => (parent, created(2)),
        LedgerScope::All(None) => (String::new(), created(1)),
        LedgerScope::All(Some(cursors)) => (
            String::new(),
            format!(
                "(l.seq <= (SELECT MIN(c.seq) FROM {cursors} c WHERE c.parent_ref = l.pipe_ref) \
                 OR (NOT EXISTS (SELECT 1 FROM {cursors} c WHERE c.parent_ref = l.pipe_ref \
                 AND c.seq IS NOT NULL) AND {}))",
                created(1)
            ),
        ),
    };
    Some(format!(
        "DELETE FROM {ledger} AS l WHERE {parent}l.seq < \
         (SELECT MAX(m.seq) FROM {ledger} m WHERE m.pipe_ref = l.pipe_ref) AND {needed}"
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
        let (scope, last) = match through_seq {
            Some(seq) => (LedgerScope::Through, SqlParam::Int(seq)),
            None => (LedgerScope::Unread, since_param(self.flavor, unread_since)),
        };
        if compact_ledger_query(self.flavor, "", scope).is_none() {
            return Ok(None);
        }
        let Some(ledger) = self.ledger_pipe(instance_keys, "engine_ledger").await? else {
            return Ok(None);
        };
        if !self.table_exists_sp(&ledger).await? {
            return Ok(Some(0));
        }
        let query = compact_ledger_query(self.flavor, &self.pipe_table_name(&ledger), scope)
            .expect("the flavor was checked above");
        self.exec_params_checked(&query, &[SqlParam::Text(parent_ref.to_string()), last])
            .await
            .map(Some)
            .map_err(be)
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
    /// parent against the stored cursors, so the ledgers of pipes that no longer sync (or have
    /// no consumer) shrink too. A stale cursor only holds entries back. Failures are logged.
    pub(crate) async fn compact_engine_ledger_once(&self, sp: &SqlPipe) {
        if sp.pipe().metric_key() != "engine_ledger" {
            return;
        }
        let unread_since = Utc::now() - meerschaum_connector::pipe_ops::ENGINE_LEDGER_UNREAD_WINDOW;
        let result = async {
            let cursors = match self
                .ledger_pipe(sp.pipe().instance_keys(), "engine_cursors")
                .await?
            {
                Some(c) if self.table_exists_sp(&c).await? => Some(self.pipe_table_name(&c)),
                _ => None,
            };
            let Some(query) = compact_ledger_query(
                self.flavor,
                &self.pipe_table_name(sp),
                LedgerScope::All(cursors.as_deref()),
            ) else {
                return Ok(0);
            };
            self.exec_params_checked(&query, &[since_param(self.flavor, unread_since)])
                .await
                .map_err(be)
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
    /// keeps working as one (an older release still reads and writes it). Failures are logged.
    pub(crate) async fn upgrade_engine_ledger(&self, sp: &SqlPipe) {
        if !self.flavor.is_timescaledb()
            || sp.pipe().metric_key() != "engine_ledger"
            || !self.is_hypertable(sp).await
        {
            return;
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
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compaction_keeps_the_newest_entry_and_what_cursors_need() {
        let newest = "l.seq < (SELECT MAX(m.seq) FROM \"l\" m WHERE m.pipe_ref = l.pipe_ref)";
        let q = compact_ledger_query(Flavor::Timescaledb, "\"l\"", LedgerScope::Through).unwrap();
        assert_eq!(
            q,
            format!("DELETE FROM \"l\" AS l WHERE l.pipe_ref = $1 AND {newest} AND l.seq <= $2")
        );
        let q = compact_ledger_query(Flavor::Sqlite, "\"l\"", LedgerScope::Unread).unwrap();
        assert!(q.contains("l.pipe_ref = ? AND "), "{q}");
        assert!(q.ends_with("AND datetime(l.created) < datetime(?)"), "{q}");

        let q = compact_ledger_query(Flavor::Postgresql, "\"l\"", LedgerScope::All(Some("\"c\"")))
            .unwrap();
        assert!(q.contains(newest), "{q}");
        assert!(
            q.contains("l.seq <= (SELECT MIN(c.seq) FROM \"c\" c"),
            "{q}"
        );
        assert!(q.contains("AND l.created < $1"), "{q}");
        assert!(
            !q.contains("pipe_ref = $1") && !q.contains("MAX(c.seq)"),
            "{q}"
        );
        let q = compact_ledger_query(Flavor::Sqlite, "\"l\"", LedgerScope::All(None)).unwrap();
        assert!(
            q.ends_with(&format!("{newest} AND datetime(l.created) < datetime(?)")),
            "{q}"
        );

        assert!(compact_ledger_query(Flavor::Mysql, "l", LedgerScope::Through).is_none());
        assert!(compact_ledger_query(Flavor::Mssql, "l", LedgerScope::Unread).is_none());
    }
}
