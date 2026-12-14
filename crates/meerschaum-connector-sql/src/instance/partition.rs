//! Runtime native range partitioning (`meerschaum/connectors/sql/_partition.py`): creating the
//! partitions a frame needs before insert, partition introspection and `partition_pipe`.

use chrono::TimeDelta;
use futures_util::TryStreamExt;
use meerschaum_connector::{
    DataQuery, DateBound, ShadowFlushSupport, ShadowSwapOutcome, SyncOptions,
};
use meerschaum_core::{Map, Pipe, SuccessTuple, Value};
use meerschaum_kernel::Frame;
use meerschaum_kernel::enforce::{PipeInput, pipe_enforce_dtypes};
use meerschaum_kernel::value::Value as KValue;

use crate::driver::{SqlValue, batches_to_frame};
use crate::flavor::Flavor;
use crate::pipe::{ChunkInterval, ChunkIntervalArg, SqlPipe};
use crate::queries::partition::{
    PartitionValue, get_mssql_max_partition_boundary_query, get_mssql_partition_creation_queries,
    get_mssql_split_partition_queries, get_mysql_add_partition_queries,
    get_mysql_max_partition_bound_query, get_partition_count_query, get_pg_is_partitioned_query,
    get_pg_partition_creation_queries, get_set_chunk_time_interval_query,
    get_timescaledb_chunk_count_query, parse_mssql_max_partition_boundary,
    parse_mysql_max_partition_bound, partition_literal, partition_name, partition_ranges,
    partition_scheme_name, should_partition,
};

use super::data::{DataQueryOptions, get_chunk_bounds};
use super::values::py_datetime;
use super::{SqlConnector, frame_docs, kv_str};

/// Target row budget per chunk read while copying a live table into a repartitioned shadow table.
const TARGET_ROWS_PER_COPY_CHUNK: i64 = 50_000;
/// Upper bound on the number of copy windows issued during a shadow-table repartition.
const MAX_COPY_CHUNKS: i64 = 10_000;
/// Minimum datetime copy window (1 minute, in microseconds).
const MIN_DATETIME_COPY_STEP_MICROS: i64 = 60_000_000;

/// `_normalize_boundary(val)`: datetimes and integers as partition values; dates become
/// midnight datetimes.
fn partition_value_of(v: &KValue) -> Option<PartitionValue> {
    match v {
        KValue::Datetime(dt) => Some(PartitionValue::DateTime(py_datetime(dt))),
        KValue::Int(i) => Some(PartitionValue::Int(*i)),
        KValue::Float(f) if !f.is_nan() => Some(PartitionValue::Int(*f as i64)),
        KValue::Date(d) => Some(PartitionValue::DateTime(
            meerschaum_core::pyfmt::PyDateTime::Naive(d.and_hms_opt(0, 0, 0).expect("midnight")),
        )),
        _ => None,
    }
}

fn pv_lt(a: &PartitionValue, b: &PartitionValue) -> bool {
    match (a, b) {
        (PartitionValue::Int(x), PartitionValue::Int(y)) => x < y,
        (PartitionValue::DateTime(x), PartitionValue::DateTime(y)) => {
            match (x.is_aware(), y.is_aware()) {
                (true, true) => x.to_utc().naive_local() < y.to_utc().naive_local(),
                _ => x.naive_local() < y.naive_local(),
            }
        }
        _ => false,
    }
}

/// The min and max datetime-axis values of a frame (`series.dropna().min()` / `.max()`).
pub fn frame_axis_bounds(df: &Frame, dt_col: &str) -> Option<(PartitionValue, PartitionValue)> {
    let data = df.data(dt_col).ok()?;
    let mut min: Option<PartitionValue> = None;
    let mut max: Option<PartitionValue> = None;
    for v in data.values() {
        if v.is_na() {
            continue;
        }
        let Some(pv) = partition_value_of(&v) else {
            continue;
        };
        if min.as_ref().is_none_or(|m| pv_lt(&pv, m)) {
            min = Some(pv);
        }
        if max.as_ref().is_none_or(|m| pv_lt(m, &pv)) {
            max = Some(pv);
        }
    }
    Some((min?, max?))
}

impl SqlConnector {
    /// `_should_partition(pipe)`.
    pub fn should_partition(&self, sp: &SqlPipe) -> bool {
        should_partition(self.flavor, sp)
    }

    /// `_get_partition_ranges_for_df(pipe, df)`: the `(lo, hi)` partitions spanning a frame.
    pub fn partition_ranges_for_frame(
        &self,
        sp: &SqlPipe,
        df: &Frame,
    ) -> Vec<(PartitionValue, PartitionValue)> {
        let Some(dt_col) = sp.column("datetime") else {
            return Vec::new();
        };
        if !df.contains(&dt_col) {
            return Vec::new();
        }
        let Some((min_val, max_val)) = frame_axis_bounds(df, &dt_col) else {
            return Vec::new();
        };
        let Ok(interval) = sp.chunk_interval() else {
            return Vec::new();
        };
        let (ranges, capped) = partition_ranges(
            min_val,
            max_val,
            interval,
            self.settings.max_partitions_per_sync,
        );
        if capped {
            tracing::warn!(
                "Reached the {}-partition limit for {}; consider a larger `chunk_minutes`.",
                self.settings.max_partitions_per_sync,
                sp.pipe()
            );
        }
        ranges
    }

    /// `_create_missing_partitions(pipe, df)`: create any range partitions a frame needs
    /// before its rows are inserted (a no-op success for non-partitioned pipes).
    pub async fn create_missing_partitions(&self, sp: &SqlPipe, df: &Frame) -> SuccessTuple {
        if !self.should_partition(sp) {
            return SuccessTuple::ok("Pipe is not partitioned.");
        }
        if df.height() == 0 {
            return SuccessTuple::ok("No rows to partition.");
        }
        if self.flavor.pg_partition() {
            return self.create_missing_partitions_pg(sp, df).await;
        }
        if self.flavor.mysql_partition() {
            return self.create_missing_partitions_mysql(sp, df).await;
        }
        if self.flavor.mssql_partition() {
            return self.create_missing_partitions_mssql(sp, df).await;
        }
        SuccessTuple::ok("Pipe is not partitioned.")
    }

    /// `_get_mssql_partition_creation_queries(pipe, df)`: the partition scheme name and the
    /// queries creating the partition function and scheme, run before `CREATE TABLE`.
    pub(crate) fn mssql_partition_creation(
        &self,
        sp: &SqlPipe,
        df: &Frame,
    ) -> (String, Vec<String>) {
        let boundaries: Vec<PartitionValue> = self
            .partition_ranges_for_frame(sp, df)
            .into_iter()
            .map(|(lo, _)| lo)
            .collect();
        (
            partition_scheme_name(self.flavor, &sp.target),
            get_mssql_partition_creation_queries(sp, &boundaries),
        )
    }

    /// `_get_mssql_max_partition_boundary(pipe)`.
    pub async fn get_mssql_max_partition_boundary(&self, sp: &SqlPipe) -> Option<PartitionValue> {
        let query = get_mssql_max_partition_boundary_query(sp);
        let text = match self.value(&query).await? {
            SqlValue::Null => return None,
            v => v.to_string(),
        };
        parse_mssql_max_partition_boundary(&text, sp.is_int_axis())
    }

    /// `_create_missing_partitions_mssql(pipe, df)`: extend the partition function upward with
    /// `SPLIT RANGE` (each after `NEXT USED`).
    async fn create_missing_partitions_mssql(&self, sp: &SqlPipe, df: &Frame) -> SuccessTuple {
        let Some(dt_col) = sp.column("datetime").filter(|c| df.contains(c)) else {
            return SuccessTuple::ok("No partitions to create.");
        };
        let Some((_, max_val)) = frame_axis_bounds(df, &dt_col) else {
            return SuccessTuple::ok("No partitions to create.");
        };
        let Some(max_bound) = self.get_mssql_max_partition_boundary(sp).await else {
            return SuccessTuple::ok("No partitions to create.");
        };
        let Ok(interval) = sp.chunk_interval() else {
            return SuccessTuple::ok("No partitions to create.");
        };
        let max_parts = self.settings.max_partitions_per_sync;
        let queries =
            get_mssql_split_partition_queries(sp, max_bound, max_val, interval, max_parts);
        if queries.is_empty() {
            return SuccessTuple::ok("No partitions to create.");
        }
        let count = queries.len() / 2;
        if count >= max_parts {
            tracing::warn!(
                "Reached the {max_parts}-partition limit for {}; consider a larger `chunk_minutes`.",
                sp.pipe()
            );
        }
        if !self.exec_queries_all(&queries, true, true).await {
            return SuccessTuple::fail(format!("Failed to split partitions for {}.", sp.pipe()));
        }
        SuccessTuple::ok(format!("Split {count} partition(s) for {}.", sp.pipe()))
    }

    async fn create_missing_partitions_pg(&self, sp: &SqlPipe, df: &Frame) -> SuccessTuple {
        let ranges = self.partition_ranges_for_frame(sp, df);
        if ranges.is_empty() {
            return SuccessTuple::ok("No partitions to create.");
        }
        // Guard against a pre-existing PLAIN table.
        let is_partitioned = self
            .value(&get_pg_is_partitioned_query(&self.ctx(), sp))
            .await
            .is_some();
        if !is_partitioned {
            return SuccessTuple::ok(format!(
                "{} target table is not partitioned; skipping partition creation.",
                sp.pipe()
            ));
        }
        let created = if sp.pipe().temporary
            && sp.pipe().connector_keys() == "mrsm"
            && meerschaum_connector::mutation::current().is_some()
        {
            self.attach_internal_pg_partitions(sp, &ranges)
                .await
                .map_err(|error| {
                    tracing::warn!("Failed to attach partitions for {}: {error}", sp.pipe())
                })
                .is_ok()
        } else {
            let queries = get_pg_partition_creation_queries(&self.ctx(), sp, &ranges);
            self.exec_queries_all(&queries, true, true).await
        };
        if !created {
            return SuccessTuple::fail(format!("Failed to create partitions for {}.", sp.pipe()));
        }
        SuccessTuple::ok(format!(
            "Ensured {} partition(s) for {}.",
            ranges.len(),
            sp.pipe()
        ))
    }

    /// Creating a partition with `PARTITION OF` takes an exclusive parent lock.
    /// The native writer's authorization check reads engine history on a different
    /// connection, so use ATTACH PARTITION to keep the existing parent readable.
    async fn attach_internal_pg_partitions(
        &self,
        sp: &SqlPipe,
        ranges: &[(PartitionValue, PartitionValue)],
    ) -> crate::error::Result<()> {
        use crate::ident::sql_item_name;

        let schema = self.get_pipe_schema(sp);
        let parent = sql_item_name(&sp.target, self.flavor, schema.as_deref());
        let parent_literal = parent.replace('\'', "''");
        let mut tx = self.driver.begin_write().await?;
        let result = async {
            // Serialize the check and attach even when several processes need the same range.
            tx.exec(&format!("LOCK TABLE ONLY {parent} IN SHARE UPDATE EXCLUSIVE MODE"))
                .await?;
            let has_default = tx
                .read_frame(&format!(
                    "SELECT 1 FROM pg_partitioned_table WHERE partrelid = to_regclass('{parent_literal}') AND partdefid <> 0"
                ))
                .await?
                .height() != 0;
            for &(lo, hi) in ranges {
                let child = sql_item_name(
                    &partition_name(self.flavor, &sp.target, lo),
                    self.flavor,
                    schema.as_deref(),
                );
                let child_literal = child.replace('\'', "''");
                if tx
                    .read_frame(&format!(
                        "SELECT 1 FROM pg_inherits WHERE inhparent = to_regclass('{parent_literal}') AND inhrelid = to_regclass('{child_literal}')"
                    ))
                    .await?
                    .height() != 0
                {
                    continue;
                }
                if has_default {
                    return Err(crate::SqlError::InvalidArgument(
                        "Scoped attachment cannot lock an internal history table's default partition."
                            .into(),
                    ));
                }
                tx.exec(&format!("CREATE TABLE {child} (LIKE {parent} INCLUDING ALL)"))
                    .await?;
                tx.exec(&format!(
                    "ALTER TABLE {parent} ATTACH PARTITION {child} FOR VALUES FROM ({}) TO ({})",
                    partition_literal(self.flavor, lo),
                    partition_literal(self.flavor, hi)
                ))
                .await?;
            }
            Ok(())
        }
        .await;
        match result {
            Ok(()) => tx.commit().await,
            Err(error) => {
                tx.rollback().await?;
                Err(error)
            }
        }
    }

    /// `_get_mysql_max_partition_bound(pipe)`.
    pub async fn get_mysql_max_partition_bound(&self, sp: &SqlPipe) -> Option<PartitionValue> {
        let query = get_mysql_max_partition_bound_query(&self.ctx(), sp, self.database())?;
        let df = self.read(&query).await.ok()?;
        let descriptions: Vec<String> = frame_docs(&df)
            .iter()
            .filter_map(|d| {
                d.iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("PARTITION_DESCRIPTION"))
                    .and_then(|(_, v)| kv_str(Some(v)))
            })
            .collect();
        if descriptions.is_empty() {
            return None;
        }
        let dt_col = sp.column("datetime");
        let dt_dtype = dt_col
            .as_ref()
            .and_then(|c| sp.dtype(c))
            .unwrap_or_else(|| "datetime".into());
        parse_mysql_max_partition_bound(&descriptions, dt_dtype.to_lowercase().contains("int"))
    }

    async fn create_missing_partitions_mysql(&self, sp: &SqlPipe, df: &Frame) -> SuccessTuple {
        let Some(dt_col) = sp.column("datetime").filter(|c| df.contains(c)) else {
            return SuccessTuple::ok("No partitions to create.");
        };
        let Some((_, max_val)) = frame_axis_bounds(df, &dt_col) else {
            return SuccessTuple::ok("No partitions to create.");
        };
        let Some(max_bound) = self.get_mysql_max_partition_bound(sp).await else {
            // No partitions exist (table created without them); nothing we can extend.
            return SuccessTuple::ok("No partitions to create.");
        };
        let Ok(interval) = sp.chunk_interval() else {
            return SuccessTuple::ok("No partitions to create.");
        };
        let queries = get_mysql_add_partition_queries(
            &self.ctx(),
            sp,
            max_bound,
            max_val,
            interval,
            self.settings.max_partitions_per_sync,
        );
        if queries.is_empty() {
            return SuccessTuple::ok("No partitions to create.");
        }
        if queries.len() >= self.settings.max_partitions_per_sync {
            tracing::warn!(
                "Reached the {}-partition limit for {}; consider a larger `chunk_minutes`.",
                self.settings.max_partitions_per_sync,
                sp.pipe()
            );
        }
        if !self.exec_queries_all(&queries, true, true).await {
            return SuccessTuple::fail(format!("Failed to add partitions for {}.", sp.pipe()));
        }
        SuccessTuple::ok(format!(
            "Added {} partition(s) to {}.",
            queries.len(),
            sp.pipe()
        ))
    }

    /// `_get_partition_count(pipe)`.
    pub async fn get_partition_count(&self, sp: &SqlPipe) -> Option<i64> {
        let query = get_partition_count_query(&self.ctx(), sp, self.database())?;
        let v = self.value(&query).await?.as_i64()?;
        Some(if self.flavor.mssql_partition() {
            v + 1
        } else {
            v
        })
    }

    /// `_get_chunk_count_timescaledb(pipe)`.
    pub async fn get_chunk_count_timescaledb(&self, sp: &SqlPipe) -> Option<i64> {
        let query = get_timescaledb_chunk_count_query(&self.ctx(), sp);
        self.value(&query).await?.as_i64()
    }

    /// `get_partition_info(pipe)`: `{flavor, partitioned, count, interval}` for
    /// `show partitions` (`interval` in minutes for datetime axes, axis units otherwise).
    pub async fn get_partition_info(&self, pipe: &Pipe) -> Map {
        self.partition_info(pipe, false).await
    }

    /// Native display metadata with datetime intervals represented as `{seconds: value}`.
    /// The public compatibility method keeps integer minutes; both paths use one query.
    pub async fn get_partition_info_typed(&self, pipe: &Pipe) -> Map {
        self.partition_info(pipe, true).await
    }

    async fn partition_info(&self, pipe: &Pipe, typed_interval: bool) -> Map {
        let mut info = Map::new();
        info.insert("flavor".into(), Value::Str(self.flavor.as_str().into()));
        info.insert("partitioned".into(), Value::Bool(false));
        info.insert("count".into(), Value::Null);
        info.insert("interval".into(), Value::Null);
        let Ok(sp) = self.sql_pipe(pipe) else {
            return info;
        };
        if !self
            .table_exists(&sp.target, self.get_pipe_schema(&sp).as_deref())
            .await
        {
            return info;
        }
        let interval_value = |sp: &SqlPipe| match sp.chunk_interval() {
            Ok(interval) => partition_interval_value(interval, typed_interval),
            Err(_) => Value::Null,
        };
        if self.flavor.is_timescaledb() {
            if !self.is_hypertable(&sp).await {
                return info;
            }
            info.insert("partitioned".into(), Value::Bool(true));
            info.insert(
                "count".into(),
                self.get_chunk_count_timescaledb(&sp)
                    .await
                    .map(Value::Int)
                    .unwrap_or(Value::Null),
            );
            info.insert("interval".into(), interval_value(&sp));
            return info;
        }
        if !self.should_partition(&sp) {
            return info;
        }
        let Some(count) = self.get_partition_count(&sp).await.filter(|c| *c != 0) else {
            return info;
        };
        info.insert("partitioned".into(), Value::Bool(true));
        info.insert("count".into(), Value::Int(count));
        info.insert("interval".into(), interval_value(&sp));
        info
    }

    /// `partition_pipe(pipe, chunk_minutes)`: rebuild the target table at a new partition width
    /// (TimescaleDB: `set_chunk_time_interval` for future chunks).
    pub async fn partition_pipe(&self, pipe: &Pipe, chunk_minutes: Option<i64>) -> SuccessTuple {
        self.partition_pipe_with_options(pipe, chunk_minutes, false)
            .await
    }

    /// Repartition `pipe` to `chunk_minutes` (defaulting to its configured `verify.chunk_minutes`).
    ///
    /// On TimescaleDB, `rewrite = false` calls `set_chunk_time_interval()` for future chunks only;
    /// `rewrite = true` copies existing rows in bounded chunks into a new shadow hypertable and
    /// swaps it atomically. Non-TimescaleDB flavors with shadow-swap support always use the atomic
    /// shadow-table rebuild.
    pub async fn partition_pipe_with_options(
        &self,
        pipe: &Pipe,
        chunk_minutes: Option<i64>,
        rewrite: bool,
    ) -> SuccessTuple {
        self.partition_pipe_with_parameters_options(pipe, chunk_minutes, rewrite)
            .await
            .0
    }

    /// Return the parameter patch applied during repartitioning, including on a later failure.
    pub async fn partition_pipe_with_parameters(
        &self,
        pipe: &Pipe,
        chunk_minutes: Option<i64>,
    ) -> (SuccessTuple, Map) {
        self.partition_pipe_with_parameters_options(pipe, chunk_minutes, false)
            .await
    }

    /// Like [`Self::partition_pipe_with_parameters`], with `rewrite` controlling whether
    /// TimescaleDB hypertables rebuild existing chunks via an atomic shadow-table swap.
    pub async fn partition_pipe_with_parameters_options(
        &self,
        pipe: &Pipe,
        chunk_minutes: Option<i64>,
        rewrite: bool,
    ) -> (SuccessTuple, Map) {
        let mut changed = Map::new();
        if let Err(e) = self.ensure_schema().await {
            return (SuccessTuple::fail(e.to_string()), changed);
        }
        if let Some(refused) = self.protected_refusal(pipe, "repartition") {
            return (refused, changed);
        }
        // Repartitioning changes the table (`drop`) and records the new width in the
        // parameters (`parameters`); a shadow-table rewrite also swaps the table (`flush`).
        let mut lock_ops = vec![
            meerschaum_core::access::LockOp::Schema,
            meerschaum_core::access::LockOp::EditParameters,
        ];
        if rewrite {
            lock_ops.push(meerschaum_core::access::LockOp::Flush);
        }
        for op in lock_ops {
            if let Some(refused) = self.lock_refusal(pipe, op).await {
                return (refused, changed);
            }
        }
        let pipe = &self.prepare_pipe(pipe).await;
        let result =
            Box::pin(self.partition_pipe_inner(pipe, chunk_minutes, rewrite, &mut changed)).await;
        (result, changed)
    }

    async fn partition_pipe_inner(
        &self,
        pipe: &Pipe,
        chunk_minutes: Option<i64>,
        rewrite: bool,
        changed: &mut Map,
    ) -> SuccessTuple {
        let flavor = self.flavor;
        if !(flavor.partitionable() || flavor.is_timescaledb()) {
            return SuccessTuple::fail(format!(
                "Repartitioning is not supported for flavor '{}'.",
                flavor.as_str()
            ));
        }
        let sp = match self.sql_pipe(pipe) {
            Ok(sp) => sp,
            Err(e) => return SuccessTuple::fail(e.to_string()),
        };
        let is_timescaledb = flavor.is_timescaledb();
        if !is_timescaledb && !self.should_partition(&sp) {
            return SuccessTuple::fail(format!(
                "{pipe} is not partitioned. Set `hypertable` to `True` (and define a `datetime` column) to enable native range partitioning."
            ));
        }
        if is_timescaledb && rewrite && !sp.hypertable() {
            return SuccessTuple::fail(format!(
                "{pipe} has `hypertable` set to false; enable `hypertable` to rewrite it as a hypertable."
            ));
        }
        if sp.column("datetime").is_none() {
            return SuccessTuple::fail(format!("{pipe} has no `datetime` column to partition by."));
        }
        if !self
            .table_exists(&sp.target, self.get_pipe_schema(&sp).as_deref())
            .await
        {
            return SuccessTuple::fail(format!("{pipe} does not exist; nothing to repartition."));
        }
        let configured = sp
            .param("verify")
            .and_then(|v| v.get("chunk_minutes"))
            .filter(|v| v.truthy())
            .cloned();
        let new_minutes = match chunk_minutes {
            Some(m) => Value::Int(m),
            None => configured.unwrap_or(Value::Int(self.settings.pipe_defaults.chunk_minutes)),
        };
        let new_minutes = match new_minutes {
            Value::Int(m) if m > 0 => m,
            other => {
                return SuccessTuple::fail(format!(
                    "Invalid chunk interval '{}'; must be a positive integer of minutes.",
                    other.py_str()
                ));
            }
        };
        let mut patch = Map::new();
        let mut verify = Map::new();
        verify.insert("chunk_minutes".into(), Value::Int(new_minutes));
        patch.insert("verify".into(), Value::Map(verify));

        if is_timescaledb && !rewrite {
            let query = match get_set_chunk_time_interval_query(&self.ctx(), &sp, new_minutes) {
                Ok(q) => q,
                Err(e) => return SuccessTuple::fail(e.to_string()),
            };
            if self.exec(&query).await.is_none() {
                return SuccessTuple::fail(format!("Failed to set chunk interval for {pipe}."));
            }
            let interval =
                sp.chunk_interval_with(ChunkIntervalArg::Delta(TimeDelta::minutes(new_minutes)));
            let mut updated = pipe.clone();
            *changed = patch.clone();
            updated.update_parameters(patch);
            let _ = self.edit_pipe(&updated, false).await;
            let desc = match interval {
                Ok(ChunkInterval::Int(i)) => {
                    format!("{} epoch units", meerschaum_core::pyfmt::thousands(i))
                }
                _ => format!("{new_minutes} minutes"),
            };
            return SuccessTuple::ok(format!(
                "Set chunk interval for {pipe} to {desc} (applies to future chunks; existing chunks are unchanged)."
            ));
        }

        if !is_timescaledb && !rewrite {
            let current = sp.chunk_interval();
            let new =
                sp.chunk_interval_with(ChunkIntervalArg::Delta(TimeDelta::minutes(new_minutes)));
            if let (Ok(c), Ok(n)) = (&current, &new)
                && c == n
            {
                return SuccessTuple::ok(format!(
                    "{pipe} is already partitioned at {new_minutes} minutes."
                ));
            }
        }

        let mut updated = pipe.clone();
        updated.update_parameters(patch.clone());

        if self.shadow_flush_support(&updated) == ShadowFlushSupport::Supported {
            if let Some(refused) = self
                .lock_refusal(pipe, meerschaum_core::access::LockOp::Flush)
                .await
            {
                return refused;
            }
            return Box::pin(self.repartition_via_shadow(
                pipe,
                &updated,
                new_minutes,
                is_timescaledb,
                patch,
                changed,
            ))
            .await;
        }

        // Fallback only for flavors where atomic shadow swaps are unsupported (e.g. partitioned
        // MSSQL, whose named partition schemes/functions cannot be swapped atomically).
        let rowcount_before = self
            .get_pipe_rowcount(pipe, &DataQuery::default())
            .await
            .ok()
            .flatten();
        let df = match self.get_pipe_data(pipe, &DataQuery::default()).await {
            Ok(Some(df)) => df,
            _ => {
                return SuccessTuple::fail(format!(
                    "Could not read data for {pipe}; aborting repartition."
                ));
            }
        };
        *changed = patch;
        if !updated.temporary {
            let res = self.edit_pipe(&updated, false).await;
            if !res.success {
                return SuccessTuple::fail(format!(
                    "Failed to persist new partition width for {pipe}:\n{}",
                    res.message
                ));
            }
        }
        let res = self.drop_pipe_table(&updated).await;
        if !res.success {
            return SuccessTuple::fail(format!(
                "Failed to drop {pipe} during repartition:\n{}",
                res.message
            ));
        }
        let res = self.sync_pipe(&updated, df, &SyncOptions::default()).await;
        if !res.success {
            return SuccessTuple::fail(format!(
                "Repartition of {pipe} failed during re-sync; the table was dropped and must be resynced from its source:\n{}",
                res.message
            ));
        }
        let rowcount_after = self
            .get_pipe_rowcount(&updated, &DataQuery::default())
            .await
            .ok()
            .flatten();
        if let (Some(b), Some(a)) = (rowcount_before, rowcount_after)
            && a != b
        {
            tracing::warn!("Row count changed during repartition of {pipe} ({b} -> {a}).");
        }
        SuccessTuple::ok(format!("Repartitioned {pipe} to {new_minutes} minutes."))
    }

    /// Rebuild `pipe`'s target table into a shadow table configured at `new_minutes` by copying
    /// rows in bounded chunks, verifying the row count, and atomically swapping it into place.
    ///
    /// Live data and `mrsm_pipes` registration stay untouched if any step fails or is blocked by
    /// dependent objects (views, continuous aggregates, foreign keys).
    async fn repartition_via_shadow(
        &self,
        pipe: &Pipe,
        updated: &Pipe,
        new_minutes: i64,
        is_timescaledb: bool,
        patch: Map,
        changed: &mut Map,
    ) -> SuccessTuple {
        let rowcount_before = match self.get_pipe_rowcount(pipe, &DataQuery::default()).await {
            Ok(Some(n)) => n,
            Ok(None) => {
                return SuccessTuple::fail(format!(
                    "Could not determine row count for {pipe} before repartitioning."
                ));
            }
            Err(e) => {
                return SuccessTuple::fail(format!(
                    "Could not count rows for {pipe} before repartitioning:\n{e}"
                ));
            }
        };

        let token = &uuid::Uuid::new_v4().simple().to_string()[..8];
        let shadow_target = match self.shadow_target_name(updated, token) {
            Ok(name) => name,
            Err(e) => {
                return SuccessTuple::fail(format!(
                    "Could not create shadow table name for {pipe}: {e}"
                ));
            }
        };
        let shadow = updated.shadow_clone(&shadow_target);

        let sync_opts = SyncOptions {
            check_existing: false,
            chunksize: Some(self.settings.chunksize),
            ..Default::default()
        };

        let attempt: Result<ShadowSwapOutcome, String> = async {
            if rowcount_before == 0 {
                let empty_df = self
                    .get_pipe_data(
                        pipe,
                        &DataQuery {
                            limit: Some(0),
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(|e| format!("Could not read schema for {pipe}: {e}"))?
                    .ok_or_else(|| format!("Could not read schema for {pipe}."))?;
                let res = self.sync_pipe(&shadow, empty_df, &sync_opts).await;
                if !res.success {
                    return Err(format!(
                        "Failed to create empty shadow table for {pipe}:\n{}",
                        res.message
                    ));
                }
            } else {
                let updated_sp = self.sql_pipe(updated).map_err(|e| e.to_string())?;
                let new_interval = updated_sp.chunk_interval().map_err(|e| e.to_string())?;
                let oldest = self
                    .get_sync_time(pipe, None, false, false)
                    .await
                    .map_err(|e| format!("Could not determine oldest timestamp for {pipe}: {e}"))?;
                let newest = self
                    .get_sync_time(pipe, None, true, false)
                    .await
                    .map_err(|e| format!("Could not determine newest timestamp for {pipe}: {e}"))?;

                if let (Some(oldest), Some(newest)) = (oldest, newest) {
                    let copy_interval =
                        bounded_copy_interval(&oldest, &newest, new_interval, rowcount_before);
                    let bounds = get_chunk_bounds(
                        None,
                        None,
                        true,
                        copy_interval,
                        true,
                        Some(oldest),
                        Some(newest),
                    )
                    .map_err(|e| format!("Could not compute chunk bounds for {pipe}: {e}"))?;
                    for (begin, end) in bounds {
                        let chunk = self
                            .get_pipe_data(
                                pipe,
                                &DataQuery {
                                    begin,
                                    end,
                                    ..Default::default()
                                },
                            )
                            .await
                            .map_err(|e| format!("Could not read chunk for {pipe}: {e}"))?;
                        if let Some(df) = chunk
                            && df.height() > 0
                        {
                            let res = self.sync_pipe(&shadow, df, &sync_opts).await;
                            if !res.success {
                                return Err(format!(
                                    "Failed to copy rows into shadow table for {pipe}:\n{}",
                                    res.message
                                ));
                            }
                        }
                    }
                } else {
                    self.copy_pipe_streaming_to_shadow(pipe, &shadow, rowcount_before, &sync_opts)
                        .await?;
                }
            }

            let shadow_rowcount = self
                .get_pipe_rowcount(&shadow, &DataQuery::default())
                .await
                .map_err(|e| format!("Could not verify shadow table row count for {pipe}: {e}"))?
                .ok_or_else(|| format!("Could not determine shadow table row count for {pipe}."))?;
            if shadow_rowcount != rowcount_before {
                return Err(format!(
                    "Shadow table row count mismatch for {pipe} (expected {rowcount_before}, got {shadow_rowcount}); aborting swap and leaving live table intact."
                ));
            }
            let live_rowcount_now = self
                .get_pipe_rowcount(pipe, &DataQuery::default())
                .await
                .map_err(|e| format!("Could not re-check live row count for {pipe}: {e}"))?;
            if live_rowcount_now != Some(rowcount_before) {
                return Err(format!(
                    "Live table row count for {pipe} changed during repartition ({rowcount_before} -> {}); aborting swap and leaving live table intact.",
                    live_rowcount_now
                        .map(|n| n.to_string())
                        .unwrap_or_else(|| "unknown".into())
                ));
            }

            self.swap_shadow_pipe(updated, &shadow)
                .await
                .map_err(|e| format!("Failed to swap shadow table for {pipe}: {e}"))
        }
        .await;

        match attempt {
            Ok(ShadowSwapOutcome::Swapped) => {
                *changed = patch;
                if !updated.temporary {
                    let res = self.edit_pipe(updated, false).await;
                    if !res.success {
                        tracing::warn!(
                            "Repartitioned {pipe} via shadow swap, but failed to persist `verify.chunk_minutes`: {}",
                            res.message
                        );
                    }
                }
                if is_timescaledb {
                    let desc = match self.sql_pipe(updated).and_then(|sp| sp.chunk_interval()) {
                        Ok(ChunkInterval::Int(i)) => {
                            format!("{} epoch units", meerschaum_core::pyfmt::thousands(i))
                        }
                        _ => format!("{new_minutes} minutes"),
                    };
                    SuccessTuple::ok(format!(
                        "Repartitioned and rewrote {pipe} to {desc} via atomic shadow-table swap."
                    ))
                } else {
                    SuccessTuple::ok(format!("Repartitioned {pipe} to {new_minutes} minutes."))
                }
            }
            Ok(ShadowSwapOutcome::Blocked { reason }) => {
                let _ = self.cleanup_shadow_pipe(&shadow).await;
                SuccessTuple::fail(format!(
                    "Repartition rewrite of {pipe} was blocked and the live table was left intact: {reason}"
                ))
            }
            Err(err) => {
                let _ = self.cleanup_shadow_pipe(&shadow).await;
                SuccessTuple::fail(err)
            }
        }
    }

    /// Fallback bounded streaming copy into `shadow` when a table has rows but no non-null
    /// datetime bounds to chunk over.
    async fn copy_pipe_streaming_to_shadow(
        &self,
        pipe: &Pipe,
        shadow: &Pipe,
        rowcount_before: i64,
        sync_opts: &SyncOptions,
    ) -> Result<(), String> {
        if self.spec().max_connections() <= 1 {
            if rowcount_before > TARGET_ROWS_PER_COPY_CHUNK {
                return Err(format!(
                    "Cannot stream {rowcount_before} rows without datetime bounds for {pipe} on a single-connection pool; increase `pool_size`."
                ));
            }
            let df = self
                .get_pipe_data(pipe, &DataQuery::default())
                .await
                .map_err(|e| format!("Could not read data for {pipe}: {e}"))?
                .ok_or_else(|| format!("Could not read data for {pipe}."))?;
            let res = self.sync_pipe(shadow, df, sync_opts).await;
            if !res.success {
                return Err(format!(
                    "Failed to copy rows into shadow table for {pipe}:\n{}",
                    res.message
                ));
            }
            return Ok(());
        }
        let sp = self.bind_pipe(pipe).await.map_err(|e| e.to_string())?;
        let state = self
            .pipe_state_checked(&sp)
            .await
            .map_err(|e| e.to_string())?;
        let sql = self
            .build_data_query(
                &sp,
                &state,
                &DataQuery::default(),
                &DataQueryOptions {
                    no_order: true,
                    ..Default::default()
                },
            )
            .await
            .map_err(|e| e.to_string())?;
        let ctx = self.dtypes_ctx(&sp, &state);
        let batch_size =
            usize::try_from(self.settings.chunksize.clamp(1, TARGET_ROWS_PER_COPY_CHUNK))
                .unwrap_or(10_000);
        let mut stream = self
            .driver
            .read_stream(&sql, batch_size)
            .await
            .map_err(|e| format!("Could not stream rows for {pipe}: {e}"))?;
        while let Some(batch) = stream
            .try_next()
            .await
            .map_err(|e| format!("Error reading stream for {pipe}: {e}"))?
        {
            if batch.num_rows() == 0 {
                continue;
            }
            let frame = batches_to_frame(&[batch]).map_err(|e| e.to_string())?;
            let enforced =
                pipe_enforce_dtypes(PipeInput::Frame(frame), &ctx).map_err(|e| e.to_string())?;
            let res = self.sync_pipe(shadow, enforced, sync_opts).await;
            if !res.success {
                return Err(format!(
                    "Failed to copy streamed batch into shadow table for {pipe}:\n{}",
                    res.message
                ));
            }
        }
        Ok(())
    }

    /// The initial MySQL partitions for a new table (`_get_initial_partition_bounds`).
    pub(crate) fn initial_partition_bounds(
        &self,
        sp: &SqlPipe,
        df: &Frame,
    ) -> Vec<(String, String)> {
        let ranges = self.partition_ranges_for_frame(sp, df);
        crate::queries::partition::get_initial_partition_bounds(self.flavor, &sp.target, &ranges)
    }

    /// Whether this flavor uses inline partitions at `CREATE TABLE` (MySQL / MariaDB).
    pub(crate) fn inline_partitions(&self) -> bool {
        matches!(self.flavor, Flavor::Mysql | Flavor::Mariadb)
    }
}

/// Choose a bounded chunk width for copying `[oldest, newest]` into a shadow table so neither
/// memory per chunk nor the total number of chunk queries can grow unbounded.
fn bounded_copy_interval(
    oldest: &DateBound,
    newest: &DateBound,
    preferred: ChunkInterval,
    rowcount: i64,
) -> ChunkInterval {
    let (span, is_int) = match (oldest, newest) {
        (DateBound::Int(lo), DateBound::Int(hi)) => (hi.saturating_sub(*lo), true),
        (DateBound::Datetime(lo), DateBound::Datetime(hi)) => (
            hi.utc
                .and_utc()
                .timestamp_micros()
                .saturating_sub(lo.utc.and_utc().timestamp_micros()),
            false,
        ),
        _ => return preferred,
    };
    if span <= 0 {
        return preferred;
    }
    let min_step = if is_int {
        1
    } else {
        MIN_DATETIME_COPY_STEP_MICROS
    };
    let mut step = match preferred {
        ChunkInterval::Int(i) => i.max(1),
        ChunkInterval::Delta(d) => d.num_microseconds().unwrap_or(i64::MAX).max(min_step),
    };
    let desired_chunks = (rowcount.max(1) / TARGET_ROWS_PER_COPY_CHUNK).clamp(1, MAX_COPY_CHUNKS);
    let est_chunks = (span / step).max(1);
    if est_chunks < desired_chunks {
        step = (span / desired_chunks).max(min_step);
    }
    if span / step > MAX_COPY_CHUNKS {
        step = (span / MAX_COPY_CHUNKS).saturating_add(1).max(min_step);
    }
    if is_int {
        ChunkInterval::Int(step)
    } else {
        ChunkInterval::Delta(TimeDelta::microseconds(step))
    }
}

fn partition_interval_value(interval: ChunkInterval, typed: bool) -> Value {
    match interval {
        ChunkInterval::Int(i) => Value::Int(i),
        ChunkInterval::Delta(d) if typed => Value::Map(Map::from_iter([(
            "seconds".into(),
            Value::Float(d.num_milliseconds() as f64 / 1000.0),
        )])),
        ChunkInterval::Delta(d) => Value::Int(d.num_minutes()),
    }
}

#[cfg(test)]
mod interval_tests {
    use super::*;
    use chrono::NaiveDate;
    use meerschaum_kernel::value::DateTimeValue;

    fn dt_bound(year: i32, month: u32, day: u32) -> DateBound {
        DateBound::Datetime(DateTimeValue {
            utc: NaiveDate::from_ymd_opt(year, month, day)
                .unwrap()
                .and_hms_opt(0, 0, 0)
                .unwrap(),
            tz: None,
        })
    }

    #[test]
    fn datetime_metadata_keeps_kind_without_changing_compatibility_minutes() {
        let day = ChunkInterval::Delta(TimeDelta::days(1));
        assert_eq!(partition_interval_value(day, false), Value::Int(1440));
        assert_eq!(
            partition_interval_value(day, true),
            Value::Map(Map::from_iter([("seconds".into(), Value::Float(86400.0)),]))
        );
        assert_eq!(
            partition_interval_value(ChunkInterval::Int(1440), true),
            Value::Int(1440)
        );
    }

    #[test]
    fn bounded_copy_interval_subdivides_dense_tables_and_caps_huge_spans() {
        // Normal 2-year span with 30-day interval and moderate rows keeps 30-day chunks.
        let thirty_days = ChunkInterval::Delta(TimeDelta::days(30));
        let normal = bounded_copy_interval(
            &dt_bound(2024, 1, 1),
            &dt_bound(2026, 1, 1),
            thirty_days,
            100_000,
        );
        assert_eq!(normal, thirty_days);

        // Dense table (5M rows in 10 days) subdivides a 30-day chunk interval into ~100 chunks.
        let dense = bounded_copy_interval(
            &dt_bound(2025, 1, 1),
            &dt_bound(2025, 1, 11),
            thirty_days,
            5_000_000,
        );
        let ChunkInterval::Delta(dense_delta) = dense else {
            panic!("expected Delta");
        };
        assert!(dense_delta < TimeDelta::hours(6), "{dense_delta:?}");
        assert!(dense_delta >= TimeDelta::minutes(1), "{dense_delta:?}");

        // Huge span (50 years) with 1-minute interval widens so total chunks <= MAX_COPY_CHUNKS.
        let tiny = ChunkInterval::Delta(TimeDelta::minutes(1));
        let capped =
            bounded_copy_interval(&dt_bound(1975, 1, 1), &dt_bound(2025, 1, 1), tiny, 10_000);
        let ChunkInterval::Delta(capped_delta) = capped else {
            panic!("expected Delta");
        };
        let span_us = dt_bound(2025, 1, 1);
        let lo_us = dt_bound(1975, 1, 1);
        let bounds =
            get_chunk_bounds(None, None, true, capped, true, Some(lo_us), Some(span_us)).unwrap();
        assert!(
            bounds.len() <= (MAX_COPY_CHUNKS as usize) + 2,
            "{}",
            bounds.len()
        );
        assert!(capped_delta > TimeDelta::days(1), "{capped_delta:?}");

        // Integer axis behaves symmetrically.
        let int_iv = bounded_copy_interval(
            &DateBound::Int(0),
            &DateBound::Int(100_000_000),
            ChunkInterval::Int(1),
            100,
        );
        assert!(matches!(int_iv, ChunkInterval::Int(s) if s >= 10_000));
    }
}
