//! The `Connector` and `InstanceConnector` traits (port of `meerschaum/connectors/_Connector.py`
//! and `meerschaum/connectors/instance/_InstanceConnector.py`).
//!
//! These traits are shared by every instance connector (`meerschaum-connector-sql`, `meerschaum-connector-valkey`,
//! the `APIConnector` in `meerschaum-connector-api`), the engine and the server. They need
//! `meerschaum-core` (keys, parameters, users, tokens, `SuccessTuple`) and `meerschaum-kernel`
//! (`Frame`).
//!
//! Every method mirrors one Python method; its doc comment carries the Python docstring's
//! contract. Methods that return a `SuccessTuple` in Python return [`SuccessTuple`] here (failures
//! are values, never errors). Methods that return data return [`ConnectorResult`], where `Err`
//! replaces a Python exception (or a `NotImplementedError` for an unimplemented optional method).
//!
//! Default implementations follow the Python base class: the optional maintenance methods return
//! the same failure messages, and users, plugins and tokens are implemented generically on top of
//! the internal pipes (`get_users_pipe()`, `get_plugins_pipe()`, `get_tokens_pipe()`) exactly as
//! `meerschaum/connectors/instance/_users.py`, `_plugins.py` and `_tokens.py` do.

use std::time::Duration;

use indexmap::IndexMap;
use meerschaum_core::users::{Token, User};
use meerschaum_core::{Map, Pipe, SuccessTuple, Value};
use meerschaum_kernel::Frame;
use meerschaum_kernel::value::{DateTimeValue, Value as KValue};
use uuid::Uuid;

pub use async_trait::async_trait;

use crate::models::TokenModel;
use crate::pipe_ops;
use crate::schema::SchemaPlan;

mod arguments;
mod catalog;
mod rename;

pub use arguments::{
    CPI_FIRST_POINT, CPI_PRIME, CpiPolynomials, CpiSamples, CpiSeries, DataQuery, DateBound,
    PipeId, SyncOptions,
};
pub use catalog::{ColumnIndexInfo, PipeKeysEntry, PipesKeys, PipesKeysQuery, PluginRecord};
pub use rename::{RenamePipeReport, RenamePipeRequest, RenameReference, RenameStateTableCount};

/// Whether an instance supports building a pipe into a shadow table and atomically swapping it
/// into place during a clearing flush.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShadowFlushSupport {
    /// Atomic shadow-table build and swap is supported.
    Supported,
    /// Atomic shadow-table swap is not supported on this instance or pipe; callers should warn and
    /// fall back to in-place clearing when clearing was explicitly requested.
    Unsupported {
        /// Human-readable reason why shadow swap is unavailable.
        reason: String,
    },
}

/// Outcome of swapping a populated shadow table into a live pipe's target table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShadowSwapOutcome {
    /// The shadow table replaced the live table atomically.
    Swapped,
    /// Dependent objects (views, foreign keys, etc.) prevented replacing the live table; the live
    /// table was left untouched.
    Blocked {
        /// Human-readable explanation of why the swap was refused.
        reason: String,
    },
}

/// The error type for connector methods that return data.
#[derive(Debug, thiserror::Error)]
pub enum ConnectorError {
    /// The method is not implemented for this connector type (Python `NotImplementedError`).
    #[error("{0}")]
    NotImplemented(String),
    /// The backend (database, Valkey server, HTTP transport) failed.
    #[error("{0}")]
    Backend(String),
    /// An HTTP response with an error status.
    #[error("HTTP {status}: {body}")]
    Http {
        /// The status code.
        status: u16,
        /// The response body.
        body: String,
    },
    /// A FastAPI-style `{"detail": ...}` error response.
    #[error("{0}")]
    Detail(String),
    /// Invalid input or an unparseable response.
    #[error("{0}")]
    Invalid(String),
    /// JSON (de)serialization failed.
    #[error(transparent)]
    Json(#[from] serde_json::Error),
}

/// The result type for connector methods that return data.
pub type ConnectorResult<T> = Result<T, ConnectorError>;

/// A base connector (`meerschaum.connectors.Connector`): `type:label` keys and a source of data.
#[async_trait]
pub trait Connector: Send + Sync {
    /// The connector type (`'sql'`, `'api'`, `'valkey'`, ...).
    fn connector_type(&self) -> &str;

    /// The connector label.
    fn label(&self) -> &str;

    /// `str(connector)`: `'type:label'`.
    fn connector_keys(&self) -> String {
        format!("{}:{}", self.connector_type(), self.label())
    }

    /// A native description of the actual configured API client. Execution aliases and
    /// request-authentication clients cannot expose their caller credentials as a service.
    /// This description alone never authorizes a native self-API binding.
    fn native_api_target(&self) -> Option<crate::api_target::NativeApiTarget> {
        None
    }

    /// `IS_THREAD_SAFE`: whether concurrent reads may share this connector.
    fn is_thread_safe(&self) -> bool {
        false
    }

    /// Refuse a pipe target reserved for this connector's own catalog or storage machinery.
    /// This synchronous native policy is independent of administrator/protected-write bypasses.
    /// Ordinary connectors have no additional reserved target families.
    fn pipe_target_refusal(&self, _pipe: &Pipe) -> Option<String> {
        None
    }

    /// `connector.protected`: whether the connector's attributes mark it protected
    /// (`protected: true`). Every mutation the core makes through a protected connector is
    /// refused unless writes are allowed (`--allow-protected`, `MRSM_ALLOW_PROTECTED=1`; see
    /// [`meerschaum_core::protected`] and [`crate::policy::protected_refusal`]). Reads are
    /// never blocked. The default is `false`.
    fn is_protected(&self) -> bool {
        false
    }

    /// Return whether a connection may be established.
    async fn test_connection(&self) -> ConnectorResult<bool>;

    /// Return new data for `pipe` between `begin` and `end` (`fetch(pipe, begin, end, params)`).
    ///
    /// Source connectors return a frame of new rows; the default raises `NotImplementedError`.
    async fn fetch(&self, pipe: &Pipe, query: &DataQuery) -> ConnectorResult<Option<Frame>> {
        let _ = (pipe, query);
        Err(ConnectorError::NotImplemented(format!(
            "`fetch()` is not implemented for connectors of type '{}'.",
            self.connector_type()
        )))
    }

    /// The source's own `get_sync_time(pipe, params, newest, remote=True)`
    /// (`Pipe.get_sync_time(remote=True)`): the newest (oldest) datetime-axis value of the
    /// remote table. The default is `NotImplemented` with v4's warning text.
    async fn get_sync_time_remote(
        &self,
        pipe: &Pipe,
        params: Option<&Map>,
        newest: bool,
    ) -> ConnectorResult<Option<DateBound>> {
        let _ = (pipe, params, newest);
        Err(ConnectorError::NotImplemented(format!(
            "Connectors of type '{}' do not implement `get_sync_time().",
            self.connector_type()
        )))
    }

    /// The source's own `get_pipe_rowcount(pipe, begin, end, params, remote=True)`
    /// (`Pipe.get_rowcount(remote=True)`). The default is `NotImplemented` with v4's warning
    /// text.
    async fn get_rowcount_remote(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Option<i64>> {
        let _ = (pipe, query);
        Err(ConnectorError::NotImplemented(format!(
            "Connectors of type '{}' do not implement `get_pipe_rowcount()`.",
            self.connector_type()
        )))
    }

    /// Group an immutable source query by UTC calendar day. Keys are Unix days.
    async fn immutable_sync_remote_daily_counts(
        &self,
        _pipe: &Pipe,
        _query: &DataQuery,
    ) -> ConnectorResult<std::collections::BTreeMap<i64, i64>> {
        Err(ConnectorError::NotImplemented(
            "The source does not support daily row counts for immutable sync.".into(),
        ))
    }

    /// Fetch by target-side per-ID watermarks, preserving all rows for unseen IDs.
    async fn immutable_sync_fetch_by_id(
        &self,
        _pipe: &Pipe,
        _query: &DataQuery,
        _watermarks: &[(String, DateBound)],
        _joined: bool,
    ) -> ConnectorResult<Option<Frame>> {
        Err(ConnectorError::NotImplemented(
            "The source does not support per-ID immutable sync.".into(),
        ))
    }

    /// Evaluate a source partition's characteristic polynomials at consecutive points.
    async fn immutable_sync_remote_cpi(
        &self,
        _pipe: &Pipe,
        _query: &DataQuery,
        _points: i64,
    ) -> ConnectorResult<CpiSeries> {
        Err(ConnectorError::NotImplemented(
            "The source does not support Iterative CPISync.".into(),
        ))
    }

    /// Fetch rows whose timestamp is a root of a recovered polynomial for their series.
    async fn immutable_sync_fetch_cpi(
        &self,
        _pipe: &Pipe,
        _query: &DataQuery,
        _polynomials: &CpiPolynomials,
    ) -> ConnectorResult<Frame> {
        Err(ConnectorError::NotImplemented(
            "The source does not support Iterative CPISync.".into(),
        ))
    }

    /// Pair optional registered-source replacement only with a logical alias of the same
    /// trusted Main and sealed credential provider. This value stays local to the caller.
    fn source_replace_transport(&self) -> Option<crate::source_replace::SourceReplaceTransport> {
        None
    }

    /// Refuse a replacing fetch before the engine registers or writes its destination.
    /// Bounded paged sources may require atomic staging that this connector cannot provide.
    /// Ordinary connectors retain the existing replacement flow.
    fn fetch_replace_refusal(&self) -> Option<&'static str> {
        None
    }

    /// [`Connector::fetch`] for sources whose result is not always one frame: Python plugins
    /// and custom connectors, whose `fetch()` may return a generator of chunks, the results of
    /// the `chunk_hook` calls it made, `True` or `None`. The default returns `Ok(None)`: the
    /// native flow then calls [`Connector::fetch`] and syncs its frame.
    ///
    /// `sync_chunks` is `Pipe.sync(sync_chunks=...)`: whether the source is given a
    /// `chunk_hook` that syncs a chunk as soon as the source has produced it.
    async fn fetch_chunked(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
        sync_chunks: bool,
    ) -> ConnectorResult<Option<ChunkedFetch>> {
        let _ = (pipe, query, sync_chunks);
        Ok(None)
    }

    /// [`Connector::fetch`] as a stream of frames of `chunksize` rows each (the last one may be
    /// shorter; an empty result is one empty frame), read from the source while the earlier
    /// chunks sync, so a large fetch never sits in memory whole. `Ok(None)`: this source (or
    /// this pipe on it) cannot stream, and the caller reads [`Connector::fetch`] instead. The
    /// default returns `Ok(None)`.
    ///
    /// A stream holds one of the source's connections (and, on embedded databases, a read
    /// lock) until it ends or is dropped; see [`Connector::exclusive_storage`].
    async fn fetch_stream(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
        chunksize: usize,
    ) -> ConnectorResult<Option<Box<dyn ChunkStream>>> {
        let _ = (pipe, query, chunksize);
        Ok(None)
    }

    /// The storage this connector shares with any other connector returning the same value,
    /// where a reader held open blocks a writer (an SQLite or DuckDB file, an MSSQL database
    /// under locking reads). A sync never streams a fetch from such a source into an instance
    /// with the same storage: the open read would block the chunks' writes. The default is
    /// `None` (no such storage: MVCC databases, remote APIs).
    fn exclusive_storage(&self) -> Option<String> {
        None
    }
}

/// A lazily produced sequence of fetched chunks (a Python generator, consumed as the source
/// produces it).
#[async_trait]
pub trait ChunkStream: Send {
    /// Whether the engine may collect the complete stream in memory for replacement.
    /// A bounded source can refuse before its first chunk is requested.
    fn collection_refusal(&self) -> Option<&'static str> {
        None
    }

    /// The next chunk, or `None` when the sequence has ended. A source that fails while
    /// producing chunks returns `Err` (v4: the exception propagates out of the generator).
    async fn next_chunk(
        &mut self,
    ) -> ConnectorResult<Option<meerschaum_kernel::enforce::PipeInput>>;

    /// What `fetch()` returned besides chunks, once the sequence has ended:
    /// the source's own [`FetchedKind`] (hook results, "synced in parallel", `None`).
    async fn finish(&mut self) -> ConnectorResult<FetchedKind>;
}

/// How a source's `fetch()` result is shaped when it is consumed in pieces (v4's `_sync`
/// branches on exactly these).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FetchedKind {
    /// Data: a DataFrame, a list of documents, a dictionary of lists or a generator of those.
    Data {
        /// `fetch()` returned a generator (v4: `df_is_chunk_generator`), so every chunk is
        /// synced on its own and the messages are combined.
        generator: bool,
    },
    /// `fetch()` returned the `(success, message)` results of the `chunk_hook` calls it made
    /// itself (a list of tuples).
    HookResults(Vec<SuccessTuple>),
    /// `fetch()` returned `True`: the source syncs in parallel itself.
    InParallel,
    /// `fetch()` returned `None`.
    Nothing,
}

/// The result of [`Connector::fetch_chunked`].
pub struct ChunkedFetch {
    /// The chunks, in order (possibly none).
    pub chunks: Box<dyn ChunkStream>,
}

/// Instance connectors manage pipes and provide users, plugins, tokens and engine state built
/// atop pipes (`meerschaum.connectors.InstanceConnector`).
#[async_trait]
pub trait InstanceConnector: Connector {
    /// Native row-window writes are an explicit host capability, never inferred from
    /// generic SQL read/write support or an API label.
    fn supports_windowed_writes(&self) -> bool {
        false
    }
    /// Read-only native preflight before inference/registration/DDL.
    async fn validate_windowed_frame(
        &self,
        _pipe: &Pipe,
        _frame: &Frame,
        _options: &SyncOptions,
        _window: &crate::mutation::DataWindow,
    ) -> ConnectorResult<()> {
        Err(ConnectorError::NotImplemented(
            "This connector has no proven native row-window adapter.".into(),
        ))
    }
    /// Verify that this destination can write through the captured Main batch protocol.
    fn require_node_delivery(&self, _pipe: &Pipe) -> ConnectorResult<()> {
        Err(ConnectorError::Invalid(
            "The destination cannot submit a native graph batch to Main.".into(),
        ))
    }

    /// An execution-only transport may delegate existing-row filtering to its trusted
    /// server, without allowing the worker to read stored data. The server must still
    /// honor SyncOptions.check_existing. Ledger observers then receive a conservative
    /// superset of changed input cells; ordinary instances retain exact local filtering.
    fn server_filters_existing_rows(&self) -> bool {
        false
    }

    /// Prepare a bounded, canonical registered-source replacement without destination
    /// writes. Ordinary instances decline this optional capability. A supported instance
    /// must pair the source transport exactly and reauthorize both resources on commit.
    async fn prepare_registered_source_replace(
        &self,
        pipe: &Pipe,
        source: &crate::source_replace::SourceReplaceTransport,
        query: &DataQuery,
        options: &SyncOptions,
    ) -> ConnectorResult<Option<Box<dyn crate::source_replace::PreparedSourceReplace>>> {
        let _ = (pipe, source, query, options);
        Ok(None)
    }

    // ----------------------------------------------------------------------------------------
    // Pipes
    // ----------------------------------------------------------------------------------------

    /// Insert the pipe's attributes into the internal `pipes` table.
    ///
    /// Returns a `SuccessTuple` of the result.
    async fn register_pipe(&self, pipe: &Pipe) -> SuccessTuple;

    /// Return the pipe's document from the internal `pipes` table: the keys, `parameters` and
    /// `pipe_id`. Return an empty map if the pipe is not registered.
    async fn get_pipe_attributes(&self, pipe: &Pipe) -> ConnectorResult<Map>;

    /// Return the `id` for the pipe if it exists, else `None`.
    async fn get_pipe_id(&self, pipe: &Pipe) -> ConnectorResult<Option<PipeId>>;

    /// [`Self::get_pipe_id`] for a decision that would otherwise register over a pipe (`copy
    /// pipes` into a destination): `None` only for a pipe proven unregistered; a lookup that
    /// fails (an unreachable instance, a refused request) is an error. The default is
    /// [`Self::get_pipe_id`], whose errors already propagate.
    async fn get_pipe_id_checked(&self, pipe: &Pipe) -> ConnectorResult<Option<PipeId>> {
        self.get_pipe_id(pipe).await
    }

    /// Edit the attributes of the pipe: persist its in-memory parameters.
    ///
    /// `patch`: if `true`, patch the existing parameters instead of replacing them (API only).
    async fn edit_pipe(&self, pipe: &Pipe, patch: bool) -> SuccessTuple {
        let _ = (pipe, patch);
        SuccessTuple::fail(format!(
            "`edit_pipe()` is not implemented for instance connectors of type '{}'.",
            self.connector_type()
        ))
    }

    /// Delete a pipe's registration from the `pipes` collection (and drop its table).
    async fn delete_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        let _ = pipe;
        SuccessTuple::fail(format!(
            "`delete_pipe()` is not implemented for instance connectors of type '{}'.",
            self.connector_type()
        ))
    }

    /// Atomically rename a registered Pipe's keys (and optionally its target table) on the same
    /// instance, preserving `pipe_id`, stored rows, and operational Syncing Engine state.
    async fn rename_pipe(
        &self,
        pipe: &Pipe,
        request: &RenamePipeRequest,
    ) -> ConnectorResult<RenamePipeReport> {
        let _ = (pipe, request);
        Err(ConnectorError::NotImplemented(format!(
            "Atomic pipe rename is not supported for instance connectors of type '{}'.",
            self.connector_type()
        )))
    }

    /// Return registered pipes' keys according to the provided filters.
    ///
    /// May return either a list of key tuples or a dictionary mapping pipe IDs to key tuples;
    /// tuples may carry the parameters (or tags) as a fourth element. Location keys may be
    /// returned as the string `"None"` in place of nulls.
    async fn fetch_pipes_keys(&self, query: &PipesKeysQuery) -> ConnectorResult<PipesKeys>;

    /// Fresh registration identities and parameters for authorization and metrics.
    ///
    /// Dictionary backends already return metadata in bulk. List backends such as Valkey
    /// store parameters separately; read those attributes rather than treating their empty
    /// fourth tuple element as a complete access policy. The public key-list wire shape is
    /// unchanged.
    async fn registered_pipes(
        &self,
        query: &PipesKeysQuery,
    ) -> ConnectorResult<Vec<(Option<PipeId>, PipeKeysEntry)>> {
        match self.fetch_pipes_keys(query).await? {
            PipesKeys::Dict(entries) => Ok(entries
                .into_iter()
                .map(|(identity, entry)| (Some(identity), entry))
                .collect()),
            PipesKeys::List(entries) => {
                let mut registered = Vec::with_capacity(entries.len());
                for mut entry in entries {
                    if entry.location_key.as_deref() == Some("None") {
                        entry.location_key = None;
                    }
                    let pipe = Pipe::builder(&entry.connector_keys, &entry.metric_key)
                        .location(entry.location_key.as_deref().filter(|key| *key != "None"))
                        .instance(&self.connector_keys())
                        .build()
                        .map_err(|error| ConnectorError::Invalid(error.to_string()))?;
                    let attributes = self.get_pipe_attributes(&pipe).await?;
                    // A disappeared or malformed registration must not inherit the list's
                    // placeholder `{}` and become a public handle. An explicit fresh `{}`
                    // remains a valid custom backend's empty parameter document.
                    let parameters = match attributes.get("parameters") {
                        Some(Value::Map(parameters)) => parameters.clone(),
                        Some(Value::Str(text)) => match Value::from_json_str(text) {
                            Ok(Value::Map(parameters)) => parameters,
                            _ => continue,
                        },
                        _ => continue,
                    };
                    entry.extra = Some(Value::Map(parameters));
                    let identity = attributes.get("pipe_id").and_then(|value| match value {
                        Value::Int(identity) => Some(PipeId::Int(*identity)),
                        Value::Str(identity) => Some(PipeId::parse(identity)),
                        _ => None,
                    });
                    registered.push((identity, entry));
                }
                Ok(registered)
            }
        }
    }

    /// Bounded internal metrics/run/node candidates and whether the backend scan was capped.
    /// SQL pushes bounds and limits into its query. Backends which filter after reading
    /// must override this method to bound both transferred candidates and document fetches.
    async fn read_engine_metric_rows(
        &self,
        metric: &str,
        query: &DataQuery,
    ) -> ConnectorResult<(Vec<crate::pipe_ops::Doc>, bool)> {
        let Some(pipe) = self
            .engine_state_pipe(&self.connector_keys(), metric)
            .await?
        else {
            return Ok((Vec::new(), false));
        };
        let docs = self.get_pipe_docs(&pipe, query).await?;
        let truncated = query
            .limit
            .is_some_and(|limit| docs.len() >= limit.max(0) as usize);
        Ok((docs, truncated))
    }

    /// Aggregate authorized syncs in the database, bounding transferred groups instead of
    /// raw events. `None` retains the bounded sample reader for unsupported backends.
    async fn aggregate_sync_metrics(
        &self,
        query: &DataQuery,
        begin_micros: i64,
        bucket_width_micros: i64,
        max_groups: usize,
    ) -> ConnectorResult<Option<(Vec<crate::sync_metrics::MetricAggregate>, bool)>> {
        let _ = (query, begin_micros, bucket_width_micros, max_groups);
        Ok(None)
    }

    /// Whether the instance offers an operator-bound, typed registered source read.
    fn supports_registered_source_table(&self) -> bool {
        false
    }

    /// `{{ Pipe(...) }}` without an attribute chain: the table a template for this pipe expands to
    /// on this instance (`sql_item_name` on SQL instances). `None` means `pipe.target`.
    fn pipe_table_reference(&self, pipe: &Pipe) -> Option<String> {
        let _ = pipe;
        None
    }

    /// The SQL schema containing this pipe's physical table, when the instance has schemas.
    fn pipe_table_schema(&self, pipe: &Pipe) -> Option<String> {
        let _ = pipe;
        None
    }

    /// Physical target aliases used to authorize a pipe before accessing its data. SQL
    /// instances include identifier truncation and any database byte limit; this must not
    /// require a connection or change the pipe's parameters.
    fn pipe_target_aliases(&self, pipe: &Pipe) -> Vec<String> {
        self.pipe_table_reference(pipe).into_iter().collect()
    }

    /// The database's byte limit for SQL identifiers, when it silently clips longer
    /// identifiers supplied in queries (`None`: no such normalization).
    fn sql_identifier_byte_limit(&self) -> Option<usize> {
        None
    }

    /// Check whether a pipe's target table exists.
    async fn pipe_exists(&self, pipe: &Pipe) -> ConnectorResult<bool>;

    /// [`Self::pipe_exists`] for a decision that would otherwise skip the pipe's rows (`copy
    /// pipes` reading a source): `Ok(false)` only for a target proven missing; a probe that fails
    /// (an unreachable instance, a refused request) is an error, never "no table". The default
    /// is [`Self::pipe_exists`], whose errors already propagate.
    async fn pipe_exists_checked(&self, pipe: &Pipe) -> ConnectorResult<bool> {
        self.pipe_exists(pipe).await
    }

    /// Drop a pipe's target table (keep its registration).
    async fn drop_pipe(&self, pipe: &Pipe) -> SuccessTuple;

    /// Drop a pipe's indices.
    async fn drop_pipe_indices(&self, pipe: &Pipe) -> SuccessTuple {
        let _ = pipe;
        SuccessTuple::fail(format!(
            "Cannot drop indices for instance connectors of type '{}'.",
            self.connector_type()
        ))
    }

    /// Create a pipe's indices.
    async fn create_pipe_indices(&self, pipe: &Pipe) -> SuccessTuple {
        let _ = pipe;
        SuccessTuple::fail(format!(
            "Cannot create indices for instance connectors of type '{}'.",
            self.connector_type()
        ))
    }

    /// Sync a DataFrame into a pipe.
    ///
    /// `df` is the data to sync. With `check_existing`, existing rows are pulled and diffed
    /// (inserts vs updates); otherwise rows are inserted directly. `chunksize` `-1` resorts to
    /// `system:connectors:sql:chunksize` (900); `None` syncs all rows in one transaction.
    async fn sync_pipe(&self, pipe: &Pipe, df: Frame, opts: &SyncOptions) -> SuccessTuple;

    /// [`InstanceConnector::sync_pipe`] with the row counts of the write, for the callers that
    /// keep them (the engine's sync flow: run totals, sync statuses, changed ranges). The
    /// message is `sync_pipe`'s. The default reads the counts from it
    /// ([`pipe_ops::sync_result_from_message`]); an instance whose message does not carry them
    /// (the `api:` client's `It took ... to sync 3 rows across 1 chunk ...`) overrides this.
    async fn sync_pipe_with_counts(
        &self,
        pipe: &Pipe,
        df: Frame,
        opts: &SyncOptions,
    ) -> meerschaum_core::success::SyncResult {
        let res = self.sync_pipe(pipe, df, opts).await;
        pipe_ops::sync_result_from_message(res.success, res.message)
    }

    /// Whether this instance supports syncing a pipe whose source connector is this same instance
    /// directly inside the backend without pulling rows into memory (e.g. SQL `INSERT ... SELECT`).
    fn supports_inplace_sync(&self) -> bool {
        false
    }

    /// Sync a pipe whose source connector is this same instance directly inside the backend.
    ///
    /// When `observer` is provided, the implementation hands over staged rows before committing so
    /// the engine can record its dirty-range ledger without a frame round trip.
    async fn sync_pipe_inplace(
        &self,
        pipe: &Pipe,
        opts: &crate::inplace::InplaceSyncOptions,
        observer: Option<&dyn crate::inplace::InplaceObserver>,
    ) -> SuccessTuple {
        let _ = (pipe, opts, observer);
        SuccessTuple::fail(format!(
            "`sync_pipe_inplace()` is not implemented for instance connectors of type '{}'.",
            self.connector_type()
        ))
    }

    /// Delete rows within `begin`, `end` and `params`.
    ///
    /// `begin`: remove rows `>= begin`; `end`: remove rows `< end`; `params`: only remove rows
    /// which match the filter.
    async fn clear_pipe(&self, pipe: &Pipe, query: &DataQuery) -> SuccessTuple {
        let _ = (pipe, query);
        SuccessTuple::fail(format!(
            "`clear_pipe()` is not implemented for instance connectors of type '{}'.",
            self.connector_type()
        ))
    }

    /// Whether this instance supports building a pipe into a shadow table and atomically swapping
    /// it into place during a clearing flush.
    fn shadow_flush_support(&self, _pipe: &Pipe) -> ShadowFlushSupport {
        ShadowFlushSupport::Unsupported {
            reason: format!(
                "Instance connector of type '{}' does not support atomic shadow-table swaps.",
                self.connector_type()
            ),
        }
    }

    /// Build a unique, flavor-safe shadow table name for `pipe` using `token`.
    fn shadow_target_name(&self, pipe: &Pipe, token: &str) -> ConnectorResult<String> {
        let target = pipe
            .target(None)
            .map_err(|e| ConnectorError::Invalid(e.to_string()))?;
        Ok(format!("_mrsm_flush_{token}_{target}"))
    }

    /// Atomically replace `live`'s target table with the populated `shadow` table and drop the old
    /// table. Returns [`ShadowSwapOutcome::Blocked`] without touching `live` when dependent views
    /// or foreign keys prevent dropping the old table.
    async fn swap_shadow_pipe(
        &self,
        live: &Pipe,
        shadow: &Pipe,
    ) -> ConnectorResult<ShadowSwapOutcome> {
        let _ = (live, shadow);
        Err(ConnectorError::NotImplemented(format!(
            "`swap_shadow_pipe()` is not implemented for instance connectors of type '{}'.",
            self.connector_type()
        )))
    }

    /// Drop a temporary shadow table (and its auxiliary partitions/indices) without modifying
    /// `mrsm_pipes` or engine state for the live pipe.
    async fn cleanup_shadow_pipe(&self, shadow: &Pipe) -> SuccessTuple {
        let _ = shadow;
        SuccessTuple::success()
    }

    /// Query a pipe's target table and return the DataFrame (`None` if the table does not exist).
    ///
    /// `select_columns`, `omit_columns`, `begin` (inclusive), `end` (exclusive) and `params`
    /// filter the result.
    async fn get_pipe_data(&self, pipe: &Pipe, query: &DataQuery)
    -> ConnectorResult<Option<Frame>>;

    /// Return a pipe's data as a list of documents. Defaults to
    /// `get_pipe_data().to_dict(orient='records')`.
    async fn get_pipe_docs(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Vec<IndexMap<String, KValue>>> {
        Ok(match self.get_pipe_data(pipe, query).await? {
            Some(df) => pipe_ops::frame_to_docs(&df),
            None => Vec::new(),
        })
    }

    /// The connector as the `Pipe` methods call it with extra keyword arguments
    /// (`Pipe.get_data(**kw)`, `deduplicate(**kwargs)`: v4 forwards them to the instance's
    /// methods, which a custom connector may read). `None` (the default): the connector takes
    /// no extra keywords.
    fn with_call_kwargs(&self, extra: &Map) -> Option<std::sync::Arc<dyn InstanceConnector>> {
        let _ = extra;
        None
    }

    /// Whether the connector defines its own `get_backtrack_data` (v4's
    /// `hasattr(instance_connector, 'get_backtrack_data')` in `Pipe.get_backtrack_data`): the
    /// `Pipe` calls it instead of reading the window itself. Only Python connectors that
    /// define the method say `true`.
    fn has_backtrack_data(&self) -> bool {
        false
    }

    /// Return the backtrack window: rows newer than the sync time minus `backtrack_minutes`
    /// (`Pipe.get_backtrack_data`). Defaults to `get_sync_time` plus `get_pipe_data`.
    async fn get_backtrack_data(
        &self,
        pipe: &Pipe,
        backtrack_minutes: i64,
        query: &DataQuery,
    ) -> ConnectorResult<Option<Frame>> {
        let sync_time = self
            .get_sync_time(pipe, query.params.as_ref(), true)
            .await?;
        let begin = match (&query.begin, sync_time) {
            (Some(b), _) => Some(b.clone()),
            (None, Some(DateBound::Int(i))) => Some(DateBound::Int(i - backtrack_minutes)),
            (None, Some(DateBound::Datetime(dt))) => Some(DateBound::Datetime(DateTimeValue {
                utc: dt.utc - chrono::Duration::minutes(backtrack_minutes),
                tz: dt.tz,
            })),
            (None, None) => None,
        };
        let q = DataQuery {
            begin,
            ..query.clone()
        };
        self.get_pipe_data(pipe, &q).await
    }

    /// Return the most recent (or with `newest = false`, the oldest) value of the datetime axis,
    /// filtered by `params`.
    async fn get_sync_time(
        &self,
        pipe: &Pipe,
        params: Option<&Map>,
        newest: bool,
    ) -> ConnectorResult<Option<DateBound>>;

    /// Return the number of rows in the pipe's target table within `begin`, `end` and `params`
    /// (`remote`: count the fetch definition instead). `None` if it cannot be determined.
    async fn get_pipe_rowcount(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Option<i64>>;

    /// Get the newest target timestamp or integer axis value for each distinct ID.
    async fn immutable_sync_watermarks(
        &self,
        _pipe: &Pipe,
        _query: &DataQuery,
    ) -> ConnectorResult<Vec<(String, DateBound)>> {
        Err(ConnectorError::NotImplemented(
            "The instance does not support per-ID immutable sync.".into(),
        ))
    }

    /// Group the target table by UTC calendar day. Keys are Unix days.
    async fn immutable_sync_daily_counts(
        &self,
        _pipe: &Pipe,
        _query: &DataQuery,
    ) -> ConnectorResult<std::collections::BTreeMap<i64, i64>> {
        Err(ConnectorError::NotImplemented(
            "The instance does not support daily row counts for immutable sync.".into(),
        ))
    }

    /// Evaluate a target partition's characteristic polynomials at consecutive points.
    async fn immutable_sync_target_cpi(
        &self,
        _pipe: &Pipe,
        _query: &DataQuery,
        _points: i64,
    ) -> ConnectorResult<CpiSeries> {
        Err(ConnectorError::NotImplemented(
            "The instance does not support Iterative CPISync.".into(),
        ))
    }

    /// `Pipe.get_rowcount(estimate=True)`: the database's estimate of the number of rows in the
    /// pipe's table (catalog statistics, no table scan), falling back to the exact count where
    /// no estimate exists or counting is cheap (small tables, file databases). `None` for a
    /// missing table. With `begin`, `end`, `params` or `remote` the count is exact. The default
    /// is the exact count ([`Self::get_pipe_rowcount`]).
    async fn get_pipe_rowcount_estimate(
        &self,
        pipe: &Pipe,
        query: &DataQuery,
    ) -> ConnectorResult<Option<i64>> {
        self.get_pipe_rowcount(pipe, query).await
    }

    /// Whether the pipe's target has any rows matching `params`, for decisions that would
    /// otherwise widen a read (an incremental copy into a destination without a sync time).
    /// `Ok(false)` only for a target proven missing or proven empty: a count the connector
    /// cannot establish is an error, never "empty". The default trusts only an exact,
    /// non-negative [`Self::get_pipe_rowcount`] (`None`, "cannot be determined", is an error).
    async fn pipe_has_rows_checked(
        &self,
        pipe: &Pipe,
        params: Option<&Map>,
    ) -> ConnectorResult<bool> {
        let query = DataQuery {
            params: params.cloned(),
            ..Default::default()
        };
        match self.get_pipe_rowcount(pipe, &query).await? {
            Some(rows) if rows >= 0 => Ok(rows > 0),
            Some(rows) => Err(ConnectorError::Invalid(format!(
                "Invalid row count for {pipe}: {rows}."
            ))),
            None => Err(ConnectorError::Invalid(format!(
                "The number of rows of {pipe} cannot be determined."
            ))),
        }
    }

    /// Return the data types for the columns in the target table for data type enforcement.
    async fn get_pipe_columns_types(
        &self,
        pipe: &Pipe,
    ) -> ConnectorResult<IndexMap<String, String>>;

    /// Return a dictionary mapping columns to metadata about related indices
    /// (`{"col": [{"name": ..., "type": ...}]}`). Defaults to `{}`.
    async fn get_pipe_columns_indices(
        &self,
        pipe: &Pipe,
    ) -> ConnectorResult<IndexMap<String, Vec<ColumnIndexInfo>>> {
        let _ = pipe;
        Ok(IndexMap::new())
    }

    /// Return the templated index names (`Pipe.get_indices()`), keyed by index role.
    async fn get_pipe_index_names(&self, pipe: &Pipe) -> ConnectorResult<Map> {
        let _ = pipe;
        Err(ConnectorError::NotImplemented(format!(
            "`get_pipe_index_names()` is not implemented for instance connectors of type '{}'.",
            self.connector_type()
        )))
    }

    /// Delete duplicate rows (`Pipe.deduplicate`). Instances without a native implementation
    /// fall back to the generic chunked implementation in the engine.
    async fn deduplicate_pipe(&self, pipe: &Pipe, query: &DataQuery) -> SuccessTuple {
        let _ = (pipe, query);
        SuccessTuple::fail(format!(
            "Deduplication is not supported for instance connectors of type '{}'.",
            self.connector_type()
        ))
    }

    /// Return the on-disk size of a pipe's target table in bytes, or `None` if it cannot be
    /// determined.
    async fn get_pipe_size(&self, pipe: &Pipe) -> ConnectorResult<Option<i64>> {
        let _ = pipe;
        Err(ConnectorError::NotImplemented(format!(
            "`get_pipe_size()` is not implemented for instance connectors of type '{}'.",
            self.connector_type()
        )))
    }

    /// Compress a pipe's target table to reduce disk usage.
    async fn compress_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        let _ = pipe;
        SuccessTuple::fail(format!(
            "Compression is not supported for instance connectors of type '{}'.",
            self.connector_type()
        ))
    }

    /// `apply_compression_policy(pipe)`: idempotently install the pipe's compression policy.
    /// `Pipe.sync()` calls it after a successful sync when `compress` is set; instances without
    /// one (v4: no such method) do nothing.
    async fn apply_compression_policy(&self, pipe: &Pipe) -> SuccessTuple {
        let _ = pipe;
        SuccessTuple::success()
    }

    /// `get_tables(mrsm_instance=self, create=True)`: create the internal instance tables
    /// (`POST /metadata`). Instances without tables of their own answer `true`.
    async fn create_instance_tables(&self) -> ConnectorResult<bool> {
        Ok(true)
    }

    /// Decompress a pipe's target table, the inverse of `compress_pipe()`. `no_policy` keeps the
    /// compression policy in place.
    async fn decompress_pipe(&self, pipe: &Pipe, no_policy: bool) -> SuccessTuple {
        let _ = (pipe, no_policy);
        SuccessTuple::fail(format!(
            "Decompression is not supported for instance connectors of type '{}'.",
            self.connector_type()
        ))
    }

    /// Reclaim disk space from a pipe's target table (`full`: `VACUUM FULL`).
    async fn vacuum_pipe(&self, pipe: &Pipe, full: bool) -> SuccessTuple {
        let _ = (pipe, full);
        SuccessTuple::fail(format!(
            "Vacuuming is not supported for instance connectors of type '{}'.",
            self.connector_type()
        ))
    }

    /// Refresh the planner statistics for a pipe's target table.
    async fn analyze_pipe(&self, pipe: &Pipe) -> SuccessTuple {
        let _ = pipe;
        SuccessTuple::fail(format!(
            "Analyzing is not supported for instance connectors of type '{}'.",
            self.connector_type()
        ))
    }

    /// Rebuild a pipe's target table to a new partition width (`chunk_minutes`).
    async fn partition_pipe(&self, _pipe: &Pipe, _chunk_minutes: Option<i64>) -> SuccessTuple {
        let t = self.connector_type();
        let msg = format!("Repartitioning is not supported for instance connectors of type '{t}'.");
        SuccessTuple::fail(msg)
    }

    /// Like [`Self::partition_pipe`], with `rewrite` rebuilding existing chunks atomically.
    async fn partition_pipe_with_options(
        &self,
        pipe: &Pipe,
        chunk_minutes: Option<i64>,
        rewrite: bool,
    ) -> SuccessTuple {
        if !rewrite {
            return self.partition_pipe(pipe, chunk_minutes).await;
        }
        let t = self.connector_type();
        let msg = format!("`--rewrite` is not supported for connector type '{t}'.");
        SuccessTuple::fail(msg)
    }

    /// `verify schema` / `Pipe.verify_schema()`: how the pipe's table differs from its declared
    /// dtypes (`dtypes`, the `columns` roles, geometry notations; `static` pipes included).
    /// Nothing is written. The default is unsupported.
    async fn get_pipe_schema_plan(&self, pipe: &Pipe) -> ConnectorResult<SchemaPlan> {
        let _ = pipe;
        Err(ConnectorError::NotImplemented(format!(
            "Verifying table schemas is not supported for instance connectors of type '{}'.",
            self.connector_type()
        )))
    }

    /// Apply a plan made by [`Self::get_pipe_schema_plan`]: every change, or with `safe_only`
    /// only the safe ones ([`crate::schema::SchemaChange::is_safe`]). The instance plans again
    /// first and refuses when the table no longer matches `plan`; it never drops a column.
    async fn apply_pipe_schema(
        &self,
        pipe: &Pipe,
        plan: &SchemaPlan,
        safe_only: bool,
    ) -> SuccessTuple {
        let _ = (pipe, plan, safe_only);
        SuccessTuple::fail(format!(
            "Verifying table schemas is not supported for instance connectors of type '{}'.",
            self.connector_type()
        ))
    }

    // ----------------------------------------------------------------------------------------
    // Leases (§5.8)
    // ----------------------------------------------------------------------------------------

    /// Atomically acquire (or, for the current holder, extend) the lease on `pipe` for `ttl`.
    /// Returns `true` if `holder` now holds the lease.
    ///
    /// The default is `NotImplemented`: the engine then falls back to interprocess file locks
    /// with a one-time warning that the lease is machine-local.
    async fn acquire_pipe_lease(
        &self,
        pipe: &Pipe,
        holder: &str,
        ttl: Duration,
    ) -> ConnectorResult<bool> {
        let _ = (pipe, holder, ttl);
        Err(ConnectorError::NotImplemented(format!(
            "Leases are not implemented for instance connectors of type '{}'.",
            self.connector_type()
        )))
    }

    /// Release the lease on `pipe` if `holder` holds it. Returns `true` if a lease was released.
    async fn release_pipe_lease(&self, pipe: &Pipe, holder: &str) -> ConnectorResult<bool> {
        let _ = (pipe, holder);
        Err(ConnectorError::NotImplemented(format!(
            "Leases are not implemented for instance connectors of type '{}'.",
            self.connector_type()
        )))
    }

    /// Read-only check for whether a non-expired lease exists on `pipe` (for any holder when
    /// `holder` is `None`, or specifically for `holder` when `Some`).
    ///
    /// Used when reconciling detached engine runs without mutating lease state.
    async fn has_live_pipe_lease(
        &self,
        pipe: &Pipe,
        holder: Option<&str>,
    ) -> ConnectorResult<bool> {
        let _ = (pipe, holder);
        Err(ConnectorError::NotImplemented(format!(
            "Lease inspection is not implemented for instance connectors of type '{}'.",
            self.connector_type()
        )))
    }

    /// Optional connector-native finalization for a detached engine run (`mrsm_engine_runs` and
    /// unfinished `mrsm_engine_nodes` rows where `finished IS NULL`), safe even on compressed
    /// hypertable chunks where `ON CONFLICT` upserts cannot target compressed partitions.
    ///
    /// Returns `Ok(Some((run_updated, nodes_updated)))` when handled natively, or `Ok(None)` so
    /// callers fall back to `StateWriter::record_run`.
    async fn finalize_detached_engine_run(
        &self,
        instance_keys: &str,
        run_id: &str,
        finished: chrono::DateTime<chrono::Utc>,
        message: &str,
    ) -> ConnectorResult<Option<(bool, usize)>> {
        let _ = (instance_keys, run_id, finished, message);
        Ok(None)
    }

    /// The Syncing Engine's state pipe `mrsm:<metric_key>` on this instance (§5.8), keyed under
    /// `instance_keys`; `None` for a metric that is not engine state. The default keeps it
    /// beside the instance's other tables (target `mrsm_<metric_key>`,
    /// [`pipe_ops::engine_state_pipe`]); the SQL connector places it in the internal schema,
    /// namespaced by the instance schema.
    async fn engine_state_pipe(
        &self,
        instance_keys: &str,
        metric_key: &str,
    ) -> ConnectorResult<Option<Pipe>> {
        Ok(pipe_ops::engine_state_pipe(instance_keys, metric_key))
    }

    /// Delete the Syncing Engine's ledger entries of `parent_ref` that no consumer needs, in one
    /// statement: every entry but the newest through `through_seq` (the lowest consumer
    /// cursor), or, with no consumer cursor (`None`), the entries created before `unread_since`.
    /// Returns the rows deleted, or `None` when this instance has no such statement (the
    /// engine then deletes by sequence number).
    async fn compact_engine_ledger(
        &self,
        instance_keys: &str,
        parent_ref: &str,
        through_seq: Option<i64>,
        unread_since: chrono::DateTime<chrono::Utc>,
    ) -> ConnectorResult<Option<u64>> {
        let _ = (instance_keys, parent_ref, through_seq, unread_since);
        Ok(None)
    }

    /// Authoritative remote history-generation checks, without transporting private stamps.
    /// Local instances return `None` so their reader validates persisted node evidence.
    async fn engine_run_generations(
        &self,
        run_ids: &[String],
    ) -> ConnectorResult<Option<std::collections::HashMap<String, bool>>> {
        let _ = run_ids;
        Ok(None)
    }

    /// A fresh remote saved-Pipeline UUID and canonical registry, before client alias rebinding.
    /// Local instances return `None` so readers resolve their ordinary registry metadata.
    /// This lookup is not authorization; caller visibility and generation checks still apply.
    async fn saved_pipeline_identity(
        &self,
        name: &str,
    ) -> ConnectorResult<Option<(String, String)>> {
        let _ = name;
        Ok(None)
    }

    /// Atomically move a live saved-Pipeline registration, preserving its persisted identity.
    /// Refuse a changed/missing source or existing destination; never create a missing source.
    async fn move_pipeline_registration(
        &self,
        source: &Pipe,
        new_name: &str,
        expected: &Map,
        parameters: &Map,
    ) -> ConnectorResult<bool> {
        let _ = (source, new_name, expected, parameters);
        Err(ConnectorError::NotImplemented(
            "Atomic Pipeline metadata moves are unsupported by this instance.".into(),
        ))
    }

    // ----------------------------------------------------------------------------------------
    // Per-pipe sync status ([`crate::sync_status`])
    // ----------------------------------------------------------------------------------------

    /// Merge the outcomes of syncs of `pipe` (oldest first) into its sync status on this
    /// instance and return the stored status. The default reads the pipe's row of the internal
    /// pipe `mrsm:engine_sync_status`, applies the outcomes and upserts it (one read, one
    /// write); the `api:` client sends them to its server instead. Sync paths call
    /// [`crate::sync_status::record`], which debounces and never fails a sync, not this.
    async fn record_sync_status(
        &self,
        pipe: &Pipe,
        outcomes: &[crate::sync_status::SyncOutcome],
    ) -> ConnectorResult<Option<crate::sync_status::SyncStatus>> {
        crate::sync_status::merge_and_store(self, pipe, outcomes).await
    }

    /// The sync status of `pipe`: its latest recorded sync (`None` if none was recorded).
    async fn get_sync_status(
        &self,
        pipe: &Pipe,
    ) -> ConnectorResult<Option<crate::sync_status::SyncStatus>> {
        crate::sync_status::read_status(self, pipe).await
    }

    /// The sync statuses of every pipe recorded on this instance, keyed under `instance_keys`
    /// (one per pipe, ordered by `pipe_ref`).
    async fn get_sync_statuses(
        &self,
        instance_keys: &str,
    ) -> ConnectorResult<Vec<crate::sync_status::SyncStatus>> {
        crate::sync_status::read_statuses(self, instance_keys).await
    }

    /// Persist numeric sync history. API clients forward it to the served instance.
    async fn record_sync_metrics(
        &self,
        metrics: &[crate::sync_metrics::SyncMetric],
    ) -> ConnectorResult<()> {
        crate::sync_metrics::store(self, metrics).await
    }

    /// Bounded sync and Pipeline performance history, filtered before aggregation.
    async fn get_engine_metrics(
        &self,
        query: &crate::sync_metrics::MetricsQuery,
    ) -> ConnectorResult<crate::sync_metrics::MetricsResponse> {
        crate::sync_metrics::read(self, query).await
    }

    /// Create empty native metrics storage and indexes for a new instance.
    async fn initialize_engine_metrics(&self) -> ConnectorResult<()> {
        crate::sync_metrics::initialize(self).await
    }

    /// Claim the next hourly retention sweep on a shared instance. Backends with local
    /// maintenance use the caller's process-level throttle.
    async fn claim_history_retention(&self, _kind: &str) -> ConnectorResult<bool> {
        Ok(true)
    }

    /// Expire internal history up to a cutoff. A chunked store may keep its boundary chunk.
    async fn expire_history(&self, pipe: &Pipe, end: DateBound) -> SuccessTuple {
        self.clear_pipe(
            pipe,
            &DataQuery {
                end: Some(end),
                ..Default::default()
            },
        )
        .await
    }

    /// Expire old metric outcomes. SQL deletes through its timestamp index; stores with
    /// per-document keys override this to delete a bounded batch without scanning history.
    async fn expire_engine_metrics(&self, before_micros: i64) -> ConnectorResult<()> {
        let pipe = crate::sync_metrics::metrics_pipe(self).await?;
        let result = self
            .expire_history(&pipe, DateBound::Int(before_micros))
            .await;
        if result.success {
            Ok(())
        } else {
            Err(ConnectorError::Backend(result.message))
        }
    }

    // ----------------------------------------------------------------------------------------
    // Users (`instance/_users.py`)
    // ----------------------------------------------------------------------------------------

    /// Return the pipe used for users registration (`mrsm:users`, target `mrsm_users`).
    fn get_users_pipe(&self) -> Pipe {
        pipe_ops::users_pipe(&self.connector_keys())
    }

    /// Register a new user to the users pipe (assigns a new UUID `user_id`).
    async fn register_user(&self, user: &mut User) -> SuccessTuple {
        pipe_ops::default_register_user(self, user).await
    }

    /// Register `user` as the first user of an instance that has none, atomically: of any
    /// number of concurrent first registrations, in this process or another, at most one
    /// succeeds. `Ok(true)`: registered; `Ok(false)`: the instance already has a user and nothing
    /// was written. The default is unsupported (`NotImplemented`): a first-run registration then
    /// promotes nobody, and the administrator is created explicitly.
    async fn register_first_user(&self, user: &mut User) -> ConnectorResult<bool> {
        let _ = user;
        Err(ConnectorError::NotImplemented(format!(
            "Instance connectors of type '{}' cannot register their first user atomically.",
            self.connector_type()
        )))
    }

    /// Return a user's ID from the username.
    ///
    /// The username is matched exactly ([`pipe_ops::user_id_of_username`]): a `params` filter
    /// would read a leading `_` as a negation and match another user's row.
    async fn get_user_id(&self, user: &User) -> ConnectorResult<Option<Value>> {
        pipe_ops::user_id_of_username(self, &user.username).await
    }

    /// Return the username from the given ID (matched exactly).
    async fn get_username(&self, user_id: &Value) -> ConnectorResult<Option<Value>> {
        pipe_ops::username_of_user_id(self, user_id).await
    }

    /// Get the registered usernames.
    async fn get_users(&self) -> ConnectorResult<Vec<String>> {
        let pipe = self.get_users_pipe();
        let docs = pipe_ops::get_docs(self, &pipe, &DataQuery::default()).await?;
        Ok(docs
            .iter()
            .filter_map(|d| d.get("username"))
            .map(|v| v.py_str())
            .collect())
    }

    /// Edit the attributes for an existing user.
    async fn edit_user(&self, user: &User) -> SuccessTuple {
        pipe_ops::default_edit_user(self, user).await
    }

    /// Delete a user from the users table, then remove them from every team and clear their
    /// ownership of pipes ([`crate::teams::forget_user`]; the pipes stay with their team).
    async fn delete_user(&self, user: &User) -> SuccessTuple {
        let user_id = match pipe_ops::resolve_user_id(self, user).await {
            Ok(Some(id)) if !id.is_null() => id,
            // An unknown user is not deleted (a `user_id IS NULL` filter is nobody's).
            Ok(_) => {
                return SuccessTuple::fail(format!(
                    "User '{}' is not registered and cannot be deleted.",
                    user.username
                ));
            }
            Err(e) => return SuccessTuple::fail(e.to_string()),
        };
        if !pipe_ops::literal_param_safe(&meerschaum_core::pyfmt::py_str(&user_id)) {
            return SuccessTuple::fail(format!(
                "Cannot delete user '{}': its ID cannot be matched exactly.",
                user.username
            ));
        }
        // The user's tokens go first: none may outlive the user.
        let tokens = pipe_ops::delete_tokens_of_user(self, &user_id).await;
        if !tokens.success {
            return tokens;
        }
        let pipe = self.get_users_pipe();
        let mut params = Map::new();
        params.insert("user_id".into(), user_id);
        let res = self
            .clear_pipe(
                &pipe,
                &DataQuery {
                    params: Some(params),
                    ..Default::default()
                },
            )
            .await;
        if !res.success {
            return SuccessTuple::fail(format!(
                "Failed to delete user '{}':\n{}",
                user.username, res.message
            ));
        }
        let forgotten = crate::teams::forget_user(self, &user.username).await;
        if !forgotten.success {
            tracing::warn!("{}", forgotten.message);
        }
        SuccessTuple::success()
    }

    /// Replace a user's attributes and nothing else (their type, email and password stay). The
    /// default writes the users pipe's `attributes` for the user's exact `user_id`.
    async fn set_user_attributes(&self, user: &User, attributes: &Map) -> SuccessTuple {
        crate::teams::default_set_user_attributes(self, user, attributes).await
    }

    /// A user's effective permissions ([`meerschaum_core::access::user_permissions`]): from
    /// their type and attributes on this instance, with this host's default role
    /// (`api:permissions:default_role`). An `api:` instance answers with its server's.
    async fn get_user_permissions(&self, user: &User) -> ConnectorResult<Vec<String>> {
        let (user_type, attributes) = pipe_ops::user_type_and_attributes(self, user).await?;
        let role = meerschaum_core::config::Config::current()
            .map(|c| meerschaum_core::access::default_role_from_config(&c))
            .unwrap_or(meerschaum_core::access::DEFAULT_ROLE);
        Ok(meerschaum_core::access::ordered_permissions(
            &meerschaum_core::access::user_permissions(
                user_type.as_deref(),
                attributes.as_ref(),
                role,
            ),
        ))
    }

    /// A user's role ([`meerschaum_core::access::user_role`]): `admin` for administrators, the
    /// preset their permissions equal, else `custom`.
    async fn get_user_role(&self, user: &User) -> ConnectorResult<meerschaum_core::access::Role> {
        let (user_type, attributes) = pipe_ops::user_type_and_attributes(self, user).await?;
        let role = meerschaum_core::config::Config::current()
            .map(|c| meerschaum_core::access::default_role_from_config(&c))
            .unwrap_or(meerschaum_core::access::DEFAULT_ROLE);
        Ok(meerschaum_core::access::user_role(
            user_type.as_deref(),
            attributes.as_ref(),
            role,
        ))
    }

    /// Get a user's password hash from the users table.
    async fn get_user_password_hash(&self, user: &User) -> ConnectorResult<Option<String>> {
        pipe_ops::user_field(self, user, "password_hash")
            .await
            .map(|v| v.map(|v| meerschaum_core::pyfmt::py_str(&v)))
    }

    /// Get a user's type from the users table.
    async fn get_user_type(&self, user: &User) -> ConnectorResult<Option<String>> {
        pipe_ops::user_field(self, user, "user_type")
            .await
            .map(|v| v.map(|v| meerschaum_core::pyfmt::py_str(&v)))
    }

    /// Get a user's attributes from the users table.
    async fn get_user_attributes(&self, user: &User) -> ConnectorResult<Option<Map>> {
        pipe_ops::user_field(self, user, "attributes")
            .await
            .map(|v| v.and_then(|v| v.as_map().cloned()))
    }

    /// Get a user's email address from the users table (`None` when unset). An `api:` instance
    /// answers per the server's privacy rules: other users' addresses only for
    /// administrators and the managers of a team they are in.
    async fn get_user_email(&self, user: &User) -> ConnectorResult<Option<String>> {
        pipe_ops::user_field(self, user, "email").await.map(|v| {
            v.filter(|v| !v.is_null())
                .map(|v| meerschaum_core::pyfmt::py_str(&v))
                .filter(|e| !e.trim().is_empty())
        })
    }

    // ----------------------------------------------------------------------------------------
    // Teams ([`crate::teams`], [`meerschaum_core::access`])
    // ----------------------------------------------------------------------------------------

    /// Return the internal pipe teams are stored in (`mrsm:teams`, target `mrsm_teams`).
    fn get_teams_pipe(&self) -> Pipe {
        crate::teams::teams_pipe(&self.connector_keys())
    }

    /// Confirm absence by stable ID on an authoritative local catalog, for credential
    /// retirement. A filtered listing or a backend without a strict read cannot prove it.
    async fn confirm_team_absence(&self, _id: uuid::Uuid) -> ConnectorResult<bool> {
        Ok(false)
    }

    /// Every team: the built-in team Everyone first, then the others by name.
    async fn get_teams(&self) -> ConnectorResult<Vec<meerschaum_core::access::Team>> {
        crate::teams::default_get_teams(self).await
    }

    /// The team named `name` (names compare without case; `Everyone` always exists).
    async fn get_team(&self, name: &str) -> ConnectorResult<Option<meerschaum_core::access::Team>> {
        crate::teams::default_get_team(self, name).await
    }

    /// Register a new team (assigns its id to `team.id`). Its name must be valid and unused and
    /// its members registered users.
    async fn register_team(&self, team: &mut meerschaum_core::access::Team) -> SuccessTuple {
        crate::teams::default_register_team(self, team).await
    }

    /// Store a team's members and attributes (Everyone's managers and attributes too).
    async fn edit_team(&self, team: &meerschaum_core::access::Team) -> SuccessTuple {
        crate::teams::default_edit_team(self, team).await
    }

    /// Edit only the named, identified record, never inserting it after a concurrent deletion.
    async fn edit_existing_team(
        &self,
        prior: &meerschaum_core::access::Team,
        team: &meerschaum_core::access::Team,
    ) -> SuccessTuple {
        crate::teams::edit_team_with(self, team, Some(prior)).await
    }

    /// Atomically update the identified team only while its record still matches the authorized snapshot.
    async fn update_existing_team_record(
        &self,
        _id: uuid::Uuid,
        _prior: &meerschaum_core::access::Team,
        _team: &meerschaum_core::access::Team,
    ) -> ConnectorResult<bool> {
        Err(ConnectorError::NotImplemented(format!(
            "Conditional team edits are unavailable on '{}' instances.",
            self.connector_type()
        )))
    }

    /// Delete a team: its pipes and saved Pipelines move to Everyone. Everyone cannot be
    /// deleted.
    async fn delete_team(&self, name: &str) -> SuccessTuple {
        crate::teams::default_delete_team(self, name).await
    }

    /// Rename a team, in the pipes, saved Pipelines and primary teams that name it too.
    async fn rename_team(&self, old_name: &str, new_name: &str) -> SuccessTuple {
        crate::teams::default_rename_team(self, old_name, new_name).await
    }

    /// A user's teams with their roles (Everyone first: every user is a member).
    async fn get_user_teams(
        &self,
        username: &str,
    ) -> ConnectorResult<Vec<(String, meerschaum_core::access::TeamRole)>> {
        crate::teams::default_get_user_teams(self, username).await
    }

    // ----------------------------------------------------------------------------------------
    // Pipe access and locks ([`crate::locks`], [`meerschaum_core::access`])
    // ----------------------------------------------------------------------------------------

    /// Add `locks` to a registered pipe's locks (`parameters['locks']`). Changing `locks` is
    /// the one edit a `parameters` lock allows. The `api:` client asks its server, which checks
    /// who may lock the pipe.
    async fn lock_pipe(&self, pipe: &Pipe, locks: &meerschaum_core::access::Locks) -> SuccessTuple {
        crate::locks::default_lock_pipe(self, pipe, locks).await
    }

    /// Remove `locks` from a registered pipe's locks (removing `all` removes every lock).
    async fn unlock_pipe(
        &self,
        pipe: &Pipe,
        locks: &meerschaum_core::access::Locks,
    ) -> SuccessTuple {
        crate::locks::default_unlock_pipe(self, pipe, locks).await
    }

    /// Store a registered pipe's access (`parameters['access']`: owner, team, visibility,
    /// edit). A parameter edit: a `parameters` lock refuses it. The `api:` client asks its
    /// server, which checks who may change the pipe's access.
    async fn set_pipe_access(
        &self,
        pipe: &Pipe,
        access: &meerschaum_core::access::PipeAccess,
    ) -> SuccessTuple {
        crate::locks::default_set_pipe_access(self, pipe, access).await
    }

    // ----------------------------------------------------------------------------------------
    // Plugins (`instance/_plugins.py`)
    // ----------------------------------------------------------------------------------------

    /// Return the internal pipe for syncing plugins metadata (`mrsm:plugins`).
    fn get_plugins_pipe(&self) -> Pipe {
        pipe_ops::plugins_pipe(&self.connector_keys(), "uuid")
    }

    /// Register a new plugin to the plugins table (`force` is accepted for API parity).
    async fn register_plugin(&self, plugin: &PluginRecord, force: bool) -> SuccessTuple {
        let _ = force;
        pipe_ops::default_register_plugin(self, plugin).await
    }

    /// New in 5.0: [`Self::register_plugin`] for a caller which verified that `plugin.user_id`
    /// may edit the plugin (the API's plugin upload route): an existing registration owned by
    /// another user (or `plugin.user_id` being `None` while it has an owner) is refused with
    /// [`pipe_ops::plugin_owner_conflict`] instead of moving to `plugin.user_id`.
    ///
    /// This default checks the owner and then registers, which is not atomic; instances whose
    /// `register_plugin` can change an owner (SQL, Valkey) override it to check while writing.
    /// It is a separate method because v4's `register_plugin` changes owners on purpose.
    async fn register_plugin_as_owner(&self, plugin: &PluginRecord, force: bool) -> SuccessTuple {
        match self.get_plugin_user_id(plugin).await {
            Ok(owner)
                if owner.as_ref().is_some_and(|v| !v.is_null())
                    && !pipe_ops::same_plugin_owner(owner.as_ref(), plugin.user_id.as_ref()) =>
            {
                return pipe_ops::plugin_owner_conflict(plugin);
            }
            Ok(_) => {}
            Err(e) => return SuccessTuple::fail(e.to_string()),
        }
        self.register_plugin(plugin, force).await
    }

    /// Return a plugin's ID (its name if registered).
    async fn get_plugin_id(&self, plugin: &PluginRecord) -> ConnectorResult<Option<String>> {
        Ok(self
            .get_plugin_user_id(plugin)
            .await?
            .map(|_| plugin.name.clone()))
    }

    /// Return the version for a plugin.
    async fn get_plugin_version(&self, plugin: &PluginRecord) -> ConnectorResult<Option<String>> {
        pipe_ops::plugin_field(self, plugin, "version")
            .await
            .map(|v| v.map(|v| meerschaum_core::pyfmt::py_str(&v)))
    }

    /// Return the user ID for the plugin's owner.
    async fn get_plugin_user_id(&self, plugin: &PluginRecord) -> ConnectorResult<Option<Value>> {
        pipe_ops::plugin_field(self, plugin, "user_id").await
    }

    /// Return the username for the plugin's owner.
    async fn get_plugin_username(&self, plugin: &PluginRecord) -> ConnectorResult<Option<String>> {
        let Some(user_id) = self.get_plugin_user_id(plugin).await? else {
            return Ok(None);
        };
        Ok(self
            .get_username(&user_id)
            .await?
            .map(|v| meerschaum_core::pyfmt::py_str(&v)))
    }

    /// Return the attributes for a plugin (`{}` if unset).
    async fn get_plugin_attributes(&self, plugin: &PluginRecord) -> ConnectorResult<Map> {
        Ok(pipe_ops::plugin_field(self, plugin, "attributes")
            .await?
            .and_then(|v| v.as_map().cloned())
            .unwrap_or_default())
    }

    /// Return a list of plugin names, optionally owned by `user_id` and starting with
    /// `search_term`.
    async fn get_plugins(
        &self,
        user_id: Option<&Value>,
        search_term: Option<&str>,
    ) -> ConnectorResult<Vec<String>> {
        let pipe = self.get_plugins_pipe();
        let mut params = Map::new();
        if let Some(uid) = user_id.filter(|u| u.truthy()) {
            params.insert("user_id".into(), uid.clone());
        }
        let docs = pipe_ops::get_docs(
            self,
            &pipe,
            &DataQuery {
                select_columns: Some(vec!["plugin_name".into()]),
                params: Some(params),
                ..Default::default()
            },
        )
        .await?;
        let prefix = search_term.unwrap_or("");
        Ok(docs
            .iter()
            .filter_map(|d| d.get("plugin_name"))
            .map(|v| v.py_str())
            .filter(|n| n.starts_with(prefix))
            .collect())
    }

    /// Delete a plugin's registration.
    async fn delete_plugin(&self, plugin: &PluginRecord) -> SuccessTuple {
        match self.get_plugin_id(plugin).await {
            Ok(Some(_)) => {}
            Ok(None) => return SuccessTuple::fail(format!("{plugin} is not registered.")),
            Err(e) => return SuccessTuple::fail(e.to_string()),
        }
        let pipe = self.get_plugins_pipe();
        let mut params = Map::new();
        params.insert("plugin_name".into(), Value::Str(plugin.name.clone()));
        let res = self
            .clear_pipe(
                &pipe,
                &DataQuery {
                    params: Some(params),
                    ..Default::default()
                },
            )
            .await;
        if !res.success {
            return SuccessTuple::fail(format!("Failed to delete {plugin}:\n{}", res.message));
        }
        SuccessTuple::success()
    }

    // ----------------------------------------------------------------------------------------
    // Tokens (`instance/_tokens.py`)
    // ----------------------------------------------------------------------------------------

    /// Return the internal pipe for tokens management (`mrsm:tokens`).
    fn get_tokens_pipe(&self) -> Pipe {
        pipe_ops::tokens_pipe(&self.connector_keys(), "uuid")
    }

    /// Register the new token to the tokens table (generates its credentials).
    async fn register_token(&self, token: &mut Token) -> SuccessTuple {
        pipe_ops::default_register_token(self, token).await
    }

    /// Persist the token's in-memory state to the tokens pipe.
    async fn edit_token(&self, token: &Token) -> SuccessTuple {
        pipe_ops::default_edit_token(self, token, false).await
    }

    /// Set `is_valid` to `false` for the given token.
    async fn invalidate_token(&self, token: &Token) -> SuccessTuple {
        pipe_ops::default_edit_token(self, token, true).await
    }

    /// Delete the given token from the tokens table.
    async fn delete_token(&self, token: &Token) -> SuccessTuple {
        pipe_ops::default_delete_token(self, token).await
    }

    /// Return the tokens, optionally for `user` (admins also see unowned tokens), with
    /// `labels` or `ids`. Newest first.
    async fn get_tokens(
        &self,
        user: Option<&User>,
        labels: Option<&[String]>,
        ids: Option<&[Uuid]>,
    ) -> ConnectorResult<Vec<TokenModel>> {
        pipe_ops::default_get_tokens(self, user, labels, ids).await
    }

    /// Return a token's model from its ID.
    async fn get_token_model(&self, token_id: &Uuid) -> ConnectorResult<Option<TokenModel>> {
        pipe_ops::default_get_token_model(self, token_id).await
    }

    /// Return the secret hash for a given token.
    async fn get_token_secret_hash(&self, token_id: &Uuid) -> ConnectorResult<Option<String>> {
        Ok(pipe_ops::token_field(self, token_id, "secret_hash")
            .await?
            .map(|v| meerschaum_core::pyfmt::py_str(&v)))
    }

    /// Return a token's `user_id`.
    async fn get_token_user_id(&self, token_id: &Uuid) -> ConnectorResult<Option<Value>> {
        pipe_ops::token_field(self, token_id, "user_id").await
    }

    /// Return the scopes for a token (`[]` if unset).
    async fn get_token_scopes(&self, token_id: &Uuid) -> ConnectorResult<Vec<String>> {
        Ok(pipe_ops::stored_token_scopes(
            pipe_ops::token_field(self, token_id, "scopes").await?,
        ))
    }

    /// Return `true` if a token exists in the tokens pipe.
    async fn token_exists(&self, token_id: &Uuid) -> ConnectorResult<bool> {
        Ok(pipe_ops::token_field(self, token_id, "creation")
            .await?
            .is_some())
    }
}
