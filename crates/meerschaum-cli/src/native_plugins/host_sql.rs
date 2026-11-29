//! Parameterized SQL (`read_sql_with` / `exec_sql_with`) and host-managed SQL transactions
//! (`tx_begin` / `tx_read_sql` / `tx_exec_sql` / `tx_sync_pipe` / `tx_get_pipe_data` /
//! `tx_commit` / `tx_rollback`) for [`PluginHost`].

use std::collections::HashMap;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};

use meerschaum_connector_sql::{
    SqlConnector,
    driver::{SqlTransaction, named_params::bind_named_sql},
};
use meerschaum_core::SuccessTuple;
use meerschaum_kernel::enforce::PipeInput;
use meerschaum_plugin::{HostCall, HostReply};
use serde_json::json;

use super::host::{
    HostResult, PluginHost, data_query, date_bound, host_error, map_arg, tuple_json,
};

const MAX_OPEN_TRANSACTIONS: usize = 16;
const MAX_LOCK_KEY_BYTES: usize = 1024;
const MAX_TX_TOUCHED_TARGETS: usize = 256;
const MAX_TX_QUERIES: usize = 1024;

pub(super) struct OpenTx {
    connector_keys: String,
    sql: Arc<SqlConnector>,
    tx: Option<SqlTransaction>,
    read_only: bool,
    wrote_queries: Vec<String>,
    touched_targets: Vec<String>,
}

/// Concurrent map of open host-managed SQL transactions for a [`PluginHost`].
///
/// Each open transaction has its own `tokio::sync::Mutex`, so concurrent HTTP route handlers
/// running against the same host never contend on each other in Rust; they synchronize only in
/// the database (e.g. via `pg_advisory_xact_lock` when sharing a `lock_key`).
#[derive(Clone, Default)]
pub(super) struct TxRegistry {
    next_id: Arc<AtomicU64>,
    open: Arc<Mutex<HashMap<u64, Arc<tokio::sync::Mutex<OpenTx>>>>>,
}

impl TxRegistry {
    fn len(&self) -> usize {
        self.open.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    fn insert(&self, tx: OpenTx) -> Result<u64, Box<OpenTx>> {
        let mut open = self.open.lock().unwrap_or_else(|e| e.into_inner());
        if open.len() >= MAX_OPEN_TRANSACTIONS {
            return Err(Box::new(tx));
        }
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        open.insert(id, Arc::new(tokio::sync::Mutex::new(tx)));
        Ok(id)
    }

    fn get(&self, id: u64) -> Option<Arc<tokio::sync::Mutex<OpenTx>>> {
        self.open
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(&id)
            .cloned()
    }

    fn remove(&self, id: u64) -> Option<Arc<tokio::sync::Mutex<OpenTx>>> {
        self.open
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&id)
    }
}

impl PluginHost {
    /// Authorize the caller's scopes, connector access, and execute permission before touching
    /// connector metadata (so unauthorized callers cannot probe whether a connector exists).
    pub(super) async fn authorize_sql_caller(
        &self,
        keys: &str,
        is_read: bool,
    ) -> HostResult<Option<meerschaum_server::access::Access>> {
        let access = if is_read {
            self.api_access("sql:read", "run SQL queries").await?
        } else {
            let access = self
                .api_access("actions:execute", "execute SQL statements")
                .await?;
            self.may_execute().await?;
            access
        };
        if let (Some(api), Some(access)) = (&self.api, &access) {
            self.instance(keys)?;
            meerschaum_server::access::guard::check_connector_teams(&api.state, access, keys)
                .map_err(|e| host_error(e.detail_text()))?;
        }
        Ok(access)
    }

    /// Enforce the unified SQL guard policy once on the final SQL statement for an API caller.
    pub(super) async fn check_api_sql(
        &self,
        keys: &str,
        query: &str,
        is_read: bool,
        access: Option<&meerschaum_server::access::Access>,
    ) -> HostResult<()> {
        let Some(api) = &self.api else {
            return Ok(());
        };
        let hidden = match access {
            Some(access) => {
                let index = meerschaum_server::access::pipe_index(&api.state, Some(keys))
                    .await
                    .map_err(|e| host_error(e.detail_text()))?;
                index.hidden_targets(&api.state, access)
            }
            None => meerschaum_server::sql_guard::HiddenTables::default(),
        };
        let policy = if is_read {
            meerschaum_server::sql_guard::SqlPolicy::ReadOnlyHostQuery { hidden: &hidden }
        } else {
            meerschaum_server::sql_guard::SqlPolicy::RawExec { hidden: &hidden }
        };
        meerschaum_server::sql_guard::check_sql(query, &policy)
            .map_err(|e| host_error(e.into_message()))
    }

    pub(super) async fn authorize_sql_query(
        &self,
        keys: &str,
        query: &str,
        is_read: bool,
    ) -> HostResult<()> {
        let access = self.authorize_sql_caller(keys, is_read).await?;
        self.check_api_sql(keys, query, is_read, access.as_ref())
            .await
    }

    pub(super) async fn serve_sql_with(
        &self,
        call: &HostCall,
        is_read: bool,
    ) -> HostResult<HostReply> {
        let keys = call
            .str_arg("connector_keys")
            .ok_or_else(|| host_error("`connector_keys` names no connector"))?;
        let query = call.str_arg("query").unwrap_or_default();

        // Check caller permissions before revealing connector existence.
        let access = self.authorize_sql_caller(keys, is_read).await?;

        let sql = self.env()?.sql(keys).map_err(host_error)?;
        let (rewritten, bound) = bind_named_sql(sql.flavor(), query, call.arg("params"))
            .map_err(|e| host_error(e.to_string()))?;

        // Run the unified SQL guard on the rewritten SQL so `:param` names cannot false-positive.
        self.check_api_sql(keys, &rewritten, is_read, access.as_ref())
            .await?;

        if is_read {
            let frame = sql
                .read_raw_with(&rewritten, &bound)
                .await
                .map_err(|e| host_error(e.to_string()))?;
            return Ok(HostReply::data(Some(frame)));
        }

        if let Err(refused) = meerschaum_connector::check_protected(&*sql, "execute SQL") {
            return Ok(HostReply::json(tuple_json(&SuccessTuple::fail(refused))));
        }
        sql.note_raw_statement(&rewritten, false);
        let result = sql.driver().exec_with(&rewritten, &bound).await;
        sql.note_raw_statement(&rewritten, result.is_err());
        Ok(HostReply::json(tuple_json(&match result {
            Ok(rows) => SuccessTuple::ok(format!("Executed the statement ({rows} rows).")),
            Err(error) => SuccessTuple::fail(format!(
                "Failed to execute the statement on '{keys}':\n{error}"
            )),
        })))
    }

    pub(super) async fn serve_tx_begin(&self, call: &HostCall) -> HostResult<HostReply> {
        let keys = call
            .str_arg("connector_keys")
            .ok_or_else(|| host_error("`connector_keys` names no connector"))?;
        let lock_key = call.str_arg("lock_key");
        if lock_key.is_some_and(|key| key.len() > MAX_LOCK_KEY_BYTES) {
            return Err(host_error(format!(
                "`lock_key` exceeds maximum length of {MAX_LOCK_KEY_BYTES} bytes."
            )));
        }

        let access = self
            .api_access_any(
                &["sql:read", "pipes:read", "pipes:write", "actions:execute"],
                "start a SQL transaction",
            )
            .await?;
        if let (Some(api), Some(access)) = (&self.api, &access) {
            self.instance(keys)?;
            meerschaum_server::access::guard::check_connector_teams(&api.state, access, keys)
                .map_err(|e| host_error(e.detail_text()))?;
        }
        let has_write_scope = access
            .as_ref()
            .is_none_or(|a| a.has("pipes:write") || a.has("actions:execute"));
        if !has_write_scope && lock_key.is_some() {
            return Err(host_error(
                "The caller may not acquire a transaction advisory lock: that needs the \
                 `pipes:write` or `actions:execute` scope.",
            ));
        }

        let sql = self.env()?.sql(keys).map_err(host_error)?;
        if self.txs.len() >= MAX_OPEN_TRANSACTIONS {
            return Err(host_error(format!(
                "Too many open SQL transactions (limit {MAX_OPEN_TRANSACTIONS})."
            )));
        }
        let (mut tx, read_only) = if !has_write_scope {
            (
                sql.driver()
                    .begin_read_only()
                    .await
                    .map_err(|e| host_error(e.to_string()))?,
                true,
            )
        } else if let Err(refused) =
            meerschaum_connector::check_protected(&*sql, "start a write SQL transaction")
        {
            if lock_key.is_some() {
                return Err(host_error(refused));
            }
            (
                sql.driver()
                    .begin_read_only()
                    .await
                    .map_err(|e| host_error(e.to_string()))?,
                true,
            )
        } else {
            (
                sql.driver()
                    .begin_write()
                    .await
                    .map_err(|e| host_error(e.to_string()))?,
                false,
            )
        };

        if let Some(key) = lock_key
            && let Err(err) = tx.advisory_xact_lock(sql.flavor(), key).await
        {
            let _ = tx.rollback().await;
            return Err(host_error(err.to_string()));
        }

        let tx_id = match self.txs.insert(OpenTx {
            connector_keys: keys.to_string(),
            sql,
            tx: Some(tx),
            read_only,
            wrote_queries: Vec::new(),
            touched_targets: Vec::new(),
        }) {
            Ok(id) => id,
            Err(mut open_tx) => {
                if let Some(tx) = open_tx.tx.take() {
                    let _ = tx.rollback().await;
                }
                return Err(host_error(format!(
                    "Too many open SQL transactions (limit {MAX_OPEN_TRANSACTIONS})."
                )));
            }
        };
        Ok(HostReply::json(json!({"tx_id": tx_id})))
    }

    pub(super) async fn serve_tx_sql(
        &self,
        call: &HostCall,
        is_read: bool,
    ) -> HostResult<HostReply> {
        let tx_id = call
            .arg("tx_id")
            .as_u64()
            .ok_or_else(|| host_error("missing or invalid `tx_id`"))?;
        let query = call.str_arg("query").unwrap_or_default();
        let entry = self
            .txs
            .get(tx_id)
            .ok_or_else(|| host_error(format!("unknown or finished SQL transaction {tx_id}")))?;
        let mut open = entry.lock().await;
        let keys = open.connector_keys.clone();
        let (rewritten, bound) = bind_named_sql(open.sql.flavor(), query, call.arg("params"))
            .map_err(|e| host_error(e.to_string()))?;

        self.authorize_sql_query(&keys, &rewritten, is_read).await?;

        if is_read {
            let tx = open
                .tx
                .as_mut()
                .ok_or_else(|| host_error(format!("SQL transaction {tx_id} has already closed")))?;
            let frame = tx
                .read_frame_with(&rewritten, &bound)
                .await
                .map_err(|e| host_error(e.to_string()))?;
            return Ok(HostReply::data(Some(frame)));
        }

        if let Err(refused) = meerschaum_connector::check_protected(&*open.sql, "execute SQL") {
            return Ok(HostReply::json(tuple_json(&SuccessTuple::fail(refused))));
        }
        if open.read_only {
            return Err(host_error(
                "Cannot execute write statements inside a read-only SQL transaction.",
            ));
        }
        if open.wrote_queries.len() >= MAX_TX_QUERIES {
            return Err(host_error(format!(
                "Too many write statements in one SQL transaction (limit {MAX_TX_QUERIES})."
            )));
        }
        open.sql.note_raw_statement(&rewritten, false);
        let tx = open
            .tx
            .as_mut()
            .ok_or_else(|| host_error(format!("SQL transaction {tx_id} has already closed")))?;
        let result = tx.exec_with(&rewritten, &bound).await;
        match &result {
            Ok(_) => open.wrote_queries.push(rewritten),
            Err(_) => open.sql.note_raw_statement(&rewritten, true),
        }
        Ok(HostReply::json(tuple_json(&match result {
            Ok(rows) => SuccessTuple::ok(format!("Executed the statement ({rows} rows).")),
            Err(error) => SuccessTuple::fail(format!(
                "Failed to execute the statement on '{keys}':\n{error}"
            )),
        })))
    }

    pub(super) async fn serve_tx_sync_pipe(
        &self,
        request: &meerschaum_plugin::Request,
        call: &HostCall,
        data: Option<PipeInput>,
    ) -> HostResult<HostReply> {
        let access = self.api_access("pipes:write", "sync pipes").await?;
        let tx_id = call
            .arg("tx_id")
            .as_u64()
            .ok_or_else(|| host_error("missing or invalid `tx_id`"))?;
        let entry = self
            .txs
            .get(tx_id)
            .ok_or_else(|| host_error(format!("unknown or finished SQL transaction {tx_id}")))?;
        let mut open = entry.lock().await;
        if open.tx.is_none() {
            return Err(host_error(format!(
                "SQL transaction {tx_id} has already closed"
            )));
        }

        let pipe = self.pipe_for(request, call)?;
        if pipe.instance_keys().trim() != open.connector_keys.trim() {
            return Err(host_error(format!(
                "Cannot sync {pipe} on transaction for '{}': pipe instance '{}' does not match.",
                open.connector_keys,
                pipe.instance_keys()
            )));
        }
        let instance = self.instance(pipe.instance_keys())?;
        let pipe = self
            .api_pipe(
                pipe,
                &instance,
                access.as_ref(),
                meerschaum_plugin::callbacks::method::TX_SYNC_PIPE,
            )
            .await?;

        if let Some(refused) = Self::protected(&*instance, &pipe, "sync") {
            return Ok(refused);
        }
        if open.read_only {
            return Err(host_error(
                "Cannot sync pipes inside a read-only SQL transaction.",
            ));
        }
        let replace = call.arg("replace").as_bool() == Some(true);
        if self.api.is_some()
            && let Some(error) = meerschaum_server::access::guard::lock_conflict(
                &pipe,
                meerschaum_connector::locks::sync_op(replace),
            )
        {
            return Err(host_error(error.detail_text()));
        }
        let data = match data {
            Some(data) => data,
            None if replace => PipeInput::Frame(meerschaum_plugin::Frame::empty()),
            None => return Ok(HostReply::json(json!([true, "No data to sync."]))),
        };
        let opts = meerschaum_connector::SyncOptions {
            begin: date_bound(call, "begin")?,
            end: date_bound(call, "end")?,
            params: map_arg(call, "params")?,
            check_existing: true,
            replace,
            ..Default::default()
        };
        let target = pipe.target(None).ok();
        if let Some(ref target) = target
            && !open.touched_targets.contains(target)
            && open.touched_targets.len() >= MAX_TX_TOUCHED_TARGETS
        {
            return Err(host_error(format!(
                "Too many distinct pipe targets modified in one SQL transaction (limit {MAX_TX_TOUCHED_TARGETS})."
            )));
        }
        let sql = open.sql.clone();
        let tx = open
            .tx
            .as_mut()
            .ok_or_else(|| host_error(format!("SQL transaction {tx_id} has already closed")))?;
        let result = sql
            .sync_pipe_in_tx(tx, &pipe, data, &opts)
            .await
            .map_err(|e| host_error(e.to_string()))?;
        if let Some(target) = target
            && !open.touched_targets.contains(&target)
        {
            open.touched_targets.push(target);
        }
        Ok(HostReply::json(json!([result.success, result.message])))
    }

    pub(super) async fn serve_tx_get_pipe_data(
        &self,
        request: &meerschaum_plugin::Request,
        call: &HostCall,
    ) -> HostResult<HostReply> {
        let access = self.api_access("pipes:read", "read pipes").await?;
        let tx_id = call
            .arg("tx_id")
            .as_u64()
            .ok_or_else(|| host_error("missing or invalid `tx_id`"))?;
        let entry = self
            .txs
            .get(tx_id)
            .ok_or_else(|| host_error(format!("unknown or finished SQL transaction {tx_id}")))?;
        let mut open = entry.lock().await;
        if open.tx.is_none() {
            return Err(host_error(format!(
                "SQL transaction {tx_id} has already closed"
            )));
        }

        let pipe = self.pipe_for(request, call)?;
        if pipe.instance_keys().trim() != open.connector_keys.trim() {
            return Err(host_error(format!(
                "Cannot read {pipe} on transaction for '{}': pipe instance '{}' does not match.",
                open.connector_keys,
                pipe.instance_keys()
            )));
        }
        let instance = self.instance(pipe.instance_keys())?;
        let pipe = self
            .api_pipe(
                pipe,
                &instance,
                access.as_ref(),
                meerschaum_plugin::callbacks::method::TX_GET_PIPE_DATA,
            )
            .await?;
        let query = data_query(call)?;
        let sql = open.sql.clone();
        let tx = open
            .tx
            .as_mut()
            .ok_or_else(|| host_error(format!("SQL transaction {tx_id} has already closed")))?;
        let frame = sql
            .get_pipe_data_in_tx(tx, &pipe, &query)
            .await
            .map_err(|e| host_error(e.to_string()))?;
        Ok(HostReply::data(frame))
    }

    pub(super) async fn serve_tx_commit(&self, call: &HostCall) -> HostResult<HostReply> {
        let tx_id = call
            .arg("tx_id")
            .as_u64()
            .ok_or_else(|| host_error("missing or invalid `tx_id`"))?;
        let entry = self
            .txs
            .remove(tx_id)
            .ok_or_else(|| host_error(format!("unknown or finished SQL transaction {tx_id}")))?;
        let mut open = entry.lock().await;
        let Some(tx) = open.tx.take() else {
            return Err(host_error(format!(
                "SQL transaction {tx_id} has already closed"
            )));
        };
        let result = tx.commit().await;
        for target in &open.touched_targets {
            open.sql.forget_tx_target(target);
        }
        match result {
            Ok(()) => {
                for q in &open.wrote_queries {
                    open.sql.note_raw_statement(q, false);
                }
                Ok(HostReply::json(tuple_json(&SuccessTuple::ok(
                    "Committed the transaction.",
                ))))
            }
            Err(error) => Ok(HostReply::json(tuple_json(&SuccessTuple::fail(format!(
                "Failed to commit transaction on '{}':\n{error}",
                open.connector_keys
            ))))),
        }
    }

    pub(super) async fn serve_tx_rollback(&self, call: &HostCall) -> HostResult<HostReply> {
        let tx_id = call
            .arg("tx_id")
            .as_u64()
            .ok_or_else(|| host_error("missing or invalid `tx_id`"))?;
        let Some(entry) = self.txs.remove(tx_id) else {
            return Ok(HostReply::json(tuple_json(&SuccessTuple::ok(
                "Transaction already finished.",
            ))));
        };
        let mut open = entry.lock().await;
        if let Some(tx) = open.tx.take() {
            let _ = tx.rollback().await;
        }
        for target in &open.touched_targets {
            open.sql.forget_tx_target(target);
        }
        Ok(HostReply::json(tuple_json(&SuccessTuple::ok(
            "Rolled back the transaction.",
        ))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::native::Session;
    use crate::native_plugins::{HostEnv, PluginHost};
    use meerschaum_core::config::{Config, ConfigOptions};
    use meerschaum_plugin::{HostServices, NativePlugins, Request, callbacks::method as m};

    fn test_host(root: &std::path::Path) -> PluginHost {
        let env = vec![(
            "MRSM_ROOT_DIR".to_string(),
            root.to_string_lossy().into_owned(),
        )];
        let config = Arc::new(Config::new(ConfigOptions::with_env(env)).unwrap());
        let session = Session::new();
        let natives = Arc::new(NativePlugins::empty());
        PluginHost::local(HostEnv::new(
            session,
            config,
            natives,
            Some("sql:local".into()),
        ))
    }

    fn req() -> Request {
        Request {
            method: "action".into(),
            connector_type: "plugin".into(),
            label: "test".into(),
            config: serde_json::Value::Null,
            context: json!({
                "pipe": {
                    "keys": {
                        "connector_keys": "plugin:test",
                        "metric_key": "telemetry",
                        "location_key": null,
                        "instance_keys": "sql:local"
                    },
                    "parameters": {},
                    "temporary": false
                }
            }),
        }
    }

    fn call(method: &str, args: serde_json::Value) -> HostCall {
        HostCall {
            plugin: "test".into(),
            method: method.into(),
            pipe: None,
            args,
        }
    }

    #[test]
    fn host_serves_root_dir_pipe_id_named_sql_and_transactions_on_sqlite() {
        let tmp = tempfile::tempdir().unwrap();
        let host = test_host(tmp.path());
        let r = req();

        // B. root_dir resolves to the call's Config root (not process env).
        let root_reply = host
            .host_call(&r, &call(m::ROOT_DIR, json!({})), None)
            .unwrap();
        assert_eq!(root_reply.value, json!(tmp.path().to_string_lossy()));

        // C. Pipe::id and Pipe::is_registered distinguish unregistered vs registered-empty-params.
        let id_before = host
            .host_call(&r, &call(m::GET_PIPE_ID, json!({})), None)
            .unwrap();
        assert!(id_before.value.is_null());
        let reg_before = host
            .host_call(&r, &call(m::IS_REGISTERED, json!({})), None)
            .unwrap();
        assert_eq!(reg_before.value, json!(false));

        let reg = host
            .host_call(&r, &call(m::REGISTER, json!({})), None)
            .unwrap();
        assert_eq!(reg.value[0], json!(true));

        let id_after = host
            .host_call(&r, &call(m::GET_PIPE_ID, json!({})), None)
            .unwrap();
        assert!(id_after.value.as_i64().is_some(), "{:?}", id_after.value);
        let reg_after = host
            .host_call(&r, &call(m::IS_REGISTERED, json!({})), None)
            .unwrap();
        assert_eq!(reg_after.value, json!(true));

        // A. exec_sql_with + read_sql_with with named :param binds.
        let ddl = host
            .host_call(
                &r,
                &call(
                    m::EXEC_SQL_WITH,
                    json!({
                        "connector_keys": "sql:local",
                        "query": "CREATE TABLE cmdq (id INTEGER PRIMARY KEY, counter TEXT, note TEXT)",
                        "params": {}
                    }),
                ),
                None,
            )
            .unwrap();
        assert_eq!(ddl.value[0], json!(true), "{:?}", ddl.value);

        let ins = host
            .host_call(
                &r,
                &call(
                    m::EXEC_SQL_WITH,
                    json!({
                        "connector_keys": "sql:local",
                        "query": "INSERT INTO cmdq (id, counter, note) VALUES (:id, :counter, :note)",
                        "params": {"id": 1, "counter": "c1", "note": null}
                    }),
                ),
                None,
            )
            .unwrap();
        assert_eq!(ins.value[0], json!(true), "{:?}", ins.value);

        let read = host
            .host_call(
                &r,
                &call(
                    m::READ_SQL_WITH,
                    json!({
                        "connector_keys": "sql:local",
                        "query": "SELECT id, counter FROM cmdq WHERE counter = :counter",
                        "params": {"counter": "c1"}
                    }),
                ),
                None,
            )
            .unwrap();
        assert_eq!(read.data.unwrap().height(), 1);

        // E. Transaction with lock_key: commit persists, rollback discards.
        let tx1 = host
            .host_call(
                &r,
                &call(
                    m::TX_BEGIN,
                    json!({"connector_keys": "sql:local", "lock_key": "cmdq:c1"}),
                ),
                None,
            )
            .unwrap();
        let tx1_id = tx1.value["tx_id"].as_u64().unwrap();
        let tx1_ins = host
            .host_call(
                &r,
                &call(
                    m::TX_EXEC_SQL,
                    json!({
                        "tx_id": tx1_id,
                        "query": "INSERT INTO cmdq (id, counter, note) VALUES (:id, :counter, :note)",
                        "params": {"id": 2, "counter": "c1", "note": "committed"}
                    }),
                ),
                None,
            )
            .unwrap();
        assert_eq!(tx1_ins.value[0], json!(true));
        let tx1_read = host
            .host_call(
                &r,
                &call(
                    m::TX_READ_SQL,
                    json!({
                        "tx_id": tx1_id,
                        "query": "SELECT id FROM cmdq WHERE counter = :c ORDER BY id",
                        "params": {"c": "c1"}
                    }),
                ),
                None,
            )
            .unwrap();
        assert_eq!(tx1_read.data.unwrap().height(), 2);
        let commit = host
            .host_call(&r, &call(m::TX_COMMIT, json!({"tx_id": tx1_id})), None)
            .unwrap();
        assert_eq!(commit.value[0], json!(true));

        let tx2 = host
            .host_call(
                &r,
                &call(
                    m::TX_BEGIN,
                    json!({"connector_keys": "sql:local", "lock_key": "cmdq:c1"}),
                ),
                None,
            )
            .unwrap();
        let tx2_id = tx2.value["tx_id"].as_u64().unwrap();
        let _ = host
            .host_call(
                &r,
                &call(
                    m::TX_EXEC_SQL,
                    json!({
                        "tx_id": tx2_id,
                        "query": "INSERT INTO cmdq (id, counter, note) VALUES (:id, :counter, :note)",
                        "params": {"id": 3, "counter": "c1", "note": "rolled_back"}
                    }),
                ),
                None,
            )
            .unwrap();
        let rb = host
            .host_call(&r, &call(m::TX_ROLLBACK, json!({"tx_id": tx2_id})), None)
            .unwrap();
        assert_eq!(rb.value[0], json!(true));

        let final_read = host
            .host_call(
                &r,
                &call(
                    m::READ_SQL_WITH,
                    json!({
                        "connector_keys": "sql:local",
                        "query": "SELECT id FROM cmdq WHERE counter = :c",
                        "params": {"c": "c1"}
                    }),
                ),
                None,
            )
            .unwrap();
        assert_eq!(final_read.data.unwrap().height(), 2);
    }

    #[test]
    fn tx_sync_pipe_enforces_secure_api_permissions_locks_and_instance_match() {
        use meerschaum_connector::InstanceConnector;
        use meerschaum_core::access::{Lock, Locks};
        use meerschaum_core::users::User;
        use meerschaum_core::{Map, Pipe, Value};

        let tmp = tempfile::tempdir().unwrap();
        let uri_local = format!(
            "sqlite:///{}",
            tmp.path().join("sqlite/mrsm_local.db").display()
        );
        let uri_other = format!(
            "sqlite:///{}",
            tmp.path().join("sqlite/mrsm_other.db").display()
        );
        std::fs::create_dir_all(tmp.path().join("sqlite")).unwrap();
        let env = vec![
            (
                "MRSM_ROOT_DIR".to_string(),
                tmp.path().to_string_lossy().into_owned(),
            ),
            ("MRSM_SQL_OTHER".to_string(), uri_other.clone()),
        ];
        let config = Arc::new(Config::new(ConfigOptions::with_env(env)).unwrap());
        let session = Session::new();
        let rt = session.handle();

        let (state, pipe_ok, pipe_priv, pipe_other, caller) = rt.block_on(async {
            let sql_local = Arc::new(SqlConnector::from_uri("local", &uri_local).await.unwrap());
            let sql_other = Arc::new(SqlConnector::from_uri("other", &uri_other).await.unwrap());

            let mut dev = User::new("device_user", Some("synthetic-pass-1"));
            let mut attrs = Map::new();
            attrs.insert(
                "scopes".into(),
                Value::List(vec![
                    Value::Str("pipes:read".into()),
                    Value::Str("pipes:write".into()),
                ]),
            );
            dev.attributes = Some(attrs);
            assert!(sql_local.register_user(&mut dev).await.success);

            let mut owner = User::new("alice", Some("synthetic-pass-1"));
            assert!(sql_local.register_user(&mut owner).await.success);

            let ok_params: Map = serde_json::from_value(json!({
                "columns": {"id": "id"},
                "dtypes": {"id": "int", "status": "string"},
                "upsert": true,
                "access": {"owner": "device_user", "visibility": "everyone", "edit": "owner"}
            }))
            .unwrap();
            let pipe_ok = Pipe::builder("plugin:cmdq", "queue")
                .instance("sql:local")
                .parameters(ok_params)
                .build()
                .unwrap();
            assert!(sql_local.register_pipe(&pipe_ok).await.success);

            let priv_params: Map = serde_json::from_value(json!({
                "columns": {"id": "id"},
                "dtypes": {"id": "int", "status": "string"},
                "upsert": true,
                "access": {"owner": "alice", "visibility": "private", "edit": "owner"}
            }))
            .unwrap();
            let pipe_priv = Pipe::builder("plugin:cmdq", "secret")
                .instance("sql:local")
                .parameters(priv_params)
                .build()
                .unwrap();
            assert!(sql_local.register_pipe(&pipe_priv).await.success);

            let other_params: Map = serde_json::from_value(json!({
                "columns": {"id": "id"},
                "dtypes": {"id": "int", "status": "string"},
                "upsert": true
            }))
            .unwrap();
            let pipe_other = Pipe::builder("plugin:cmdq", "other_inst")
                .instance("sql:other")
                .parameters(other_params)
                .build()
                .unwrap();
            assert!(sql_other.register_pipe(&pipe_other).await.success);

            let mut sc = meerschaum_server::ServerConfig::for_root("sql:local", tmp.path());
            sc.actions_non_admin = false;
            sc.system_actions_non_admin = false;
            let instance: Arc<dyn InstanceConnector> = sql_local;
            let state = meerschaum_server::AppState::builder(sc, instance)
                .secret(b"0123456789abcdef0123456789abcdef".to_vec())
                .build()
                .unwrap();
            let principal = meerschaum_server::auth::load_user(&state, "device_user")
                .await
                .unwrap();
            (state, pipe_ok, pipe_priv, pipe_other, principal)
        });

        let natives = Arc::new(NativePlugins::empty());
        let host = PluginHost::api(
            HostEnv::new(session.clone(), config, natives, Some("sql:local".into())),
            state.clone(),
            vec!["pipes:read".into(), "pipes:write".into()],
            caller,
        );
        let r = req();
        let meta = |p: &Pipe| {
            json!({
                "keys": serde_json::to_value(p.keys()).unwrap(),
                "parameters": {},
                "temporary": false,
            })
        };
        let row_input = |rows: serde_json::Value| {
            let docs =
                meerschaum_plugin::sdk::rows_to_docs(rows.as_array().unwrap().clone()).unwrap();
            Some(PipeInput::Docs(docs))
        };

        // Non-admin caller with only pipes:read + pipes:write opens a tx and syncs pipe_ok.
        let tx = host
            .host_call(
                &r,
                &call(
                    m::TX_BEGIN,
                    json!({"connector_keys": "sql:local", "lock_key": "q:1"}),
                ),
                None,
            )
            .unwrap();
        let tx_id = tx.value["tx_id"].as_u64().unwrap();

        // Raw SQL writes are denied under --secure.
        let denied_sql = host
            .host_call(
                &r,
                &call(
                    m::TX_EXEC_SQL,
                    json!({"tx_id": tx_id, "query": "SELECT 1", "params": {}}),
                ),
                None,
            )
            .unwrap_err();
        assert!(
            denied_sql.to_string().contains("actions:execute"),
            "{denied_sql}"
        );

        // Permitted pipe write succeeds inside the transaction.
        let mut sync_ok = call(m::TX_SYNC_PIPE, json!({"tx_id": tx_id}));
        sync_ok.pipe = Some(meta(&pipe_ok));
        let synced = host
            .host_call(
                &r,
                &sync_ok,
                row_input(json!([{"id": 1, "status": "sent"}])),
            )
            .unwrap();
        assert_eq!(synced.value[0], json!(true), "{:?}", synced.value);

        // Uncommitted write is visible via tx_get_pipe_data.
        let mut read_ok = call(m::TX_GET_PIPE_DATA, json!({"tx_id": tx_id}));
        read_ok.pipe = Some(meta(&pipe_ok));
        let read = host.host_call(&r, &read_ok, None).unwrap();
        assert_eq!(read.data.unwrap().height(), 1);

        // Private pipe owned by alice is refused.
        let mut sync_priv = call(m::TX_SYNC_PIPE, json!({"tx_id": tx_id}));
        sync_priv.pipe = Some(meta(&pipe_priv));
        assert!(
            host.host_call(&r, &sync_priv, row_input(json!([{"id": 1, "status": "x"}])))
                .is_err()
        );

        // Pipe on a different instance than the transaction is refused.
        let mut sync_other = call(m::TX_SYNC_PIPE, json!({"tx_id": tx_id}));
        sync_other.pipe = Some(meta(&pipe_other));
        let mismatch = host
            .host_call(
                &r,
                &sync_other,
                row_input(json!([{"id": 1, "status": "x"}])),
            )
            .unwrap_err();
        assert!(
            mismatch.to_string().contains("does not match"),
            "{mismatch}"
        );

        // Commit persists pipe_ok.
        let committed = host
            .host_call(&r, &call(m::TX_COMMIT, json!({"tx_id": tx_id})), None)
            .unwrap();
        assert_eq!(committed.value[0], json!(true));

        // Lock pipe_ok with Sync lock and verify tx_sync_pipe refuses.
        rt.block_on(async {
            assert!(
                state
                    .instance()
                    .lock_pipe(&pipe_ok, &Locks::of(&[Lock::Sync]))
                    .await
                    .success
            );
            state.access_cache().forget_pipes();
        });
        let tx2 = host
            .host_call(
                &r,
                &call(m::TX_BEGIN, json!({"connector_keys": "sql:local"})),
                None,
            )
            .unwrap();
        let tx2_id = tx2.value["tx_id"].as_u64().unwrap();
        let mut sync_locked = call(m::TX_SYNC_PIPE, json!({"tx_id": tx2_id}));
        sync_locked.pipe = Some(meta(&pipe_ok));
        let locked_err = host
            .host_call(
                &r,
                &sync_locked,
                row_input(json!([{"id": 2, "status": "x"}])),
            )
            .unwrap_err();
        assert!(locked_err.to_string().contains("locked"), "{locked_err}");
        let _ = host
            .host_call(&r, &call(m::TX_ROLLBACK, json!({"tx_id": tx2_id})), None)
            .unwrap();

        // A read-only caller (`pipes:read` / `sql:read` without `pipes:write` or
        // `actions:execute`) is refused `lock_key` and opened read-only.
        let ro_host = PluginHost::api(
            HostEnv::new(
                session.clone(),
                host.env().unwrap().config,
                Arc::new(NativePlugins::empty()),
                Some("sql:local".into()),
            ),
            state.clone(),
            vec!["pipes:read".into(), "sql:read".into()],
            host.api.as_ref().unwrap().principal.clone(),
        );
        let ro_lock_err = ro_host
            .host_call(
                &r,
                &call(
                    m::TX_BEGIN,
                    json!({"connector_keys": "sql:local", "lock_key": "q:ro"}),
                ),
                None,
            )
            .unwrap_err();
        assert!(
            ro_lock_err.to_string().contains("pipes:write"),
            "{ro_lock_err}"
        );
        let ro_tx = ro_host
            .host_call(
                &r,
                &call(m::TX_BEGIN, json!({"connector_keys": "sql:local"})),
                None,
            )
            .unwrap();
        let ro_tx_id = ro_tx.value["tx_id"].as_u64().unwrap();
        let ro_entry = ro_host.txs.get(ro_tx_id).unwrap();
        assert!(rt.block_on(async { ro_entry.lock().await.read_only }));
        let _ = ro_host
            .host_call(&r, &call(m::TX_ROLLBACK, json!({"tx_id": ro_tx_id})), None)
            .unwrap();
        session.shutdown();
    }
}
