//! Shared session wire format. The instance fallback follows the internal users-pipe pattern.
use async_trait::async_trait;
use chrono::Utc;
use meerschaum_connector::{DataQuery, DateBound, InstanceConnector, SyncOptions};
use meerschaum_core::{Map, Pipe, Value};
use meerschaum_kernel::{Frame, value::Value as KValue};
use serde_json::{Value as Json, json};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

// PARITY: api/dash/sessions.py uses a root-scoped UUID cookie and a 30-day TTL.
pub const COOKIE: &str = "mrsm-session-id";
pub const EXPIRES_SECONDS: i64 = 43200 * 60;
pub const KEY_PREFIX: &str = "mrsm_session_id:";
/// Minimum interval between opportunistic expired-session sweeps on `mrsm_sessions`.
const SWEEP_INTERVAL_SECONDS: i64 = 300;

/// Cache adapters must use `mrsm_session_id:{id}`, compact JSON, and the supplied TTL.
#[async_trait]
pub trait SessionStore: Send + Sync {
    async fn get(&self, id: &str) -> Result<Option<Json>, String>;
    async fn set(&self, id: &str, payload: Json, ttl: i64) -> Result<(), String>;
    async fn delete(&self, id: &str) -> Result<(), String>;
}

/// Rows: session_id (primary key), data (compact JSON string), expires (Unix seconds).
/// This store never uses a process-local session cache.
pub struct InstanceSessions {
    instance: Arc<dyn InstanceConnector>,
    pipe: Pipe,
    expires_pipe: Pipe,
    writes: tokio::sync::Mutex<()>,
    last_sweep: AtomicI64,
}
impl InstanceSessions {
    pub fn new(instance: Arc<dyn InstanceConnector>) -> Self {
        let parameters: Map = serde_json::from_value(json!({
            "target":"mrsm_sessions", "columns":{"primary":"session_id"},
            "dtypes":{"session_id":"str", "data":"str", "expires":"int"},
            "upsert":true, "hypertable":false
        }))
        .expect("static parameters");
        let pipe = Pipe::builder("mrsm", "sessions")
            .instance(&instance.connector_keys())
            .kwarg("temporary", true)
            .parameters(parameters)
            .build()
            .expect("session pipe");
        let expires_parameters: Map = serde_json::from_value(json!({
            "target":"mrsm_sessions", "columns":{"datetime":"expires", "primary":"session_id"},
            "dtypes":{"session_id":"str", "data":"str", "expires":"int"},
            "upsert":true, "hypertable":false
        }))
        .expect("static expires parameters");
        let expires_pipe = Pipe::builder("mrsm", "sessions")
            .instance(&instance.connector_keys())
            .kwarg("temporary", true)
            .parameters(expires_parameters)
            .build()
            .expect("session expires pipe");
        Self {
            instance,
            pipe,
            expires_pipe,
            writes: tokio::sync::Mutex::new(()),
            last_sweep: AtomicI64::new(0),
        }
    }
    fn query(id: &str) -> DataQuery {
        DataQuery {
            params: Some(Map::from_iter([(
                "session_id".into(),
                Value::Str(id.into()),
            )])),
            ..Default::default()
        }
    }
    async fn maybe_sweep(&self, now: i64) {
        let prev = self.last_sweep.load(Ordering::Relaxed);
        if now.saturating_sub(prev) < SWEEP_INTERVAL_SECONDS {
            return;
        }
        if self
            .last_sweep
            .compare_exchange(prev, now, Ordering::AcqRel, Ordering::Relaxed)
            .is_err()
        {
            return;
        }
        let _lock = self.writes.lock().await;
        self.prune_expired(now).await;
    }
    async fn prune_expired(&self, now: i64) {
        if !self.instance.pipe_exists(&self.pipe).await.unwrap_or(false) {
            return;
        }
        if self.instance.connector_type() == "sql" {
            let _ = self
                .instance
                .clear_pipe(
                    &self.expires_pipe,
                    &DataQuery {
                        end: Some(DateBound::Int(now.saturating_add(1))),
                        ..Default::default()
                    },
                )
                .await;
            return;
        }
        let Ok(rows) = self
            .instance
            .get_pipe_docs(
                &self.pipe,
                &DataQuery {
                    select_columns: Some(vec!["session_id".into(), "expires".into()]),
                    ..Default::default()
                },
            )
            .await
        else {
            return;
        };
        let expired: Vec<Value> = rows
            .iter()
            .filter_map(|row| {
                let expires = row
                    .get("expires")
                    .and_then(|v| v.py_str().parse::<i64>().ok())
                    .unwrap_or(0);
                if expires <= now {
                    row.get("session_id").map(|id| Value::Str(id.py_str()))
                } else {
                    None
                }
            })
            .collect();
        for chunk in expired.chunks(500) {
            let _ = self
                .instance
                .clear_pipe(
                    &self.pipe,
                    &DataQuery {
                        params: Some(Map::from_iter([(
                            "session_id".into(),
                            Value::List(chunk.to_vec()),
                        )])),
                        ..Default::default()
                    },
                )
                .await;
        }
    }
}
#[async_trait]
impl SessionStore for InstanceSessions {
    async fn get(&self, id: &str) -> Result<Option<Json>, String> {
        let rows = self
            .instance
            .get_pipe_docs(&self.pipe, &Self::query(id))
            .await
            .map_err(|e| e.to_string())?;
        let now = Utc::now().timestamp();
        let Some(row) = rows.first() else {
            self.maybe_sweep(now).await;
            return Ok(None);
        };
        let expires = row
            .get("expires")
            .and_then(|v| v.py_str().parse::<i64>().ok())
            .unwrap_or(0);
        if expires <= now {
            let _ = self.instance.clear_pipe(&self.pipe, &Self::query(id)).await;
            self.maybe_sweep(now).await;
            return Ok(None);
        }
        let payload = row
            .get("data")
            .and_then(|v| serde_json::from_str(&v.py_str()).ok());
        self.maybe_sweep(now).await;
        Ok(payload)
    }
    async fn set(&self, id: &str, payload: Json, ttl: i64) -> Result<(), String> {
        let now = Utc::now().timestamp();
        {
            let _lock = self.writes.lock().await;
            let df = Frame::from_object_columns(vec![
                ("session_id".into(), vec![KValue::Str(id.into())]),
                ("data".into(), vec![KValue::Str(payload.to_string())]),
                ("expires".into(), vec![KValue::Int(now + ttl)]),
            ])
            .map_err(|e| e.to_string())?;
            let result = self
                .instance
                .sync_pipe(&self.pipe, df, &SyncOptions::default())
                .await;
            if !result.success {
                return Err(result.message);
            }
        }
        self.maybe_sweep(now).await;
        Ok(())
    }
    async fn delete(&self, id: &str) -> Result<(), String> {
        let result = self.instance.clear_pipe(&self.pipe, &Self::query(id)).await;
        if result.success {
            Ok(())
        } else {
            Err(result.message)
        }
    }
}

/// Exact v4 cache protocol, for deployments configuring a Valkey cache connector.
pub struct ValkeySessions(pub Arc<dyn meerschaum_connector_valkey::backend::ValkeyBackend>);
#[async_trait]
impl SessionStore for ValkeySessions {
    async fn get(&self, id: &str) -> Result<Option<Json>, String> {
        self.0
            .get(&format!("{KEY_PREFIX}{id}"))
            .await
            .map_err(|e| e.to_string())?
            .map(|raw| serde_json::from_str(&raw).map_err(|e| e.to_string()))
            .transpose()
    }
    async fn set(&self, id: &str, payload: Json, ttl: i64) -> Result<(), String> {
        self.0
            .set_ex(&format!("{KEY_PREFIX}{id}"), &payload.to_string(), ttl)
            .await
            .map_err(|e| e.to_string())
    }
    async fn delete(&self, id: &str) -> Result<(), String> {
        self.0
            .del(&[format!("{KEY_PREFIX}{id}")])
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meerschaum_connector_sql::SqlConnector;

    #[tokio::test]
    async fn expired_sessions_are_deleted_on_read_and_by_throttled_sweep() {
        let conn = Arc::new(
            SqlConnector::from_uri("main", "sqlite:///:memory:")
                .await
                .unwrap(),
        );
        let store = InstanceSessions::new(conn.clone());

        // Suppress the periodic sweep first to prove `get()` alone removes an expired row.
        let now = Utc::now().timestamp();
        store.last_sweep.store(now, Ordering::Relaxed);
        store
            .set("expired-on-read", json!({"username": "old"}), -10)
            .await
            .unwrap();
        assert_eq!(
            conn.get_pipe_docs(&store.pipe, &InstanceSessions::query("expired-on-read"))
                .await
                .unwrap()
                .len(),
            1
        );
        assert!(store.get("expired-on-read").await.unwrap().is_none());
        assert!(
            conn.get_pipe_docs(&store.pipe, &InstanceSessions::query("expired-on-read"))
                .await
                .unwrap()
                .is_empty(),
            "expired session row must be deleted when encountered on read"
        );

        // Write an unread expired row and a live row while sweep is throttled.
        store
            .set("stale-unvisited", json!({"username": "stale"}), -60)
            .await
            .unwrap();
        store
            .set("live-session", json!({"username": "active"}), 300)
            .await
            .unwrap();
        assert_eq!(
            conn.get_pipe_docs(&store.pipe, &DataQuery::default())
                .await
                .unwrap()
                .len(),
            2
        );

        // Once the sweep interval elapses, reading the live session sweeps expired rows too.
        store
            .last_sweep
            .store(now - SWEEP_INTERVAL_SECONDS - 1, Ordering::Relaxed);
        assert_eq!(
            store.get("live-session").await.unwrap().unwrap()["username"],
            "active"
        );
        let remaining = conn
            .get_pipe_docs(&store.pipe, &DataQuery::default())
            .await
            .unwrap();
        assert_eq!(remaining.len(), 1);
        assert_eq!(
            remaining[0].get("session_id").map(|v| v.py_str()),
            Some("live-session".to_string())
        );
    }
}
