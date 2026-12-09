//! Worker adapters for the native engine. Hosts share one pool and a startup manifest.
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock, Weak};

use meerschaum_connector::{Connector, DateBound, InstanceConnector, async_trait};
use meerschaum_core::{Map, Pipe, SuccessTuple, Value};
use meerschaum_worker::plugins::{HookPhase, SyncHookContext, run_sync_hooks};
use meerschaum_worker::{
    CallbackHandler, CallbackRequest, ConnectorInfo, Manifest, PythonConnector, PythonStream,
    StreamEvent, StreamMode, StreamOptions, WorkerPool,
};
use tokio::sync::oneshot;

use crate::stream::{
    AckToken, LegacySink, LegacyStream, StopToken, StreamMessage, StreamSender, StreamSource,
};
use crate::{
    ConnectorRegistry, Engine, EngineConfig, PluginSync, SyncArgs, SyncBegin, SyncHooks, SyncResult,
};

/// Host output sink for ordered pre- and post-sync hook results.
pub type HookReporter = Arc<dyn Fn(SuccessTuple) + Send + Sync>;

/// Adds manifest-declared Python connectors and hooks to a host's native registry.
/// A weak callback reference avoids a registry / connector ownership cycle.
pub struct PythonRegistry {
    native: Arc<dyn ConnectorRegistry>,
    pool: WorkerPool,
    stream_workers: meerschaum_worker::SharedStreamWorkers,
    manifest: Arc<Manifest>,
    config: EngineConfig,
    callbacks: Arc<NativeCallbacks>,
    legacy_streams: AtomicBool,
    stream_kwargs: RwLock<Map>,
    hook_reporter: RwLock<Option<HookReporter>>,
}

impl PythonRegistry {
    /// Wrap native connectors with the process's shared worker pool.
    pub fn new(
        native: Arc<dyn ConnectorRegistry>,
        pool: WorkerPool,
        manifest: Arc<Manifest>,
        config: EngineConfig,
    ) -> Arc<Self> {
        Arc::new_cyclic(|registry| Self {
            native,
            stream_workers: meerschaum_worker::SharedStreamWorkers::new(pool.clone()),
            pool,
            manifest,
            config,
            legacy_streams: AtomicBool::new(false),
            stream_kwargs: RwLock::new(Map::new()),
            hook_reporter: RwLock::new(None),
            callbacks: Arc::new(NativeCallbacks {
                registry: registry.clone(),
            }),
        })
    }

    /// Enable the v4 subscribe-and-return `sync()` pattern for `--listen`.
    /// Ordinary sync overrides stay batch sources unless listening was requested.
    pub fn enable_legacy_streams(&self) {
        self.legacy_streams.store(true, Ordering::Relaxed);
    }

    /// Set CLI / plugin keyword arguments for subscriptions created by this registry.
    pub fn set_stream_kwargs(&self, kwargs: Map) {
        *self
            .stream_kwargs
            .write()
            .unwrap_or_else(|e| e.into_inner()) = kwargs;
    }

    /// Report hook results through the host's output formatter. Installing a sink does not
    /// start Python; manifests without hooks continue to use only native connectors.
    pub fn set_hook_reporter(&self, reporter: HookReporter) {
        *self
            .hook_reporter
            .write()
            .unwrap_or_else(|e| e.into_inner()) = Some(reporter);
    }

    /// Native callback handler for plugin actions and other calls made by the host.
    pub fn callbacks(&self) -> Arc<dyn CallbackHandler> {
        self.callbacks.clone()
    }

    fn info(&self, keys: &str) -> Option<ConnectorInfo> {
        let (kind, label) = keys.split_once(':')?;
        let mut info = ConnectorInfo {
            connector_type: kind.into(),
            label: label.into(),
            ..Default::default()
        };
        if kind == "plugin" {
            let plugin = self.manifest.plugins.get(label)?;
            info.methods = plugin.data_functions.clone();
            info.is_streaming = info.methods.iter().any(|m| m == "subscribe");
        } else {
            let custom = self.manifest.connector_type(kind)?;
            info.methods = custom.methods.clone();
            info.class_name = custom.class_name.clone();
            info.is_instance = custom.is_instance;
            info.is_thread_safe = custom.is_thread_safe;
            info.is_streaming = custom.is_streaming;
        }
        info.has_fetch = info.has_method("fetch");
        info.has_sync = info.has_method("sync");
        info.has_register = info.has_method("register");
        info.has_subscribe = info.has_method("subscribe");
        Some(info)
    }

    fn connector(&self, keys: &str) -> Option<PythonConnector> {
        Some(
            PythonConnector::with_info(keys, self.pool.clone(), self.info(keys)?)
                .with_callbacks(self.callbacks()),
        )
    }

    fn stream(&self, keys: &str) -> PythonSource {
        PythonSource {
            stream_workers: self.stream_workers.clone(),
            pool: self.pool.clone(),
            keys: keys.into(),
            kwargs: self
                .stream_kwargs
                .read()
                .unwrap_or_else(|e| e.into_inner())
                .clone(),
            callbacks: self.callbacks(),
            pending: Arc::new(Mutex::new(HashMap::new())),
            next: Arc::new(AtomicU64::new(1)),
        }
    }
}

impl ConnectorRegistry for PythonRegistry {
    fn fetch_chunksize(&self, keys: &str) -> usize {
        self.native.fetch_chunksize(keys)
    }

    fn instance(&self, keys: &str) -> Result<Arc<dyn InstanceConnector>, String> {
        if self.info(keys).is_some_and(|i| i.is_instance) {
            return Ok(Arc::new(self.connector(keys).expect("manifest connector")));
        }
        self.native.instance(keys)
    }
    fn source(&self, keys: &str) -> Result<Option<Arc<dyn Connector>>, String> {
        if let Some(c) = self.connector(keys) {
            return Ok(Some(Arc::new(c)));
        }
        self.native.source(keys)
    }
    fn source_for_sync(
        &self,
        keys: &str,
        args: &SyncArgs,
    ) -> Result<Option<Arc<dyn Connector>>, String> {
        if let Some(connector) = self.connector(keys) {
            return Ok(Some(Arc::new(connector.with_fetch_kwargs(kwargs(args)))));
        }
        self.native.source_for_sync(keys, args)
    }

    fn register_hook(&self, keys: &str) -> Option<Arc<dyn crate::ConnectorRegisterHook>> {
        if self.info(keys).is_some_and(|i| i.has_register) {
            return Some(Arc::new(PythonRegister(self.connector(keys)?)));
        }
        self.native.register_hook(keys)
    }

    fn plugin_sync(&self, keys: &str) -> Option<Arc<dyn PluginSync>> {
        if self.info(keys).is_some_and(|i| i.has_sync) {
            return Some(Arc::new(PythonSync(self.connector(keys)?)));
        }
        self.native.plugin_sync(keys)
    }
    fn stream_source(&self, keys: &str) -> Option<Arc<dyn StreamSource>> {
        if self.info(keys).is_some_and(|i| subscribes(&i)) {
            return Some(Arc::new(self.stream(keys)));
        }
        self.native.stream_source(keys)
    }
    fn legacy_stream(&self, keys: &str) -> Option<Arc<dyn LegacyStream>> {
        if self.info(keys).is_some_and(|i| {
            i.has_sync
                && !subscribes(&i)
                && (i.is_streaming || self.legacy_streams.load(Ordering::Relaxed))
        }) {
            return Some(Arc::new(self.stream(keys)));
        }
        self.native.legacy_stream(keys)
    }
    fn is_python(&self, keys: &str) -> bool {
        self.info(keys).is_some() || self.native.is_python(keys)
    }
    fn hooks(&self) -> Option<Arc<dyn SyncHooks>> {
        if self.manifest.has_sync_hooks() {
            Some(Arc::new(PythonHooks {
                pool: self.pool.clone(),
                pre: self.manifest.pre_sync_hooks.clone(),
                post: self.manifest.post_sync_hooks.clone(),
                callbacks: self.callbacks(),
                native: self.native.hooks(),
                reporter: self
                    .hook_reporter
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .clone(),
            }))
        } else {
            self.native.hooks()
        }
    }
    fn table_reference(&self, pipe: &Pipe) -> Result<String, String> {
        if self.info(pipe.instance_keys()).is_some() {
            pipe.target(None).map_err(|e| e.to_string())
        } else {
            self.native.table_reference(pipe)
        }
    }
}

/// Whether a Python connector is a v5 push source (`subscribe(pipe, sink)`, §5.6). A plugin
/// module's `subscribe` function is one (its `is_streaming` comes from that function); a custom
/// connector class must also declare `IS_STREAMING = True`, because v4-pattern classes often
/// have an unrelated `subscribe` method of their own (an MQTT client's
/// `subscribe(topic, callback)`), and those run through the v4 adapter instead.
fn subscribes(info: &ConnectorInfo) -> bool {
    info.has_subscribe && info.is_streaming
}

fn kwargs(args: &SyncArgs) -> Map {
    crate::sync::sync_kwargs(args)
}

struct PythonSync(PythonConnector);

struct PythonRegister(PythonConnector);

#[async_trait]
impl crate::ConnectorRegisterHook for PythonRegister {
    async fn register_parameters(&self, pipe: &Pipe) -> crate::ConnectorRegister {
        match self.0.register(pipe, false).await {
            Ok(outcome) if !outcome.defined => crate::ConnectorRegister::Undefined,
            Ok(outcome) if outcome.valid => {
                crate::ConnectorRegister::Parameters(outcome.parameters)
            }
            Ok(outcome) => crate::ConnectorRegister::Invalid(outcome.repr),
            Err(e) => {
                tracing::warn!("`register()` failed for {pipe}: {e}");
                crate::ConnectorRegister::Undefined
            }
        }
    }
}
type CallbackReply = (CallbackRequest, oneshot::Sender<SuccessTuple>);
struct ScopedCallbacks(tokio::sync::mpsc::UnboundedSender<CallbackReply>);
#[async_trait]
impl CallbackHandler for ScopedCallbacks {
    async fn handle(&self, request: CallbackRequest) -> SuccessTuple {
        let (tx, rx) = oneshot::channel();
        if self.0.send((request, tx)).is_err() {
            return SuccessTuple::fail("The enclosing sync has stopped.");
        }
        rx.await
            .unwrap_or_else(|_| SuccessTuple::fail("The enclosing sync has stopped."))
    }
}

#[async_trait]
impl PluginSync for PythonSync {
    async fn sync_native(
        &self,
        pipe: &Pipe,
        args: &SyncArgs,
        env: &crate::sync::SyncEnv<'_>,
        observer: Option<&dyn crate::sync::DeltaObserver>,
    ) -> SyncResult {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<CallbackReply>();
        let connector = self.0.clone().with_callbacks(Arc::new(ScopedCallbacks(tx)));
        let kw = kwargs(args);
        let call = connector.sync(pipe, &kw);
        tokio::pin!(call);
        let mut totals = SyncResult::new(true, "");
        loop {
            tokio::select! {
                result = &mut call => {
                    let status = result.unwrap_or_else(|e| SuccessTuple::fail(e.to_string()));
                    if totals.success || env.delivery.is_none() {
                        totals.success = status.success;
                        totals.message = status.message;
                    }
                    return totals;
                },
                request = rx.recv() => {
                    let Some((request, reply)) = request else { continue };
                    let result = if let Some(callback_pipe) = request.pipe {
                        match request.chunk.map(|c| c.into_pipe_input()).transpose() {
                            Ok(input) => {
                                let same_pipe = crate::PipeRef::from_pipe(pipe) == crate::PipeRef::from_pipe(&callback_pipe);
                                let callback_observer = if same_pipe { observer } else { None };
                                // A `pipe.sync()` of this pipe is part of this sync (whose
                                // outcome is recorded once); other pipes record their own.
                                let mut cb_args = callback_args(&request.kwargs);
                                cb_args.status_owner = args.status_owner.clone();
                                let result = meerschaum_worker::pool::callback_scope(crate::sync::sync_pipe(env, &callback_pipe, input, &cb_args, callback_observer)).await;
                                if same_pipe {
                                    totals.inserted += result.inserted;
                                    totals.updated += result.updated;
                                    totals.upserted += result.upserted;
                                    totals.deleted += result.deleted;
                                }
                                result.into()
                            },
                            Err(e) => SuccessTuple::fail(e.to_string()),
                        }
                    } else { SuccessTuple::fail("No pipe was provided to sync.") };
                    if let Some(owner) = &env.delivery && !result.success {
                        owner.record_failure();
                        if totals.success {
                            totals.success = false;
                            totals.message = result.message.clone();
                        }
                    }
                    let _ = reply.send(result);
                }
            }
        }
    }
    async fn sync(&self, pipe: &Pipe, args: &SyncArgs) -> SyncResult {
        self.0
            .sync(pipe, &kwargs(args))
            .await
            .unwrap_or_else(|e| SuccessTuple::fail(e.to_string()))
            .into()
    }
}

struct NativeCallbacks {
    registry: Weak<PythonRegistry>,
}
#[async_trait]
impl CallbackHandler for NativeCallbacks {
    async fn handle(&self, request: CallbackRequest) -> SuccessTuple {
        let Some(registry) = self.registry.upgrade() else {
            return SuccessTuple::fail("The engine has stopped.");
        };
        let Some(pipe) = request.pipe else {
            return SuccessTuple::fail("No pipe was provided to sync.");
        };
        let input = match request.chunk.map(|c| c.into_pipe_input()).transpose() {
            Ok(input) => input,
            Err(e) => return SuccessTuple::fail(e.to_string()),
        };
        let args = callback_args(&request.kwargs);
        let config = registry.config.clone();
        let engine = Engine::new(registry, config);
        // Nested callbacks from an active worker RPC (`chunk_hook`, plugin `sync()`, sync hooks)
        // run while the outer sync already holds this pipe's lease; re-acquiring it would deadlock.
        let result = if request.call_id != 0
            && crate::executor::process_holds_lease(&crate::PipeRef::from_pipe(&pipe))
        {
            engine.sync_pipe_unleased(&pipe, input, &args).await
        } else {
            engine.sync_pipe(&pipe, input, &args).await
        };
        result.into()
    }
}

fn callback_args(kw: &Map) -> SyncArgs {
    let mut args = SyncArgs {
        extra: kw.clone(),
        ..Default::default()
    };
    let bound = |v: &Value| DateBound::parse(&v.py_str());
    if let Some(v) = kw.get("begin") {
        args.begin = match v {
            Value::Null => SyncBegin::Unbounded,
            Value::Str(s) if s.is_empty() => SyncBegin::Default,
            _ => bound(v).map(SyncBegin::At).unwrap_or_default(),
        };
    }
    args.end = kw.get("end").and_then(bound);
    args.params = kw.get("params").and_then(Value::as_map).cloned();
    if let Some(v) = kw.get("check_existing").and_then(Value::as_bool) {
        args.check_existing = v;
    }
    if let Some(v) = kw.get("enforce").and_then(Value::as_bool) {
        args.enforce_dtypes = v;
    }
    if let Some(v) = kw.get("force").and_then(Value::as_bool) {
        args.force = v;
    }
    if let Some(v) = kw.get("workers") {
        args.workers = v.as_i64();
    }
    if let Some(v) = kw.get("chunksize") {
        args.chunksize = v.as_i64();
    }
    if let Some(v) = kw.get("retries").and_then(Value::as_i64) {
        args.retries = v.max(0) as u32;
    }
    if let Some(v) = kw.get("min_seconds").and_then(Value::as_f64) {
        args.min_seconds = v;
    }
    args
}

struct PythonHooks {
    pool: WorkerPool,
    /// Whether any plugin declares a `@pre_sync_hook` / `@post_sync_hook` (the manifest): a
    /// phase without one costs no worker round trip.
    pre: Vec<String>,
    post: Vec<String>,
    callbacks: Arc<dyn CallbackHandler>,
    native: Option<Arc<dyn SyncHooks>>,
    reporter: Option<HookReporter>,
}
impl PythonHooks {
    async fn run(
        &self,
        pipe: &Pipe,
        args: &SyncArgs,
        phase: HookPhase,
        result: Option<&SyncResult>,
    ) {
        let context = SyncHookContext {
            sync_timestamp: Some(args.sync_timestamp),
            success_tuple: result.cloned().map(Into::into),
            sync_duration: result.and_then(|r| r.duration).map(|d| d.as_secs_f64()),
            sync_complete_timestamp: result.map(|_| chrono::Utc::now()),
            extra: kwargs(args),
        };
        match run_sync_hooks(
            &self.pool,
            pipe,
            phase,
            &context,
            Some(match phase {
                HookPhase::Pre => &self.pre,
                HookPhase::Post => &self.post,
            }),
            Some(self.callbacks.clone()),
        )
        .await
        {
            Ok(results) => {
                for hook in results {
                    if let Some(reporter) = &self.reporter {
                        reporter(hook.result.clone());
                    }
                    if !hook.result.success {
                        tracing::warn!("{}: {}", hook.hook, hook.result.message);
                    }
                }
            }
            Err(e) => tracing::warn!("Sync hook failed: {e}"),
        }
    }
}
#[async_trait]
impl SyncHooks for PythonHooks {
    async fn pre_sync(&self, pipe: &Pipe, args: &SyncArgs) {
        if let Some(h) = &self.native {
            h.pre_sync(pipe, args).await;
        }
        if !self.pre.is_empty() {
            self.run(pipe, args, HookPhase::Pre, None).await;
        }
    }
    async fn post_sync(&self, pipe: &Pipe, args: &SyncArgs, result: &SyncResult) {
        if let Some(h) = &self.native {
            h.post_sync(pipe, args, result).await;
        }
        if !self.post.is_empty() {
            self.run(pipe, args, HookPhase::Post, Some(result)).await;
        }
    }
}

type Pending = Arc<Mutex<HashMap<AckToken, oneshot::Sender<()>>>>;
struct PythonSource {
    stream_workers: meerschaum_worker::SharedStreamWorkers,
    pool: WorkerPool,
    keys: String,
    kwargs: Map,
    callbacks: Arc<dyn CallbackHandler>,
    pending: Pending,
    next: Arc<AtomicU64>,
}
struct PushCallbacks {
    native: Arc<dyn CallbackHandler>,
    sink: StreamSender,
    pending: Pending,
    next: Arc<AtomicU64>,
    stop: StopToken,
}
#[async_trait]
impl CallbackHandler for PushCallbacks {
    async fn handle(&self, request: CallbackRequest) -> SuccessTuple {
        if request.op != "push" {
            return self.native.handle(request).await;
        }
        let Some(chunk) = request.chunk else {
            return SuccessTuple::fail("A stream push requires data.");
        };
        let frame = match chunk.into_frame() {
            Ok(f) => f,
            Err(e) => return SuccessTuple::fail(e.to_string()),
        };
        let bytes = match meerschaum_worker::protocol::frame_to_ipc(&frame) {
            Ok(ipc) => ipc.len() as u64,
            Err(e) => return SuccessTuple::fail(e.to_string()),
        };
        let docs = (0..frame.height())
            .map(|row| {
                frame
                    .columns()
                    .iter()
                    .map(|c| (c.name.clone(), c.data.get(row)))
                    .collect()
            })
            .collect();
        let token = self.next.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(token, tx);
        let message = StreamMessage {
            docs,
            bytes,
            ack: Some(token),
            redelivered: false,
        };
        let result = tokio::select! {
            _ = self.stop.stopped() => SuccessTuple::fail("Stream stopped before commit."),
            result = async {
                self.sink.send(message).await.map_err(|_| "Stream sink closed.")?;
                rx.await.map_err(|_| "Stream stopped before commit.")
            } => match result { Ok(()) => SuccessTuple::success(), Err(e) => SuccessTuple::fail(e) }
        };
        self.pending
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&token);
        result
    }
}
impl PythonSource {
    async fn run_stream(
        &self,
        pipe: &Pipe,
        stop: StopToken,
        mode: StreamMode,
        callbacks: Arc<dyn CallbackHandler>,
        legacy: Option<&dyn LegacySink>,
    ) -> Result<(), String> {
        if let Some(sink) = legacy {
            sink.starting(pipe).await;
        }
        // The engine owns restart policy; avoid nesting two independent supervisors.
        let (stream, mut events) = PythonStream::start(
            self.pool.clone(),
            &self.keys,
            pipe,
            &self.kwargs,
            mode,
            callbacks,
            StreamOptions {
                shared: pipe
                    .parameters()
                    .get("stream")
                    .and_then(Value::as_map)
                    .and_then(|m| m.get("shared_worker"))
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
                    .then(|| self.stream_workers.clone()),
                restart: false,
                ..Default::default()
            },
        );
        let result = loop {
            tokio::select! {
                _ = stop.stopped() => break Ok(()),
                event = events.recv() => match event {
                    Some(StreamEvent::Exited { error }) => break Err(error),
                    Some(StreamEvent::Returned(result)) => {
                        if let Some(sink) = legacy {
                            sink.returned(pipe, result.clone().into()).await;
                        }
                        if !result.success {
                            break Err(result.message);
                        }
                    }
                    Some(StreamEvent::Stopped) | None => break Err("Python stream stopped.".into()),
                    _ => {}
                }
            }
        };
        stream.stop().await;
        result
    }
}
/// A v4-pattern connector's callbacks: each forwarded `pipe.sync()` goes through the engine's
/// [`LegacySink`] (ledger first, reported as a `callback` flush); other requests keep the
/// native handler.
struct LegacyCallbacks {
    native: Arc<dyn CallbackHandler>,
    sink: Arc<dyn LegacySink>,
}
#[async_trait]
impl CallbackHandler for LegacyCallbacks {
    async fn handle(&self, request: CallbackRequest) -> SuccessTuple {
        if request.op != "sync" {
            return self.native.handle(request).await;
        }
        let Some(pipe) = request.pipe else {
            return SuccessTuple::fail("No pipe was provided to sync.");
        };
        let input = match request.chunk.map(|c| c.into_pipe_input()).transpose() {
            Ok(input) => input,
            Err(e) => return SuccessTuple::fail(e.to_string()),
        };
        let args = callback_args(&request.kwargs);
        self.sink.sync(&pipe, input, &args).await.into()
    }
}
#[async_trait]
impl LegacyStream for PythonSource {
    async fn run(
        &self,
        pipe: &Pipe,
        sink: Arc<dyn LegacySink>,
        stop: StopToken,
    ) -> Result<(), String> {
        let callbacks = Arc::new(LegacyCallbacks {
            native: self.callbacks.clone(),
            sink: sink.clone(),
        });
        self.run_stream(
            pipe,
            stop,
            StreamMode::V4Sync,
            callbacks,
            Some(sink.as_ref()),
        )
        .await
    }

    fn reports_return(&self) -> bool {
        true
    }
}
#[async_trait]
impl StreamSource for PythonSource {
    async fn subscribe(
        &self,
        pipe: &Pipe,
        sink: StreamSender,
        stop: StopToken,
    ) -> Result<(), String> {
        let callbacks = Arc::new(PushCallbacks {
            native: self.callbacks.clone(),
            sink,
            pending: self.pending.clone(),
            next: self.next.clone(),
            stop: stop.clone(),
        });
        self.run_stream(pipe, stop, StreamMode::Subscribe, callbacks, None)
            .await
    }
    async fn ack(&self, tokens: Vec<AckToken>) -> Result<(), String> {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        for token in tokens {
            if let Some(tx) = pending.remove(&token) {
                let _ = tx.send(());
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use meerschaum_worker::{FetchChunk, callback::NoCallbacks};

    #[test]
    fn sync_kwargs_round_trip_bounds_and_controls() {
        let original = SyncArgs {
            begin: SyncBegin::At(DateBound::Int(100)),
            end: Some(DateBound::Int(200)),
            check_existing: false,
            enforce_dtypes: false,
            force: true,
            workers: Some(2),
            chunksize: None,
            retries: 3,
            min_seconds: 0.25,
            ..Default::default()
        };
        let parsed = callback_args(&kwargs(&original));
        assert_eq!(parsed.begin, original.begin);
        assert_eq!(parsed.end, original.end);
        assert!(!parsed.check_existing);
        assert!(!parsed.enforce_dtypes);
        assert!(parsed.force);
        assert_eq!(parsed.workers, Some(2));
        assert_eq!(parsed.chunksize, None);
        assert_eq!(parsed.retries, 3);
        assert_eq!(parsed.min_seconds, 0.25);
    }

    #[tokio::test]
    async fn subscribe_callback_waits_for_commit_ack() {
        let (sink, mut messages) = tokio::sync::mpsc::channel(1);
        let pending: Pending = Default::default();
        let callbacks = Arc::new(PushCallbacks {
            native: Arc::new(NoCallbacks),
            sink,
            pending: pending.clone(),
            next: Arc::new(AtomicU64::new(1)),
            stop: StopToken::new(),
        });
        let request = CallbackRequest {
            op: "push".into(),
            call_id: 1,
            pipe: None,
            chunk: Some(FetchChunk::Docs(vec![
                [("id".into(), meerschaum_kernel::value::Value::Int(1))]
                    .into_iter()
                    .collect(),
            ])),
            kwargs: Map::new(),
        };
        let task = tokio::spawn(async move { callbacks.handle(request).await });
        let message = messages.recv().await.unwrap();
        assert_eq!(message.docs.len(), 1);
        assert!(
            !task.is_finished(),
            "push must not report success before commit"
        );
        pending
            .lock()
            .unwrap()
            .remove(&message.ack.unwrap())
            .unwrap()
            .send(())
            .unwrap();
        assert!(task.await.unwrap().success);
        assert!(pending.lock().unwrap().is_empty());
    }
}
