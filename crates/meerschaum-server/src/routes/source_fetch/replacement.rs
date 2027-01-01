//! Authorize native source replacement, recheck the captured operation and settle its receipt.

use crate::access;
use crate::backends::SourceFetchError;
use crate::error::{ApiError, ApiResult};
use crate::json::Bounded;
use axum::body::Body;
use axum::extract::Path;
use meerschaum_connector_api::source_fetch;
use meerschaum_core::Pipe;
use std::sync::Arc;

use super::{
    Binding, Plan, backend_error, bad, credential, digest, forbidden, owner, prepare_scoped,
    validate_route,
};
use crate::routes::{Ctx, body_bytes, graph_batch, pipes};
use meerschaum_connector::mutation::MutationCheck as _;

/// Only this route constructs combined source/destination authority for native replacement.
/// Its callback retains the exact original request credential and reloads both resources.
pub struct ReplacementPlan {
    source: Plan,
    destination: Pipe,
    binding: Binding,
    authority: Arc<dyn meerschaum_connector::mutation::MutationCheck>,
    receipt_authority: Arc<dyn meerschaum_connector::mutation::MutationCheck>,
    enforce_dtypes: bool,
    request_identity: String,
}
impl ReplacementPlan {
    /// Canonical SQL source; never selected by a client definition.
    pub fn source(&self) -> &Plan {
        &self.source
    }
    /// Original raw registered destination parameters, before template expansion.
    pub fn destination(&self) -> &Pipe {
        &self.destination
    }
    /// Stable original actor and exact prepared operation proof.
    pub fn binding(&self) -> &Binding {
        &self.binding
    }
    /// Fresh original-caller authority for the captured native writer transaction.
    pub fn authority(&self) -> Arc<dyn meerschaum_connector::mutation::MutationCheck> {
        self.authority.clone()
    }
    /// Fresh role/resource checks for a completed receipt; inferred metadata from the
    /// successful operation does not invalidate its exact original structured request.
    pub fn receipt_authority(&self) -> Arc<dyn meerschaum_connector::mutation::MutationCheck> {
        self.receipt_authority.clone()
    }
    /// Exact structured operation/resource identity for an idempotent completion receipt.
    pub fn request_identity(&self) -> &str {
        &self.request_identity
    }
    /// The sync caller's dtype enforcement choice.
    pub fn enforce_dtypes(&self) -> bool {
        self.enforce_dtypes
    }
}

struct ReplacementParts {
    source: Plan,
    destination: Pipe,
    binding: Binding,
    request_identity: String,
    execution: Option<(uuid::Uuid, uuid::Uuid)>,
}
async fn replacement_parts(
    ctx: &Ctx,
    request: &meerschaum_connector_api::source_replace::Request,
) -> Result<ReplacementParts, ApiError> {
    let (source, destination, execution) =
        prepare_scoped(ctx, request.source.clone(), true).await?;
    let destination = destination.ok_or_else(ApiError::not_found)?;
    let binding = Binding {
        owner: source.binding().owner.clone(),
        credential: source.binding().credential.clone(),
        fingerprint: digest(&(
            source.binding().fingerprint.clone(),
            destination.registration_id(),
            destination.raw_parameters(),
            request.enforce_dtypes,
        ))?,
    };
    let request_identity = digest(&(
        source.receipt_fingerprint.clone(),
        destination.registration_id(),
        source
            .pipe()
            .target(None)
            .map_err(|_| bad("Invalid canonical destination target."))?,
        request.enforce_dtypes,
        &binding.owner,
    ))?;
    Ok(ReplacementParts {
        source,
        destination,
        binding,
        request_identity,
        execution,
    })
}

#[derive(Clone)]
struct ReplacementAuthority {
    ctx: Arc<Ctx>,
    request: meerschaum_connector_api::source_replace::Request,
    expected: String,
    receipt: bool,
    destination: Pipe,
    request_identity: String,
    execution: Option<(uuid::Uuid, uuid::Uuid)>,
    batch: Option<Arc<graph_batch::WriteBatch>>,
    data: Arc<dyn crate::pipe_methods::SyncAdmission>,
}
/// For an already-admitted in-flight execution callback request, re-verify the live
/// grant (revocation, lease, generation, user/team/scopes) rather than letting the
/// initial 30-second HTTP bearer `exp` abort a longer Prepare/Commit phase mid-request.
async fn live_execution_ctx(
    ctx: &Ctx,
    execution: Option<(uuid::Uuid, uuid::Uuid)>,
) -> Result<Ctx, ApiError> {
    let mut headers = ctx.headers.clone();
    if let Some((grant_id, launch_id)) = execution {
        let fresh = crate::executor::callbacks::credential(&ctx.state, grant_id, launch_id).await?;
        let value = format!("Bearer {}", fresh.token)
            .parse()
            .map_err(|_| forbidden("Could not refresh in-flight execution authority."))?;
        headers.insert(axum::http::header::AUTHORIZATION, value);
    }
    Ok(Ctx {
        state: ctx.state.clone(),
        headers,
        query: ctx.query.clone(),
        team_instance: Default::default(),
        engine_selection: Default::default(),
    })
}

impl ReplacementAuthority {
    async fn live_ctx(&self) -> Result<Ctx, ApiError> {
        live_execution_ctx(&self.ctx, self.execution).await
    }

    async fn live_data(&self) -> Result<Arc<dyn crate::pipe_methods::SyncAdmission>, String> {
        if self.execution.is_none() {
            return Ok(self.data.clone());
        }
        let live = self.live_ctx().await.map_err(|e| e.detail_text())?;
        Ok(pipes::replacement_admission(
            &live.state,
            live.headers,
            &self.destination,
            self.batch.clone(),
        ))
    }
}
#[async_trait::async_trait]
impl meerschaum_connector::mutation::MutationCheck for ReplacementAuthority {
    fn native_batch(&self) -> Option<meerschaum_connector::mutation::NativeBatch> {
        self.data.native_batch()
    }
    async fn write_window(
        &self,
    ) -> Result<Option<meerschaum_connector::mutation::DataWindow>, String> {
        self.check().await?;
        let conn = self
            .ctx
            .state
            .get_api_connector(Some(self.destination.instance_keys()))
            .map_err(|e| e.detail_text())?;
        let data = self.live_data().await?;
        data.write_window(&conn, &self.destination)
            .await
            .map_err(|e| e.detail_text())
    }
    async fn prepare_data_commit(
        &self,
        effect: &meerschaum_connector::mutation::NativeDataEffect,
    ) -> Result<Option<Arc<dyn meerschaum_connector::mutation::PendingDataCommit>>, String> {
        self.check().await?;
        let conn = self
            .ctx
            .state
            .get_api_connector(Some(self.destination.instance_keys()))
            .map_err(|e| e.detail_text())?;
        let data = self.live_data().await?;
        Ok(data
            .prepare_data_commit(&conn, &self.destination, effect)
            .await
            .map_err(|e| e.detail_text())?
            .map(|inner| {
                Arc::new(ReplacementPending {
                    authority: self.clone(),
                    inner,
                }) as Arc<dyn meerschaum_connector::mutation::PendingDataCommit>
            }))
    }
    fn tracks_metadata_inference(&self) -> bool {
        !self.receipt
    }

    async fn metadata_inferred(
        &self,
        change: meerschaum_connector::mutation::MetadataInference,
    ) -> Result<(), String> {
        change.validate()?;
        if self.receipt
            || change.pipe.pipe_ref() != self.destination.pipe_ref()
            || change.before != *self.destination.raw_parameters()
            || self.destination.registration_id().as_deref()
                != Some(change.registration.py_str().as_str())
        {
            return Err(
                "Native replacement inference differs from its captured destination.".into(),
            );
        }
        let conn = self
            .ctx
            .state
            .get_api_connector(Some(self.destination.instance_keys()))
            .map_err(|error| error.detail_text())?;
        let attributes = conn
            .get_pipe_attributes(&change.pipe)
            .await
            .map_err(|_| "Could not confirm committed replacement inference.")?;
        if attributes.get("pipe_id") != Some(&change.registration)
            || crate::state::parameters_of(&attributes).as_ref() != Some(&change.after)
        {
            return Err(
                "Native replacement inference no longer matches its registered metadata.".into(),
            );
        }
        // The old full operation snapshot deliberately cannot authorize after its own
        // metadata commit. Reconstruct the original source and validate only this exact
        // native transition before Main's private canonical CAS advances that member.
        let live = self.live_ctx().await.map_err(|error| error.detail_text())?;
        let caller = access::require_fresh(&live.state, &live.headers, &["pipes:write"])
            .await
            .map_err(|error| error.detail_text())?;
        access::guard::check_parameters(
            &live.state,
            &caller,
            &conn,
            &change.pipe,
            Some(&change.before),
            &change.after,
        )
        .await
        .map_err(|error| error.detail_text())?;
        live.state
            .actions
            .accept_pipe_inference(&caller, change)
            .await?;
        let fresh = replacement_parts(&live, &self.request)
            .await
            .map_err(|error| error.detail_text())?;
        if fresh.request_identity != self.request_identity {
            return Err(
                "The original replacement source or destination changed after commit.".into(),
            );
        }
        Ok(())
    }

    async fn check(&self) -> Result<(), String> {
        let live = self.live_ctx().await.map_err(|error| error.detail_text())?;
        let fresh = replacement_parts(&live, &self.request)
            .await
            .map_err(|error| {
                let authorization = live
                    .headers
                    .get(axum::http::header::AUTHORIZATION)
                    .and_then(|value| value.to_str().ok())
                    .unwrap_or_default();
                let token = authorization.strip_prefix("Bearer ").unwrap_or_default();
                let now = chrono::Utc::now();
                let credential = match crate::auth::jwt_decode(token, live.state.secret(), now) {
                    Ok(payload) => format!(
                        "signed JWT valid; {} seconds remaining",
                        payload
                            .get("exp")
                            .and_then(serde_json::Value::as_i64)
                            .unwrap_or(now.timestamp())
                            - now.timestamp()
                    ),
                    Err(crate::auth::JwtError::Expired) => "signed JWT expired".into(),
                    Err(_) => "signed JWT validation failed".into(),
                };
                format!("{} ({credential})", error.detail_text())
            })?;
        let identity = if self.receipt {
            &fresh.request_identity
        } else {
            &fresh.binding.fingerprint
        };
        if identity != &self.expected {
            return Err("The canonical source or destination changed during replacement.".into());
        }
        Ok(())
    }
}

struct ReplacementPending {
    authority: ReplacementAuthority,
    inner: Arc<dyn meerschaum_connector::mutation::PendingDataCommit>,
}
#[async_trait::async_trait]
impl meerschaum_connector::mutation::PendingDataCommit for ReplacementPending {
    async fn before_commit(
        &self,
        effect: &meerschaum_connector::mutation::NativeDataEffect,
    ) -> Result<(), String> {
        self.authority.check().await?;
        self.inner.before_commit(effect).await
    }
    async fn committed(
        &self,
        effect: &meerschaum_connector::mutation::NativeDataEffect,
    ) -> Result<(), String> {
        self.inner.committed(effect).await
    }
    async fn acknowledge(
        &self,
        effect: &meerschaum_connector::mutation::NativeDataEffect,
    ) -> Result<(), String> {
        let mut receipt = self.authority.clone();
        receipt.receipt = true;
        receipt.expected = receipt.request_identity.clone();
        receipt.check().await?;
        self.inner.acknowledge(effect).await
    }
    async fn rolled_back(&self) -> Result<(), String> {
        self.inner.rolled_back().await
    }
}
fn replacement_plan(
    ctx: &Ctx,
    request: &meerschaum_connector_api::source_replace::Request,
    parts: ReplacementParts,
    batch: Option<Arc<graph_batch::WriteBatch>>,
) -> ReplacementPlan {
    let copied = Ctx {
        state: ctx.state.clone(),
        headers: ctx.headers.clone(),
        query: ctx.query.clone(),
        team_instance: Default::default(),
        engine_selection: Default::default(),
    };
    let copied = Arc::new(copied);
    let authority = Arc::new(ReplacementAuthority {
        ctx: copied.clone(),
        request: request.clone(),
        expected: parts.binding.fingerprint.clone(),
        receipt: false,
        destination: parts.destination.clone(),
        request_identity: parts.request_identity.clone(),
        execution: parts.execution,
        batch: batch.clone(),
        data: pipes::replacement_admission(
            &ctx.state,
            ctx.headers.clone(),
            &parts.destination,
            batch.clone(),
        ),
    });
    let receipt_authority = Arc::new(ReplacementAuthority {
        ctx: copied,
        request: request.clone(),
        expected: parts.request_identity.clone(),
        receipt: true,
        destination: parts.destination.clone(),
        request_identity: parts.request_identity.clone(),
        execution: parts.execution,
        batch: batch.clone(),
        data: pipes::replacement_admission(
            &ctx.state,
            ctx.headers.clone(),
            &parts.destination,
            batch,
        ),
    });
    ReplacementPlan {
        source: parts.source,
        destination: parts.destination,
        binding: parts.binding,
        authority,
        receipt_authority,
        enforce_dtypes: request.enforce_dtypes,
        request_identity: parts.request_identity,
    }
}
fn replacement_error(error: SourceFetchError) -> ApiError {
    match error {
        SourceFetchError::Unsupported => ApiError::new(
            503,
            "Atomic source replacement is not supported for this instance.",
        ),
        SourceFetchError::Forbidden => {
            forbidden("The source or destination no longer permits this replacement.")
        }
        other => backend_error(other),
    }
}

pub(super) async fn replacement(
    ctx: Ctx,
    Path((ck, mk, lk)): Path<(String, String, String)>,
    body: Body,
) -> ApiResult {
    use meerschaum_connector_api::source_replace::{self, Phase};
    let batch_request = graph_batch::WriteRequest::capture(&ctx).await?;
    let bytes = body_bytes(body, Some(source_fetch::MAX_REQUEST_BYTES)).await?;
    let request: source_replace::Request =
        serde_json::from_slice(&bytes).map_err(|_| bad("Invalid source replacement request."))?;
    request.validate().map_err(bad)?;
    validate_route(&ctx, &request.source, &ck, &mk, &lk)?;
    if batch_request.is_some() && request.phase != Phase::Commit {
        return Err(bad(
            "A native batch selector is valid only on replacement commit.",
        ));
    }
    let cleanup_owner = access::require_fresh(&ctx.state, &ctx.headers, &[])
        .await
        .ok()
        .and_then(|caller| owner(&caller).ok())
        .or_else(|| {
            crate::executor::callbacks::current(&ctx.headers).and_then(|caller| owner(&caller).ok())
        });
    let credential = credential(&ctx);
    let close = |id: String, owner: Option<String>, credential: String| {
        let backend = ctx.state.source_fetch.clone();
        async move {
            backend
                .close_replacement(&id, owner.as_deref(), &credential)
                .await
        }
    };
    if request.phase == Phase::Close {
        close(
            request.id.clone().expect("validated lease"),
            cleanup_owner,
            credential,
        )
        .await
        .map_err(replacement_error)?;
        return Ok(crate::json::ok_json(
            &serde_json::to_value(source_replace::Response::Closed)
                .map_err(|_| ApiError::internal())?,
        ));
    }
    let parts = match replacement_parts(&ctx, &request).await {
        Ok(parts) => parts,
        Err(error) => {
            // An uncertain captured commit may still own its frozen snapshot/receipt.
            // Automatic cleanup here must not cancel or erase that original result.
            if batch_request.is_none()
                && let Some(id) = &request.id
            {
                let _ = close(id.clone(), cleanup_owner, credential).await;
            }
            return Err(error);
        }
    };
    let caller = access::require_fresh(&ctx.state, &ctx.headers, &["pipes:write"]).await?;
    if let Some(read) = ctx
        .state
        .actions
        .pipe_operation_read(&caller)
        .await
        .map_err(|reason| ApiError::new(409, reason))?
    {
        if request.phase == Phase::Commit && batch_request.is_none() {
            return Err(ApiError::new(
                409,
                "A captured graph replacement commit requires its Main-issued batch selector.",
            ));
        }
        if batch_request.is_none() && read.pending_nodes.contains(&parts.destination.pipe_ref()) {
            return Err(ApiError::new(
                409,
                "This replacement node has an unfinished native commit; inspect its original operation.",
            ));
        }
    }
    let expected = parts.binding.clone();
    let batch = match batch_request {
        Some(request) => Some(
            request
                .claim(
                    &ctx,
                    &parts.destination.pipe_ref(),
                    "source_replace",
                    &bytes,
                )
                .await?,
        ),
        None => None,
    };
    let execution = parts.execution;
    let plan = replacement_plan(&ctx, &request, parts, batch.clone());
    let response = match request.phase {
        Phase::Prepare => {
            let response = ctx
                .state
                .source_fetch
                .prepare_replacement(plan)
                .await
                .map_err(replacement_error)?;
            let source_replace::Response::Prepared { id, .. } = &response else {
                return Err(ApiError::internal());
            };
            let refreshed = match live_execution_ctx(&ctx, execution).await {
                Ok(live) => replacement_parts(&live, &request).await,
                Err(error) => Err(error),
            };
            if refreshed.as_ref().is_err()
                || refreshed.as_ref().is_ok_and(|parts| {
                    parts.binding.fingerprint != expected.fingerprint
                        || parts.binding.owner != expected.owner
                })
            {
                let _ = close(id.clone(), Some(expected.owner), credential).await;
                return Err(refreshed
                    .err()
                    .unwrap_or_else(|| backend_error(SourceFetchError::Stale)));
            }
            response
        }
        Phase::Commit => {
            let id = request.id.as_deref().expect("validated lease");
            let result = ctx
                .state
                .source_fetch
                .commit_replacement(plan, id)
                .await
                .map_err(replacement_error)?;
            // Cache refresh cannot turn a committed transaction into a failed operation.
            ctx.state.access_cache().forget_pipes();
            let _ = ctx
                .state
                .pipes(Some(&request.source.instance_keys), true)
                .await;
            source_replace::Response::Committed { result }
        }
        Phase::Close => unreachable!(),
    };
    let mut writer = Bounded {
        bytes: Vec::new(),
        limit: source_replace::MAX_RESPONSE_BYTES,
    };
    if let Some(batch) = batch {
        let receipt = batch.receipt(&ctx.state).await?;
        serde_json::to_writer(
            &mut writer,
            &serde_json::json!({"result": response, "receipt": receipt}),
        )
    } else {
        serde_json::to_writer(&mut writer, &response)
    }
    .map_err(|_| backend_error(SourceFetchError::TooLarge))?;
    Ok(crate::json::raw_json(
        axum::http::StatusCode::OK,
        String::from_utf8(writer.bytes).map_err(|_| ApiError::internal())?,
    ))
}
