//! Register, edit and delete a pipe (`/register`, `/edit`, `/delete`).

use super::*;

/// `POST .../register`. Registering needs `pipes:register` (`pipes:write` still works for
/// credentials made before 5.0.0rc15). The new pipe's owner is the caller (an administrator may name
/// another) and its team defaults to the caller's primary team; its SQL definition passes the
/// SQL guard ([`crate::sql_guard`]); a connector reserved for other teams is refused.
pub(super) async fn register_pipe(ctx: Ctx, Path((ck, mk, lk)): Keys3, body: Body) -> ApiResult {
    let ik = ctx.instance_keys();
    let body = parse_json_body(&body_bytes(body, ctx.state.config.limits.body).await?)?;
    // Genuine legacy credentials are expanded during access resolution. Rechecking a raw
    // `pipes:write` alias here would restore registration that a modern role removed.
    let access = access::require_fresh(&ctx.state, &ctx.headers, &["pipes:register"]).await?;
    let parameters = optional_dict_body(body)?;
    if !ctx.state.config.registration_pipes {
        return Ok(tuple(
            false,
            "The administrator for this server has not allowed pipe registration.\n\n\
             Please contact the system administrator, or if you are running this server, \
             open the configuration file with `edit config api` and search for 'permissions'. \
             Under the keys `api:permissions:registration`, \
             you can toggle various registration types.",
        ));
    }
    let (conn, h) = handle(&ctx, &ck, &mk, &lk, false).await?;
    if ctx.state.is_registered(&h.pipe, ik.as_deref()).await? {
        return Err(ApiError::new(
            409,
            format!("{} already registered.", h.pipe),
        ));
    }
    access::guard::check_source_connector(&ctx.state, &access, &ck)?;
    let mut pipe = h.pipe.clone();
    let requested = parameters
        .filter(|p| !p.is_empty())
        .unwrap_or_else(|| pipe.raw_parameters().clone());
    let stamped = access::guard::stamp_new_pipe(&access, &requested)?;
    access::guard::check_parameters(&ctx.state, &access, &conn, &pipe, None, &stamped).await?;
    if !stamped.is_empty() {
        pipe.set_parameters(stamped);
    }
    let dict = ctx.state.pipes(ik.as_deref(), true).await?;
    let fresh = access::require_fresh(&ctx.state, &ctx.headers, &["pipes:register"]).await?;
    if fresh.principal != access.principal || fresh.primary_team != access.primary_team {
        return Err(ApiError::new(
            409,
            "Your pipe registration permissions changed during preparation; retry the request.",
        ));
    }
    access::guard::check_source_connector(&ctx.state, &fresh, &ck)?;
    let index = access::index_from_dict(&conn.connector_keys(), &dict, conn.as_ref());
    access::guard::check_pipe_target(
        conn.as_ref(),
        &pipe,
        &index.hidden_targets(&ctx.state, &fresh),
    )?;
    let res = mutation::run(
        &ctx,
        &conn,
        &pipe,
        &fresh,
        mutation::Operation::Register,
        conn.register_pipe(&pipe),
    )
    .await?;
    ctx.state.pipes(ik.as_deref(), true).await?;
    forget_access(&ctx);
    Ok(tuple_response(&res))
}

/// `PATCH .../edit`: a pipe the caller may change. `access` and `locks` the body leaves out keep
/// their stored values; changing them needs the rights to (the owner, the team's managers,
/// administrators); a SQL definition passes the SQL guard.
pub(super) async fn edit_pipe(ctx: Ctx, Path((ck, mk, lk)): Keys3, body: Body) -> ApiResult {
    let ik = ctx.instance_keys();
    let body = parse_json_body(&body_bytes(body, ctx.state.config.limits.body).await?)?;
    let access = authorize(&ctx, PIPES_WRITE).await?;
    let parameters = match body {
        None => return Err(ApiError::missing(&["body"])),
        Some(Json::Object(o)) => to_core(&Json::Object(o)).to_map(),
        Some(other) => {
            return Err(ApiError::validation(vec![ApiError::field_error(
                "dict_type",
                &["body"],
                "Input should be a valid dictionary",
                other,
                None,
            )]));
        }
    };
    let patch = ctx.query.bool("patch", false)?;
    if !ctx.state.config.actions_non_admin {
        return Ok(tuple(
            false,
            "The administrator for this server has not allowed actions.\n\n\
             Please contact the system administrator, or if you are running this server, \
             open the configuration file with `edit config api` and search for 'permissions'. \
             Under the keys `api:permissions:actions`, \
             you can toggle non-admin actions.",
        ));
    }
    let (conn, h) = editable(&ctx, &access, &ck, &mk, &lk, true).await?;
    if !ctx.state.is_registered(&h.pipe, ik.as_deref()).await? {
        return Err(ApiError::new(409, format!("{} is not registered.", h.pipe)));
    }
    let old = h.pipe.raw_parameters().clone();
    let requested = if patch {
        meerschaum_core::value::apply_patch_maps(&old, &parameters)
    } else {
        parameters
    };
    let new = access::guard::merge_edit(
        &access.for_instance(&ctx.state, h.pipe.instance_keys()),
        &old,
        requested,
    )?;
    access::guard::check_parameters(&ctx.state, &access, &conn, &h.pipe, Some(&old), &new).await?;
    if let Some(e) = access::guard::parameters_lock_conflict(&h.pipe, &old, &new) {
        return Ok(tuple(false, e.detail_text()));
    }
    let mut pipe = h.pipe.clone();
    pipe.set_parameters(new);
    let res = mutation::run(
        &ctx,
        &conn,
        &pipe,
        &access,
        mutation::Operation::Edit(old),
        conn.edit_pipe(&pipe, false),
    )
    .await?;
    ctx.state.pipes(ik.as_deref(), true).await?;
    forget_access(&ctx);
    Ok(tuple_response(&res))
}

pub(super) async fn delete_pipe(ctx: Ctx, Path((ck, mk, lk)): Keys3) -> ApiResult {
    let ik = ctx.instance_keys();
    let access = authorize(&ctx, PIPES_DELETE).await?;
    let (conn, h) = editable(&ctx, &access, &ck, &mk, &lk, true).await?;
    if !ctx.state.is_registered(&h.pipe, ik.as_deref()).await? {
        return Err(ApiError::new(409, format!("{} is not registered.", h.pipe)));
    }
    if let Some(e) = access::guard::lock_conflict(&h.pipe, LockOp::Delete) {
        return Ok(tuple(false, e.detail_text()));
    }
    let res = mutation::run(
        &ctx,
        &conn,
        &h.pipe,
        &access,
        mutation::Operation::Delete,
        conn.delete_pipe(&h.pipe),
    )
    .await?;
    ctx.state.pipes(ik.as_deref(), true).await?;
    forget_access(&ctx);
    Ok(tuple_response(&res))
}

/// `POST /pipes/{connector_keys}/{metric_key}/rename` (for `None` location key).
pub(super) async fn rename_pipe_no_location(
    ctx: Ctx,
    Path((ck, mk)): Keys2,
    body: Body,
) -> ApiResult {
    rename_pipe_inner(ctx, ck, mk, "[None]".to_string(), body).await
}

/// `POST /pipes/{connector_keys}/{metric_key}/{location_key}/rename`.
pub(super) async fn rename_pipe(ctx: Ctx, Path((ck, mk, lk)): Keys3, body: Body) -> ApiResult {
    rename_pipe_inner(ctx, ck, mk, lk, body).await
}

async fn rename_pipe_inner(ctx: Ctx, ck: String, mk: String, lk: String, body: Body) -> ApiResult {
    let ik = ctx.instance_keys();
    let raw_body = parse_json_body(&body_bytes(body, ctx.state.config.limits.body).await?)?;
    let access = access::require_fresh(&ctx.state, &ctx.headers, PIPES_RENAME).await?;
    let request: RenamePipeRequest = match raw_body {
        None => RenamePipeRequest::default(),
        Some(val) => serde_json::from_value(val).map_err(|e| {
            ApiError::validation(vec![ApiError::field_error(
                "value_error",
                &["body"],
                &format!("Invalid rename pipe request: {e}"),
                Json::Null,
                None,
            )])
        })?,
    };
    let (conn, h) = editable(&ctx, &access, &ck, &mk, &lk, true).await?;
    if !ctx.state.is_registered(&h.pipe, ik.as_deref()).await? {
        return Err(ApiError::new(409, format!("{} is not registered.", h.pipe)));
    }

    let old_lk = normalize_location(Some(&lk));
    let new_ck = request
        .connector_keys
        .as_deref()
        .unwrap_or(h.pipe.connector_keys())
        .to_string();
    let new_mk = request
        .metric_key
        .as_deref()
        .unwrap_or(h.pipe.metric_key())
        .to_string();
    let new_lk = request.normalize_location(h.pipe.location_key());

    if let Some((status, detail)) = meerschaum_connector_api::routes::refuse_mrsm_connector(&new_ck)
    {
        return Err(ApiError::new(status, detail));
    }
    access::guard::check_source_connector(&ctx.state, &access, &new_ck)?;

    if let Some(target) = request.target.as_deref() {
        RenamePipeRequest::validate_target(target).map_err(|msg| ApiError::new(400, msg))?;
        if meerschaum_connector_api::routes::PROTECTED_TARGETS.contains(&target) {
            return Err(ApiError::new(
                409,
                format!("Cannot rename pipe onto protected table '{target}'."),
            ));
        }
    }

    let old_target = target(&h.pipe);
    let mut dest_params = h.pipe.raw_parameters().clone();
    match &request.target {
        Some(explicit) => {
            dest_params.insert("target".into(), Value::Str(explicit.clone()));
        }
        None => {
            let has_explicit_target = dest_params
                .get("target")
                .and_then(Value::as_str)
                .is_some_and(|s| !s.is_empty());
            if !has_explicit_target {
                dest_params.insert("target".into(), Value::Str(old_target.clone()));
            }
        }
    }

    let dest_pipe = Pipe::builder(&new_ck, &new_mk)
        .location(new_lk.as_deref())
        .instance(h.pipe.instance_keys())
        .parameters(dest_params.clone())
        .build()
        .map_err(|e| ApiError::new(400, format!("Invalid destination pipe keys: {e}")))?;

    let pipe_team = meerschaum_core::access::PipeAccess::from_parameters(&dest_params).team;
    access::guard::check_pipe_connector(&ctx.state, &access, &new_ck, pipe_team.as_deref())?;

    // A definition or a target can insert the pipe's own keys (`{{ self.metric }}`).
    let mut sources = meerschaum_core::access::definition_sources(&new_ck, &dest_params).values;
    sources.extend(meerschaum_core::access::target_sources(&dest_params).values);
    let names_itself = Value::List(sources).to_json_string().contains("self");
    let old_params_for_guard = if new_ck != h.pipe.connector_keys() || names_itself {
        None
    } else {
        Some(h.pipe.raw_parameters())
    };
    access::guard::check_parameters(
        &ctx.state,
        &access,
        &conn,
        &dest_pipe,
        old_params_for_guard,
        &dest_params,
    )
    .await?;

    let hidden = if access.is_admin() {
        crate::sql_guard::HiddenTables::default()
    } else {
        let index = access::pipe_index(&ctx.state, ik.as_deref()).await?;
        index.hidden_targets(&ctx.state, &access)
    };
    access::guard::check_pipe_target(conn.as_ref(), &dest_pipe, &hidden)?;

    // Check locks upfront so locked pipes receive a structured refusal report.
    for lock in [LockOp::EditParameters, LockOp::Delete] {
        if let Some(e) = access::guard::lock_conflict(&h.pipe, lock) {
            let new_target = request.target.clone().unwrap_or_else(|| old_target.clone());
            let new_ref = format!(
                "{}|{}|{}|{}",
                h.pipe.instance_keys(),
                new_ck,
                new_mk,
                new_lk.as_deref().unwrap_or("None")
            );
            let report = RenamePipeReport::refused(
                e.detail_text(),
                request.dry_run,
                h.pipe.registration_id(),
                h.pipe.pipe_ref(),
                new_ref,
                old_target,
                new_target,
            );
            let json = serde_json::to_value(&report)
                .map_err(|err| ApiError::exception("Failed to serialize rename report", err))?;
            return Ok(ok_json(&json));
        }
    }

    let pre_handles = if request.dry_run {
        Vec::new()
    } else {
        ctx.state
            .cached_pipe_handles(
                ik.as_deref(),
                &[
                    (&ck, &mk, old_lk.as_deref()),
                    (&new_ck, &new_mk, new_lk.as_deref()),
                ],
            )
            .await
    };

    let rename_result = if request.dry_run {
        conn.rename_pipe(&h.pipe, &request).await
    } else {
        mutation::run_with(
            &ctx,
            &conn,
            &h.pipe,
            &access,
            mutation::Operation::Rename,
            conn.rename_pipe(&h.pipe, &request),
        )
        .await?
    };

    let mut report = match rename_result {
        Ok(report) => report,
        Err(ConnectorError::NotImplemented(msg)) => return Err(ApiError::new(501, msg)),
        Err(err) => return Err(ApiError::exception("Failed to rename pipe", err)),
    };

    // Non-administrators must never learn about hidden pipes or saved Pipelines via `references`.
    if !access.is_admin() && !report.references.is_empty() {
        let index = access::pipe_index(&ctx.state, ik.as_deref()).await?;
        let inst_access = access.for_instance(&ctx.state, h.pipe.instance_keys());
        let mut visible_refs = Vec::with_capacity(report.references.len());
        for rf in report.references.drain(..) {
            let allowed = match rf.kind.as_str() {
                "pipe" => {
                    let parts: Vec<&str> = rf.reference.splitn(4, '|').collect();
                    if parts.len() == 4 {
                        let ref_lk = normalize_location(Some(parts[3]));
                        index
                            .get(parts[1], parts[2], ref_lk.as_deref())
                            .is_some_and(|indexed| inst_access.can_see_indexed(indexed))
                    } else {
                        false
                    }
                }
                "pipeline" => {
                    if let Ok(pipeline_pipe) = Pipe::builder("mrsm", "pipeline")
                        .location(Some(&rf.reference))
                        .instance(h.pipe.instance_keys())
                        .build()
                    {
                        match conn.get_pipe_attributes(&pipeline_pipe).await {
                            Ok(attrs) => crate::state::parameters_of(&attrs)
                                .is_some_and(|params| inst_access.can_see(&params)),
                            Err(_) => false,
                        }
                    } else {
                        false
                    }
                }
                _ => false,
            };
            if allowed {
                visible_refs.push(rf);
            }
        }
        report.references = visible_refs;
    }

    if report.success && !report.dry_run {
        for handle in &pre_handles {
            handle.invalidate();
        }
        ctx.state
            .invalidate_pipe_handles(
                ik.as_deref(),
                &[
                    (&ck, &mk, old_lk.as_deref()),
                    (&new_ck, &new_mk, new_lk.as_deref()),
                ],
            )
            .await;
        ctx.state.pipes(ik.as_deref(), true).await?;
        forget_access(&ctx);
    }

    let json = serde_json::to_value(&report)
        .map_err(|err| ApiError::exception("Failed to serialize rename report", err))?;
    Ok(ok_json(&json))
}
