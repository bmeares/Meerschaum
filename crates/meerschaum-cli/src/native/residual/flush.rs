//! Drop and rebuild indices and flush pipes under their leases, including the shadow-table swap.

use super::{
    ActionResult, ArgsMap, PyValue, Runtime, SuccessTuple, flag, hydrate, pipe_str, plural,
    selected_pipes, session, warn, yes_no,
};

/// `drop indices`.
pub fn drop_indices(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let (yes, force, noask) = (flag(args, "yes"), flag(args, "force"), flag(args, "noask"));
    let (inst, mut pipes) = selected_pipes(rt, args)?;
    if pipes.is_empty() {
        return Ok(SuccessTuple::fail("No pipes to drop."));
    }
    let sess = session(rt);
    let mut question = "Are you sure you want to drop these indices?\n".to_string();
    for sp in pipes.iter_mut() {
        hydrate(rt, &inst, sp);
        let indices = sess
            .block_on(inst.conn().get_pipe_index_names(&sp.pipe))
            .unwrap_or_default();
        if indices.is_empty() {
            continue;
        }
        question.push_str(&format!("\n{}\n", pipe_str(&sp.pipe)));
        for (_, name) in &indices {
            question.push_str(&format!("    - {}\n", name.py_str()));
        }
    }
    question.push('\n');
    let answer = force || yes_no(rt, &question, "n", yes, noask)?;
    if !answer {
        return Ok(SuccessTuple::fail("No pipes were dropped."));
    }
    let (mut successes, mut fails) = (0usize, 0usize);
    for sp in &pipes {
        let res = sess.block_on(inst.conn().drop_pipe_indices(&sp.pipe));
        if res.success {
            successes += 1;
        } else {
            fails += 1;
            warn(rt, &res.message);
        }
    }
    Ok(SuccessTuple {
        success: successes > 0,
        message: format!(
            "Finished dropping indices for {} pipe{}\n    ({successes} succeeded, {fails} failed).",
            pipes.len(),
            plural(pipes.len())
        ),
    })
}

/// `flush indices`: `drop indices`, then `index pipes`.
pub fn flush_indices(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let dropped = drop_indices(args, rt)?;
    if !dropped.success {
        return Ok(dropped);
    }
    crate::native::manage::index_pipes(args, rt)
}

/// The quoted table name `flush pipes` lists in its confirmation prompt.
fn flush_target(inst: &crate::native::Instance, pipe: &meerschaum_core::Pipe) -> String {
    match inst.sql() {
        Some(sql) => match sql.sql_pipe(pipe) {
            Ok(sp) => sql.pipe_table_name(&sp),
            Err(_) => pipe.target(None).unwrap_or_default(),
        },
        None => pipe.target(None).unwrap_or_default(),
    }
}

/// Clear `sp` over `query` and re-sync the bounded range under a single per-pipe lease.
fn flush_pipe_bounded(
    sess: &crate::native::Session,
    inst: &crate::native::Instance,
    sp: &crate::native::pipes::SelectedPipe,
    engine: &meerschaum_engine::Engine,
    query: &meerschaum_connector::DataQuery,
    bounded_args: &meerschaum_engine::SyncArgs,
) -> SuccessTuple {
    let conn = inst.conn();
    let tup = match sess.block_on(engine.with_pipe_lease(&sp.pipe, || async {
        let cleared = conn.clear_pipe(&sp.pipe, query).await;
        if !cleared.success {
            return SuccessTuple::fail(format!(
                "Failed to clear {}:\n{}",
                sp.pipe, cleared.message
            ));
        }
        let sync_res = engine
            .sync_pipe_unleased(&sp.pipe, None, bounded_args)
            .await;
        SuccessTuple {
            success: sync_res.success,
            message: sync_res.message,
        }
    })) {
        Ok(tup) => tup,
        Err(err) => SuccessTuple::fail(err.to_string()),
    };
    if tup.success {
        crate::native::sync::record_definition_hash_best_effort(sess, inst, &sp.pipe);
    }
    tup
}

/// Drop `sp`'s table and re-sync it unbounded in place under a single per-pipe lease (fallback
/// when shadow swap is disabled or unsupported on the instance).
fn flush_pipe_in_place(
    sess: &crate::native::Session,
    inst: &crate::native::Instance,
    sp: &crate::native::pipes::SelectedPipe,
    engine: &meerschaum_engine::Engine,
    unbounded_args: &meerschaum_engine::SyncArgs,
) -> SuccessTuple {
    let conn = inst.conn();
    let tup = match sess.block_on(engine.with_pipe_lease(&sp.pipe, || async {
        let dropped = conn.drop_pipe(&sp.pipe).await;
        if !dropped.success {
            return SuccessTuple::fail(format!("Failed to drop {}:\n{}", sp.pipe, dropped.message));
        }
        let sync_res = engine
            .sync_pipe_unleased(&sp.pipe, None, unbounded_args)
            .await;
        SuccessTuple {
            success: sync_res.success,
            message: sync_res.message,
        }
    })) {
        Ok(tup) => tup,
        Err(err) => SuccessTuple::fail(err.to_string()),
    };
    if tup.success {
        crate::native::sync::record_definition_hash_best_effort(sess, inst, &sp.pipe);
    }
    tup
}

/// Sync `sp` unbounded into a fresh shadow table and atomically swap it into place under a single
/// per-pipe lease, cleaning up the shadow table on sync error, blocked swap, swap error, or
/// mid-flush lease loss.
fn flush_pipe_shadow_swap(
    sess: &crate::native::Session,
    inst: &crate::native::Instance,
    sp: &crate::native::pipes::SelectedPipe,
    engine: &meerschaum_engine::Engine,
    unbounded_args: &meerschaum_engine::SyncArgs,
) -> SuccessTuple {
    use meerschaum_connector::ShadowSwapOutcome;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    let conn = inst.conn();
    let token_full = uuid::Uuid::new_v4().simple().to_string();
    let token = &token_full[..8];
    let shadow_target = match conn.shadow_target_name(&sp.pipe, token) {
        Ok(target) => target,
        Err(err) => {
            return SuccessTuple::fail(format!(
                "Failed to build shadow table name for {}: {err}",
                sp.pipe
            ));
        }
    };
    let shadow = sp.pipe.shadow_clone(&shadow_target);
    let entered = Arc::new(AtomicBool::new(false));
    let swapped = Arc::new(AtomicBool::new(false));
    let cleaned = Arc::new(AtomicBool::new(false));
    let entered_inner = entered.clone();
    let swapped_inner = swapped.clone();
    let cleaned_inner = cleaned.clone();

    let tup = match sess.block_on(engine.with_pipe_lease(&sp.pipe, || async {
        entered_inner.store(true, Ordering::SeqCst);
        let mut sync_res = engine
            .sync_pipe_unleased(&shadow, None, unbounded_args)
            .await;
        if !sync_res.success {
            let cleanup = conn.cleanup_shadow_pipe(&shadow).await;
            cleaned_inner.store(true, Ordering::SeqCst);
            if !cleanup.success {
                sync_res.message.push_str(&format!(
                    "\nwarning: failed to clean up shadow table '{shadow_target}': {}",
                    cleanup.message
                ));
            }
            return SuccessTuple::fail(sync_res.message);
        }
        match conn.swap_shadow_pipe(&sp.pipe, &shadow).await {
            Ok(ShadowSwapOutcome::Swapped) => {
                swapped_inner.store(true, Ordering::SeqCst);
                SuccessTuple::ok(sync_res.message)
            }
            Ok(ShadowSwapOutcome::Blocked { reason }) => {
                let cleanup = conn.cleanup_shadow_pipe(&shadow).await;
                cleaned_inner.store(true, Ordering::SeqCst);
                let mut msg = format!(
                    "Refused to swap shadow table into {}: {reason}. Set flush.swap: false to drop and re-sync in place instead.",
                    sp.pipe
                );
                if !cleanup.success {
                    msg.push_str(&format!(
                        "\nwarning: failed to clean up shadow table '{shadow_target}': {}",
                        cleanup.message
                    ));
                }
                SuccessTuple::fail(msg)
            }
            Err(err) => {
                let cleanup = conn.cleanup_shadow_pipe(&shadow).await;
                cleaned_inner.store(true, Ordering::SeqCst);
                let mut msg = format!("Failed to swap shadow table into {}: {err}", sp.pipe);
                if !cleanup.success {
                    msg.push_str(&format!(
                        "\nwarning: failed to clean up shadow table '{shadow_target}': {}",
                        cleanup.message
                    ));
                }
                SuccessTuple::fail(msg)
            }
        }
    })) {
        Ok(tup) => tup,
        Err(err) => {
            let mut msg = err.to_string();
            if entered.load(Ordering::SeqCst)
                && !swapped.load(Ordering::SeqCst)
                && !cleaned.load(Ordering::SeqCst)
            {
                let cleanup = sess.block_on(conn.cleanup_shadow_pipe(&shadow));
                if !cleanup.success {
                    msg.push_str(&format!(
                        "\nwarning: failed to clean up shadow table '{shadow_target}': {}",
                        cleanup.message
                    ));
                }
            }
            SuccessTuple::fail(msg)
        }
    };
    if tup.success {
        crate::native::sync::record_definition_hash_best_effort(sess, inst, &sp.pipe);
    }
    tup
}

/// `flush pipes`: pre-check `LockOp::Flush` on every selected pipe before touching any table, then
/// hold a per-pipe lease across clear + sync (when bounded) or atomic shadow sync + swap (when
/// unbounded and supported; falling back to leased drop + sync when `flush.swap: false` or
/// unsupported).
pub fn flush_pipes(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    use meerschaum_connector::ShadowFlushSupport;

    let (inst, mut pipes) = selected_pipes(rt, args)?;
    if pipes.is_empty() {
        return Ok(SuccessTuple::fail("No pipes to flush."));
    }
    let sess = session(rt);
    let conn = inst.conn();
    let refusals: Vec<String> = pipes
        .iter()
        .filter_map(|sp| {
            sess.block_on(meerschaum_connector::lock_refusal(
                conn.as_ref(),
                &sp.pipe,
                meerschaum_core::access::LockOp::Flush,
            ))
        })
        .map(|refused| refused.message)
        .collect();
    if !refusals.is_empty() {
        return Ok(SuccessTuple::fail(refusals.join("\n")));
    }

    let (yes, force, noask, nopretty) = (
        flag(args, "yes"),
        flag(args, "force"),
        flag(args, "noask"),
        flag(args, "nopretty"),
    );
    let present = |key: &str| args.get(key).is_some_and(|v| !matches!(v, PyValue::None));
    let bounded =
        present("begin") || present("end") || args.get("params").is_some_and(|p| p.is_truthy());
    let sync_args = crate::native::sync::SyncArgs::from_args(args);
    let mut results: Vec<(meerschaum_core::Pipe, SuccessTuple)> = Vec::new();

    if bounded {
        let query = crate::native::deletion::deletion_query(args)?;
        for sp in pipes.iter_mut() {
            hydrate(rt, &inst, sp);
        }
        if !force && !crate::native::deletion::confirm_deletion(rt, &inst, &pipes, args, &query)? {
            return Ok(SuccessTuple::fail("No rows were deleted."));
        }
        let bounded_args = meerschaum_engine::SyncArgs {
            begin: sync_args
                .begin
                .clone()
                .map(meerschaum_engine::SyncBegin::At)
                .unwrap_or_default(),
            end: sync_args.end.clone(),
            params: sync_args.params.clone(),
            check_existing: sync_args.check_existing,
            chunksize: sync_args.chunksize,
            replace: sync_args.replace,
            force,
            extra: sync_args.extra.clone(),
            ..Default::default()
        };
        for sp in &pipes {
            let engine = match crate::native::sync::engine::build(
                rt,
                &sess,
                &inst,
                std::slice::from_ref(sp),
                true,
                false,
                None,
            ) {
                Ok(engine) => engine,
                Err(e) => {
                    results.push((sp.pipe.clone(), SuccessTuple::fail(e.message)));
                    continue;
                }
            };
            let tup = flush_pipe_bounded(&sess, &inst, sp, &engine, &query, &bounded_args);
            if !tup.success {
                warn(rt, &format!("{}: {}", sp.pipe, tup.message));
            }
            results.push((sp.pipe.clone(), tup));
        }
    } else {
        let mut question =
            "Are you sure you want to flush these tables?\n    Existing rows will be replaced with freshly synced data.\n\n"
                .to_string();
        let mut seen: Vec<String> = Vec::new();
        for sp in pipes.iter_mut() {
            hydrate(rt, &inst, sp);
            let target = flush_target(&inst, &sp.pipe);
            if seen.contains(&target) {
                continue;
            }
            question.push_str(&format!("    - {target}\n"));
            seen.push(target);
        }
        question.push('\n');
        let answer = force || yes_no(rt, &question, "n", yes, noask)?;
        if !answer {
            return Ok(SuccessTuple::fail("No pipes were flushed."));
        }

        let engine_config = {
            let cfg = rt.config();
            meerschaum_engine::EngineConfig::from_config(cfg, Some(&cfg.paths().root_dir))
        };
        let unbounded_args = meerschaum_engine::SyncArgs {
            begin: meerschaum_engine::SyncBegin::Unbounded,
            end: None,
            params: None,
            check_existing: sync_args.check_existing,
            chunksize: sync_args.chunksize,
            force,
            extra: sync_args.extra.clone(),
            ..Default::default()
        };

        for sp in &pipes {
            let engine = match crate::native::sync::engine::build(
                rt,
                &sess,
                &inst,
                std::slice::from_ref(sp),
                true,
                false,
                None,
            ) {
                Ok(engine) => engine,
                Err(e) => {
                    results.push((sp.pipe.clone(), SuccessTuple::fail(e.message)));
                    continue;
                }
            };
            let use_swap = sp.pipe.flush_swap(engine_config.flush_swap);
            let tup = if use_swap {
                match conn.shadow_flush_support(&sp.pipe) {
                    ShadowFlushSupport::Supported => {
                        flush_pipe_shadow_swap(&sess, &inst, sp, &engine, &unbounded_args)
                    }
                    ShadowFlushSupport::Unsupported { reason } => {
                        warn(
                            rt,
                            &format!(
                                "Atomic shadow-table swap is not supported for {} ({reason}); falling back to dropping and re-syncing in place.",
                                sp.pipe
                            ),
                        );
                        flush_pipe_in_place(&sess, &inst, sp, &engine, &unbounded_args)
                    }
                }
            } else {
                flush_pipe_in_place(&sess, &inst, sp, &engine, &unbounded_args)
            };
            if !tup.success {
                warn(rt, &format!("{}: {}", sp.pipe, tup.message));
            }
            results.push((sp.pipe.clone(), tup));
        }
    }

    crate::native::sync::print_pipes_results(
        rt,
        &results,
        "Successfully flushed pipes:",
        "Failed to flush pipes:",
        nopretty,
    );
    let successes = results.iter().filter(|(_, t)| t.success).count();
    let fails = results.len() - successes;
    let mut message = format!(
        "Finished flushing {} pipe{}\n    ({successes} succeeded, {fails} failed).",
        results.len(),
        plural(results.len()),
    );
    if fails > 0 {
        for (pipe, tup) in results.iter().filter(|(_, t)| !t.success) {
            message.push_str(&format!("\n  - {pipe}: {}", tup.message));
        }
    }
    Ok(SuccessTuple {
        success: fails == 0 && successes > 0,
        message,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::time::Duration;
    #[test]
    fn flush_helpers_refuse_when_lease_held_and_clean_up_shadow_on_mid_flush_lease_loss() {
        use meerschaum_connector::{InstanceConnector, async_trait};
        use meerschaum_connector_sql::{
            SqlConnector,
            flavor::Flavor,
            uri::{ConnectionSpec, ConnectorAttributes},
        };
        use meerschaum_core::success::SyncResult;
        use meerschaum_core::{Pipe, Value};
        use meerschaum_engine::{Engine, EngineConfig, PluginSync, StaticRegistry, SyncArgs};

        struct LeaseStealingSync {
            sql: Arc<SqlConnector>,
        }

        #[async_trait]
        impl PluginSync for LeaseStealingSync {
            async fn sync(&self, pipe: &Pipe, _args: &SyncArgs) -> SyncResult {
                let target = pipe.target(Some("sqlite")).unwrap();
                self.sql
                    .driver()
                    .exec(&format!(
                        "CREATE TABLE \"{}\" (id INTEGER)",
                        target.replace('"', "\"\"")
                    ))
                    .await
                    .unwrap();
                // Simulate another process stealing the lease mid-sync so renewal fails with
                // `LeaseError::Lost` and cancels the inner shadow-flush future.
                let _ = self
                    .sql
                    .driver()
                    .exec("UPDATE mrsm_pipe_leases SET holder = 'other-holder'")
                    .await;
                std::future::pending::<()>().await;
                unreachable!()
            }
        }

        let tmp = tempfile::tempdir().unwrap();
        let db = tmp.path().join("flush_lease.db");
        let sess = crate::native::Session::new();
        let attrs = ConnectorAttributes {
            flavor: Some(Flavor::Sqlite),
            database: Some(db.to_string_lossy().into_owned()),
            ..Default::default()
        };
        let sql = Arc::new(
            sess.block_on(SqlConnector::connect(
                "local",
                ConnectionSpec::from_attributes(&attrs).unwrap(),
            ))
            .unwrap(),
        );
        let inst = crate::native::Instance::Sql(sql.clone());

        let mut pipe = Pipe::builder("plugin:slow", "target")
            .instance("sql:local")
            .build()
            .unwrap();
        pipe.set_parameters(
            Value::from_json_str(r#"{"columns":{"id":"id"}}"#)
                .unwrap()
                .to_map(),
        );
        assert!(sess.block_on(sql.register_pipe(&pipe)).success);
        sess.block_on(
            sql.driver()
                .exec("CREATE TABLE sql_live (id INTEGER); INSERT INTO sql_live VALUES (1), (2);"),
        )
        .unwrap();
        sess.block_on(
            sql.driver()
                .exec("CREATE TABLE plugin_slow_target (id INTEGER); INSERT INTO plugin_slow_target VALUES (1), (2);"),
        )
        .unwrap();

        let sp = crate::native::pipes::SelectedPipe {
            pipe: pipe.clone(),
            id: None,
            hydrated: true,
        };
        let registry = Arc::new(
            StaticRegistry::new()
                .with_instance("sql:local", sql.clone() as Arc<dyn InstanceConnector>)
                .with_plugin_sync(
                    "plugin:slow",
                    Arc::new(LeaseStealingSync { sql: sql.clone() }),
                ),
        );
        let cfg = EngineConfig {
            home_instance: "sql:local".into(),
            lease_dir: tmp.path().join("leases"),
            lease_ttl: Duration::from_millis(300),
            lease_poll: Duration::from_millis(50),
            ..Default::default()
        };
        let engine = Engine::new(registry, cfg).with_lease_wait(Duration::from_millis(200));

        // 1. Contended lease: shadow-swap, bounded, and in-place flushes all refuse cleanly
        //    without dropping or modifying live rows or leaving shadow tables behind.
        assert!(
            sess.block_on(sql.acquire_pipe_lease(
                &pipe,
                "external-holder",
                Duration::from_secs(60)
            ))
            .unwrap()
        );
        let args = SyncArgs::default();
        let query = meerschaum_connector::DataQuery::default();
        for (label, tup) in [
            (
                "shadow",
                flush_pipe_shadow_swap(&sess, &inst, &sp, &engine, &args),
            ),
            (
                "bounded",
                flush_pipe_bounded(&sess, &inst, &sp, &engine, &query, &args),
            ),
            (
                "in-place",
                flush_pipe_in_place(&sess, &inst, &sp, &engine, &args),
            ),
        ] {
            assert!(!tup.success, "{label} should fail while lease is held");
            assert!(
                tup.message.contains("another process is syncing"),
                "{label}: {}",
                tup.message
            );
        }
        assert!(
            sess.block_on(sql.release_pipe_lease(&pipe, "external-holder"))
                .unwrap()
        );

        // 2. Mid-flush lease loss: inner shadow sync creates `_mf_*` then loses its lease;
        //    outer `Err` arm must clean up the shadow table and leave live rows untouched.
        let lost = flush_pipe_shadow_swap(&sess, &inst, &sp, &engine, &args);
        assert!(!lost.success, "expected LeaseError::Lost failure");
        assert!(
            lost.message.to_ascii_lowercase().contains("lease"),
            "expected lease-loss error, got: {}",
            lost.message
        );
        let tables_df = sess
            .block_on(sql.read("SELECT name FROM sqlite_master WHERE type = 'table'"))
            .unwrap();
        let table_names: Vec<String> = meerschaum_connector::pipe_ops::frame_to_docs(&tables_df)
            .into_iter()
            .filter_map(|d| d.get("name").map(|v| v.py_str()))
            .collect();
        assert!(
            table_names.iter().all(|name| !name.starts_with("_mf_")),
            "mid-flush lease loss must clean up shadow tables: {table_names:?}"
        );
        let live_df = sess
            .block_on(sql.read("SELECT id FROM plugin_slow_target ORDER BY id"))
            .unwrap();
        assert_eq!(live_df.height(), 2);
        sess.shutdown();
    }
}
