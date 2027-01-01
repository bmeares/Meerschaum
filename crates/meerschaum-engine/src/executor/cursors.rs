//! Advance consumed edge cursors and definition hashes and report watermark changes.

use super::Dispatcher;
use super::contract::SyncExecutor;
use super::leasing::LeaseSource;
use crate::events::EventKind;
use crate::graph::{EdgeRole, Graph};
use crate::ledger::{EdgeCursor, map_watermark};
use crate::node::PipeRef;
use crate::plan::{Action, PlannedNode};
use crate::state::{StateSource, StateWriter};
use indexmap::IndexMap;
use meerschaum_core::success::{Bound, SyncResult};
use std::collections::HashSet;
use std::sync::Mutex;

impl<S, E, L> Dispatcher<'_, '_, S, E, L>
where
    S: StateSource + StateWriter,
    E: SyncExecutor,
    L: LeaseSource,
{
    /// Advance the edge cursors a successful pass consumed.
    pub(super) async fn write_cursors(&mut self, node: &PlannedNode) {
        let mut by_instance: IndexMap<String, Vec<EdgeCursor>> = IndexMap::new();
        for c in &node.consumes {
            by_instance
                .entry(c.state_instance.clone())
                .or_default()
                .push(EdgeCursor {
                    parent_ref: c.parent_ref.clone(),
                    child_ref: c.child_ref.clone(),
                    seq: c.seq,
                    parent_watermark_at_cursor: c.parent_watermark,
                    role: c.role,
                });
        }
        for (instance, cursors) in by_instance {
            if let Err(e) = self.ctx.state.put_cursors(&instance, cursors).await {
                self.state_warnings.push(format!(
                    "{}: cannot advance the cursors: {e}",
                    node.pipe_ref.label()
                ));
            }
        }
    }

    pub(super) async fn write_hash(&mut self, node: &PlannedNode) {
        if node.stored_definition_hash.as_deref() == Some(node.definition_hash.as_str()) {
            return;
        }
        if let Err(e) = self
            .ctx
            .state
            .put_definition_hash(&node.pipe_ref, &node.definition_hash)
            .await
        {
            self.state_warnings.push(format!(
                "{}: cannot write the definition hash: {e}",
                node.pipe_ref.label()
            ));
        }
    }

    pub(super) async fn on_success(&mut self, r: &PipeRef, result: &SyncResult) {
        let node = self.planned[r].clone();
        if !self.flat {
            // One write per state instance (usually one: the child's own instance).
            let mut by_instance: IndexMap<String, Vec<EdgeCursor>> = IndexMap::new();
            for c in &node.consumes {
                by_instance
                    .entry(c.state_instance.clone())
                    .or_default()
                    .push(EdgeCursor {
                        parent_ref: c.parent_ref.clone(),
                        child_ref: c.child_ref.clone(),
                        seq: c.seq,
                        parent_watermark_at_cursor: c.parent_watermark,
                        role: c.role,
                    });
            }
            for (instance, cursors) in by_instance {
                let parents: Vec<String> = cursors.iter().map(|c| c.parent_ref.label()).collect();
                if let Err(e) = self.ctx.state.put_cursors(&instance, cursors).await {
                    self.state_warnings.push(format!(
                        "{}: cannot advance the cursors from {}: {e}",
                        r.label(),
                        parents.join(", ")
                    ));
                }
            }
            self.write_hash(&node).await;
        }
        self.cached.invalidate(r);
        if self.options.report_global_watermarks {
            let after = self.cached.watermark(r).await.ok().flatten();
            if !self.flat
                && let Some(warning) = held_back_warning(self.ctx.graph, &node, after)
                && !self.state_warnings.contains(&warning)
            {
                self.state_warnings.push(warning);
            }
            if after != node.watermark {
                self.emitter.emit(
                    Some(r),
                    EventKind::WatermarkAdvanced {
                        from: node.watermark,
                        to: after,
                    },
                );
            }
        }
        self.emitter.emit(
            Some(r),
            EventKind::NodeFinished {
                result: result.clone(),
            },
        );
    }
}

/// Children this process already warned about with [`held_back_warning`]: a looping job warns
/// once per child, and again only after the child has advanced in between.
static HELD_BACK_WARNED: std::sync::LazyLock<Mutex<HashSet<PipeRef>>> =
    std::sync::LazyLock::new(Default::default);

/// The warning for a child that synced nothing new although its data parents advanced, while it
/// stays behind the slowest of them by more than its backtrack window (or is still empty).
///
/// A child is capped at its parents' watermark (the capping rule), which assumes its datetime
/// axis is its parents' axis. A child that shifts or scales the axis (`ts * 2`, `dt + 1 year`)
/// is held back past that watermark without an error. `verify pipes` syncs such gaps; a
/// `role: lookup` dependency keeps the ordering without the cap.
fn held_back_warning(graph: &Graph, node: &PlannedNode, after: Option<Bound>) -> Option<String> {
    if !matches!(
        node.action,
        Action::Incremental | Action::Backfill | Action::Flush
    ) {
        return None;
    }
    let child = graph.node(&node.pipe_ref)?;
    let mut cap: Option<(i64, &PipeRef)> = None;
    for c in node.consumes.iter().filter(|c| c.role == EdgeRole::Data) {
        let (Some(watermark), Some(parent)) =
            (c.parent_watermark.as_ref(), graph.node(&c.parent_ref))
        else {
            continue;
        };
        let Some(edge) = graph
            .parent_edges(&node.pipe_ref)
            .find(|e| e.parent == c.parent_ref)
        else {
            continue;
        };
        let Some(pos) = map_watermark(watermark, &parent.axis, &child.axis, &edge.options) else {
            continue;
        };
        if cap.is_none_or(|(p, _)| pos < p) {
            cap = Some((pos, &c.parent_ref));
        }
    }
    let (cap, slowest) = cap?;
    let behind = match after.as_ref().and_then(|b| child.axis.pos(b)) {
        None => true,
        Some(pos) => cap.saturating_sub(pos) > child.axis.backtrack,
    };
    let mut warned = HELD_BACK_WARNED.lock().unwrap_or_else(|e| e.into_inner());
    if after != node.watermark || !behind {
        warned.remove(&node.pipe_ref);
        return None;
    }
    if !warned.insert(node.pipe_ref.clone()) {
        return None;
    }
    let state = if after.is_none() {
        "it is still empty"
    } else {
        "it is behind that watermark by more than its backtrack window"
    };
    Some(format!(
        "{} synced nothing new although {} advanced, and {state}. A child is never synced past \
         its parents' watermark, so a child whose datetime column shifts or scales its parents' \
         axis holds rows back. Run `mrsm verify pipes` on it to sync the gap, or declare the \
         dependency with `role: lookup`.",
        node.pipe_ref.label(),
        slowest.label(),
    ))
}
