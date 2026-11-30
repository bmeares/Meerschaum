//! The planner (§5.3): one [`Action`] per selected node.
//!
//! | Action | When | Bounds |
//! |---|---|---|
//! | `skip` | no unconsumed ledger entries on any in-selection parent edge, no parent watermark advanced since its edge cursor moved, definition unchanged | none |
//! | `incremental` | a parent watermark advanced since the cursor moved (or entries exist only at the tail) | `[own watermark − backtrack, min(parent watermarks))` |
//! | `backfill` | unconsumed dirty ranges from parents that start before the tail | the dirty ranges mapped onto this node's chunk grid |
//! | `flush` | an opted-in definition change (or `system.engine.flush.auto: true`) approved for clearing / shadow-swap | the full range, capped (cleared / swapped) |
//! | `flush_pending` | an opted-in definition change without approval (or invalid `flush` config) | none; descendants run against the stale data |
//! | `observe` | the node is a stream source | none |
//! | `root` | no parents in the selection | v4 semantics (`begin=''`) |
//! | `upstream_failed` | a parent failed, or a parent's instance cannot be reached | none |
//!
//! **The edge cursor is the primary signal**; the watermark comparison is the fallback for
//! edges without a cursor (their first engine run). Inside an engine run a child is never
//! synced past `min(parent watermarks)` (the capping rule). Flat selections keep v4 semantics:
//! every node is `root`.
//!
//! The static [`plan`] evaluates every node against the state **as it is now**. A node whose
//! parents will run first is marked [`PlannedNode::provisional`]: the executor re-plans it with
//! [`plan_node`] once its parents finish, against the state their syncs produced.

use std::collections::{BTreeSet, HashMap};
use std::fmt;

use meerschaum_core::access::LockOp;
use meerschaum_core::pipe::FlushMode;
use meerschaum_core::success::Bound;
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::axis::{Axis, AxisKind, Interval, get_chunk_bounds, union};
use crate::graph::{Edge, EdgeRole, Graph};
use crate::ledger::{definition_changed, dirty_intervals, map_watermark, mapped_changes};
use crate::node::PipeRef;
use crate::selection::Subgraph;
use crate::state::StateSource;

/// What the engine does with a node.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Action {
    /// Nothing changed upstream.
    Skip,
    /// Sync the tail: from the node's own watermark minus backtrack, capped.
    Incremental,
    /// Re-sync the dirty ranges reported by parents' ledger entries.
    Backfill,
    /// Clear (or atomically shadow-swap) and fully re-sync because an opted-in definition changed.
    #[serde(alias = "rebuild")]
    Flush,
    /// An opted-in flush is needed but was not approved (or its `flush` config is invalid).
    #[serde(alias = "rebuild_pending")]
    FlushPending,
    /// A stream source: watermark and ledger are read only.
    Observe,
    /// No parents in the selection: a v4 sync.
    Root,
    /// A parent failed or cannot be reached.
    UpstreamFailed,
    /// The pipe is locked against this sync (`parameters['locks']`: `sync`, or `drop` /
    /// `clear` for a flush): it is not synced, and pipes downstream use its current data.
    Locked,
}

impl Action {
    /// The snake_case name.
    pub fn name(&self) -> &'static str {
        match self {
            Action::Skip => "skip",
            Action::Incremental => "incremental",
            Action::Backfill => "backfill",
            Action::Flush => "flush",
            Action::FlushPending => "flush_pending",
            Action::Observe => "observe",
            Action::Root => "root",
            Action::UpstreamFailed => "upstream_failed",
            Action::Locked => "locked",
        }
    }

    /// Whether the action syncs data.
    pub fn runs(&self) -> bool {
        matches!(
            self,
            Action::Root | Action::Incremental | Action::Backfill | Action::Flush
        )
    }
}

impl fmt::Display for Action {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// The lower bound of a sync.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Begin {
    /// v4's `begin=''`: the sync time minus the backtrack window, resolved by the sync.
    /// Serialized as `""`.
    Default,
    /// No lower bound. Serialized as `null`.
    Unbounded,
    /// An explicit bound.
    At(Bound),
}

impl Begin {
    /// The explicit bound, if any.
    pub fn bound(&self) -> Option<Bound> {
        match self {
            Begin::At(b) => Some(*b),
            _ => None,
        }
    }
}

impl Serialize for Begin {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Begin::Default => s.serialize_str(""),
            Begin::Unbounded => s.serialize_none(),
            Begin::At(b) => b.serialize(s),
        }
    }
}

impl<'de> Deserialize<'de> for Begin {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Begin, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Repr {
            Bound(Bound),
            Str(String),
        }
        match Option::<Repr>::deserialize(d)? {
            None => Ok(Begin::Unbounded),
            Some(Repr::Bound(b)) => Ok(Begin::At(b)),
            Some(Repr::Str(s)) if s.is_empty() => Ok(Begin::Default),
            Some(Repr::Str(s)) => Err(serde::de::Error::custom(format!(
                "invalid begin '{s}': expected '', null or a bound"
            ))),
        }
    }
}

/// A sync's overall bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Bounds {
    /// Lower bound.
    pub begin: Begin,
    /// Exclusive upper bound (`None` = unbounded).
    pub end: Option<Bound>,
}

/// A half-open range `[begin, end)` of bounds (a dirty range or a chunk).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Span {
    /// Inclusive lower bound.
    pub begin: Option<Bound>,
    /// Exclusive upper bound.
    pub end: Option<Bound>,
}

/// What a successful sync consumes from one parent edge: the cursor to write afterwards.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Consumption {
    /// The parent.
    pub parent_ref: PipeRef,
    /// The child (this node).
    pub child_ref: PipeRef,
    /// Where the cursor lives (the child's instance).
    pub state_instance: String,
    /// The parent sequence number to advance to.
    pub seq: i64,
    /// The parent watermark observed while planning.
    pub parent_watermark: Option<Bound>,
    /// The dependency role this successful sync consumes.
    #[serde(default, skip_serializing_if = "EdgeRole::is_data")]
    pub role: EdgeRole,
}

/// One node's plan.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PlannedNode {
    /// The node.
    pub pipe_ref: PipeRef,
    /// The action.
    pub action: Action,
    /// Overall bounds (`None` when nothing syncs).
    pub bounds: Option<Bounds>,
    /// The dirty ranges of a `backfill` (on the node's chunk grid, capped).
    #[serde(default)]
    pub ranges: Vec<Span>,
    /// The chunk list (empty when the sync chooses its own chunks: `root`, `flush`, or an
    /// unbounded range).
    #[serde(default)]
    pub chunks: Vec<Span>,
    /// Why.
    pub reason: String,
    /// Parents run first; the executor re-plans this node when they finish.
    #[serde(default)]
    pub provisional: bool,
    /// A `flush` waiting for interactive foreground confirmation.
    #[serde(default)]
    pub requires_confirmation: bool,
    /// Clear (or atomically shadow-swap) the pipe before syncing (`flush`).
    #[serde(default)]
    pub clear: bool,
    /// Whether the pipe's current definition hash differs from its stored definition hash.
    #[serde(default)]
    pub definition_changed: bool,
    /// Cursors to write after a successful sync.
    #[serde(default)]
    pub consumes: Vec<Consumption>,
    /// The node's current definition hash.
    pub definition_hash: String,
    /// The stored definition hash.
    #[serde(default)]
    pub stored_definition_hash: Option<String>,
    /// The node's own watermark while planning.
    #[serde(default)]
    pub watermark: Option<Bound>,
    /// Planning warnings for this node.
    #[serde(default)]
    pub warnings: Vec<String>,
    /// Engine state-read failures encountered while planning this node.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub state_errors: Vec<String>,
    /// The node's backtrack window in words (`1 day`), for bounds that start at its last sync.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backtrack: Option<String>,
    /// The bounds in words, for people (`last sync − 1 day → latest data`,
    /// `2026-10-12 09:00 → 2026-10-12 12:00`; empty when nothing syncs): what the plan table,
    /// the console and `Plan` objects show. [`Self::bounds`] stays the machine-readable form.
    #[serde(default)]
    pub bounds_text: String,
}

impl PlannedNode {
    fn new(pipe_ref: &PipeRef, definition_hash: &str) -> PlannedNode {
        PlannedNode {
            pipe_ref: pipe_ref.clone(),
            action: Action::Skip,
            bounds: None,
            ranges: Vec::new(),
            chunks: Vec::new(),
            reason: String::new(),
            provisional: false,
            requires_confirmation: false,
            clear: false,
            definition_changed: false,
            consumes: Vec::new(),
            definition_hash: definition_hash.to_string(),
            stored_definition_hash: None,
            watermark: None,
            warnings: Vec::new(),
            state_errors: Vec::new(),
            backtrack: None,
            bounds_text: String::new(),
        }
    }

    fn set(mut self, action: Action, reason: impl Into<String>) -> PlannedNode {
        self.action = action;
        self.reason = reason.into();
        self.bounds_text = self.describe_bounds();
        self
    }

    /// Whether this node plans a destructive clearing flush or is paused in `flush_pending`.
    pub fn is_blocking_flush(&self) -> bool {
        (self.action == Action::Flush && self.clear) || self.action == Action::FlushPending
    }

    /// Whether this node's plan could not read required engine state or failed due to an
    /// upstream error.
    pub fn has_unplannable_state(&self) -> bool {
        !self.state_errors.is_empty() || self.action == Action::UpstreamFailed
    }

    /// Human-readable causes explaining why this node has unplannable state.
    pub fn unplannable_state_reasons(&self) -> Vec<&str> {
        let mut reasons: Vec<&str> = self.state_errors.iter().map(String::as_str).collect();
        if self.action == Action::UpstreamFailed {
            if !self.reason.is_empty() {
                reasons.push(self.reason.as_str());
            } else if reasons.is_empty() {
                reasons.push("upstream failed");
            }
        }
        reasons
    }

    /// The bounds in words (see [`Self::bounds_text`]): every dirty range of a `backfill`,
    /// else the overall bounds.
    pub fn describe_bounds(&self) -> String {
        let backtrack = self.backtrack.as_deref();
        if self.action == Action::Backfill && self.ranges.len() > 1 {
            return self
                .ranges
                .iter()
                .map(|s| {
                    bounds_words(
                        &Bounds {
                            begin: s.begin.map_or(Begin::Unbounded, Begin::At),
                            end: s.end,
                        },
                        backtrack,
                    )
                })
                .collect::<Vec<_>>()
                .join("; ");
        }
        self.bounds
            .as_ref()
            .map(|b| bounds_words(b, backtrack))
            .unwrap_or_default()
    }
}

/// Bounds in words: `last sync − 1 day → latest data`, `2026-10-12 09:00 → 2026-10-12 12:00`,
/// `all data`. `backtrack` is the window a `begin=''` sync subtracts from the last sync.
pub fn bounds_words(bounds: &Bounds, backtrack: Option<&str>) -> String {
    let begin = match &bounds.begin {
        Begin::Default => match backtrack {
            Some(window) => format!("last sync − {window}"),
            None => "last sync".to_string(),
        },
        Begin::Unbounded if bounds.end.is_none() => return "all data".to_string(),
        Begin::Unbounded => "the beginning".to_string(),
        Begin::At(b) => fmt_bound(b),
    };
    let end = bounds
        .end
        .as_ref()
        .map_or("latest data".to_string(), fmt_bound);
    format!("{begin} → {end}")
}

/// A backtrack window in words (`1 day`, `1 hour 30 minutes`; a bare number on an integer
/// axis, with its unit when the pipe states its precision). `None` for no window.
pub fn backtrack_words(axis: &Axis) -> Option<String> {
    if axis.backtrack <= 0 {
        return None;
    }
    match axis.kind {
        AxisKind::Datetime => Some(duration_words(axis.backtrack)),
        AxisKind::Int => Some(match axis.explicit_unit {
            Some(unit) => format!("{} {}s", axis.backtrack, unit.name()),
            None => axis.backtrack.to_string(),
        }),
        AxisKind::None => None,
    }
}

/// Microseconds in words: up to the two largest units (`2 days`, `1 hour 30 minutes`).
fn duration_words(micros: i64) -> String {
    const UNITS: [(&str, i64); 5] = [
        ("day", 86_400_000_000),
        ("hour", 3_600_000_000),
        ("minute", 60_000_000),
        ("second", 1_000_000),
        ("microsecond", 1),
    ];
    let mut rest = micros;
    let mut parts = Vec::new();
    for (name, size) in UNITS {
        let n = rest / size;
        if n > 0 {
            parts.push(format!("{n} {name}{}", if n == 1 { "" } else { "s" }));
            rest -= n * size;
        }
        if parts.len() == 2 {
            break;
        }
    }
    parts.join(" ")
}

fn default_true() -> bool {
    true
}

/// Planner options.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PlanOptions {
    /// `pipeline.plan(begin=...)`: the lower bound for roots, and a clamp for everyone else.
    pub begin: Option<Bound>,
    /// `pipeline.plan(end=...)`: the upper bound for roots, and a clamp for everyone else.
    pub end: Option<Bound>,
    /// Whether a person can confirm a flush (a TTY, not a job, `--loop` or the API).
    pub interactive: bool,
    /// Running in an interactive foreground context (`false` by default for safety in jobs,
    /// `--loop`, and API requests).
    pub foreground: bool,
    /// `--yes` / `force`.
    pub yes: bool,
    /// `system.engine.flush.auto` (legacy alias `auto_rebuild`).
    #[serde(alias = "auto_rebuild")]
    pub auto_flush: bool,
    /// `system.engine.flush.swap`: build a shadow table and swap atomically on clearing flushes.
    #[serde(default = "default_true")]
    pub flush_swap: bool,
    /// `--skip-flush`: dismiss changed definitions without flushing, advancing their stored hash.
    pub skip_flush: bool,
    /// `--resume`: nodes that already succeeded in the resumed run (planned as `skip`).
    pub completed: BTreeSet<PipeRef>,
    /// The resumed run's ID, for reasons.
    pub resumed_from: Option<String>,
    /// Maximum listed chunks per Pipe; larger ranges are chunked by the sync itself.
    pub max_chunks: usize,
    /// Widen the cap past each parent's watermark by one unit (one minute on a datetime axis,
    /// 1 on an integer axis), as Python's `get_chunk_bounds` widens its end, so a child also
    /// syncs the rows at exactly its parents' watermark. `false` keeps the strict half-open
    /// cap `[.., min(parent watermarks))` the golden fixtures were written with.
    pub inclusive_cap: bool,
}

impl Default for PlanOptions {
    fn default() -> Self {
        PlanOptions {
            begin: None,
            end: None,
            interactive: false,
            foreground: false,
            yes: false,
            auto_flush: false,
            flush_swap: true,
            skip_flush: false,
            completed: BTreeSet::new(),
            resumed_from: None,
            max_chunks: 10_000,
            inclusive_cap: false,
        }
    }
}

/// A parent's state as seen by a child being planned.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ParentState {
    /// Planned to sync in this run (static plan only).
    WillRun,
    /// Will not sync in this run (`skip`, `observe`, `flush_pending`).
    Idle,
    /// Synced successfully in this run.
    Succeeded,
    /// Failed, or itself `upstream_failed`.
    Failed,
}

impl ParentState {
    /// The state implied by a planned action.
    pub fn from_action(action: Action) -> ParentState {
        match action {
            a if a.runs() => ParentState::WillRun,
            Action::UpstreamFailed => ParentState::Failed,
            _ => ParentState::Idle,
        }
    }
}

/// A plan: one [`PlannedNode`] per selected node, in dependency order.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Plan {
    /// The nodes in dependency order.
    pub nodes: Vec<PlannedNode>,
    /// In-selection edges `(parent, child)`.
    pub edges: Vec<(PipeRef, PipeRef)>,
    /// Whether the selection is flat (v4 semantics).
    pub flat: bool,
    /// Selection and graph warnings.
    pub warnings: Vec<String>,
}

impl Plan {
    /// A node's plan.
    pub fn node(&self, pipe_ref: &PipeRef) -> Option<&PlannedNode> {
        self.nodes.iter().find(|n| n.pipe_ref == *pipe_ref)
    }

    /// Whether any flush waits for confirmation.
    pub fn needs_confirmation(&self) -> bool {
        self.nodes.iter().any(|n| n.requires_confirmation)
    }

    /// Whether any node plans a destructive clearing flush or is paused in `flush_pending`
    /// (used by `--fail-on-flush` deploy preflight gates).
    pub fn has_blocking_flush(&self) -> bool {
        self.nodes.iter().any(PlannedNode::is_blocking_flush)
    }

    /// Whether any node could not read required engine state or failed due to an upstream error.
    pub fn has_unplannable_state(&self) -> bool {
        self.nodes.iter().any(PlannedNode::has_unplannable_state)
    }

    /// Nodes whose plan could not read required engine state or failed due to an upstream error.
    pub fn unplannable_state_nodes(&self) -> impl Iterator<Item = &PlannedNode> {
        self.nodes.iter().filter(|n| n.has_unplannable_state())
    }

    /// The user confirmed: every pending-confirmation flush runs.
    pub fn confirm_flushes(&mut self) {
        for n in &mut self.nodes {
            n.requires_confirmation = false;
        }
    }

    /// The user declined: every pending-confirmation flush becomes `flush_pending`.
    pub fn decline_flushes(&mut self) {
        for n in &mut self.nodes {
            if n.requires_confirmation {
                n.requires_confirmation = false;
                n.action = Action::FlushPending;
                n.bounds = None;
                n.clear = false;
                n.consumes.clear();
                n.reason = format!(
                    "{}; the flush was not approved",
                    n.reason.trim_end_matches(CONFIRM).trim_end()
                );
                n.bounds_text = n.describe_bounds();
            }
        }
    }
}

/// The end of a flush's reason while it waits for approval in an interactive foreground run.
const CONFIRM: &str = "(approve it, or pass --yes)";

/// The reason a node is planned [`Action::Locked`] (`None` when its locks allow `op`):
/// `{prefix}it is locked (sync): not synced, and pipes downstream use its current data. Unlock
/// it with `mrsm unlock pipes ... --locks sync`.`
fn locked_reason(
    pipe: &meerschaum_core::Pipe,
    locks: &meerschaum_core::access::Locks,
    op: LockOp,
    prefix: &str,
) -> Option<String> {
    let held = locks.blocking(op);
    if held.is_empty() {
        return None;
    }
    let to_unlock: Vec<meerschaum_core::access::Lock> = op
        .locks()
        .iter()
        .copied()
        .filter(|l| locks.contains(*l))
        .collect();
    let names: Vec<&str> = held.iter().map(|l| l.name()).collect();
    Some(format!(
        "{prefix}it is locked ({}): not synced, and pipes downstream use its current data. \
         Unlock it with `{}`",
        names.join(", "),
        meerschaum_core::access::unlock_command(pipe, &to_unlock)
    ))
}

/// One unit past a watermark for [`PlanOptions::inclusive_cap`]: a minute on a datetime axis
/// (`get_chunk_bounds`: `end += timedelta(minutes=1)`), 1 on an integer axis.
fn cap_unit(axis: &Axis) -> i64 {
    match axis.kind {
        AxisKind::Datetime => 60_000_000,
        _ => 1,
    }
}

/// Format a bound for humans: `2026-10-12 09:00` or an integer.
pub fn fmt_bound(b: &Bound) -> String {
    match b {
        Bound::Int(i) => i.to_string(),
        Bound::Datetime(dt) => {
            use chrono::Timelike;
            if dt.second() == 0 && dt.nanosecond() == 0 {
                dt.format("%Y-%m-%d %H:%M").to_string()
            } else if dt.nanosecond() == 0 {
                dt.format("%Y-%m-%d %H:%M:%S").to_string()
            } else {
                dt.format("%Y-%m-%d %H:%M:%S%.6f").to_string()
            }
        }
    }
}

fn fmt_opt(b: Option<&Bound>) -> String {
    b.map_or("None".to_string(), fmt_bound)
}

impl fmt::Display for Plan {
    /// The plan table: `pipe | action | bounds | chunks | reason`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let instances: BTreeSet<&str> = self
            .nodes
            .iter()
            .map(|n| n.pipe_ref.instance_keys())
            .collect();
        let rows: Vec<[String; 5]> = self
            .nodes
            .iter()
            .map(|n| {
                let label = if instances.len() > 1 {
                    n.pipe_ref.label_with_instance()
                } else {
                    n.pipe_ref.label()
                };
                let mut action = n.action.to_string();
                if n.requires_confirmation {
                    action.push('?');
                }
                if n.provisional {
                    action.push('*');
                }
                let bounds = match n.describe_bounds() {
                    text if text.is_empty() => "-".to_string(),
                    text => text,
                };
                let chunks = if n.chunks.is_empty() {
                    "-".to_string()
                } else {
                    n.chunks.len().to_string()
                };
                [label, action, bounds, chunks, n.reason.clone()]
            })
            .collect();
        let header = ["pipe", "action", "bounds", "chunks", "reason"];
        let mut widths = header.map(|h| h.chars().count());
        for row in &rows {
            for (i, cell) in row.iter().enumerate().take(4) {
                widths[i] = widths[i].max(cell.chars().count());
            }
        }
        let line = |f: &mut fmt::Formatter<'_>, cells: [&str; 5]| -> fmt::Result {
            for (i, cell) in cells.iter().enumerate() {
                if i == 4 {
                    writeln!(f, "{cell}")?;
                } else {
                    let pad = widths[i] - cell.chars().count();
                    write!(f, "{cell}{}  ", " ".repeat(pad))?;
                }
            }
            Ok(())
        };
        line(f, header)?;
        for row in &rows {
            line(f, [&row[0], &row[1], &row[2], &row[3], &row[4]])?;
        }
        if self.nodes.iter().any(|n| n.provisional) {
            writeln!(f, "* planned again after its parents sync")?;
        }
        if self.needs_confirmation() {
            writeln!(
                f,
                "? the flush needs approval (--yes, or --skip-flush to accept without flushing)"
            )?;
        }
        for n in &self.nodes {
            if n.action == Action::Flush && n.clear {
                writeln!(
                    f,
                    "warning: {} will perform a destructive flush ({})",
                    n.pipe_ref.label(),
                    n.reason
                )?;
            }
            for w in &n.warnings {
                writeln!(f, "warning: {}: {w}", n.pipe_ref.label())?;
            }
        }
        for w in &self.warnings {
            writeln!(f, "warning: {w}")?;
        }
        Ok(())
    }
}

/// Plan every node of a subgraph against the current state.
pub async fn plan<S: StateSource>(
    graph: &Graph,
    sub: &Subgraph,
    state: &S,
    options: &PlanOptions,
) -> Plan {
    let mut parents: HashMap<PipeRef, ParentState> = HashMap::new();
    let mut nodes = Vec::with_capacity(sub.order.len());
    for r in &sub.order {
        let n = plan_node(graph, sub, r, &parents, state, options).await;
        // A provisional node is re-planned when its parents finish and may run then even
        // if it is planned `skip` now, so its children are provisional too.
        let as_parent = match ParentState::from_action(n.action) {
            ParentState::Idle if n.provisional && n.action == Action::Skip => ParentState::WillRun,
            s => s,
        };
        parents.insert(r.clone(), as_parent);
        nodes.push(n);
    }
    let mut warnings = sub.warnings.clone();
    // A scheduled pipe with parents in this selection does not follow its schedule.
    warnings.extend(crate::cadence::ignored_schedules(graph, sub));
    Plan {
        nodes,
        edges: sub
            .edges
            .iter()
            .map(|e| (e.parent.clone(), e.child.clone()))
            .collect(),
        flat: sub.flat,
        warnings,
    }
}

/// How an edge looks to the child being planned.
#[derive(Debug)]
enum Signal {
    /// No cursor: compare watermarks (the fallback).
    NoHistory { advanced: bool },
    /// Unconsumed entries.
    Dirty { count: usize },
    /// The parent watermark moved since the cursor, without entries.
    Advanced,
    /// Nothing new.
    Quiet,
}

struct EdgeEval {
    label: String,
    lookup: bool,
    signal: Signal,
    /// Dirty intervals on the child's axis.
    dirty: Vec<Interval>,
    parent_watermark: Option<Bound>,
    previous_watermark: Option<Bound>,
    /// The parent watermark moved since the cursor (with or without entries).
    watermark_advanced: bool,
    /// The edge has no cursor yet (its first engine run).
    no_cursor: bool,
}

impl EdgeEval {
    fn advanced(&self) -> bool {
        self.watermark_advanced || matches!(self.signal, Signal::NoHistory { advanced: true })
    }

    /// How the parent's latest data moved since this pipe last read it.
    fn moved(&self) -> String {
        let now = fmt_opt(self.parent_watermark.as_ref());
        match &self.previous_watermark {
            Some(previous) => format!(
                "its latest data moved from {} to {now}",
                fmt_bound(previous)
            ),
            None => format!("its latest data is now {now}"),
        }
    }

    fn describe(&self) -> String {
        let wm = fmt_opt(self.parent_watermark.as_ref());
        let label = &self.label;
        match &self.signal {
            Signal::Dirty { count, .. } => {
                let changes = if *count == 1 {
                    "1 new change".to_string()
                } else {
                    format!("{count} new changes")
                };
                let mut text = if self.no_cursor {
                    format!("first run with {label} as a parent; it has {changes}")
                } else {
                    format!("{label} has {changes}")
                };
                if self.no_cursor && self.watermark_advanced {
                    text.push_str(&format!(" and newer data (latest {wm})"));
                } else if self.watermark_advanced {
                    text.push_str(&format!(" ({})", self.moved()));
                }
                text
            }
            Signal::Advanced => format!("{label} has new data ({})", self.moved()),
            Signal::NoHistory { advanced: true } if self.parent_watermark.is_none() => {
                format!("first run with {label} as a parent")
            }
            Signal::NoHistory { advanced: true } => {
                format!("first run with {label} as a parent; it has newer data (latest {wm})")
            }
            Signal::NoHistory { advanced: false } if self.parent_watermark.is_none() => {
                format!("first run with {label} as a parent; it has no data yet")
            }
            Signal::NoHistory { advanced: false } => {
                format!("first run with {label} as a parent; it has no newer data (latest {wm})")
            }
            Signal::Quiet if self.parent_watermark.is_none() => {
                format!("{label} has no new data")
            }
            Signal::Quiet => format!("{label} has no new data (latest {wm})"),
        }
    }
}

fn advanced_since(previous: Option<&Bound>, now: Option<&Bound>, axis: &Axis) -> bool {
    match (previous, now) {
        (_, None) => false,
        (None, Some(_)) => true,
        (Some(p), Some(n)) => match (axis.pos(p), axis.pos(n)) {
            (Some(p), Some(n)) => n > p,
            _ => p != n,
        },
    }
}

fn to_bounds(axis: &Axis, iv: &Interval) -> Bounds {
    Bounds {
        begin: iv
            .begin
            .and_then(|b| axis.bound(b))
            .map_or(Begin::Unbounded, Begin::At),
        end: iv.end.and_then(|e| axis.bound(e)),
    }
}

fn to_span(axis: &Axis, iv: &Interval) -> Span {
    Span {
        begin: iv.begin.and_then(|b| axis.bound(b)),
        end: iv.end.and_then(|e| axis.bound(e)),
    }
}

fn chunks_for(
    axis: &Axis,
    ranges: &[Interval],
    max: usize,
    warnings: &mut Vec<String>,
    extent: Option<(i64, i64)>,
) -> Vec<Span> {
    let max = max.max(1);
    if ranges.len() > max {
        let begin = ranges
            .iter()
            .try_fold(i64::MAX, |low, iv| iv.begin.map(|begin| low.min(begin)));
        let end = ranges
            .iter()
            .try_fold(i64::MIN, |high, iv| iv.end.map(|end| high.max(end)));
        warnings.push(format!(
            "{} dirty ranges exceed the plan limit ({max}); shown as one covering range",
            ranges.len()
        ));
        return vec![to_span(axis, &Interval::new(begin, end))];
    }
    let mut out = Vec::new();
    for (index, iv) in ranges.iter().enumerate() {
        // Reserve one span for each remaining range before allocating chunk boundaries.
        let remaining = max - out.len() - (ranges.len() - index - 1);
        let bounded = iv.begin.is_some() && iv.end.is_some();
        let begin = iv.begin.or(extent.map(|(oldest, _)| oldest));
        let end = iv.end.or(extent.map(|(_, newest)| {
            newest.saturating_add(if axis.kind == AxisKind::Datetime {
                60_000_000
            } else {
                1
            })
        }));
        match (begin, end) {
            (Some(b), Some(e)) => {
                if !bounded && e <= b {
                    out.push(to_span(axis, iv));
                    continue;
                }
                let width = axis.chunk.max(1) as i128;
                let start = (b as i128).div_euclid(width) * width;
                let count = (e as i128 - start + width - 1).div_euclid(width)
                    + i128::from(iv.begin.is_none())
                    + i128::from(iv.end.is_none());
                if e > b && count > remaining as i128 {
                    warnings.push(format!(
                        "{count} chunks exceed the remaining plan budget ({remaining}); shown as one range"
                    ));
                    out.push(to_span(axis, iv));
                    continue;
                }
                let chunks = get_chunk_bounds(
                    iv.begin,
                    iv.end,
                    bounded,
                    axis.chunk,
                    true,
                    axis.kind == AxisKind::Datetime,
                    extent.map(|(oldest, _)| oldest),
                    extent.map(|(_, newest)| newest),
                );
                match chunks {
                    Ok(c) if c.len() <= remaining => out.extend(
                        c.into_iter()
                            .map(|(b, e)| to_span(axis, &Interval::new(b, e))),
                    ),
                    Ok(c) => {
                        warnings.push(format!(
                            "{} chunks exceed the remaining plan budget ({remaining}); shown as one range",
                            c.len()
                        ));
                        out.push(to_span(axis, iv));
                    }
                    Err(e) => {
                        warnings.push(e);
                        out.push(to_span(axis, iv));
                    }
                }
            }
            _ => out.push(to_span(axis, iv)),
        }
    }
    out
}

async fn historical_chunks<S: StateSource>(
    axis: &Axis,
    pipe_ref: &PipeRef,
    ranges: &[Interval],
    own_pos: Option<i64>,
    max: usize,
    state: &S,
    warnings: &mut Vec<String>,
) -> Vec<Span> {
    let extent = if ranges
        .iter()
        .any(|range| range.begin.is_none() || range.end.is_none())
    {
        match state.oldest_watermark(pipe_ref).await {
            Ok(oldest) => oldest
                .as_ref()
                .and_then(|bound| axis.pos(bound))
                .zip(own_pos),
            Err(error) => {
                warnings.push(format!("cannot split historical replay: {error}"));
                None
            }
        }
    } else {
        None
    };
    chunks_for(axis, ranges, max, warnings, extent)
}

/// Plan one node given its parents' states. Used by [`plan`] and by the executor to re-plan a
/// provisional node once its parents finished.
pub async fn plan_node<S: StateSource>(
    graph: &Graph,
    sub: &Subgraph,
    pipe_ref: &PipeRef,
    parents: &HashMap<PipeRef, ParentState>,
    state: &S,
    options: &PlanOptions,
) -> PlannedNode {
    let node = graph
        .node(pipe_ref)
        .expect("selected nodes come from the graph");
    let axis = &node.axis;
    let mut out = PlannedNode::new(pipe_ref, &node.definition_hash);
    out.backtrack = backtrack_words(axis);

    if options.completed.contains(pipe_ref) {
        let run = options.resumed_from.as_deref().unwrap_or("the resumed run");
        return out.set(Action::Skip, format!("already synced in run {run}"));
    }
    // Locks (`parameters['locks']`): a pipe locked against syncs is not synced in any run.
    let locks = meerschaum_core::access::Locks::of_pipe(&node.pipe);
    if let Some(reason) = locked_reason(&node.pipe, &locks, LockOp::Sync, "") {
        return out.set(Action::Locked, reason);
    }
    let user_v4 = Bounds {
        begin: options.begin.map_or(Begin::Default, Begin::At),
        end: options.end,
    };
    if sub.flat {
        out.bounds = Some(user_v4);
        return out.set(
            Action::Root,
            "synced on its own: this run does not follow dependencies (add --parents or --children)",
        );
    }
    if node.is_stream() {
        return out.set(
            Action::Observe,
            "listens for new data: it only syncs under --listen or --loop",
        );
    }

    let in_edges: Vec<&Edge> = sub.parent_edges(pipe_ref).collect();
    let label = |e: &Edge| {
        if e.cross_instance {
            e.parent.label_with_instance()
        } else {
            e.parent.label()
        }
    };
    if let Some(e) = in_edges
        .iter()
        .find(|e| parents.get(&e.parent) == Some(&ParentState::Failed))
    {
        return out.set(
            Action::UpstreamFailed,
            format!("not synced because its parent {} failed", label(e)),
        );
    }
    out.provisional = in_edges
        .iter()
        .any(|e| parents.get(&e.parent) == Some(&ParentState::WillRun));

    match state.definition_hash(pipe_ref).await {
        Ok(h) => out.stored_definition_hash = h,
        Err(e) => {
            let message = format!("cannot read its stored definition: {e}");
            out.warnings.push(message.clone());
            out.state_errors.push(message);
        }
    }
    match state.watermark(pipe_ref).await {
        Ok(w) => out.watermark = w,
        Err(e) => {
            let message = format!("cannot read its latest data: {e}");
            out.warnings.push(message.clone());
            out.state_errors.push(message);
        }
    }
    let own_pos = out.watermark.as_ref().and_then(|w| axis.pos(w));

    // Evaluate every in-selection parent edge.
    let mut evals: Vec<EdgeEval> = Vec::with_capacity(in_edges.len());
    let mut caps: Vec<i64> = Vec::new();
    for e in &in_edges {
        let parent = graph.node(&e.parent).expect("edges join graph nodes");
        let unreachable = |what: &str, err: crate::state::StateError| {
            format!("cannot read {what} of {}: {err}", label(e))
        };
        let pwm = match state.watermark(&e.parent).await {
            Ok(w) => w,
            Err(err) => {
                return out.set(Action::UpstreamFailed, unreachable("the latest data", err));
            }
        };
        let cursor = match state.cursor(&e.state_instance, &e.parent, pipe_ref).await {
            Ok(c) => c,
            Err(err) => {
                return out.set(
                    Action::UpstreamFailed,
                    unreachable("what this pipe last read", err),
                );
            }
        }
        .filter(|cursor| cursor.role == e.options.role);
        let mapped_wm = pwm
            .as_ref()
            .and_then(|w| map_watermark(w, &parent.axis, axis, &e.options));
        if let Some(c) = mapped_wm {
            caps.push(if options.inclusive_cap {
                c.saturating_add(cap_unit(axis))
            } else {
                c
            });
        }
        let mut eval = EdgeEval {
            label: label(e),
            lookup: e.options.role == EdgeRole::Lookup,
            signal: Signal::Quiet,
            dirty: Vec::new(),
            parent_watermark: pwm,
            previous_watermark: None,
            watermark_advanced: false,
            no_cursor: false,
        };
        let seq = match cursor {
            None => {
                eval.no_cursor = true;
                // The parent's unconsumed ledger entries (including those it wrote earlier in
                // this run) say what changed, exactly as they would with a cursor: late rows
                // inside the child's synced range do not move the parent's watermark. Only a
                // parent with no entries at all falls back to comparing watermarks.
                let entries = match state.ledger_after(&e.state_instance, &e.parent, 0).await {
                    Ok(entries) => entries,
                    Err(err) => {
                        return out.set(Action::UpstreamFailed, unreachable("the changes", err));
                    }
                };
                let advanced = if eval.lookup
                    || parent.axis.kind == AxisKind::None
                    || axis.kind == AxisKind::None
                {
                    true
                } else {
                    match (mapped_wm, own_pos) {
                        (None, _) => false,
                        (Some(_), None) => true,
                        (Some(p), Some(o)) => p > o,
                    }
                };
                if let Some(last) = entries.last() {
                    eval.watermark_advanced = advanced;
                    eval.signal = Signal::Dirty {
                        count: entries.len(),
                    };
                    let dirty = dirty_intervals(&entries, &parent.axis);
                    eval.dirty = mapped_changes(&dirty, &parent.axis, axis, &e.options);
                    last.seq
                } else {
                    eval.signal = Signal::NoHistory { advanced };
                    0
                }
            }
            Some(c) => {
                eval.previous_watermark = c.parent_watermark_at_cursor;
                eval.watermark_advanced = advanced_since(
                    c.parent_watermark_at_cursor.as_ref(),
                    eval.parent_watermark.as_ref(),
                    &parent.axis,
                );
                let entries = match state
                    .ledger_after(&e.state_instance, &e.parent, c.seq)
                    .await
                {
                    Ok(entries) => entries,
                    Err(err) => {
                        return out.set(Action::UpstreamFailed, unreachable("the changes", err));
                    }
                };
                if let Some(last) = entries.last() {
                    eval.signal = Signal::Dirty {
                        count: entries.len(),
                    };
                    let dirty = dirty_intervals(&entries, &parent.axis);
                    eval.dirty = mapped_changes(&dirty, &parent.axis, axis, &e.options);
                    last.seq.max(c.seq)
                } else {
                    if eval.watermark_advanced {
                        eval.signal = Signal::Advanced;
                    }
                    c.seq
                }
            }
        };
        if eval.lookup && (matches!(eval.signal, Signal::Dirty { .. }) || eval.advanced()) {
            // A declared lookup window can bound known changes without imposing a watermark
            // cap. Cold cursors and advances without dirty extents still require full coverage.
            let known_window = (e.options.lookback.is_some() || e.options.lookahead.is_some())
                && !eval.no_cursor
                && matches!(eval.signal, Signal::Dirty { .. })
                && !eval.dirty.is_empty();
            if !known_window {
                eval.dirty = vec![Interval::full()];
            }
        }
        out.consumes.push(crate::plan::Consumption {
            parent_ref: e.parent.clone(),
            child_ref: pipe_ref.clone(),
            state_instance: e.state_instance.clone(),
            seq,
            parent_watermark: eval.parent_watermark,
            role: e.options.role,
        });
        evals.push(eval);
    }
    let cap = caps.into_iter().min();

    // Definition-change handling (ADR 0013):
    // - By default (`flush.mode` unset and `auto_flush == false`), sync forward with a warning.
    // - Opted-in `flush.mode` (`clear` / `upsert`) or `auto_flush` enforces consent and locks.
    // - `--skip-flush` dismisses the definition diff without flushing.
    if definition_changed(
        out.stored_definition_hash.as_deref(),
        node.pipe.raw_parameters(),
    ) {
        out.definition_changed = true;
        let flush_cfg = match node.pipe.flush_config() {
            Ok(cfg) => cfg,
            Err(err) => {
                out.consumes.clear();
                return out.set(Action::FlushPending, err.to_string());
            }
        };
        if options.skip_flush {
            out.warnings.push(
                "its definition changed: accepted new definition (--skip-flush) without flushing"
                    .to_string(),
            );
        } else if options.begin.is_some() || options.end.is_some() {
            out.warnings.push(
                "its definition changed: bounded sync accepts the new definition without flushing"
                    .to_string(),
            );
        } else if flush_cfg.mode.is_none() && !options.auto_flush {
            out.warnings.push(
                "its definition changed: syncing forward with the new definition without resyncing \
                 history; run `mrsm verify pipes` or `mrsm flush pipes` if historical rows need \
                 updating"
                    .to_string(),
            );
        } else {
            let cap_iv = if in_edges.is_empty() {
                Interval::full()
            } else {
                Interval::new(None, cap)
            };
            let what = "its definition changed (SQL, fetch or columns)";
            if flush_cfg.mode == Some(FlushMode::Upsert) {
                if !node.pipe.upsert() {
                    out.consumes.clear();
                    return out.set(
                        Action::FlushPending,
                        "flush.mode 'upsert' requires upsert: true",
                    );
                }
                if let Some(reason) =
                    locked_reason(&node.pipe, &locks, LockOp::Sync, &format!("{what}, but "))
                {
                    out.consumes.clear();
                    return out.set(Action::Locked, reason);
                }
                if options.yes || options.auto_flush {
                    out.bounds = Some(to_bounds(axis, &cap_iv));
                    out.clear = false;
                    out.ranges = vec![to_span(axis, &cap_iv)];
                    out.chunks = historical_chunks(
                        axis,
                        pipe_ref,
                        &[cap_iv],
                        own_pos,
                        options.max_chunks,
                        state,
                        &mut out.warnings,
                    )
                    .await;
                    return out.set(
                        Action::Backfill,
                        format!(
                            "{what}: replays the full range using UPSERTs, retaining stored rows"
                        ),
                    );
                }
                out.consumes.clear();
                return out.set(
                    Action::FlushPending,
                    format!(
                        "{what}: not synced until the UPSERT flush is approved (--yes or \
                         system.engine.flush.auto), or pass --skip-flush to accept the new \
                         definition; pipes downstream use its current data"
                    ),
                );
            }

            // Clearing flush (`flush.mode == clear` or `system.engine.flush.auto == true`).
            if let Some(reason) =
                locked_reason(&node.pipe, &locks, LockOp::Flush, &format!("{what}, but "))
            {
                out.consumes.clear();
                return out.set(Action::Locked, reason);
            }
            let swap = node.pipe.flush_swap(options.flush_swap);
            let how = if swap {
                "flushes into a shadow table and swaps it into place"
            } else {
                "clears its table and syncs everything again"
            };
            if options.auto_flush
                || (options.yes && (flush_cfg.mode == Some(FlushMode::Clear) || options.foreground))
            {
                out.bounds = Some(to_bounds(axis, &cap_iv));
                out.clear = true;
                return out.set(Action::Flush, format!("{what}: {how}"));
            }
            if options.interactive && options.foreground {
                out.bounds = Some(to_bounds(axis, &cap_iv));
                out.clear = true;
                out.requires_confirmation = true;
                return out.set(Action::Flush, format!("{what}: {how} {CONFIRM}"));
            }
            out.consumes.clear();
            return out.set(
                Action::FlushPending,
                format!(
                    "{what}: not synced until the flush is approved (--yes, \
                     system.engine.flush.auto, or flush.mode: 'clear'), or pass --skip-flush to \
                     accept the new definition; pipes downstream use its current data"
                ),
            );
        }
    }

    let independent_source = !in_edges.is_empty()
        && in_edges
            .iter()
            .all(|edge| edge.options.role == EdgeRole::Lookup)
        && evals
            .iter()
            .all(|eval| !matches!(eval.signal, Signal::Dirty { .. }) && !eval.advanced());
    if in_edges.is_empty() || independent_source {
        out.bounds = Some(user_v4);
        let what = if options.begin.is_some() || options.end.is_some() {
            "syncs the requested range"
        } else {
            "syncs from its last sync, minus the backtrack window"
        };
        let inputs = if independent_source {
            "only lookup inputs in this run"
        } else {
            "no parents in this run"
        };
        return out.set(Action::Root, format!("{inputs}: {what}"));
    }

    let any_entries = evals
        .iter()
        .any(|e| matches!(e.signal, Signal::Dirty { .. }) || (e.lookup && e.advanced()));
    let any_advanced = evals.iter().any(EdgeEval::advanced);
    let describe = |evals: &[EdgeEval], pick: &dyn Fn(&EdgeEval) -> bool| -> String {
        evals
            .iter()
            .filter(|e| pick(e))
            .map(EdgeEval::describe)
            .collect::<Vec<_>>()
            .join("; ")
    };
    let changed = |e: &EdgeEval| matches!(e.signal, Signal::Dirty { .. }) || e.advanced();
    let quiet_reason = || format!("up to date: {}", describe(&evals, &|_| true));

    if axis.kind == AxisKind::None {
        if !any_entries && !any_advanced {
            out.consumes.clear();
            return out.set(Action::Skip, quiet_reason());
        }
        out.bounds = Some(Bounds {
            begin: Begin::Unbounded,
            end: None,
        });
        let action = if any_entries {
            out.ranges = vec![Span {
                begin: None,
                end: None,
            }];
            Action::Backfill
        } else {
            Action::Incremental
        };
        return out.set(
            action,
            format!(
                "{}; it has no datetime column, so all rows sync again (unchanged rows are skipped)",
                describe(&evals, &changed)
            ),
        );
    }

    let dirty = union(evals.iter().flat_map(|e| e.dirty.iter().copied()));
    if dirty.is_empty() && !any_advanced {
        out.consumes.clear();
        return out.set(Action::Skip, quiet_reason());
    }

    let tail_begin = own_pos.map(|p| p.saturating_sub(axis.backtrack));
    let user = Interval::new(
        options.begin.as_ref().and_then(|b| axis.pos(b)),
        options.end.as_ref().and_then(|b| axis.pos(b)),
    );
    for (name, b) in [("begin", &options.begin), ("end", &options.end)] {
        if let Some(b) = b
            && axis.pos(b).is_none()
        {
            out.warnings.push(format!(
                "the requested {name} {} is not the kind of value its datetime column holds; ignored",
                fmt_bound(b)
            ));
        }
    }
    let cap_iv = Interval::new(None, cap);
    let historical =
        tail_begin.is_some_and(|t| dirty.iter().any(|iv| iv.begin.is_none_or(|b| b < t)));

    if !historical {
        let iv = Interval::new(tail_begin, cap).intersect(&user);
        if iv.is_empty() {
            out.consumes.clear();
            return out.set(
                Action::Skip,
                format!(
                    "{}, but it already has its parents' data or the new rows are outside the \
                     requested range",
                    describe(&evals, &changed)
                ),
            );
        }
        out.bounds = Some(to_bounds(axis, &iv));
        out.chunks = chunks_for(axis, &[iv], options.max_chunks, &mut out.warnings, None);
        let from = if tail_begin.is_some() {
            "syncs from its last sync, minus the backtrack window,"
        } else {
            // A pipe that has not synced yet has no last sync to start from.
            "syncs everything"
        };
        return out.set(
            Action::Incremental,
            format!(
                "{}; {from} up to its parents' latest data",
                describe(&evals, &changed)
            ),
        );
    }

    let mut ranges: Vec<Interval> = dirty
        .iter()
        .map(|iv| iv.widen_to_grid(axis.chunk))
        .collect();
    if any_advanced {
        ranges.push(Interval::new(tail_begin, None));
    }
    let ranges: Vec<Interval> = union(
        ranges
            .into_iter()
            .map(|iv| iv.intersect(&cap_iv).intersect(&user)),
    );
    if ranges.is_empty() {
        out.consumes.clear();
        return out.set(
            Action::Skip,
            format!(
                "{}, but the changed rows are past its parents' latest data or outside the \
                 requested range",
                describe(&evals, &changed)
            ),
        );
    }
    let hull = Interval::new(ranges[0].begin, ranges[ranges.len() - 1].end);
    out.bounds = Some(to_bounds(axis, &hull));
    out.ranges = ranges.iter().map(|iv| to_span(axis, iv)).collect();
    out.chunks = historical_chunks(
        axis,
        pipe_ref,
        &ranges,
        own_pos,
        options.max_chunks,
        state,
        &mut out.warnings,
    )
    .await;
    let tail = tail_begin
        .and_then(|t| axis.bound(t))
        .map_or("None".to_string(), |b| fmt_bound(&b));
    out.set(
        Action::Backfill,
        format!(
            "{}; re-syncs the changed ranges, which start before {tail}",
            describe(&evals, &changed)
        ),
    )
}

/// The plan as the executor is expected to run it (`mrsm plan pipes`).
///
/// The static [`plan`] shows a provisional node as the state is *now*, but the executor re-plans
/// it with [`plan_node`] once its parents finish, against the ledger entries their syncs wrote.
/// Those entries preserve the changed rows' extents within each grid cell. A new tail does
/// not imply a historical backfill simply because its grid cell starts before the tail.
///
/// This re-plans every provisional node in order, as the executor would, assuming that each
/// node that runs before it writes new rows from its watermark on: one ledger entry from the
/// watermark, open-ended (the full range for a `flush`, a node without a
/// watermark or without a datetime axis). The parents' watermarks stay as they are now, so an
/// expected window ends at the parents' current watermarks; the executor caps it at their new
/// ones. Expected nodes keep `provisional` (what the parents really write decides).
pub async fn expected<S: StateSource>(
    graph: &Graph,
    sub: &Subgraph,
    plan: &Plan,
    state: &S,
    options: &PlanOptions,
) -> Plan {
    let predicted = PredictedState {
        inner: state,
        writes: std::sync::Mutex::new(HashMap::new()),
    };
    let mut parents: HashMap<PipeRef, ParentState> = HashMap::new();
    let mut nodes = Vec::with_capacity(plan.nodes.len());
    for planned in &plan.nodes {
        let node = if planned.provisional {
            let mut node =
                plan_node(graph, sub, &planned.pipe_ref, &parents, &predicted, options).await;
            node.provisional = true;
            let running = sub
                .parent_edges(&planned.pipe_ref)
                .any(|e| parents.get(&e.parent) == Some(&ParentState::Succeeded));
            node.reason = if running {
                format!("if its parents sync new rows: {}", node.reason)
            } else {
                format!("no parent is expected to sync: {}", node.reason)
            };
            node
        } else {
            planned.clone()
        };
        let as_parent = if node.action.runs() {
            if let Some(graph_node) = graph.node(&node.pipe_ref) {
                predicted.write(&node, &graph_node.axis);
            }
            ParentState::Succeeded
        } else if node.action == Action::UpstreamFailed {
            ParentState::Failed
        } else {
            ParentState::Idle
        };
        parents.insert(node.pipe_ref.clone(), as_parent);
        nodes.push(node);
    }
    Plan {
        nodes,
        edges: plan.edges.clone(),
        flat: plan.flat,
        warnings: plan.warnings.clone(),
    }
}

/// The `(begin, end)` an expected run dirties.
type Written = (Option<Bound>, Option<Bound>);

/// A [`StateSource`] with one more ledger entry for every node expected to run ([`expected`]).
struct PredictedState<'a, S> {
    inner: &'a S,
    /// The interval each expected run dirties, by node.
    writes: std::sync::Mutex<HashMap<PipeRef, Written>>,
}

impl<S> PredictedState<'_, S> {
    fn write(&self, node: &PlannedNode, axis: &Axis) {
        let from = match (node.action, axis.kind) {
            (Action::Flush, _) | (_, AxisKind::None) => None,
            _ => node.watermark,
        };
        self.writes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(node.pipe_ref.clone(), (from, None));
    }

    fn written(&self, node: &PipeRef) -> Option<Written> {
        self.writes
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .get(node)
            .copied()
    }
}

impl<S: StateSource> StateSource for PredictedState<'_, S> {
    async fn oldest_watermark(
        &self,
        node: &PipeRef,
    ) -> Result<Option<Bound>, crate::state::StateError> {
        self.inner.oldest_watermark(node).await
    }

    async fn watermark(&self, node: &PipeRef) -> Result<Option<Bound>, crate::state::StateError> {
        self.inner.watermark(node).await
    }

    async fn definition_hash(
        &self,
        node: &PipeRef,
    ) -> Result<Option<String>, crate::state::StateError> {
        self.inner.definition_hash(node).await
    }

    async fn cursor(
        &self,
        state_instance: &str,
        parent: &PipeRef,
        child: &PipeRef,
    ) -> Result<Option<crate::ledger::EdgeCursor>, crate::state::StateError> {
        self.inner.cursor(state_instance, parent, child).await
    }

    async fn ledger_after(
        &self,
        state_instance: &str,
        parent: &PipeRef,
        after_seq: i64,
    ) -> Result<Vec<crate::ledger::LedgerEntry>, crate::state::StateError> {
        let mut entries = self
            .inner
            .ledger_after(state_instance, parent, after_seq)
            .await?;
        if let Some((begin, end)) = self.written(parent) {
            let latest = self.inner.latest_seq(state_instance, parent).await?;
            let seq = latest
                .unwrap_or(0)
                .max(entries.last().map_or(0, |e| e.seq))
                .saturating_add(1);
            if seq > after_seq {
                entries.push(crate::ledger::LedgerEntry {
                    pipe_ref: parent.clone(),
                    seq,
                    begin,
                    end,
                    created: crate::state::epoch(),
                });
            }
        }
        Ok(entries)
    }

    async fn latest_seq(
        &self,
        state_instance: &str,
        parent: &PipeRef,
    ) -> Result<Option<i64>, crate::state::StateError> {
        let latest = self.inner.latest_seq(state_instance, parent).await?;
        Ok(match self.written(parent) {
            Some(_) => Some(latest.unwrap_or(0).saturating_add(1)),
            None => latest,
        })
    }
}

#[cfg(test)]
mod tests;
