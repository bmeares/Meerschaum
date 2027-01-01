# 0013. Definition changes sync forward by default; flushing is opt-in and atomic

Status: accepted (5.2). Supersedes [`docs/design/v5.0.0.md`](../design/v5.0.0.md) R12 and §5.3
(`rebuild` semantics). Sources: `crates/meerschaum-engine/src/plan.rs`,
`crates/meerschaum-engine/src/ledger.rs`, `crates/meerschaum-connector-sql/src/instance/`,
`crates/meerschaum-cli/src/native/residual/flush.rs`.

## Context

`v5.0.0.md` **R12** ("`rebuild` clears before re-syncing and never blocks a non-interactive run")
and §5.3 treated any change to a pipe's `columns`, `dtypes`, `fetch`, or `sql` as a clearing
rebuild (`clear_pipe()` over the full range followed by a full resync) whenever `--yes` / `--force`
or `system.engine.auto_rebuild: true` was set.

That design had four failure modes in production:

1. **Unattended data destruction.** Compose jobs append `-f` for v4 job-lifecycle parity (`start
   jobs` prompts), and `--force` intentionally implies `--yes`. Any SQL edit deployed under a
   compose job silently ran an unbounded `DELETE FROM <table> WHERE 1 = 1` without human consent,
   permanently losing historical rows whose upstream source had aged out.
2. **Downtime during resync.** Clearing in place left the live table empty or half-filled until a
   full resync finished, and failed resyncs left the table destroyed.
3. **Hostile to large and non-SQL pipes.** A billion-row pipe or a non-SQL pipe has no cheap or
   well-defined automatic flush; changing a query should not halt ingestion or trigger an
   unrequested full-history replay.
4. **Over-broad definition hashing and split vocabulary.** Including `dtypes` and raw SQL comments/
   whitespace in the definition hash triggered flushes on routine edits, while the engine called the
   operation `rebuild` even though the CLI already called drop/clear-and-resync **`flush`**.

## Decision

1. **Keep data flowing by default.** When a pipe's definition changes and no `flush` mode is
   configured (`system.engine.flush.auto` is `false`), the engine never clears the table, never
   replays full history, and never halts the pipe. It syncs forward incrementally with the new
   definition, logs a prominent warning, and advances the stored definition hash once that sync
   succeeds. Historical repair is triggered explicitly via `mrsm flush pipes`, `mrsm verify pipes`,
   or a bounded `mrsm sync pipes --begin ...`.
2. **Opt-in flushing with nested parameters and strict consent.** Flushing on definition change
   requires explicit opt-in via nested pipe parameters (`flush: { mode: "clear" | "upsert", swap:
   true | false }`, or shorthand `flush: "clear" | "upsert"`) or system config
   (`system.engine.flush: { auto: false, swap: true }`). Legacy `rebuild_mode` and
   `system.engine.auto_rebuild` remain accepted as aliases. `--force` continues to imply `--yes`,
   but in a background/job/non-interactive context it never consents to clearing a pipe whose
   `flush.mode` is unset.
3. **Unify on `flush` terminology.** `flush` replaces `rebuild` across Rust types (`Action::Flush`,
   `Action::FlushPending`, `NodeStatus::FlushPending`, `EventKind::NodeFlushPending`,
   `LockOp::Flush`), CLI output, preflight flags (`--fail-on-flush`), Dash UI labels, and canonical
   JSON wire strings, while deserializing legacy `rebuild*` aliases across stored run history,
   locks, parameters, config, and flags.
4. **`FlushPending` dismissal.** Pipes opted into `flush.mode` (or `system.engine.flush.auto: true`)
   without approval pause in `FlushPending` (collapsing repeated definition edits into one diff).
   `FlushPending` is dismissed by running the flush, running `mrsm verify pipes` or a bounded sync
   (which advances the stored hash on success), choosing `[a]ccept` at an interactive foreground
   prompt, or running `mrsm sync pipes --skip-flush`.
5. **Scheme `v3:` definition hash and in-place schema evolution.** Definition hashing moves to `v3:`
   (upgrade-safe against stored `v1:`/`v2:` hashes): it hashes `columns.{datetime,id,primary}`,
   `fetch`, and comment/whitespace-normalized `sql`, and drops `dtypes`. Explicit `pipe.dtypes`
   changes alter columns directly to the declared DB type in place (failing cleanly on uncastable
   data rather than silently widening to `TEXT`); undeclared columns retain automatic widening.
6. **Atomic shadow-table swap.** Both engine-planned clearing flushes and unbounded
   `mrsm flush pipes` (after an upfront `LockOp::Flush` check) build and fully sync a shadow table
   before atomically swapping it into place on swap-capable SQL flavors (PostgreSQL, PostGIS,
   TimescaleDB, SQLite, MySQL, MariaDB, DuckDB, non-partitioned MSSQL). Sync failures drop the
   shadow table and leave live data intact. Swaps blocked by dependent views or foreign keys refuse
   cleanly unless `flush.swap: false`; inherently non-swappable flavors/instances warn and fall back
   to `clear_pipe` only when clearing was explicitly requested.
7. **Deploy preflight visibility.** `compose explain` runs a read-only engine plan against proposed
   pipe definitions and flags definition changes, planned flushes, and `FlushPending` nodes.
   `compose explain`, `plan pipes`, and `plan pipelines` keep default exit `0` and add
   `--fail-on-flush` (alias `--fail-on-rebuild`) for CI deploy gates.

## Consequences

- Editing a pipe's SQL or `dtypes` in a compose deployment never silently empties a table or stalls
  live ingestion.
- Operators who rely on old R12 automatic clearing must explicitly opt in with
  `flush: { mode: "clear" }` or `system.engine.flush.auto: true`.
- Canonical JSON action/status/event names become `"flush"` / `"flush_pending"` /
  `"node_flush_pending"`; old 5.1.x database records read cleanly via serde aliases, while older
  remote `api:` clients hitting a newer server's `/engine/plan` should upgrade to recognize
  `"flush"`.
