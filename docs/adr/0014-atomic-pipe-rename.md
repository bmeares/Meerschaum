# 0014. Atomic pipe rename is an explicit offline single-instance migration

Status: accepted (5.2.1). Sources: `crates/meerschaum-connector/src/traits/rename.rs`,
`crates/meerschaum-connector/src/pipe_ops.rs`, `crates/meerschaum-connector/src/sync_metrics/`,
`crates/meerschaum-connector-sql/src/instance/rename/`, `crates/meerschaum-engine/src/read.rs`,
`crates/meerschaum-server/src/routes/pipes/registration.rs`,
`crates/meerschaum-cli/src/native/manage/rename.rs`, `meerschaum/core/Pipe/_rename.py`.

## Context

Pipe keys (`connector_keys`, `metric_key`, `location_key`) are immutable during normal runtime
execution: syncs, leases, dirty-range ledgers, edge cursors, definition hashes, and caches all
address a Pipe by its `pipe_ref` (`instance|connector|metric|location`). While `Pipeline.rename`
exists for saved Pipelines, single Pipes had no equivalent operation.

Without a supported rename, operators managing large SQL tables or compressed TimescaleDB
hypertables had to either:

1. **Register new keys and resync**, which is slow on multi-million-row tables and permanently
   loses historical rows whose upstream source has aged out.
2. **Hand-edit internal metadata and engine tables** (`mrsm_pipes`, `mrsm_engine_state`,
   `mrsm_engine_ledger`, `mrsm_engine_cursors`, `mrsm_engine_sync_status`,
   `mrsm_engine_sync_corrections`, `mrsm_pipe_leases`), coupling operators to internal schemas
   and risking half-migrated state.

## Decision

1. **Keys remain immutable during normal execution; rename is an explicit offline maintenance
   operation.** `InstanceConnector::rename_pipe` (exposed via `POST /pipes/.../rename`,
   `APIConnector::rename_pipe`, `Pipe.rename(...)`, and `mrsm rename pipe` / `rename pipes`)
   operates within a single Instance only and refuses while a live lease exists in
   `mrsm_pipe_leases` (old or new key) or an unfinished Engine run references the Pipe.
2. **Single-transaction SQL execution with strict preconditions.**
   - On transactional-DDL SQL flavors (PostgreSQL, TimescaleDB, PostGIS, CockroachDB, SQLite,
     GeoPackage), the registration update (`mrsm_pipes`, preserving `pipe_id`), operational
     Engine-state migration, rename-alias recording, and optional in-place
     `ALTER TABLE ... RENAME TO ...` commit in one database transaction under transaction-scoped
     locking (PostgreSQL advisory locks in sorted key order; SQLite `BEGIN IMMEDIATE`).
   - On MySQL and MariaDB, metadata and operational state rename atomically in one transaction
     while physical `--target` renames are refused because MySQL/MariaDB auto-commit DDL.
   - Flavors without single-transaction rename support (MSSQL, DuckDB, Oracle, Citus, Valkey)
     return a clear `NotImplemented` error with no partial fallback.
   - Preconditions refuse temporary Pipes, internal `mrsm:*` source or destination keys, no-op
     renames, destination key or target collisions, protected instances (unless
     `--allow-protected`), `edit_parameters` or `delete` locks, and cross-instance remote-state
     markers (`|remote|*`).
3. **Preserve stored rows without copying.** Keeping the existing `pipe_id` avoids breaking
   registration identity. When `target` is omitted and `parameters.target` was unset,
   `parameters.target` is pinned to the old effective table name so existing rows remain
   accessible. When `target` is provided, `ALTER TABLE ... RENAME TO ...` runs in place,
   preserving TimescaleDB compressed hypertable OIDs, chunks, indexes, constraints, compression
   policies, and grants.
4. **Move operational Engine state in the same transaction; keep completed history immutable.**
   - Operational tables (`mrsm_engine_state`, `mrsm_engine_ledger`, `mrsm_engine_cursors` for
     both `parent_ref` and `child_ref`, `mrsm_engine_sync_status`,
     `mrsm_engine_sync_corrections`, plus expired `mrsm_pipe_leases` cleanup) are updated inside
     the rename transaction so stored definition hashes, dirty ranges, and edge cursors continue
     uninterrupted.
   - Potentially huge or compressed historical tables (`mrsm_engine_runs`, `mrsm_engine_nodes`,
     `mrsm_engine_events`, `mrsm_engine_metrics`) are never rewritten inside the rename
     transaction. Instead, a compact rename-alias entry (`{old_pipe_ref}|alias` with JSON
     `{"to", "pipe_id", "registration_id"}`) is recorded in `mrsm_engine_state` (zero schema
     migration). History and metrics readers attribute past rows through the preserved
     `registration_id` (`pipe_id` + ACL) and acyclic alias resolution, so multi-hop and reverse
     renames keep history while a brand-new Pipe later registered under the old keys never
     inherits prior history.
5. **Report remaining references instead of mutating other objects.** `rename_pipe` never edits
   other Pipes' `parents`, `{{ Pipe() }}` templates, SQL queries, Compose files, or saved
   Pipelines. It scans all registered Pipes and saved Pipelines on the Instance and returns every
   remaining reference in `RenamePipeReport.references` (filtered by visibility for non-admin
   API callers), both in `--dry` / `--dry-run` previews and on real renames.
6. **Future internal state table invariant.** Every future internal operational state table keyed
   by `pipe_ref` (or a pipe-key hash) **must** participate in `SqlConnector::rename_pipe` inside
   the same transaction and report its affected row count in `RenamePipeReport.state_tables`.

## Consequences

- Operators can rename live SQL and compressed TimescaleDB Pipes atomically without resyncing,
  decompressing chunks, or losing Syncing Engine definition hashes, cursors, or historical
  metrics attribution.
- Running the rename in reverse restores the original keys and target while keeping rows synced
  and cursors advanced in the meantime.
- Server (`AppState::pipes`), `APIConnector`, and Python `Pipe` caches are invalidated for both
  old and new keys on non-dry-run success, and `Pipe.rename(...)` mutates the caller's `Pipe`
  object in place.
- Callers must update external references (Compose YAML, downstream `parents`/`{{ Pipe() }}`,
  saved Pipelines, job command lines) listed in `RenamePipeReport.references`.
