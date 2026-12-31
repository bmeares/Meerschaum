# 0019. Priorities for making the codebase easier to navigate

Status: accepted. Source: [issue #362](https://github.com/bmeares/Meerschaum/issues/362).

## Context

Import cycles and duplicated logic make it hard to trace a decision from its callers.
We rank areas by how many places a reader must consult and how easily copies can diverge.

## Decision

1. **Dash initialization and access decisions.** Register callbacks explicitly in their
   current order. Separate connector lookups from viewer and authorization checks.
2. **SQL sync and the Python SQL SDK.** Extract window and key calculations while keeping
   one owner for transactions and cleanup. Route equivalent SDK helpers through Rust.
3. **CLI execution and planning.** Share bounded state reads and rechecks. Preserve job
   watermark rules and keep runtime setup separate from action logic.
4. **Native plugin SDK.** Share dependency-free code with the standalone single-file
   guest while preserving the C ABI.
5. **Large modules and implicit process state.** Start with YAML diagnostics, then separate
   Python package and plugin discovery from installation and registration, and split
   Pipeline records and decoding from workflow lookup.

Begin with small, exact duplicates such as Python timedelta formatting. Keep existing
crate boundaries. Any proposed boundary change needs a separate accepted ADR before code moves.

## Consequences

Keep each pull request to one area, document the shared owner in the project maps and
preserve the [compatibility contract](../design/v5.0.0.md#11-compatibility-contract).
Run the full suite, recount import cycles and oversized files, and lower the corresponding
limits as each list shrinks. Never raise a limit.
