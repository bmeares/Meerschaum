# Architecture decision records

Decisions that later architecture work builds on rather than reopens. Read the ones that touch
the area you are changing; if a change contradicts one, say so explicitly and why. Format and
when to add one: [`docs/agents/domain.md`](../agents/domain.md). The 5.0 decision log these
summarize is §3 of [`docs/design/v5.0.0.md`](../design/v5.0.0.md).

| ADR | Decision | Source |
|---|---|---|
| [0001](0001-python-reached-only-through-workers-and-hosts.md) | Python is reached from Rust only through workers and hosts | D12 |
| [0002](0002-no-python-core-in-the-package.md) | No Python core in the package; released v4 is the parity oracle | D14 |
| [0003](0003-user-sql-runs-on-the-rust-driver.md) | User SQL from Python runs on the Rust driver on every flavor | D16 |
| [0004](0004-zero-dependency-base-wheel.md) | The base wheel has no runtime dependencies | D20 |
| [0005](0005-job-startup-admission-gate.md) | Jobs start through a per-root admission gate | D23 |
| [0006](0006-runtime-images-and-size-budgets.md) | Runtime image variants and size budgets | D25 |
| [0007](0007-isolated-teams-scoped-processes.md) | Isolated teams run in scoped processes under the server's user | 5.1 teams |
| [0008](0008-main-api-keeps-authority-over-team-executors.md) | The main API keeps all authority; team executors are untrusted and fail closed | 5.1 teams |
| [0009](0009-team-execution-requires-enforced-sandbox.md) | Team execution runs only where the sandbox covers sockets and signals | 5.1 teams |
| [0010](0010-flags-modify-actions.md) | A flag modifies an action; new behavior is a new action | D26 |
| [0011](0011-instance-reservations-extend-everyone.md) | Instance reservations extend Everyone on reserved instances | 5.1 teams |
| [0012](0012-typed-cargo-plugin-sdk.md) | Cargo plugins can exchange typed frames without compiling the host | 5.1.7 plugins |
| [0013](0013-non-destructive-definition-changes-and-flush.md) | Definition changes sync forward by default; flushing is opt-in and atomic | 5.2 engine |
| [0014](0014-atomic-pipe-rename.md) | Atomic pipe rename is an explicit offline single-instance migration | 5.2.1 pipes |
| [0015](0015-team-terminals-request-plugin-installs-in-band.md) | Team terminals request plugin installs (5.2.6: and deletes) in-band; the server acts as the member | 5.2.4 teams |
| [0016](0016-isolated-team-secret-files.md) | Isolated teams own named credential files | 5.2.5 teams |
| [0017](0017-public-grafana-dashboards.md) | Public interactive dashboards use a separate Grafana organization | 5.2.7 dashboards |
| [0018](0018-frozen-compatibility-fixtures.md) | Freeze the v4 compatibility fixtures | D14, §10.2 |
| [0019](0019-code-navigation-priorities.md) | Prioritize code navigation improvements within existing crate boundaries | [#362](https://github.com/bmeares/Meerschaum/issues/362) |
