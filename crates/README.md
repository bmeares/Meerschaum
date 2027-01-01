# Meerschaum v5 Rust workspace

The design is `docs/design/v5.0.0.md`. Read it before touching a crate. The crate map is §4.1; the
port table with line counts per Python area is §6.1; the compatibility contract (release gate) is §11.

## Conventions

Work inside your crate's directory; crate-private dependencies go in its own `Cargo.toml`. Every
other rule (checks, compatibility and `// PARITY:`, `unsafe`, private names) is in
[`CODING_STANDARDS.md`](../CODING_STANDARDS.md); build isolation and parity fixtures are in
[`CLAUDE.md`](../CLAUDE.md).

## Crate layering

Dependencies point down only: a crate depends only on crates of a lower layer. No cycles;
`meerschaum-core` is a leaf. `scripts/check_architecture.py` (rule `crate-layering`, run by CI's
`guardrails` job) fails when the table below differs from the crates' `Cargo.toml` files (normal and
build dependencies, optional ones included; dev-dependencies are not edges) or when an edge points to
the same or a higher layer. Inspect one crate with `cargo tree -p <crate> -e normal --depth 1`.

```
  8  meerschaum (front crate), py   the published re-exports + `mrsm` binary; the PyO3 extension
  7  cli                            the CLI library (actions, shell, `start api`, jobs backend)
  6  web                            webterm, job-log stream, native plugin pages
  5  c-valkey, engine, server       Valkey instance; Syncing Engine; axum API + MCP
  4  c-sql, c-api, plugin, worker   SQL instance; API client; native plugin SDK; Python worker pool
  3  connector                      Connector / InstanceConnector traits
  2  kernel, jobs, compose          Arrow/Polars frames; daemon supervision; compose model
  1  core                           Pipe, config, templates, shared Python-behavior helpers
```

`c-*` = `meerschaum-connector-sql` / `-valkey` / `-api`. The console itself is the Dash app of the
Python package (D21).

| Crate | Layer | Normal workspace dependencies | Notes |
|---|---|---|---|
| `meerschaum` | 8 | cli, connector, connector-api, connector-sql, connector-valkey, core, engine, kernel, plugin, server | all but core, kernel and connector are optional (features); `cli` (default) only for the `mrsm` binary (`crates/meerschaum/src/main.rs`; the library surface never touches it) |
| `meerschaum-py` | 8 | cli, compose, connector, connector-api, connector-sql, connector-valkey, core, engine, jobs, kernel, plugin, server, worker | not published |
| `meerschaum-cli` | 7 | compose, connector, connector-api, connector-sql, connector-valkey, core, engine, jobs, kernel, plugin, server, web, worker | |
| `meerschaum-web` | 6 | connector, connector-valkey, core, kernel, server | |
| `meerschaum-connector-valkey` | 5 | connector, connector-api, core, kernel | connector-api for its wire helpers only (no default features) |
| `meerschaum-engine` | 5 | connector, core, kernel, worker | worker: Python sync hooks and callbacks; dev: connector-sql, connector-valkey |
| `meerschaum-server` | 5 | connector, connector-api, core, jobs, kernel | jobs: the webterm's guardian and job supervisor helpers; the jobs routes' backend is injected by the CLI |
| `meerschaum-connector-sql` | 4 | connector, core, kernel | |
| `meerschaum-connector-api` | 4 | connector, core, kernel | |
| `meerschaum-plugin` | 4 | connector, core, kernel | |
| `meerschaum-worker` | 4 | connector, core, kernel | dev: connector-sql |
| `meerschaum-connector` | 3 | core, kernel | |
| `meerschaum-kernel` | 2 | core | |
| `meerschaum-jobs` | 2 | core | `daemon/launch.rs` starts the supervisor, `supervisor/unix.rs` runs it |
| `meerschaum-compose` | 2 | core | |
| `meerschaum-core` | 1 | none | |

Shared Python-behavior helpers (`pyfmt`, `Value`, dtype vocabulary, `shlex`) belong in `meerschaum-core`.
Both config datetime representations and YAML offset errors use
[`pyfmt::timedelta_repr`](meerschaum-core/src/pyfmt.rs). Report duplicate helpers as bugs.

### Reading engine state and Python inputs

- `connector::engine_state` matches pipeline names in run IDs and reads strings and numbers
  from engine rows. `connector::pipe_ops::map_of` builds parameter maps.
- `engine::graph::indexed_edges` walks the incoming or outgoing edges of a graph or selection.
- In `meerschaum-engine/src/executor/`, `queue.rs` schedules attempts, `attempt.rs` holds the lease,
  `completion.rs` handles outcomes and `history.rs` saves the run.
- In `meerschaum-py`, `facade::process_session` builds a new session after a fork.
  `pipe_bridge` reads context, compares parameters and deletes users and plugins for the SQL
  and API connectors.
  `pandas_bridge` converts dtype maps and read hints. `convert` reads Python timedeltas.

### Job executors: client injection (`jobs -> api` is not an edge)

`meerschaum-jobs` stays on `meerschaum-core` only, yet it has three executors. The `api:<label>` and
`systemd` executors reach the outside world through traits the jobs crate owns, and the host injects the
implementations through `JobsContext`:

| Executor | Trait (in `meerschaum-jobs`) | Implemented by | Installed with |
|---|---|---|---|
| `api:<label>` | `remote::RemoteJobs` (a *blocking* client of one endpoint, every read fallible) and `remote::RemoteJobsResolver` (keys -> shared client) | `meerschaum-cli` (`native/remote_jobs.rs`) over `meerschaum_connector_api::APIConnector`, blocking on the `Session`'s one Tokio runtime | `JobsContext::with_remote` |
| `systemd` | `runner::ProcessRunner` (`systemctl --user`, process state) | `runner::SystemRunner` (real); `runner::FakeSystemctl` (tests) | `JobsContext::with_process_runner` |

A context without a resolver answers every remote operation with an explicit error, and a failed remote
read is never "no jobs": decisions (listing, ownership, replacement) use the executor's `try_*` methods.
The wire protocol lives only in `meerschaum-connector-api` (`client/jobs.rs`, including the strict `try_*` reads);
the server side of the same routes is `meerschaum-server`'s `JobsBackend`, implemented over the local
executors in `meerschaum-cli` (`jobs_backend.rs`). Hosts other than the CLI (the Python extension) install
their own resolver or none.

### Validation and credentials

- `core::sha256` hashes bytes and checks lowercase digests. `core::users::random_hex_token`
  generates passwords and tokens. `core::protected::attributes_mark_protected` reads API and
  Valkey attributes.
- `core::team_scope::create_private_dir` creates directories that only their owner can open.
  It also recovers from a root-owned folder left by Docker. The web terminal uses
  `create_private_dir_once`, which leaves existing paths in place.
- `core::connect::describe_seconds` formats timeouts and retries. `core::access::lock_list`
  formats lock names.
- `server::identifier` checks ASCII names. `server::execute_policy::normalize` prepares words
  for separate policy and access checks. `web::grafana::publishing` owns Grafana organization
  requests through `GrafanaClient::admin`.

### The config registry (`meerschaum_core::config`)

`ConfigState` owns every config rule (file selection, YAML/JSON read and write, defaults, `MRSM{}` substitution and
restoration, `MRSM_CONFIG` / `MRSM_PATCH` / `MRSM_<TYPE>_<LABEL>`, backups, `sync_files`) over the lossless
`ConfigValue`; `Config` is the lock-wrapped registry the binary and the server use (JSON-like `get`/`get_with`). The
Python extension (`meerschaum-py/src/config_api.rs`) owns the one live `dict` (`meerschaum.config.config`) because
Python code mutates the dictionaries `get_config` returns; each call loads the keys it needs into a throwaway
`ConfigState`, runs the rule, and writes back only the changed top-level keys. Never add a second config store.

### CLI planning and action inputs

- `cli/src/executor/client/scoped_state.rs` bounds and rechecks engine reads. Metadata and job
  scopes supply authorization and watermark rules. `executor::jobs::Record::matches_binding`
  checks callback identity for both commit paths.
- `cli/src/actions.rs` owns reserved action names. `native/mod.rs` reads argument values and action
  words, `native/terminal.rs` drains process output and `upgrade_postgres/stackcfg.rs` splits volumes.
- `core::pipe::matches_keys` compares pipe identities for compose and plugin leases.
  `engine::stream::StreamKwargs` holds subscription arguments for both plugin registries.
  `connector::windows::verification_end` advances the newest bound for CLI and Python verification.

### SQL column types

Reflection, transaction-bound sync and in-place sync use
[`instance::reflect::type_rows`](meerschaum-connector-sql/src/instance/reflect.rs)
to decode rows from `get_table_cols_types_query`. Each caller runs the query on its own
connection or transaction.

## Publishing (crates.io)

Every crate except `meerschaum-py` (`publish = false`: the PyO3 extension ships in the `meerschaum`
PyPI wheel, not on crates.io) is published, in lockstep at the workspace version.

- **`meerschaum` is the front crate** (`crates/meerschaum`, the Polars model): thin `pub use` of the
  curated surface plus cargo features (`sql` default, `valkey`, `api`, `engine`, `server`, `plugin`,
  `full`, `oracle`; DuckDB is part of `sql`: its library is loaded at run time). It holds no logic; its `lib.rs` says which items are semver-stable.
  Every other `meerschaum-*` crate is internal and says so in its `lib.rs` and README (`meerschaum-plugin`,
  the native plugin SDK, is the one other public crate).
- **Versions.** Cargo and PEP 440 both use `5.0.0` for the final release. For prereleases (use the dot form: Cargo sorts `rc.10` after
  `rc.2` but `rc10` before `rc2`). Internal dependencies are `version = "=<ver>"` plus `path` in the root
  `[workspace.dependencies]`; `scripts/check_packaging.py` checks the lockstep and the publish metadata.
- **Package contents** are an explicit `include` per crate (`src/**`, the assets the crate embeds with
  `include_str!`/`include_bytes!`, the README); no tests, fixtures or benches are shipped.
  `scripts/rust/ci.sh package` (CI job `package`) packages the workspace and checks that and the sizes.
- **`scripts/rust/ci.sh publish-dry-run` mutates shared state.** It builds into the shared `target/`
  (the temporary registry `target/package/tmp-registry` and compiled units of the `meerschaum-*` crates)
  and extracts the overlay crates into `$CARGO_HOME/registry/src/-<hash>/`. Registry crates are fingerprinted
  by name and version only, so the step first deletes the previous run's overlay registry, its extracted
  sources and its compiled units, then rebuilds all 15 crates (tens of minutes). Run it when nothing else is
  building in the tree.
- **Publish from Linux or macOS.** `crates/<crate>/LICENSE` and `NOTICE` are symlinks to the root files; a
  checkout without symlink support (Windows by default) would package the link text instead of the license.
  `scripts/rust/check_packages.py` (run by `ci.sh package`) only checks that the files exist in the archive.
- **`ci.sh frontcrate`** (CI job `frontcrate`) compiles `meerschaum` with no default features, with each of
  `sql valkey api engine server plugin` alone, and tests it with `full`: the workspace only builds the
  features together.
- **The sqlx `[patch]` in the root `Cargo.toml` is ignored by crates.io**: published SQL connectors build
  against plain sqlx 0.9.x until 0.9.1 ships (5.0.0 does not wait for it). The real `cargo publish` is run by the maintainer, never by CI,
  and never without the maintainer's explicit authorization.
- **The publish command** is `cargo publish --workspace --exclude meerschaum-py --locked`: it publishes the 15
  crates in dependency order and waits for the index between them (`meerschaum-py` is `publish = false`).
  `scripts/release.py publish` runs it, and the release candidate has run `ci.sh package` and `ci.sh publish-dry-run` before. A published version can
  only be yanked (`cargo yank --version <v> <crate>`), never replaced, so a fix is a new lockstep version.
- **Order, for recovery after a partial failure** (publish the missing crates one by one with `cargo publish -p
  <crate> --locked`; crates of one level are independent except for the dev-dependencies noted below): 1 `meerschaum-core`; 2 `meerschaum-kernel`,
  `meerschaum-jobs`, `meerschaum-compose`; 3 `meerschaum-connector`; 4 `meerschaum-connector-sql`,
  `meerschaum-connector-api`, `meerschaum-plugin`, `meerschaum-worker`; 5 `meerschaum-connector-valkey`,
  `meerschaum-engine`, `meerschaum-server`; 6 `meerschaum-web`; 7 `meerschaum-cli`; 8 `meerschaum`.
  Within a level publish `meerschaum-connector-sql` before `meerschaum-worker` (level 4) and
  `meerschaum-connector-valkey` before `meerschaum-engine` (level 5): `-worker`, `-engine` and `-web` dev-depend on
  them and `cargo publish` verifies the dev-dependencies. Recompute with `cargo metadata --no-deps` if a dependency changes.
- **Installing.** `cargo install meerschaum --locked` (Rust 1.95 or newer, the workspace `rust-version`): without `--locked`
  Cargo may resolve newer dependencies than the tested ones (on Windows a newer `aws-lc-sys` than our
  prebuilt-NASM pin). A pre-release is ignored unless `--version 5.1.0-rc.1` is given.
  The full release procedure (PyPI, crates.io, tag, GitHub release, Docker) is
  `.agents/skills/release/SKILL.md`, section "Meerschaum 5.x".
  sqlx 0.9.0 no longer sets `TCP_NODELAY` (upstream #4335, fixed by #4336) and has no API to set it, so
  `crates/meerschaum-connector-sql` prepares small MySQL/MariaDB statements once per connection instead of
  closing them after each use (`Backend::PERSISTENT_STATEMENTS`, 32 cached statements per connection).
  What is left on a crates.io build is one ~40 ms wait for each empty read (zero rows) on MySQL/MariaDB over a
  network, plus statements over 8 KiB or 128 parameters; PostgreSQL is not changed by the mitigation (its
  statements are not closed without a reply). Measured on this repo's test containers (instance suites, 8 test
  threads), connections opened for `instance_sync` / `instance_dtypes` on MySQL: 314 / 493 unmitigated, 46 / 67
  mitigated, 45 / 67 with the `[patch]`; wall time of `instance_dtypes`: 2.0 s, 1.7 s, 1.1 s (MariaDB 3.5 s, 2.0 s,
  0.9 s). 5.0.0 ships on sqlx 0.9.0 (wheels, Docker images and release binaries use the `[patch]`); once sqlx 0.9.1
  is on crates.io, a 5.0.x release deletes the `[patch]` section and keeps or drops the mitigation
  (it is harmless on a fixed sqlx).

## Building

```bash
export PATH="$HOME/.cargo/bin:$PATH"
cargo build                 # whole workspace
cargo test -p meerschaum-core
cargo run -p meerschaum --bin mrsm -- --help    # the standalone `mrsm` (`cargo install meerschaum` builds it)
```

The PyO3 extension (`crates/meerschaum-py`) is built with maturin into `meerschaum/_core`; see
`crates/meerschaum-py/README.md`.
