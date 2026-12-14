//! Top-level core action docstrings, split from `action_docs`.

pub(super) fn docstring(function: &str) -> Option<&'static str> {
    Some(match function {
        "analyze" => {
            r##"
Analyze pipes' target tables to refresh the database planner's statistics.

This does not reclaim disk space; it helps the query planner choose better plans
after large syncs.
"##
        }
        "api" => {
            r##"
Run actions on a Meerschaum API instance, e.g. `api main show pipes`.

Usage:
    `api [commands] {options}`

Examples:
    - `api [start, boot, init]`
        - Start the API server
        - **NOTE:** The command `start api` also starts the server.
    - `api show config`
        - Execute `show config` on the `main` api instance
    - `api main show config`
        - See above

If command is `start`, launch the Meerschaum WebAPI. If command is an api connector label,
    connect to that label. Otherwise connect to `main` api connector.

"##
        }
        "attach" => {
            r##"
Attach to a running job and answer its prompts, or follow its logs.

    Options:
        `attach [jobs, logs]`"##
        }
        "bootstrap" => {
            r##"
Create pipes, connectors, jobs, Pipelines, plugins or teams step by step.

Example:
    `bootstrap pipes`


    Options:
        `bootstrap [connectors, jobs, pipes, plugins, teams]`"##
        }
        "clear" => {
            r##"
Clear pipes' data (keeping their tables), or clear the screen.

Usage:
- clear
    - Clear the screen.
- clear pipes --begin 2022-01-01
    - For all pipes, remove rows newer than or equal to `2022-01-01 00:00:00`.


    Options:
        `clear [cache, pipes]`"##
        }
        "help" => {
            r##"
Show the actions and options of `mrsm`, or the help of an action.

Examples:
    - `help`
    - `help sync pipes`
    - `mrsm sync pipes -h` (the same)
"##
        }
        "compose" => {
            r##"Run a project of pipes and jobs from a compose file (`mrsm-compose.yaml`).

Examples:
    - `compose init`
    - `compose up -d`
    - `compose explain`
    - `compose down`
"##
        }
        "compress" => {
            r##"
Compress pipes' target tables to reduce disk usage.

For TimescaleDB hypertables this enables native compression and installs a
compression policy so future synced chunks are compressed automatically.

    Options:
        `compress [pipes]`"##
        }
        "copy" => {
            r##"
Copy connectors, pipes or Pipelines.

Command:
    `copy {pipes, connectors, pipelines}`

Example:
    `copy pipes`


    Options:
        `copy [connectors, pipes]`"##
        }
        "decompress" => {
            r##"
Decompress pipes' target tables, the inverse of `compress pipes`.

For TimescaleDB hypertables this removes the compression policy and converts compressed
chunks back to row-store so future synced chunks stay uncompressed.

    Options:
        `decompress [pipes]`"##
        }
        "deduplicate" => {
            r##"
Remove duplicate rows from pipes' tables.

The tables are deduplicated chunk by chunk along their datetime axes.

    Options:
        `deduplicate [pipes]`"##
        }
        "delete" => {
            r##"
Delete pipes, Pipelines, jobs, plugins, users, teams, connectors, config or caches.

Command:
    `delete {pipes, pipelines, jobs, plugins, users, teams, connectors, config, cache, venvs}`


    Options:
        `delete [cache, config, connectors, jobs, pipes, plugins, users, venvs]`"##
        }
        "drop" => {
            r##"
Drop pipes' tables (keeping their registrations), or their indices.

    Options:
        `drop [indices, pipes]`"##
        }
        "edit" => {
            r##"
Edit config, pipes, definitions, Pipelines, jobs, plugins, users, teams or tokens.

    Options:
        `edit [config, definition, jobs, pipes, plugins, tokens, users]`"##
        }
        "flush" => {
            r##"
Drop and resync pipes or indices.

    Options:
        `flush [indices, pipes]`"##
        }
        "index" => {
            r##"
Create pipes' indices.

    Options:
        `index [pipes]`"##
        }
        "install" => {
            r##"
Install plugins, Python packages, drivers or shell completions.

Examples:
    - `install plugins noaa`
    - `install packages pandas`
    - `install driver duckdb [--force]`
        - Download DuckDB's shared library (checked against a pinned SHA-256) into
          `<root>/drivers`. DuckDB is not compiled into `mrsm`: without this command the library is
          downloaded on first use, unless `MRSM_NO_AUTO_INSTALL` is set. `MRSM_DUCKDB_LIB` names a
          library to use instead (air-gapped hosts).
    - `install completions`

    Options:
        `install [completions, drivers, packages, plugins, required]`"##
        }
        "login" => {
            r##"
Log into a Meerschaum API instance.
"##
        }
        "os" => {
            r##"
Launch a subprocess and read its output to stdout.
"##
        }
        "partition" => {
            r##"
Repartition pipes' target tables to a new chunk (partition) width.

Only natively range-partitioned pipes are affected — those created on PostgreSQL / PostGIS,
MySQL / MariaDB, or MSSQL with `hypertable: True` — plus TimescaleDB hypertables. Set the new
width with `--chunk-minutes` (defaults to each pipe's `verify.chunk_minutes`, 30 days). On
TimescaleDB this changes the chunk interval for FUTURE chunks (pass `--rewrite` to also rewrite
existing chunks at the new width); on the other flavors the table is rebuilt at the new width
(read, dropped, and re-synced).

Usage:
- partition pipes -m weather --chunk-minutes 10080
    - Rebuild the 'weather' pipes' tables to 7-day partitions.
- partition pipes -i sql:main --chunk-minutes 1440 -y
    - Rebuild all partitioned pipes on `sql:main` to 1-day partitions, skipping the prompt.
- partition pipes -t production
    - Repartition tagged pipes to each one's configured `verify.chunk_minutes`.


    Options:
        `partition [pipes]`"##
        }
        "pause" => {
            r##"
Pause running jobs.

    Options:
        `pause [jobs]`"##
        }
        "python" => {
            r##"
Open a Python interpreter with Meerschaum imported, or run a Python file.
You may pass flags to the Python binary by surrounding each flag with `[]`.

Usage:
    `python {code | file.py [args ...]}`

Examples:
    mrsm python
        Open a REPL with `import meerschaum as mrsm` already run.
    mrsm python script.py arg1 --verbose
        Run `script.py` with the same interpreter, passing `arg1 --verbose` to it.
        Every word after the file name is the script's, as with `python script.py ...`;
        Meerschaum's own flags go before it: `mrsm python --venv myenv script.py`.
    mrsm python -c "print(mrsm.__version__)"
        Run the code and exit.
    mrsm python [-m pip -V]
        Run the interpreter with these flags.

Flags:
    `--nopretty`
    Open a plain Python REPL rather than ptpython.

    `--noask`
    Run the supplied Python code and do not open a REPL.

    `--venv`
    Run the Python interpreter from a virtual environment.
    Will not have Meerschaum imported.

    `--sub-args` (or flags surrounded by `[]`)
    Rather than run Python code, execute the interpreter with the given sub-flags
    (e.g. `mrsm python [-V]`)
"##
        }
        "register" => {
            r##"
Register pipes, connectors, Pipelines, plugins, tokens, users or teams.

Pipes, users and teams reside on instances (`-i`), and plugins reside on repositories (`-r`).

    Options:
        `register [connectors, pipes, plugins, tokens, users]`"##
        }
        "reload" => {
            r##"
Reload plugins and rebuild their cached manifest.

The configuration is read again on every command.
"##
        }
        "restart" => {
            r##"
Restart stopped jobs: the named ones, or those started with `--restart`.

Without names, the jobs started with `--restart` that stopped on their own are restarted.

    Options:
        `restart [daemons, jobs]`"##
        }
        "setup" => {
            r##"
Run plugins' `setup()` functions.

Usage:
    setup plugins noaa

    Options:
        `setup [plugins]`"##
        }
        "sh" => {
            r##"
Execute system commands.
"##
        }
        "show" => {
            r##"Show pipes, data, jobs, logs, config, connectors and more.

Command:
    `show {option}`

Examples:
    - `show pipes`
    - `show data -m weather`
    - `show graph`
        - Print the selected pipes and their dependencies as a DAG
          (accepts `--parents` and `--children`; `--full` lists every child of a
          wide fan-out instead of collapsing it).
    - `show runs [--last N]`
        - List the recorded engine runs, newest first.
    - `show run RUN_ID`
        - Print the Gantt chart of a recorded run.
    - `show drivers`
        - Print the native driver libraries (DuckDB, Oracle client): version, source, path.

    Options:
        `show [actions, arguments, columns, config, connectors, daemons, data, environment, help, jobs, logs, packages, partitions, pipes, plugins, rowcounts, schedules, sizes, tags, targets, tokens, users, venvs, version]`"##
        }
        "sql" => {
            r##"Run a SQL query or open an interactive SQL client.
All positional arguments are optional.

Usage:
    `sql {label} {method} {query / table}`

Options:
    - `sql {label}`
        Launch an interactive CLI. If {label} is omitted, use 'main'.

    - `sql {label} read [query / table]`
        Read a table or query and print the result.

    - `sql {label} exec [query]`
        Execute a query and print the success status.

Examples:
    - `sql`
        Open an interactive CLI for `sql:main`.

    - `sql local`
        Open an interactive CLI for `sql:local`.

    - `sql table`
        Read from `table` on `sql:main`
          (translates to `SELECT * FROM table`).

    - `sql local table`
        Read from `table` on `sql:local`.

    - `sql local read table`
        Read from `table` on `sql:local`.

    - `sql "SELECT * FROM table WHERE id = 1"`
        Execute the above query on `sql:main` and print the results.

    - `sql local exec "INSERT INTO table (id) VALUES (1)"`
        Execute the above query on `sql:local`.
"##
        }
        "stack" => {
            r##"
Run the Meerschaum stack (database, API, Valkey, Grafana) with Docker Compose.
Usage: `stack {command}`

Command: action[0]: default 'up'
    Docker Compose command to run. E.g. 'config' will print Docker Compose configuration
"##
        }
        "start" => {
            r##"
Start subsystems (API server, background job, saved Pipeline, etc.).

    Options:
        `start [api, connectors, daemons, gui, jobs, mcp, pipeline, webterm, worker]`"##
        }
        "stop" => {
            r##"
Stop running jobs, or a saved Pipeline's background jobs.

    Options:
        `stop [daemons, jobs, pipeline]`"##
        }
        "sync" => {
            r##"
Fetch and sync new data into pipes or Pipelines.

Usage:
    - `--loop`
        - Sync indefinitely.
    - `--listen`
        - Keep the process alive after the initial sync pass
          (for subscription-style connectors which sync via callbacks).
    - `--min-seconds 10`
        - Wait 10 seconds between laps.
    - `--async`, `--unblock`
        - Spin up background threads for each pipe.
    - `--parents [N]`, `--children [N]`
        - Also sync the selected pipes' ancestors (or descendants), in dependency order.
    - `--debug`
        - Print verbose messages.

See `mrsm sync pipes -h` for every option.

    Options:
        `sync [pipeline, pipelines, pipes]`"##
        }
        "tag" => {
            r##"
Add or remove pipes' tags.

Example:
    `tag pipes production -c sql:main` (prefix a tag with `_` to remove it)

    Options:
        `tag [pipes]`"##
        }
        "uninstall" => {
            r##"
Uninstall plugins, Python packages, drivers or shell completions.

Examples:
    - `uninstall plugins noaa`
    - `uninstall packages pandas`
    - `uninstall driver duckdb`
        - Remove the downloaded DuckDB library from `<root>/drivers`.
    - `uninstall completions`

    Options:
        `uninstall [completions, drivers, packages, plugins]`"##
        }
        "upgrade" => {
            r##"
Upgrade Meerschaum, plugins, packages or the stack's database.

Command:
    `upgrade {option}`

Example:
    `upgrade meerschaum`

    Options:
        `upgrade [meerschaum, packages, plugins]`"##
        }
        "prune" => {
            r##"
Remove packages that no installed plugin needs from virtual environments.

Command:
    `prune {option}`

Example:
    `prune venvs --dry`

    Options:
        `prune [venvs]`"##
        }
        "vacuum" => {
            r##"
Reclaim disk space in pipes' tables (`VACUUM`).

For PostgreSQL-family tables this runs `VACUUM` (optionally `VACUUM FULL` with `--full`);
other flavors fall back to their respective space-reclaiming mechanisms.

    Options:
        `vacuum [pipes]`"##
        }
        "verify" => {
            r##"
Verify pipes' data, schemas and row counts, or packages, plugins and venvs.

    Options:
        `verify [packages, pipes, plugins, rowcounts, venvs]`"##
        }
        _ => return None,
    })
}
