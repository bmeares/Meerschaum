# `meerschaum.api.dash`: the web console

The Plotly Dash console of v4, restored on the v5 façade (design decision D21). The Rust server
(`mrsm start api`) serves the API, `/docs`, `/engine/*` and MCP and proxies `/dash/*` to the
Python API host (`meerschaum/api/host/`), which builds and mounts this package's one Dash app at
`/dash` (`requests_pathname_prefix` `/dash/`). Without the `dash` extra (`pip install
"meerschaum[dash]"`) `/dash` shows a pointer page.

```
api/dash/
├── __init__.py        # build_dash_app(): the one Dash app (built on first use, not on import)
├── pages/             # the layouts: overview (`/dash`), terminal (v4's dashboard; dashboard.py
│                      #   re-exports it), connectors, pipes, jobs, plugins, users, tokens, login,
│                      #   register, password-reset (a `@web_page`), pipelines
├── callbacks/         # the callbacks of those pages; __init__.py registers them on the app;
│                      #   dashboard.py routes pages (`_paths`, `_required_login`, `_pages`)
│   ├── terminal.py    # action builder, card selection and terminal iframe controls
│   ├── navbar.py      # mobile menu and sign out
│   ├── pipe_cards.py  # card reads, writes and downloads; pipe_editors.py switches formats and counts rows
│   ├── pipeline_cards.py  # card history and commands
│   ├── jobs.py        # job pages and table actions; job_controls.py handles a single job
│   ├── new_job.py     # preview and create a job; job_logs.py follows logs and keeps runs
│   ├── users.py       # Users and Teams tabs and user dialogs; teams.py handles team dialogs
│   ├── pipeline_management.py  # select, save, run, schedule and analyze a Pipeline
│   ├── pipeline_editor.py  # membership and pipe edits in a draft
│   ├── pipeline_actions.py # plan, copy, rename, clear and drop
│   └── custom.py      # registers the plugins' `@dash_plugin` functions and
│                      #   `@web_page` pages (and their assets)
├── callback_group.py  # CallbackGroup: a module's callbacks, declared before there is an app
├── ui.py              # the parts every page is built from: page, header, table, status, empty state
├── components.py      # the top navigation (build_pages_navbar, build_plugin_navbar), icons,
│                      #   buttons, build_cards_grid, alert_from_success_tuple, ...
├── accounts.py        # the card of login, first administrator and Register
├── attention.py       # the Overview's Needs attention: what fails or stalls, why, and Retry
├── overview.py        # the rest of the Overview: the numbers, recent runs, last 24 hours, next runs
├── performance.py     # the Performance page: totals, charts and tables of the recorded syncs
├── quick_search.py    # what Ctrl+K offers a viewer (`GET /dash/_quick-search`, assets/quick_search.js)
├── connector_listing.py  # the Connectors page's rows, secrets masked, and Test connection
├── _connector_masking.py  # redact connector settings, URIs and connection errors
├── pipes.py           # pipe cards, accordion sections and the editors shared with a pipe's page
├── pipes_selectors.py # the Pipes navbar and dropdowns for keys and tags
├── pipes_table.py     # the Pipes table's listing, URL filters, search, sort and pagination
│                      #   (pipes_table_html.py renders the rows)
├── pipes_cache.py     # viewer-specific listings, cached column values and invalidation
├── pipe_stats.py      # row counts, sync times and last sync statuses
├── pipe_jobs.py       # which jobs select a pipe directly or through a Pipeline
├── pipes_bulk.py      # Sync, Verify, Add tag and Remove tag on the selected pipes
├── pipe_detail.py     # a pipe's page: header actions, tabs, Manage dialogs (Copy, Clear, ...)
├── pipe_facts.py      # what that page asks first: registered? has a definition? keeps runs?
├── pipe_data.py       # its Data tab's chart; pipe_rows.py is the table of rows below it
├── pipe_lineage.py    # its Lineage tab: the graph of its parents and children
├── pipe_relations.py  # visible parents and children and the editor for declared relationships
├── new_pipe.py        # New pipe: connectors, flavor-limited Preview, datetime guess, Register
├── keys.py, plugins.py, tokens.py, users.py, connectors.py
├── _user_records.py   # user and team records, visibility and changes
├── jobs.py            # job permissions, snapshots, status and run times
├── job_views.py       # job cards, the Jobs and Runs tables, a job's page and controls
├── job_form.py        # the New job dialog: its command and the schedule's next runs
├── job_logs.py        # the log viewer, and the line that says why a job failed
├── pipeline_canvas.py # a Pipeline's canvas, and its stages as a list for a phone
├── pipeline_runs.py   # a run's state, duration, changes and why it failed
├── execute.py         # console run IDs and what Exec, a pipe's Manage menu and "Follow logs" run
├── engine.py          # the Syncing Engine's graph, runs, Gantt bars and events (pipelines page)
├── _engine_views.py   # graph layouts, Gantt figures, labels and event text
├── run_history.py     # private registry evidence, public records and stopped workers
├── timestamps.py      # pipe and run timestamps, with their original time zones
├── session_store.py   # the session store shared with the Rust server's terminal (5 s cache)
├── sessions.py        # the plugin-facing sessions API: the store, and whether a session may act
├── viewer.py          # who is asking: the Viewer of a session (rights, acting team), Dash-free
├── instances.py       # which instance a page works on: asked for, allowed, or the fallback
├── access.py          # what the viewer may see and do: pipes, Pipelines, jobs, users' rights
├── account_access.py  # fresh viewer and administrator checks for Users and Teams
├── pipeline_access.py # permissions on a Pipeline's definition and members
├── sql_guard.py       # the Rust core's checks of SQL definitions and target tables
├── pipe_writes.py     # every change to a pipe's registration, with those checks
├── pipe_refs.py       # a `pipe_ref`: made, split, labelled and linked
├── teams.py           # the instance's teams: records, members, create / rename / delete
├── team_setup.py      # what a team is created with: storage, grants, Grafana
├── _plugins/          # the Dash-free plugin core: rights (_policy), files (_fs, _archives),
│                      #   source editing (_source), lifecycle (_lifecycle)
│                      #   plugins.py, plugin_sources.py and
│                      #   plugin_publish.py are its pages
├── webterm.py         # the terminal iframe (`/webterm/<session id>`) and its controls
├── _support.py        # stand-ins for the v4 internals v5 deleted (get_job, get_pipe_query, ...)
└── assets/            # served by Dash at /dash/assets/: 00_tokens.css, 01_ui.css and 00_theme.js for
                       #   every page, then a stylesheet and a script per page (jobs.css, jobs.js, ...)
```

- **One look.** Pages are built from `ui.py` (`page()`, `section()`, `filters()`, `field()`, `table()`,
  `cell()`, `row_menu()`, `status()`, `tag()`, `empty_state()`), styled by `assets/01_ui.css` in the tokens of `assets/00_tokens.css`: no
  other file names a color, type size or radius. Every page has one `h1`, its actions at the right of the
  header with the main one last, and no captions.
- **Theme.** System (the default), Light or Dark, chosen in the user menu and kept in the browser
  (`assets/00_theme.js`). `<html data-mrsm-theme>` is the theme shown and `data-mrsm-console` marks the
  console's own pages, which alone get the Bootstrap rules of `01_ui.css`: a plugin's `@web_page` keeps the
  theme it was written for. Plotly figures name colors as tokens (`'token:ok'`) and go through
  `mrsmTheme.figure()` in a clientside callback, which runs again on `mrsm-theme-change`.
- **Navigation.** Every console page starts with `components.build_pages_navbar()`: the logo (the
  Overview), Pipes, Pipelines, Jobs, Connectors, Plugins, Terminal and the plugins' Pages menu, the
  global instance selector (`pages-instance-select`; the Terminal page's is `instance-select`) and
  the user menu (Users, Tokens, Settings, Sign out). Settings (`/dash/settings`, also the v4
  `/dash/password-reset`) holds the password and the theme. Build a fresh one per page (never share a
  component between layouts). The router renders every page inside `console_nav_context()`, and
  rebuilds a module-level layout's navbar per request (`personalize_navbar`), so the navbar knows
  the viewer (Terminal only for users who may use the terminal) and the current page. Built in a
  callback instead, it reads the session cookie and the referrer. A plugin's `@web_page` keeps its
  own layout under `build_plugin_navbar()` (logo and Sign out) unless it passes `navbar=True`.
- **Overview** (`/dash`): Needs attention (`attention.py`: failing and stalled pipes, Pipelines and
  jobs, newest first, those that failed because of another pipe grouped under it, each with its
  error and Retry; Retry N pipes runs one job through `pipes_bulk.run()`, followed by the same interval and
  kept in `overview-retry-all`), then the numbers (first on phones), recent runs, the last 24 hours and the next runs. One callback
  (`callbacks/overview.py`) reads everything in bulk every 30 s and redraws only what changed.
  Links to the Pipes and Jobs pages carry `?status=` (`failing`; `running`, `stalled`, `failing`,
  `paused`, `stopped`).
- **Quick search** (Ctrl+K, Cmd+K, `/` or the navbar's button): a plain route, not a callback, so a
  page holds nothing for it until it is opened. It lists only what the viewer's pages list, with the
  state of failed pipes and of jobs.
- **Connectors** (`/dash/connectors`): never sends a secret to the browser (names containing
  password, secret, token, key, ...; URI credentials; and the secret values wherever they appear). SQLite and DuckDB show their file and
  none of the server settings they inherit. A test's result replaces its button.
- **Jobs** (`/dash/jobs`, `jobs.py`): every callback reads one listing (`get_job_snapshots()`:
  `meerschaum._core.jobs_get_summaries`, one batched `systemctl show` for the `systemd` jobs,
  cached 2 s) instead of each job's getters (a few `systemctl` calls per job and value). The
  table groups the jobs (Failed, Running, Paused, Stopped) with CSS: its rows are subgrids kept in name
  order and placed by their group's class (`assets/jobs.css`), so the refresh
  (`refresh_jobs_table`, every 15 s) moves a job by changing that class and otherwise updates
  only the cells that changed (`no_update` elsewhere). It never rebuilds the table, which would
  close menus and lose selections; a clientside gate skips a tick while a menu of the table is
  open or text in it is selected, and only a job that appeared rebuilds it.
- **A pipe's Data tab** (`pipe_data.py`, `pipe_rows.py`): the table and its CSV share one reader, which
  checks every column and filter and caps the rows; the CSV says when the cap cut it. A drag over the
  chart sets Range, Begin and End from one callback, so the rows are read once; only a drag puts both
  `xaxis.range[0]` and `[1]` in `relayoutData`.
- **Runs** (`pipeline_runs.py`): the runs table and a run's view, shared by a Pipeline's page and a pipe's
  Runs tab. The timeline's names above the bars are annotations: Plotly hides axis times under tick
  labels placed inside the plot. A Lineage state is the last sync's or a newer run's
  (`pipe_lineage._unsynced`).
- **Plugins** (`/dash/plugins`): Installed and Repository. Install packages (administrators only)
  runs `install required <plugin>` through `POST /execute`.
- **Pipes** (`/dash/pipes`). `pages/pipes.py::layout` builds each page per request.
  `callbacks/pipes.py` loads the table's keys, tags and targets from `pipes_table.py`, then
  fills in the rows on screen with statistics from `pipe_stats.py` and jobs from `pipe_jobs.py`.
  `callbacks/pipe_detail.py` handles a pipe's tabs and actions, `callbacks/new_pipe.py` handles
  Preview and Register, and `callbacks/pipe_relations.py` edits parents and children on both
  pipe cards and the Lineage tab. Sync, Verify and the Manage actions run through `POST /execute` and
  stream into the page (`assets/pipes.js`). A store that drives other callbacks has exactly one
  writer: under the app's `MultiplexerTransform`, a write through `allow_duplicate=True` updates
  the store but does not trigger the callbacks listening to it. Three more Dash lessons from these
  pages: the renderer's time grows faster than the number of components one callback returns (100
  table rows of components took seconds to appear, 200 about 20 s), so the table is one
  `dcc.Markdown` of escaped HTML (`ui.esc`, `dccLink` rows, sort buttons through
  `assets/pipes_table.js`); a cycle of callbacks (render, then statistics, then render) runs once per
  chain, so the statistics are asked for from a new chain (`dash_clientside.set_props` after a
  `setTimeout`); and after `history.replaceState`, a `dcc.Location`'s `search` and `href` props
  must be set to the new address, or its next update pushes its old `href` back. The filters
  (`callbacks/pipes_filters.py`) write the address, and follow it after a navigation that stays on the
  table (`mrsm-navigate`, Back). The actions on the selected pipes run as one job (`pipes_bulk.py`):
  only the job's result and the pipes' own records say what was synced.
- **More Dash lessons.** A component without children is falsy: test `is not None`, never `if component`.
  Give a store an explicit empty `data` when a callback compares against it. Rows people type in are
  changed with `dash.Patch`, since returning them again erases what is being typed. `Output` does not
  accept `allow_optional`. `dbc.Input` and `dbc.Select` accept no `aria-*` attributes. `dccLink` inside
  `dcc.Markdown` drops its `className`.
- **Declaring a callback.** A callback module creates `group = CallbackGroup()` and decorates its
  functions with `@group.callback(...)`; it never imports `dash_app`. List a new module in
  `CALLBACK_MODULES` (`callbacks/__init__.py`), or its callbacks do nothing. `build_dash_app()` imports
  `callbacks`, which imports `pages` and the modules that build them, and none of them import back.
- **Layers.** Modules here never import each other in a circle, inside functions either
  (`scripts/check_architecture.py`). What a viewer may do is built upward: `viewer` and
  `connector_listing`, then `instances`, then `access` (with `sql_guard` and `pipe_refs` below it, which
  know no viewer) and `team_setup`, then `engine` and `pipe_writes`. Two modules that need one thing
  share a module below both.

- **One app, v4 paths.** `@dash_plugin` functions receive the console's `dash_app`; `@web_page`
  pages are pages of it at `/dash/<path>`, with the console's navbar. A page returning an HTML string
  (the v5 page contract) is shown in an iframe of the host's `/_pages/<path>?frame=1` document. The
  per-plugin Dash apps of 5.0.0rc1 (`/dash/<plugin>/`) are gone: those URLs redirect to the v4
  paths, and `make_dash_app()` / `get_dash_app()` return the one app.
- **The core ids work as in v4**: `session-store` (`{'session-id': ...}`), `mrsm-location`,
  `dbc-dark-store`, `mrsm-theme-dark` / `mrsm-theme-light`.
- **Run** (v4's Exec). v4 typed the chosen action into the terminal beside it. The terminal is now the Rust
  server's, so Run runs the action as a job through the server (`POST /execute`) and follows its log
  over `GET /logs/<job>/stream`; without a server to call (a bare host) it runs a hidden job itself
  and polls the log. A pipe card's destructive Manage actions (delete, drop, clear) ask first. The builder is a form with one row per flag and a preview of the command, which the server builds
  only for viewers who may run commands (`callbacks/execute.py`).
- **Pipelines** (`/dash/pipelines`), a pipe's **Lineage** tab and the **Parents & Children** tabs
  of a pipe card read the engine through `meerschaum.core.Pipeline`'s bindings (the functions
  behind `/engine/*`).
  `pages/pipelines.py::route` builds each Pipelines page per request: the registry's list,
  `/dash/pipelines/new` (the stepper, `callbacks/pipeline_pages.py`), `/dash/pipelines/explore`
  and `/dash/pipelines/<name>` (header, why the last run failed, Canvas | Runs, Edit mode; `callbacks/pipelines.py` and
  `callbacks/pipeline_management.py`, with drafts in `callbacks/pipeline_editor.py` and the
  Manage actions in `callbacks/pipeline_actions.py`). The registry is the console's global instance: the
  `mrsm-instance` cookie written by either instance selector (`assets/global_instance.js`, read by
  `instances.global_instance_keys`); `?instance=` overrides it. Without a usable one, every page and
  callback uses `connectors.default_instance_keys` (the viewer's team instance, else the API's).
  All labels use `Pipe(...)`.
- **Sessions.** The hosted console always stores sessions in the instance database, matching the
  Rust terminal and log stream even when a Valkey cache is configured.
- **Terminal.** The Terminal page (`/dash/terminal`, v4's dashboard) embeds the terminal beside the
  action builder; `/dash/webterm` and links to `/dash?action=...` open it.
- Removed in 5.0 (importing them raises a `ModuleNotFoundError` naming the replacement,
  `meerschaum/_internal/_removed.py`): `websockets` and `sync`.

Tests: `tests/api_host/` (the host, the console's pieces without a browser) and `tests/console/`
(Playwright against a real `mrsm start api`; opt-in, `MRSM_TEST_CONSOLE=1`).
