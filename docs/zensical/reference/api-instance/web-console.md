# 🎛️ Web Console

The Web Console is a graphical UI for your [API instance](/reference/api-instance/). Start the server and open [http://localhost:8000](http://localhost:8000):

```bash
pip install 'meerschaum[dash]'
mrsm start api
```

!!! note "Included in `[full]` and Docker"
    The Dash console ships in `meerschaum[dash]`, `meerschaum[full]`, and the `full` Docker image. Standalone Rust installs serve the API, `/docs`, `/engine/*`, MCP, and web terminal without `/dash`. Pass `--no-dash` to disable it.

![The v5 console Overview](../../assets/screenshots/v5-overview.png){ .mrsm-screenshot }

## Navigation

Every console page shares the same top bar:

| Control | What it does |
|---|---|
| **Logo** | Returns to [Overview](#overview). |
| **Core tabs** | **Pipes**, **Pipelines**, **Performance**, **Jobs**, **Connectors**, **Plugins**, and **Terminal** (hidden when unauthorized). |
| **Pages** | Plugin `@web_page` links filtered by allowed plugins; multi-page groups nest cleanly with page counts. |
| **Search** | Finds pipes, Pipelines, jobs, connectors, plugins, pages, and commands. Press **Ctrl+K** (**Cmd+K** on a Mac) anywhere, and type `failing` to list what failed. |
| **Team switcher** | Lets admins and multi-team members preview the console as a specific team (or **Everyone**) without escalating permissions. |
| **Instance** | Switches the active instance across pages (override in the URL with `?instance=sql:other`). |
| **User menu** | **Theme**, **Users & Teams**, **Tokens**, **Settings**, **Grafana**, and **Sign out**. |

The console follows your system's light or dark theme. Choose **System**, **Light**, or **Dark** in the user menu or **Settings** to change it on this browser.

Plugin pages can opt into this bar with `@web_page(..., navbar=True)`—see [Web Pages and Routes](../plugins/web-pages.md).

## Signing in

On an empty instance, the login screen shows **Create admin account** so the first user is an administrator. Self-registration is off by default (`api:permissions:registration:users: false`).

- Sessions last 30 days by default (`api:cache:session_expires_minutes`).
- Pass `mrsm start api --no-auth` for local, password-free testing.

## Overview

`/dash` refreshes every 30 seconds and starts with **Needs attention**: failing and stalled pipes, Pipelines, and jobs with their last error.

- **Retry** syncs a failing pipe again. **Retry N pipes** syncs every failed pipe listed, then the pipes that waited on them.
- Failures caused by an upstream pipe are grouped under that pipe (**Affects 2 pipes, 1 Pipeline**).
- Below are counts by state, **Recent runs**, and the **Last 24 hours** of syncs.

## Performance

`/dash/performance` charts duration, **rows affected/s**, and failures by Pipe or Pipeline, plus an **Engine** breakdown (**Runs**, **Freshness**, **Backlog**, **Nodes**). See [Sync metrics](sync-metrics.md).

## Terminal

**Terminal** (`/dash/terminal`) pairs a command builder with an interactive web terminal (requires `webterm:use`; **Run** also needs `actions:execute`):

- **Admins** get a full `mrsm` shell.
- **Non-admins** get a restricted `mrsm` shell checked against `POST /execute`—no raw shell escapes, Python, or editors ([Who may run actions](permissions.md#who-may-run-actions)).
- **Isolated teams** with `plugins_write` get a sandboxed team terminal on supported Linux hosts ([Commands of a team that runs code](teams.md#commands-of-a-team-that-runs-code)).

!!! danger "⚠️ Never combine open registration with Operator"
    Do not pair `api:permissions:registration:users: true` with `api:permissions:default_role: operator` on an exposed server. Use `mrsm start api --secure` or `--private`.

<img src="/assets/screenshots/web-console-webterm.png" alt="Webterm">

Choose an action, pipes, and flags; **Command** shows the exact command line. Click **Run** to run it in the terminal.

Tabs run on a private `tmux` server separate from `~/.tmux.conf`:

```yaml
# mrsm edit config api
api:
  webterm:
    tmux:
      enabled: true
      session_suffix: _mrsm
      config: ~/.config/meerschaum-tmux.conf  # Optional
```

!!! note "Terminals without tmux"
    If an isolated team has `plugins_write` on a host where Unix sockets are not denied, terminals fall back to single-tab shells ([Terminals without tmux](teams.md#terminals-without-tmux)).

## Pipes

**Pipes** (`/dash/pipes`) lists readable [pipes](/reference/pipes/) with shareable URL filters and **All / Mine / My teams** scopes.

<img src="/assets/screenshots/web-console-pipes.png" alt="The Pipes page">

| Column | Shows |
|---|---|
| **Pipe** | Connector, metric, location, and lock badge when [locked](#pipe-access-and-locks). |
| **Status** | Last sync outcome across CLI, jobs, Pipelines, API, and Python. |
| **Rows** | Exact count (SQLite, DuckDB, <100k rows) or fast DB estimate (`~1.2M`). |
| **Newest row** | The latest value of the `datetime` column (UTC, or an integer). |
| **Team / Tags / Jobs** | Visibility badge, [tags](/reference/pipes/tags/), and matching [jobs](/reference/background-jobs/). |

Select pipes (across pages, or all that match the filters) to **Sync**, **Verify**, or change their tags together.

### A pipe's page

| Tab | What it does |
|---|---|
| **Overview** | The last sync with its whole error, row and time facts, columns, and indices. |
| **Data** | Plot columns over time, split them by another column, and filter, sort, and page the rows. Drag over the chart to zoom in. **Download CSV** saves the rows in view, and the URL keeps the view so you can share it. |
| **Parameters / Definition** | Edit the parameters as YAML or JSON, or the SQL query. |
| **Lineage** | A graph of the pipe's parents and children with the state of each. |
| **Runs** | Recent runs with their outcome and duration. Open one to see its timeline and pipes. |

**Sync**, **Verify**, **Edit**, and **Manage** are at the top of every tab.

<img src="/assets/screenshots/web-console-pipe-data.png" alt="A pipe's Data tab">

Click **New pipe** (`/dash/pipes/new`) to bootstrap a pipe with a 10-row SQL **Preview** (requires `pipes:register` and `pipes:define_sql`).

### Pipe access and locks

From a pipe's **Manage** menu, owners, team managers, and admins can set:

- **Access…:** Visibility (**Its team**, **Private**, **Everyone**) and edit mode (**Anyone who can see it** vs. **Owner and team managers**).
- **Locks…:** Block **Edit parameters**, **Sync**, **Clear rows**, **Drop or flush**, or **Delete** everywhere—including CLI, Python, jobs, and admins.

See [Teams, Access and Locks](/reference/actions/teams-and-access/).

## Connectors, Pipelines & Plugins

- **Connectors (`/dash/connectors`):** Lists visible connectors with passwords masked (`••••••`). Admins can inspect settings and click **Test** in a connector's row.
- **Pipelines (`/dash/pipelines`):** Visual DAG **Canvas** and **Runs** timeline ([Visualization](/reference/pipelines/visualization/#running-a-pipeline-in-the-console)). Nodes waiting for flush approval expose **Flush** (`--yes`) and **Accept definition** (`--skip-flush`) actions in the pipe inspector and Plan dialog, gated by `pipes:write`, pipe edit rights, and pipe locks.
- **Plugins (`/dash/plugins`):** Browse **Installed** and **Repository** plugins, inspect source, edit/upload via **New plugin**, publish, install missing packages, and install/uninstall as tracked runs.

For [Rust plugins](../plugins/rust-plugins.md) in the server's plugin directories, **Save** starts a background build for administrators and shows the result in **Source**; other authors save without building here. Editing server-directory Rust plugins requires Cargo on the server. If only the binary is installed, update or reinstall to get the matching source. Restart the API and running jobs to pick up a successful build.

<img src="/assets/screenshots/web-console-plugins.png" alt="Plugins page">

## Jobs

**Jobs** (`/dash/jobs`) groups visible [background jobs](/reference/background-jobs/) by state and refreshes every 15 seconds (**Runs** at `/dash/runs` tracks console-triggered runs):

| Status | Meaning |
|---|---|
| **Running** | Healthy and running. |
| **Stalled** | No lap completed for 3× its interval (or 1h for `--listen`). |
| **Failing** | Consecutive failed laps while running. |
| **Paused / Stopped / Failed** | Paused, stopped cleanly, or exited with an error. |

Each row shows the last run, the next run, and the last line of an error. **Start** or **Stop** a job in its row; the **⋮** menu has **Pause**, **Restart**, **Delete**, and its logs, which you can follow, search, copy, and download.

Click **New job** to create one-off, scheduled (`-s`), or looping (`--loop`) jobs. The form previews the command and the schedule's next three runs.

## Users, Teams & Tokens

- **Users & Teams (`/dash/users`, `/dash/teams`):** Manage users, roles, password resets, and teams (follows the active team in the top bar; pick **All teams (Admin)** for global admin).
- **Tokens (`/dash/tokens`):** Create, edit, invalidate, or delete API [tokens](/reference/api-instance/tokens/) and generate ready-to-paste MCP client snippets.

| Capability | Viewer | Editor | Operator | Team manager | Admin |
|---|---|---|---|---|---|
| Browse Pipes, Pipelines, Jobs, Plugins, Connectors | ✓ | ✓ | ✓ | ✓ | ✓ |
| Terminal & Run | | | ✓ | (by role) | ✓ |
| Register, edit, and sync pipes | | ✓ | ✓ | ✓ | ✓ |
| Access… & Locks… | own | own | own | team's | all |
| Users & Teams emails / Add users & teams | | | | team emails | all / ✓ |

<img src="/assets/screenshots/web-console-tokens-register.png" alt="New token dialog">

## Dash MCP server

Plotly Dash can expose the console's component tree at `/dash/_mcp` to help AI agents build [web page plugins](../plugins/web-pages.md). It is separate from Meerschaum's `/mcp` server and disabled by default:

```yaml
# mrsm edit config api
api:
  dash:
    mcp:
      enabled: true   # requires dash>=4.3.0
```

!!! danger "Development only—do not enable on a public instance"
    `/dash/_mcp` runs outside FastAPI scope checks and is limited to layout introspection unless callbacks explicitly opt in with `mcp_enabled=True`. Use [`/mcp`](../mcp/index.md) for data access.
