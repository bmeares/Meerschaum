#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

r"""
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<style>

.container {
    display: flex;
    justify-content: space-between;
}
.left, .right {
    width: 45%; /* Adjust width as needed */
}

</style>

<img src="https://meerschaum.io/assets/banner_1920x320.png" alt="Meerschaum banner" style="width: 100%;"/>

# Meerschaum Python API

Welcome to the Meerschaum Python API technical documentation! Here you can find information about the classes and functions provided by the `meerschaum` package. Visit [meerschaum.io](https://meerschaum.io) for general usage documentation.

## Root Module

For your convenience, the following classes and functions may be imported from the root `meerschaum` namespace:

<div class="container" style="display: flex; justify-content: space-between">

<div class="left" style="width: 45%;">

<h3>Classes</h3>

<ul>
<li><code>meerschaum.Connector</code></li>
<li><code>meerschaum.InstanceConnector</code></li>
<li><code>meerschaum.Pipe</code></li>
<li><code>meerschaum.Pipeline</code></li>
<li><code>meerschaum.Plan</code></li>
<li><code>meerschaum.RunResult</code></li>
<li><code>meerschaum.SyncResult</code></li>
<li><code>meerschaum.Plugin</code></li>
<li><code>meerschaum.Job</code></li>
<li><code>meerschaum.Venv</code></li>
<li><code>meerschaum.SuccessTuple</code></li>
</ul>

</div>


<div class="right" style="width: 45%">

<h3>Functions</h3>

<ul>
<li><code>meerschaum.get_config()</code></li>
<li><code>meerschaum.get_connector()</code></li>
<li><code>meerschaum.get_pipes()</code></li>
<li><code>meerschaum.get_pipelines()</code></li>
<li><code>meerschaum.get_runs()</code></li>
<li><code>meerschaum.make_connector()</code></li>
<li><code>meerschaum.pprint()</code></li>
<li><code>meerschaum.attempt_import()</code></li>
<li><code>meerschaum.entry()</code></li>
</ul>

</div>
</div>

### Examples

<details>
    <summary><b>Build a Connector</b></summary>

Get existing connectors or build a new one in-memory with the `meerschaum.get_connector()` factory function:

```python
import meerschaum as mrsm

sql_conn = mrsm.get_connector(
    'sql:temp',
    flavor='sqlite',
    database='/tmp/tmp.db',
)
df = sql_conn.read("SELECT 1 AS foo")
print(df)
# shape: (1, 1)
# ┌─────┐
# │ foo │
# │ --- │
# │ i64 │
# ╞═════╡
# │ 1   │
# └─────┘

sql_conn.to_sql(df, 'foo')
print(sql_conn.read('foo'))
#    foo
# 0    1

```
</details>

<details>
    <summary><b>Create a Custom Connector Class</b></summary>

Decorate your connector classes with `meerschaum.make_connector()` to designate it as a custom connector:

```python
from datetime import datetime, timezone
from random import randint
import meerschaum as mrsm
from meerschaum.utils.dtypes import round_time

@mrsm.make_connector
class FooConnector(mrsm.Connector):
    REQUIRED_ATTRIBUTES = ['username', 'password']

    def fetch(
        self,
        begin: datetime | None = None,
        end: datetime | None = None,
    ):
        now = begin or round_time(datetime.now(timezone.utc))
        return [
            {'ts': now, 'id': 1, 'vl': randint(1, 100)},
            {'ts': now, 'id': 2, 'vl': randint(1, 100)},
            {'ts': now, 'id': 3, 'vl': randint(1, 100)},
        ]

foo_conn = mrsm.get_connector(
    'foo:bar',
    username='foo',
    password='bar',
)
docs = foo_conn.fetch()
```
</details>

<details>
    <summary><b>Build a Pipe</b></summary>

Build a `meerschaum.Pipe` in-memory:

```python
from datetime import datetime
import meerschaum as mrsm

pipe = mrsm.Pipe(
    foo_conn, 'demo',
    instance=sql_conn,
    columns={'datetime': 'ts', 'id': 'id'},
    tags=['production'],
)
pipe.sync(begin=datetime(2024, 1, 1))
df = pipe.get_data()
print(df)
# shape: (3, 3)
# ┌─────────────────────┬─────┬─────┐
# │ ts                  ┆ id  ┆ vl  │
# │ ---                 ┆ --- ┆ --- │
# │ datetime[μs]        ┆ i64 ┆ i64 │
# ╞═════════════════════╪═════╪═════╡
# │ 2024-01-01 00:00:00 ┆ 1   ┆ 97  │
# │ 2024-01-01 00:00:00 ┆ 2   ┆ 18  │
# │ 2024-01-01 00:00:00 ┆ 3   ┆ 96  │
# └─────────────────────┴─────┴─────┘
```

DataFrames are Polars by default (`pip install meerschaum[polars]`); set `dataframe: pandas` in
`meerschaum.yaml` (a root created before 5.0.0rc15 has it) or pass `as_pandas=True` for pandas.

Add `temporary=True` to skip registering the pipe in the pipes table.

</details>

<details>
    <summary><b>Query an Integer-Axis Pipe by Datetime</b></summary>

When a pipe's `datetime` axis is an integer epoch, set `precision` so datetime bounds can be translated to the axis's integer value. This lets you pass a datetime `begin` / `end` to `meerschaum.Pipe.get_data()` (and to actions like `show data`, `clear`, and `deduplicate`):

```python
from datetime import datetime, timezone
import meerschaum as mrsm

pipe = mrsm.Pipe(
    'demo', 'epoch',
    instance='sql:temp',
    columns={'datetime': 'ts'},
    dtypes={'ts': 'int'},
    precision='millisecond',
)
pipe.sync([{'ts': 1780099200000}])

### The datetime is translated to the epoch value `1780099200000`.
df = pipe.get_data(begin='2026-05-30')
```

Integer bounds (`begin=1780099200000`) still pass through unchanged. A datetime bound on a non-epoch integer axis (no `precision` set) raises a `ValueError`. Convert directly with `meerschaum.utils.dtypes.datetime_to_int()`:

```python
from datetime import datetime, timezone
from meerschaum.utils.dtypes import datetime_to_int

datetime_to_int(datetime(2026, 5, 30, tzinfo=timezone.utc), 'millisecond')
# 1780099200000
```

</details>

<details>
    <summary><b>Get Registered Pipes</b></summary>

The `meerschaum.get_pipes()` function returns a dictionary hierarchy of pipes by connector, metric, and location:

```python
import meerschaum as mrsm

pipes = mrsm.get_pipes(instance='sql:temp')
pipe = pipes['foo:bar']['demo'][None]
```

Add `as_list=True` to flatten the hierarchy:

```python
import meerschaum as mrsm

pipes = mrsm.get_pipes(
    tags=['production'],
    instance=sql_conn,
    as_list=True,
)
print(pipes)
# [Pipe('foo:bar', 'demo', instance='sql:temp')]
```

Filter by the dtype of the `datetime` index column with `datetime_dtypes`. Accepted values are `'datetime'`, `'int'`, and `'None'`; prefix with `'_'` to negate:

```python
import meerschaum as mrsm

### Only pipes with a timestamp datetime index:
timestamp_pipes = mrsm.get_pipes(datetime_dtypes=['datetime'], as_list=True)

### Only pipes with an integer datetime index:
int_pipes = mrsm.get_pipes(datetime_dtypes=['int'], as_list=True)

### Exclude pipes without a datetime index:
datetime_pipes = mrsm.get_pipes(datetime_dtypes=['_None'], as_list=True)
```
</details>

<details>
    <summary><b>Sync Pipes in Dependency Order with a Pipeline</b></summary>

A `meerschaum.Pipeline` syncs a set of pipes in dependency order through the Syncing Engine. Plan it first (a dry run), sync it, and save it under a name to load it again later:

```python
import meerschaum as mrsm

pipeline = mrsm.Pipeline(pipe, parents=True)   # this pipe and every pipe it reads
print(pipeline.plan())                         # what would sync, and why
run = pipeline.sync()
print(run.success, run.inserted, run.updated)

success, msg = pipeline.save('demo')
pipeline = mrsm.Pipeline('demo', instance='sql:temp')
print(mrsm.get_pipelines(instance='sql:temp'))
# [Pipeline('demo', instance='sql:temp')]
print(mrsm.get_runs(instance='sql:temp', pipeline='demo', limit=1))
```
</details>

<details>
    <summary><b>Import Plugins</b></summary>

You can import a plugin's module through `meerschaum.Plugin.module`:

```python
import meerschaum as mrsm

plugin = mrsm.Plugin('noaa')
with mrsm.Venv(plugin):
    noaa = plugin.module
```

If your plugin has submodules, use `meerschaum.plugins.from_plugin_import`:

```python
from meerschaum.plugins import from_plugin_import
get_defined_pipes = from_plugin_import('compose.utils.pipes', 'get_defined_pipes')
```

Import multiple plugins with `meerschaum.plugins.import_plugins`:

```python
from meerschaum.plugins import import_plugins
noaa, compose = import_plugins('noaa', 'compose')
```

</details>

<details>
    <summary><b>Create a Job</b></summary>

Create a `meerschaum.Job` with `name` and `sysargs`:

```python
import meerschaum as mrsm

job = mrsm.Job('syncing-engine', 'sync pipes --loop')
success, msg = job.start()
```

Pass `executor_keys` as the connectors keys of an API instance to create a remote job:

```python
import meerschaum as mrsm

job = mrsm.Job(
    'foo',
    'sync pipes -s daily',
    executor_keys='api:main',
)
```

</details>

<details>
    <summary><b>Import from a Virtual Environment</b></summary>
Use the `meerschaum.Venv` context manager to activate a virtual environment:
```python
import meerschaum as mrsm

with mrsm.Venv('noaa'):
    import requests

print(requests.__file__)
# ~/.config/meerschaum/venvs/noaa/lib/python3.12/site-packages/requests/__init__.py
```

To import packages which may not be installed, use `meerschaum.attempt_import()`:

```python
import meerschaum as mrsm

requests = mrsm.attempt_import('requests', venv='noaa')
print(requests.__file__)
# ~/.config/meerschaum/venvs/noaa/lib/python3.12/site-packages/requests/__init__.py
```

</details>

<details>
    <summary><b>Run Actions</b></summary>

Run `sysargs` with `meerschaum.entry()`:

```python
import meerschaum as mrsm

success, msg = mrsm.entry('show pipes + show version : x2')
```

Use `meerschaum.actions.get_action()` to access an action function directly:

```python
from meerschaum.actions import get_action

show_pipes = get_action(['show', 'pipes'])
success, msg = show_pipes(connector_keys=['plugin:noaa'])
```

Get a dictionary of available subactions with `meerschaum.actions.get_subactions()`:

```python
from meerschaum.actions import get_subactions

subactions = get_subactions('show')
success, msg = subactions['pipes']()
```

</details>

<details>
    <summary><b>Create a Plugin</b></summary>

Run `bootstrap plugin` to create a new plugin:

```
mrsm bootstrap plugin example
```

This will create `example.py` in your plugins directory (default `~/.config/meerschaum/plugins/`, Windows: `%APPDATA%\Meerschaum\plugins`). You may paste the example code from the "Create a Custom Action" example below.

Open your plugin with `edit plugin`:

```
mrsm edit plugin example
```

*Run `edit plugin` and paste the example code below to try out the features.*

See the [writing plugins guide](https://meerschaum.io/reference/plugins/writing-plugins/) for more in-depth documentation.

</details>

<details>
    <summary><b>Create a Custom Action</b></summary>

Decorate a function with `meerschaum.actions.make_action` to designate it as an action. Subactions will be automatically detected if not decorated:

```python
from meerschaum.actions import make_action

@make_action
def sing():
    print('What would you like me to sing?')
    return True, "Success"

def sing_tune():
    return False, "I don't know that song!"

def sing_song():
    print('Hello, World!')
    return True, "Success"

```

Use `meerschaum.plugins.add_plugin_argument()` to create new parameters for your action:

```python
from meerschaum.plugins import make_action, add_plugin_argument

add_plugin_argument(
    '--song', type=str, help='What song to sing.',
)

@make_action
def sing_melody(action=None, song=None):
    to_sing = action[0] if action else song
    if not to_sing:
        return False, "Please tell me what to sing!"

    return True, f'~I am singing {to_sing}~'
```

```
mrsm sing melody lalala

mrsm sing melody --song do-re-mi
```

</details>

<details>
    <summary><b>Add a Page to the Web Dashboard</b></summary>
    Use the decorators `meerschaum.plugins.dash_plugin()` and `meerschaum.plugins.web_page()` to add new pages to the web dashboard:

```python
from meerschaum.plugins import dash_plugin, web_page

@dash_plugin
def init_dash(dash_app):

    import dash.html as html
    import dash_bootstrap_components as dbc
    from dash import Input, Output, no_update

    ### Routes to '/dash/my-page'
    @web_page('/my-page', login_required=False)
    def my_page():
        return dbc.Container([
            html.H1("Hello, World!"),
            dbc.Button("Click me", id='my-button'),
            html.Div(id="my-output-div"),
        ])

    @dash_app.callback(
        Output('my-output-div', 'children'),
        Input('my-button', 'n_clicks'),
    )
    def my_button_click(n_clicks):
        if not n_clicks:
            return no_update
        return html.P(f'You clicked {n_clicks} times!')
```
</details>
"""

from ._submodules import __doc__ as _submodules

if __doc__ is not None:
    __doc__ += _submodules
del _submodules
