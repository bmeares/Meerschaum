#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The New pipe form (`/dash/pipes/new`), the console's `bootstrap pipes`: the connector (an
existing one or any keys), metric, location and instance; for `sql:` connectors a query with
Preview, whose columns fill the Datetime and ID pickers; for other connectors the parameters.
Nothing is saved before Register (or Register and sync).
"""

from __future__ import annotations

import json
import re

import meerschaum as mrsm
from meerschaum.utils.typing import Any, Dict, List, Optional, Tuple
from meerschaum.utils.packages import attempt_import, import_html, import_dcc
from meerschaum.api import CHECK_UPDATE

html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)
import dash_bootstrap_components as dbc
from meerschaum.api.dash import ui
dash_ace = attempt_import('dash_ace', lazy=False, check_update=CHECK_UPDATE)

#: How many rows Preview shows.
PREVIEW_LIMIT: int = 10

#: The metric key of the temporary pipe Preview fetches through (it is never registered).
PREVIEW_METRIC: str = 'mrsm_preview'

#: Column names that usually hold a pipe's datetime axis, most likely first.
DATETIME_NAMES: Tuple[str, ...] = (
    'timestamp', 'datetime', 'ts', 'dt', 'time', 'date', 'created_at', 'updated_at',
)
DATETIME_SUFFIXES: Tuple[str, ...] = ('_at', '_time', '_ts', '_timestamp', '_datetime', '_date', '_dt')


def defined_connectors(*types: str) -> List[str]:
    """
    The keys of the defined connectors (of `types`, else of every type and the plugins), without
    Meerschaum's own environment variables read as connectors (`api:host`, `api:host_config`,
    ...), as the console's other connector lists.
    """
    from meerschaum.utils.misc import get_connector_labels
    from meerschaum.api.dash.connector_listing import is_internal_connector
    try:
        labels = list(get_connector_labels(*types))
    except Exception:
        return []
    seen, out = set(), []
    for label in labels:
        typ, _, name = str(label).partition(':')
        if label in seen or not name or is_internal_connector(typ, name):
            continue
        seen.add(label)
        out.append(str(label))
    return out


def connector_options() -> List[str]:
    """Every defined connector (configuration, `MRSM_<TYPE>_<LABEL>`) and plugin connector."""
    options = [label for label in defined_connectors() if not label.endswith(':default')]
    return sorted(options, key=lambda label: (not label.startswith('sql:'), label.lower()))


def default_connector(connectors: List[str], instance_keys: Optional[str] = None) -> str:
    """The connector New pipe starts with: the instance when it is a `sql:` connector, else the first `sql:` one."""
    if instance_keys and str(instance_keys).startswith('sql:') and str(instance_keys) in connectors:
        return str(instance_keys)
    return next((label for label in connectors if label.startswith('sql:')), '') or ''


def instance_options(current: Optional[str] = None) -> List[Dict[str, str]]:
    """The instance connectors to choose from (`current` first when it is not defined)."""
    from meerschaum.connectors import instance_types
    from meerschaum.api.dash.components import usable_instance_keys
    labels = usable_instance_keys(list(defined_connectors(*instance_types)))
    if current and current not in labels:
        labels.insert(0, current)
    return [{'label': label, 'value': label} for label in labels]


def is_sql_connector(connector_keys: Optional[str]) -> bool:
    return str(connector_keys or '').strip().startswith('sql:')


def team_options(viewer: Any) -> Tuple[List[Dict[str, str]], str]:
    """`(options, value)` of the Team field: the teams the viewer may give a pipe, theirs first."""
    from meerschaum.api.dash import access
    if viewer is None:
        return [{'label': access.EVERYONE, 'value': access.EVERYONE}], access.EVERYONE
    teams = access.assignable_teams(viewer)
    value = viewer.primary_team if viewer.primary_team in teams else access.EVERYONE
    return [{'label': name, 'value': name} for name in teams], value


def usable_connectors(connectors: List[str], viewer: Any) -> List[str]:
    """The connectors a pipe of one of the viewer's teams may use (their `teams` attribute)."""
    if viewer is None or viewer.no_auth or viewer.is_admin:
        return list(connectors)
    from meerschaum.api.dash import access, pipe_writes
    teams = access.assignable_teams(viewer)
    return [
        label for label in connectors
        if any(pipe_writes.connector_allows(viewer, label, None if team == access.EVERYONE else team)[0]
               for team in teams)
    ]


#: The fields a refused registration may name, in the order of the form.
ERROR_FIELDS: Tuple[str, ...] = ('connector', 'metric', 'location', 'instance', 'parameters')


def error_texts(errors: Optional[Dict[str, str]] = None) -> List[str]:
    """What each field of `ERROR_FIELDS` shows below it, from `{field: message}`."""
    return [(errors or {}).get(field, '') for field in ERROR_FIELDS]


def _error(field: str) -> Any:
    return html.Div(id=f'new-pipe-{field}-error', className='pipes-field-error', role='alert')


def _field(label: str, control: Any, error: Optional[str] = None) -> Any:
    """A labelled control, with its error below it."""
    return html.Div(
        [dbc.Label(label, html_for=control.id), control] + ([_error(error)] if error else []),
        className='new-pipe-field',
    )


def _editor(editor_id: str, mode: str, value: str, height: str, placeholder: str = '') -> Any:
    return dash_ace.DashAceEditor(
        id=editor_id,
        value=value,
        mode=mode,
        theme='twilight',
        tabSize=4,
        width='100%',
        height=height,
        placeholder=placeholder,
        showGutter=True,
        showPrintMargin=False,
        highlightActiveLine=True,
        wrapEnabled=True,
        style={'min-height': '120px'},
    )


def layout(
    instance_keys: str,
    allowed: bool = True,
    reason: str = '',
    connector_keys: Optional[str] = None,
    metric_key: Optional[str] = None,
    location_key: Optional[str] = None,
    viewer: Any = None,
) -> List[Any]:
    """
    The form, in order: the keys, the source, the columns, who may see the pipe, then Register.
    The keys may be filled in (`/dash/pipes/new?connector_keys=...&metric_key=...&location_key=...`,
    the Register button of an unregistered pipe's page). Team starts at the viewer's primary team
    and Visibility at Team; Register and sync is for viewers who may sync.
    """
    from meerschaum.api.dash import access
    connectors = usable_connectors(connector_options(), viewer)
    teams, team = team_options(viewer)
    may_sync = viewer is None or viewer.can('pipes:write')
    may_define_sql = viewer is None or viewer.can('pipes:define_sql')

    def _input(input_id: str, placeholder: str, value: Optional[str] = None, **kwargs: Any) -> Any:
        return dbc.Input(
            id=input_id, placeholder=placeholder, autocomplete='off',
            value=(str(value).strip() if value else None), **kwargs
        )

    keys = html.Div(
        [
            _field('Connector', _input(
                'new-pipe-connector', 'sql:main',
                connector_keys or default_connector(connectors, instance_keys),
                list='new-pipe-connectors',
            ), 'connector'),
            _field('Metric', _input('new-pipe-metric', 'weather', metric_key), 'metric'),
            _field('Location', _input('new-pipe-location-key', 'None', location_key), 'location'),
            _field('Instance', dbc.Select(
                id='new-pipe-instance', options=instance_options(instance_keys), value=instance_keys,
            ), 'instance'),
        ],
        className='new-pipe-fields',
    )
    source = [
        html.Div(
            [
                dbc.Label('Query', html_for='new-pipe-query'),
                _editor('new-pipe-query', 'sql', '', '220px', 'SELECT * FROM my_table'),
                dbc.Button('Preview', id='new-pipe-preview', n_clicks=0, color='secondary'),
                dcc.Loading(
                    html.Div(id='new-pipe-preview-result'),
                    type='dot',
                    target_components={'new-pipe-preview-result': 'children'},
                ),
            ],
            id='new-pipe-sql',
            style=(None if may_define_sql else {'display': 'none'}),
        ),
        html.Details(
            [html.Summary('Parameters'), _editor('new-pipe-parameters', 'norm', '{}', '200px')],
            id='new-pipe-parameters-details',
        ),
        _error('parameters'),
    ]
    columns = html.Div(
        [
            _field('Datetime column', _input('new-pipe-datetime', 'None', list='new-pipe-columns')),
            _field('ID column', _input('new-pipe-id', 'None', list='new-pipe-columns')),
        ],
        className='new-pipe-fields',
    )
    access_fields = html.Div(
        [
            _field('Team', dbc.Select(id='new-pipe-team', options=teams, value=team)),
            _field('Visibility', dbc.Select(
                id='new-pipe-visibility',
                options=[{'label': label, 'value': value} for value, label in access.VISIBILITIES],
                value='team',
            )),
        ],
        className='new-pipe-fields',
    )
    ### Buttons the viewer may not use are left out (the alert says why).
    buttons = [dbc.Button(
        'Register', id='new-pipe-register', n_clicks=0,
        color=('secondary' if may_sync else 'primary'),
    )] if allowed else []
    if allowed and may_sync:
        buttons.append(dbc.Button(
            'Register and sync', id='new-pipe-register-sync', n_clicks=0, color='primary',
        ))
    return [
        dcc.Location(id='new-pipe-location', refresh=False),
        dcc.Store(id='pipes-follow-store', storage_type='session'),
        dcc.Store(id='new-pipe-navigate-store', data=None),
        html.Datalist([html.Option(value=label) for label in connectors], id='new-pipe-connectors'),
        html.Datalist([], id='new-pipe-columns'),
        ui.page(
            'New pipe',
            ([] if allowed else [dbc.Alert(reason, color='warning', id='new-pipe-refused')]) + [
                ui.section('Keys', keys),
                ui.section('Source', source),
                ui.section('Columns', columns),
                ui.section('Access', access_fields),
                html.Div(id='new-pipe-alert'),
                html.Div(buttons, className='new-pipe-actions'),
            ],
            back=('Pipes', '/dash/pipes'),
            id='new-pipe-page',
            narrow=True,
        ),
    ]


# ------------------------------------------------------------------------------------------------
# Preview
# ------------------------------------------------------------------------------------------------

def _strip_query(query: str) -> str:
    query = str(query or '').strip()
    while query.endswith(';'):
        query = query[:-1].rstrip()
    return query


def limit_query(query: str, flavor: str, limit: int = PREVIEW_LIMIT) -> str:
    """
    Limit a query to its first `limit` rows in the flavor's syntax: `TOP` on the top-level
    `SELECT` for SQL Server (so an `ORDER BY` stays valid), `ROWNUM` for Oracle, else
    `LIMIT` on the query as a derived table.
    """
    from meerschaum.utils.sql import find_top_level_select_index
    query = _strip_query(query)
    limit = int(limit)
    if flavor == 'mssql':
        index = find_top_level_select_index(query)
        if index == -1:
            return f"SELECT TOP {limit} *\nFROM (\n{query}\n) AS [mrsm_preview]"
        head, rest = query[:index + len('select')], query[index + len('select'):]
        stripped = rest.lstrip()
        if re.match(r'(?is)^top\b', stripped):
            return query
        distinct = re.match(r'(?is)^(distinct|all)\b', stripped)
        if distinct:
            keyword = stripped[:distinct.end()]
            return f"{head} {keyword} TOP {limit} {stripped[distinct.end():].lstrip()}"
        return f"{head} TOP {limit} {stripped}"
    if flavor == 'oracle':
        return f"SELECT *\nFROM (\n{query}\n)\nWHERE ROWNUM <= {limit}"
    return f"SELECT *\nFROM (\n{query}\n) AS mrsm_preview\nLIMIT {limit}"


def preview_query(
    connector_keys: str,
    query: str,
    instance_keys: str,
    limit: int = PREVIEW_LIMIT,
) -> Tuple[Any, str]:
    """
    Run `query` on the source connector, limited to `limit` rows, through the pipe fetch path
    (so `{{ Pipe(...) }}` references resolve on `instance_keys`). Return `(df, message)`;
    `df` is `None` (and `message` says why) when it failed.
    """
    connector_keys = str(connector_keys or '').strip()
    query = _strip_query(query)
    if not is_sql_connector(connector_keys):
        return None, "Preview runs queries on `sql:` connectors."
    if not query:
        return None, "Enter a query to preview."
    try:
        connector = mrsm.get_connector(connector_keys)
    except Exception as e:
        return None, f"Connector '{connector_keys}' is not defined: {e}"
    if connector is None:
        return None, f"Connector '{connector_keys}' is not defined."
    flavor = str(getattr(connector, 'flavor', '') or '')
    pipe = mrsm.Pipe(
        connector_keys,
        PREVIEW_METRIC,
        instance=instance_keys,
        temporary=True,
        parameters={'fetch': {'definition': limit_query(query, flavor, limit)}},
    )
    try:
        df = pipe.fetch(begin=None, end=None, check_existing=False, as_pandas=True)
    except Exception as e:
        return None, str(e)
    if df is None or isinstance(df, bool):
        return None, "The query returned nothing."
    if not hasattr(df, 'columns'):
        try:
            import pandas as pd
            chunks = list(df)
            df = pd.concat(chunks) if chunks else None
        except Exception as e:
            return None, f"Unexpected result: {e}"
    if df is None:
        return None, "The query returned nothing."
    return df.head(limit), ''


def guess_datetime_column(df: Any) -> Optional[str]:
    """
    The preview's most likely datetime column: a datetime-typed column (preferring common
    names), else a column with a datetime-like name whose values parse as datetimes.
    """
    if df is None or not hasattr(df, 'columns'):
        return None
    try:
        import pandas as pd
    except ImportError:
        return None
    columns = [str(col) for col in df.columns]

    def rank(name: str) -> Tuple[int, int]:
        lower = name.lower()
        if lower in DATETIME_NAMES:
            return (0, DATETIME_NAMES.index(lower))
        if lower.endswith(DATETIME_SUFFIXES):
            return (1, 0)
        return (2, 0)

    typed = [col for col in columns if pd.api.types.is_datetime64_any_dtype(df[col])]
    if typed:
        return sorted(typed, key=rank)[0]
    named = sorted((col for col in columns if rank(col)[0] < 2), key=rank)
    for col in named:
        values = df[col].dropna()
        if len(values) == 0 or pd.api.types.is_numeric_dtype(values) or pd.api.types.is_bool_dtype(values):
            continue
        text = values.astype(str)
        try:
            ### Text timestamps may mix formats (with and without an offset).
            parsed = pd.to_datetime(text, errors='coerce', utc=True, format='mixed')
        except (TypeError, ValueError):
            try:
                parsed = pd.to_datetime(text, errors='coerce', utc=True)
            except Exception:
                continue
        except Exception:
            continue
        if parsed.notna().all():
            return col
    return None


def preview_table(df: Any) -> Any:
    """The preview's rows as a table (values as text)."""
    if df is None or len(df.columns) == 0:
        return ui.empty_state('No columns')
    import pandas as pd
    aligned = [
        ({'className': 'mrsm-num'} if pd.api.types.is_numeric_dtype(df[col])
         and not pd.api.types.is_bool_dtype(df[col]) else {})
        for col in df.columns
    ]
    header = [
        html.Th([str(col), html.Span(str(df[col].dtype), className='new-pipe-dtype')], **attributes)
        for col, attributes in zip(df.columns, aligned)
    ]
    rows = [
        html.Tr([
            html.Td('' if value is None else str(value), **attributes)
            for value, attributes in zip(row, aligned)
        ])
        for row in df.astype(object).where(df.notna(), None).itertuples(index=False, name=None)
    ]
    return ui.table(header, rows or [html.Tr(html.Td('No rows', colSpan=len(df.columns)))])


# ------------------------------------------------------------------------------------------------
# Register
# ------------------------------------------------------------------------------------------------

def parse_parameters_text(text: Optional[str], required: bool = False) -> Tuple[Optional[Dict[str, Any]], str]:
    """
    `(parameters, message)` from the Parameters editor (JSON or YAML). A text that says nothing
    (empty, comments, `null`) is `{}`, or refused when `required`, as it would delete them all.
    """
    nothing = (None, "Enter the parameters (`{}` for none).") if required else ({}, '')
    text = str(text or '').strip()
    if not text:
        return nothing
    try:
        if text.startswith('{'):
            value = json.loads(text)
        else:
            from meerschaum.utils.yaml import yaml
            value = yaml.load(text)
    except Exception as e:
        return None, f"The parameters are not valid JSON or YAML: {e}"
    if value is None:
        return nothing
    if not isinstance(value, dict):
        return None, "The parameters must be a dictionary."
    return value, ''


def build_parameters(
    connector_keys: str,
    query: Optional[str] = None,
    datetime_column: Optional[str] = None,
    id_column: Optional[str] = None,
    parameters_text: Optional[str] = None,
) -> Tuple[Optional[Dict[str, Any]], str]:
    """
    The new pipe's parameters: the Parameters editor's dictionary, the query as
    `fetch:definition` for `sql:` connectors, and the chosen columns.
    """
    parameters, message = parse_parameters_text(parameters_text)
    if parameters is None:
        return None, message
    if is_sql_connector(connector_keys):
        query = _strip_query(query or '')
        if query:
            fetch = parameters.get('fetch', None)
            fetch = dict(fetch) if isinstance(fetch, dict) else {}
            fetch['definition'] = query
            parameters['fetch'] = fetch
    columns = parameters.get('columns', None)
    columns = dict(columns) if isinstance(columns, dict) else {}
    for role, column in (('datetime', datetime_column), ('id', id_column)):
        column = str(column or '').strip()
        if column and column != 'None':
            columns[role] = column
    if columns:
        parameters['columns'] = columns
    return parameters, ''


def validate_keys(
    connector_keys: Optional[str],
    metric_key: Optional[str],
    location_key: Optional[str],
) -> Tuple[Optional[Tuple[str, str, Optional[str]]], Dict[str, str]]:
    """`((connector, metric, location), errors)`; `errors` maps a field to what is wrong."""
    connector_keys = str(connector_keys or '').strip()
    metric_key = str(metric_key or '').strip()
    location_key = str(location_key or '').strip() or None
    if location_key in ('None', '[None]'):
        location_key = None
    errors = {}
    if not connector_keys:
        errors['connector'] = 'Enter the connector.'
    if not metric_key:
        errors['metric'] = 'Enter the metric.'
    for field, value in (('connector', connector_keys), ('metric', metric_key), ('location', location_key)):
        if value and ('|' in value or '/' in value):
            errors[field] = "Keys cannot contain '|' or '/'."
    if errors:
        return None, errors
    return (connector_keys, metric_key, location_key), {}


def preview_refusal(viewer: Any, connector_keys: str, query: str, instance_keys: str) -> Optional[str]:
    """
    Why Preview may not run `query` for the viewer (or `None`): it runs with the connector's
    credentials, so it needs `pipes:define_sql`, a connector the viewer's teams may use, and a
    query the SQL guard allows (`meerschaum.api.dash.sql_guard`).
    """
    if viewer is None:
        return None
    from meerschaum.api.dash import access, pipe_writes, sql_guard
    if not viewer.can('pipes:define_sql'):
        return "Your account may not run SQL queries."
    teams = access.assignable_teams(viewer)
    if not any(
        pipe_writes.connector_allows(viewer, str(connector_keys), None if team == access.EVERYONE else team)[0]
        for team in teams
    ):
        return f"The connector '{connector_keys}' is not available to your teams."
    pipe = mrsm.Pipe(str(connector_keys).strip(), PREVIEW_METRIC, instance=instance_keys, temporary=True)
    ### A `{{ Pipe(...) }}` of a pipe the viewer may not see (its table, or an attribute of it).
    allowed, message = pipe_writes._check_references(
        viewer, pipe, {}, {'fetch': {'definition': str(query or '')}},
    )
    if not allowed:
        return message
    return sql_guard.check_query(viewer, query, pipe)


def register_pipe(
    connector_keys: str,
    metric_key: str,
    location_key: Optional[str],
    instance_keys: str,
    parameters: Dict[str, Any],
    viewer: Any = None,
    team: Optional[str] = None,
    visibility: Optional[str] = None,
) -> Tuple[mrsm.SuccessTuple, mrsm.Pipe]:
    """
    Register the new pipe (refused when it is already registered) through the console's checks
    (`pipe_writes.register_pipe`: the viewer owns it, in `team`, visible as `visibility`).
    """
    from meerschaum.api.dash import pipe_writes
    pipe = mrsm.Pipe(connector_keys, metric_key, location_key, instance=instance_keys)
    try:
        registered = pipe.get_id() is not None
    except Exception as e:
        return (False, f"Could not read {instance_keys}: {e}"), pipe
    if registered:
        return (False, f"{pipe} is already registered."), pipe
    try:
        success, message = pipe_writes.register_pipe(
            pipe, parameters, viewer=viewer, team=team, visibility=visibility,
        )
    except Exception as e:
        return (False, f"Failed to register {pipe}: {e}"), pipe
    pipe = mrsm.Pipe(connector_keys, metric_key, location_key, instance=instance_keys)
    return (success, message), pipe
