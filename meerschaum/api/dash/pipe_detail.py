#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
A pipe's page (`/dash/pipes/<connector>/<metric>[/<location>]?instance=...`): the header
`Pipe(...)` with the instance badge and Manage (Copy, Access, Locks, Clear, Drop, Delete), Edit,
Verify and Sync, then the tabs Overview, Data (`pipe_data.py`), Parameters, Definition, Lineage
(`pipe_lineage.py`) and Runs.

The editors are the pipe card's (`meerschaum.api.dash.pipes`) and keep its callbacks. Actions
run on the server (`POST /execute`) and their output streams into the page (`assets/pipes.js`).
"""

from __future__ import annotations

import json
from urllib.parse import quote, urlencode

import meerschaum as mrsm
from meerschaum.utils.typing import Any, Dict, List, Optional, Tuple
from meerschaum.utils.packages import import_html, import_dcc
from meerschaum.api import CHECK_UPDATE
from meerschaum.api.dash import pipes_table, ui

html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)
import dash_bootstrap_components as dbc

#: The tabs, in order: `(tab_id, label)`.
TABS: Tuple[Tuple[str, str], ...] = (
    ('overview', 'Overview'),
    ('data', 'Data'),
    ('parameters', 'Parameters'),
    ('definition', 'Definition'),
    ('lineage', 'Lineage'),
    ('runs', 'Runs'),
)
TAB_IDS = tuple(tab_id for tab_id, _ in TABS)

#: The tab Edit opens when the current one has nothing to edit.
EDIT_TAB: str = 'parameters'
EDITABLE_TABS = frozenset({'data', 'parameters', 'definition', 'lineage'})

#: The Manage menu's destructive actions: `action -> (title, button, consequence)`.
DESTRUCTIVE_ACTIONS: Dict[str, Tuple[str, str, str]] = {
    'clear': ('Clear rows', 'Clear', 'Deletes the rows of its table (all, or those between Begin and End).'),
    'drop': ('Drop table', 'Drop', "Drops its table. The pipe stays registered."),
    'delete': ('Delete pipe', 'Delete', "Deletes the pipe's registration and drops its table."),
}

#: The parameters any pipe may have; the rest configure what its connector or plugin fetches.
COMMON_PARAMETERS = frozenset({
    'access', 'autoincrement', 'autotime', 'children', 'child', 'columns', 'dtypes', 'enforce',
    'fetch', 'hypertable', 'indexes', 'indices', 'locks', 'mixed_numerics', 'null_indices', 'parent',
    'parents', 'partition', 'precision', 'query', 'sql', 'definition', 'static', 'tags', 'target',
    'target_name', 'target_table', 'target_table_name', 'tzinfo', 'upsert', 'verify',
})

#: How many runs the Runs tab lists.
RUNS_LIMIT: int = 20

#: What ran a pipe's last sync (C2 `source`), in words.
SYNC_SOURCES: Dict[str, str] = {
    'cli': 'from the command line',
    'job': 'in a job',
    'engine': 'in a Pipeline run',
    'api': 'through the API',
    'python': 'from Python',
}


#: The page's classes (Edit mode adds `pipes-editing`).
PAGE_CLASS: str = 'mrsm-page pipes-detail-page'


def pipe_ref(pipe: mrsm.Pipe) -> str:
    return pipes_table.make_ref(pipe.instance_keys, pipe.connector_keys, pipe.metric_key, pipe.location_key)


def meta_of(pipe: mrsm.Pipe) -> Dict[str, Any]:
    """The JSON the page's stores carry for a pipe."""
    return {
        'connector_keys': str(pipe.connector_keys),
        'metric_key': str(pipe.metric_key),
        'location_key': (None if pipe.location_key is None else str(pipe.location_key)),
        'instance_keys': str(pipe.instance_keys),
    }


def pipe_from_meta(meta: Dict[str, Any]) -> mrsm.Pipe:
    return mrsm.Pipe(
        meta['connector_keys'], meta['metric_key'], meta.get('location_key'),
        instance=meta['instance_keys'],
    )


def read_error(pipe: mrsm.Pipe, error: Any) -> str:
    """`Could not read <instance>: <error>`, with the instance connector's secrets masked."""
    try:
        instance = pipe.instance_connector
    except Exception:
        instance = None
    return f"Could not read {pipe.instance_keys}: {pipes_table.error_text(error, instance)}"


def registration(pipe: mrsm.Pipe) -> Tuple[Optional[bool], str]:
    """
    `(True, '')` when the pipe is registered, `(False, '')` when it is not, and `(None, why)` when
    its instance could not be read (a database outage is not an unregistered pipe).
    """
    try:
        return pipe.get_id() is not None, ''
    except Exception as e:
        return None, read_error(pipe, e)


def register_href(pipe: mrsm.Pipe) -> str:
    """New pipe (`/dash/pipes/new`) with this pipe's keys and instance filled in."""
    query = {
        'connector_keys': str(pipe.connector_keys),
        'metric_key': str(pipe.metric_key),
        'instance': str(pipe.instance_keys),
    }
    if pipe.location_key is not None:
        query['location_key'] = str(pipe.location_key)
    return '/dash/pipes/new?' + urlencode(query)


# ------------------------------------------------------------------------------------------------
# Layout
# ------------------------------------------------------------------------------------------------

def pipe_rights(viewer: Any, pipe: mrsm.Pipe, parameters: Optional[Dict[str, Any]] = None) -> Dict[str, bool]:
    """
    What the viewer may do with this pipe on its page: `sync`, `verify`, `edit`, `copy`,
    `clear`, `drop`, `delete`, `access`, `locks` (permissions and edit rights; locks are not
    rights: a locked action shows and says why it cannot run).
    """
    from meerschaum.api.dash import access
    if parameters is None:
        try:
            parameters = pipe.get_parameters(apply_symlinks=False) or {}
        except Exception:
            parameters = pipe  # Access checks handle unreadable metadata.
    rights = {}
    for action in ('sync', 'verify', 'edit', 'clear', 'drop', 'delete'):
        permission = access.PIPE_ACTION_PERMISSIONS[action]
        rights[action] = access.can_edit_pipe(viewer, parameters, permission, instance=pipe.instance_keys)
    from meerschaum.config import get_config
    rights['copy'] = bool(
        viewer.can('pipes:register')
        and get_config('api', 'permissions', 'registration', 'pipes', warn=False)
        and access.can_see_pipe(viewer, parameters, instance=pipe.instance_keys)
    )
    rights['access'] = access.can_manage_access(viewer, parameters, instance=pipe.instance_keys)
    rights['locks'] = access.can_lock(viewer, parameters, instance=pipe.instance_keys)
    return rights


def build_badges(parameters: Optional[Dict[str, Any]]) -> List[Any]:
    """
    The pipe's owner, team and visibility badges and a lock icon, for a pipe that has them (a
    pipe without an `access` key is Everyone's, visible to its team: no badges).
    """
    from meerschaum.api.dash import access
    parameters = parameters or {}
    try:
        fields = access.access_fields(parameters)
        locks = access.pipe_locks(parameters)
    except Exception:
        return []
    badges = []
    if fields.get('owner'):
        badges.append(dbc.Badge(
            [html.Span('Owner ', className='pipes-badge-key'), fields['owner']],
            color='secondary', className='pipes-access-badge', id='pipe-detail-owner',
        ))
    if fields.get('team'):
        badges.append(dbc.Badge(
            [html.Span('Team ', className='pipes-badge-key'), fields['team']],
            color='secondary', className='pipes-access-badge', id='pipe-detail-team',
        ))
    visibility = fields.get('visibility') or 'team'
    if visibility != 'team':
        badges.append(dbc.Badge(
            dict(access.VISIBILITIES).get(visibility, visibility),
            color=('warning' if visibility == 'private' else 'info'),
            text_color=('dark' if visibility == 'private' else None),
            className='pipes-access-badge pipes-visibility-badge', id='pipe-detail-visibility',
        ))
    if locks:
        title = pipes_table.locks_title(locks)
        badges.append(html.Span(
            [
                html.Span(className='mrsm-icon mrsm-icon-lock', **{'aria-hidden': 'true'}),
                html.Span(title, className='visually-hidden'),
            ],
            className='pipes-lock pipes-lock-badge', title=title, id='pipe-detail-locks',
        ))
    return badges


def build_header(
    pipe: mrsm.Pipe,
    global_instance: str,
    allowed: Any,
    parameters: Optional[Dict[str, Any]] = None,
) -> Any:
    """
    `Pipe(...)` with its instance badge, its access badges and lock icon, and the actions the
    viewer may run (`allowed`: `pipe_rights()`, or a bool for every action or none). An action
    the viewer lacks the permission for is not shown.
    """
    if isinstance(allowed, dict):
        rights = dict(allowed)
    else:
        rights = {key: bool(allowed) for key in (
            'sync', 'verify', 'edit', 'copy', 'clear', 'drop', 'delete', 'access', 'locks',
        )}
    badges = []
    if str(pipe.instance_keys) != str(global_instance):
        badges.append(dbc.Badge(str(pipe.instance_keys), color='secondary',
                                className='pipes-instance-badge', id='pipe-detail-instance'))
    badges.append(html.Span(build_badges(parameters), id='pipe-detail-badges', className='pipes-access-badges'))
    items = []
    if rights.get('copy'):
        items.append(dbc.DropdownMenuItem('Copy', id='pipe-manage-copy', n_clicks=0))
    if rights.get('access'):
        items.append(dbc.DropdownMenuItem('Access…', id='pipe-manage-access', n_clicks=0))
    if rights.get('locks'):
        items.append(dbc.DropdownMenuItem('Locks…', id='pipe-manage-locks', n_clicks=0))
    destructive = [
        dbc.DropdownMenuItem(label, id=f'pipe-manage-{action}', n_clicks=0, className='text-danger')
        for action, label in (('clear', 'Clear'), ('drop', 'Drop'), ('delete', 'Delete'))
        if rights.get(action)
    ]
    if items and destructive:
        items.append(dbc.DropdownMenuItem(divider=True))
    items += destructive
    actions = [dbc.DropdownMenu(
        items, label='Manage', size='sm', color='secondary', align_end=True, id='pipe-manage-menu',
    )] if items else []
    for action, label, button_id, color in (
        ('edit', 'Edit', 'pipe-edit-toggle', 'secondary'),
        ('verify', 'Verify', 'pipe-action-verify', 'secondary'),
        ('sync', 'Sync', 'pipe-action-sync', 'primary'),
    ):
        if rights.get(action):
            actions.append(dbc.Button(label, id=button_id, n_clicks=0, size='sm', color=color))
    return ui.page_header(
        pipes_table.pipe_title(pipe.connector_keys, pipe.metric_key, pipe.location_key),
        ### Hidden while the pipe is not known to be registered (see `build_tab`). In a list: an
        ### empty component is falsy, and a callback writes to this one whoever is looking.
        actions=[html.Div(actions, id='pipe-detail-actions', className='pipe-detail-actions')],
        meta=badges, back=('Pipes', '/dash/pipes'), title_id='pipe-detail-title',
    )


def build_output_panel() -> Any:
    """Where an action's output streams (hidden until one runs)."""
    return html.Section(
        [
            html.Div(
                [
                    html.Code(id='pipe-action-command', className='pipes-output-command'),
                    html.Span(id='pipe-action-status', className='pipes-output-status'),
                    html.Button('Close', id='pipe-action-close', className='btn btn-sm btn-secondary',
                                n_clicks=0, type='button'),
                ],
                className='pipes-output-header',
            ),
            html.Pre(id='pipe-action-output', className='pipes-output'),
        ],
        id='pipe-action-panel',
        className='pipes-output-panel',
        hidden=True,
    )


def _dialog(name: str, title: Any, body: List[Any], button: str, color: str = 'primary', **kwargs: Any) -> Any:
    """A Manage dialog, `pipe-<name>-modal`: its fields, then Cancel and the button that acts."""
    action_id = {'confirm': 'pipe-confirm-button', 'copy': 'pipe-copy-button'}.get(name, f'pipe-{name}-save')
    return dbc.Modal(
        [
            dbc.ModalHeader(title),
            dbc.ModalBody(body),
            dbc.ModalFooter([
                dbc.Button('Cancel', id=f'pipe-{name}-cancel', color='secondary', n_clicks=0),
                dbc.Button(button, id=action_id, color=color, n_clicks=0, **kwargs),
            ]),
        ],
        id=f'pipe-{name}-modal',
        is_open=False,
        className='pipes-dialog',
    )


def _field(label: Any, component: Any) -> Any:
    """A labelled field of a dialog."""
    return html.Div([dbc.Label(label, html_for=component.id), component], className='pipes-dialog-field')


def build_dialogs(pipe: mrsm.Pipe) -> Any:
    """The destructive confirmation, Copy, Access and Locks."""
    from meerschaum.api.dash.new_pipe import instance_options
    from meerschaum.api.dash import access as _access
    title = html.P(
        pipes_table.pipe_title(pipe.connector_keys, pipe.metric_key, pipe.location_key),
        className='pipes-confirm-pipe',
    )
    confirm = _dialog('confirm', dbc.ModalTitle(id='pipe-confirm-title'), [
        title,
        html.P(id='pipe-confirm-consequence'),
        html.Div(
            [
                _field('Begin', dbc.Input(id='pipe-confirm-begin', placeholder='2026-01-01')),
                _field('End', dbc.Input(id='pipe-confirm-end', placeholder='2026-02-01')),
            ],
            id='pipe-confirm-bounds', className='pipes-dialog-pair', hidden=True,
        ),
        _field(
            ['Type ', html.Code(str(pipe.metric_key)), ' to confirm'],
            dbc.Input(id='pipe-confirm-input', autocomplete='off', placeholder=str(pipe.metric_key)),
        ),
    ], 'Confirm', color='danger', disabled=True)
    copy = _dialog('copy', dbc.ModalTitle('Copy pipe'), [
        _field('Connector', dbc.Input(id='pipe-copy-connector', value=str(pipe.connector_keys))),
        _field('Metric', dbc.Input(id='pipe-copy-metric', value=str(pipe.metric_key))),
        _field('Location', dbc.Input(id='pipe-copy-location', value=(pipe.location_key or ''), placeholder='None')),
        _field('Instance', dbc.Select(
            id='pipe-copy-instance', options=instance_options(str(pipe.instance_keys)), value=str(pipe.instance_keys),
        )),
        dbc.Checkbox(id='pipe-copy-rows', label='Copy rows', value=True, className='pipes-copy-rows'),
        html.Div(id='pipe-copy-alert'),
    ], 'Copy')
    radios = lambda id, options: dbc.RadioItems(
        id=id, options=[{'label': label, 'value': value} for value, label in options], value='team',
    )
    access_dialog = _dialog('access', dbc.ModalTitle('Access'), [
        title,
        _field('Owner', dbc.Select(id='pipe-access-owner', options=[], value=None)),
        _field('Team', dbc.Select(id='pipe-access-team', options=[], value=_access.EVERYONE)),
        _field('Who can see it', radios('pipe-access-visibility', (
            ('team', 'Its team'), ('private', 'Its owner and team managers'), ('everyone', 'Everyone'),
        ))),
        _field('Who can change it', radios('pipe-access-edit', _access.EDIT_MODES)),
        html.Div(id='pipe-access-alert'),
    ], 'Save')
    locks = _dialog('locks', dbc.ModalTitle('Locks'), [
        title,
        dbc.Checklist(
            id='pipe-locks-value', value=[], switch=True,
            options=[{'label': label, 'value': lock} for lock, label in _access.LOCKS],
        ),
        html.Div(id='pipe-locks-alert'),
    ], 'Save')
    return html.Div([confirm, copy, access_dialog, locks])


def layout(
    connector_keys: str,
    metric_key: str,
    location_key: Optional[str],
    instance_keys: str,
    global_instance: str,
    allowed: Any = False,
    tab: Optional[str] = None,
    problem: Optional[str] = None,
    viewer: Any = None,
    view: Optional[Dict[str, Any]] = None,
) -> List[Any]:
    """
    The page's skeleton: the header and tabs; the active tab fills in by callback. With a
    `viewer`, the actions are the ones they may run on this pipe (`pipe_rights`), and a pipe they
    may not see shows no actions (its tabs say it is not registered). `view` is what the URL
    asks the Data tab to show (`pipe_data.view_from_query`).
    """
    pipe = mrsm.Pipe(connector_keys, metric_key, location_key, instance=instance_keys)
    parameters = None
    if viewer is not None:
        from meerschaum.api.dash import access
        visible = access.visible_pipe(connector_keys, metric_key, location_key, instance_keys, viewer=viewer)
        if visible is None:
            allowed = False
        else:
            try:
                parameters = visible.get_parameters(apply_symlinks=False) or {}
            except Exception:
                parameters = {}
            allowed = pipe_rights(viewer, visible, parameters)
    tab = tab if tab in TAB_IDS else 'overview'
    tabs = dbc.Tabs(
        [
            dbc.Tab(label=label, tab_id=tab_id, id=f'pipe-detail-tab-{tab_id}')
            for tab_id, label in TABS
        ],
        id='pipe-detail-tabs',
        active_tab=tab,
    )
    alerts = [dbc.Alert(problem, color='danger', id='pipes-instance-alert')] if problem else []
    return [
        dcc.Store(id='pipe-detail-meta', data=meta_of(pipe)),
        dcc.Store(id='pipe-detail-edit', data=False),
        dcc.Store(id='pipe-detail-refresh', data=0),
        ### The Data tab's view, kept while other tabs show, and the theme its chart is painted in.
        dcc.Store(id='pipe-data-view', data=(view or None)),
        dcc.Store(id='pipe-data-theme', data=None),
        dcc.Store(id='pipe-action-store', data=None),
        dcc.Store(id='pipe-copy-store', data=None),
        dcc.Store(id='pipe-confirm-store', data=None),
        dcc.Store(id='pipes-follow-store', storage_type='session'),
        dcc.Store(id='pipes-navigate-store', data=None),
        dcc.Download(id='download-dataframe-csv'),
        html.Div(id='pipe-detail-dummy', hidden=True),
        html.Main(
            alerts + [
                build_header(pipe, global_instance, allowed, parameters=parameters),
                html.Div(id='pipe-detail-alert'),
                tabs,
                dcc.Loading(
                    [
                        html.Div(id='pipe-detail-content', className='pipes-detail-content'),
                        ### The active tab as built for its tab and mode (shown if still current).
                        dcc.Store(id='pipe-detail-result', data=None),
                    ],
                    type='dot',
                    delay_show=400,
                    target_components={'pipe-detail-result': 'data'},
                ),
                build_output_panel(),
                build_dialogs(pipe),
            ],
            id='pipe-detail-page',
            className=PAGE_CLASS,
            **{
                'data-ref': pipe_ref(pipe),
                'data-edit': 'false',
                'data-tab': tab,
            },
        ),
    ]


# ------------------------------------------------------------------------------------------------
# Tabs
# ------------------------------------------------------------------------------------------------

def _fact(label: str, value: Any, title: str = '') -> Any:
    return html.Div([html.Dt(label), html.Dd(value, title=title)], className='pipe-fact')


def sync_failed(status: Optional[Dict[str, Any]]) -> bool:
    """Whether a pipe's last recorded sync (`pipe.get_sync_status()`) failed."""
    return bool(status) and pipes_table.status_kind({'status': status}) == 'failing'


def last_sync(status: Optional[Dict[str, Any]], has_data: bool, can_sync: bool = False) -> Any:
    """
    How the last sync went, when, what it wrote and where it ran; a failure's error in full,
    with the header's Sync beside it (`assets/pipes.js` presses it).
    """
    if not status:
        label = 'No sync recorded' if has_data else 'Never synced'
        return html.Div(ui.status('none', label), id='pipe-last-sync', className='mrsm-panel pipe-last-sync')
    failed = sync_failed(status)
    message = str(status.get('message') or '').strip()
    if failed:
        failures = int(status.get('consecutive_failures') or 1)
        label = 'Last sync failed' if failures <= 1 else f'Last {failures:,} syncs failed'
        at = status.get('last_failure') or status.get('last_attempt')
    else:
        label, at = 'Last sync succeeded', status.get('last_success') or status.get('last_attempt')
    facts = []
    when = pipes_table.time_ago(at)
    if when:
        facts.append(html.Span(when, title=str(at)))
    for key, noun in (('rows_inserted', 'inserted'), ('rows_updated', 'updated'), ('rows_upserted', 'upserted')):
        try:
            if status.get(key):
                facts.append(html.Span(f"{int(status[key]):,} {noun}"))
        except (TypeError, ValueError):
            continue
    try:
        if status.get('duration_seconds') is not None:
            seconds = float(status['duration_seconds'])
            facts.append(html.Span('<0.1 s' if seconds < 0.1 else f"{seconds:,.1f} s"))
    except (TypeError, ValueError):
        pass
    if status.get('job'):
        facts.append(html.Span(f"job {status['job']}"))
    elif status.get('source'):
        facts.append(html.Span(SYNC_SOURCES.get(str(status['source']), str(status['source']))))
    head = [ui.status('failed' if failed else 'synced', label), html.Div(facts, className='pipe-last-sync-facts')]
    if failed and can_sync:
        head.append(html.Button('Retry', type='button', id='pipe-status-sync', className='btn btn-sm btn-secondary'))
    children = [html.Div(head, className='pipe-last-sync-head')]
    if failed and message:
        children.append(html.Pre(message, className='pipe-last-sync-error', tabIndex=0))
    return html.Div(
        children, id='pipe-last-sync',
        className='mrsm-panel pipe-last-sync' + (' pipe-last-sync-failed' if failed else ''),
    )


def columns_table(pipe: mrsm.Pipe) -> Any:
    """Each column's role, dtype (declared or inferred) and database type."""
    try:
        db_types, error = pipe.get_columns_types() or {}, ''
    except Exception as e:
        db_types, error = {}, read_error(pipe, e)
    try:
        dtypes = pipe.get_dtypes(infer=True) or {}
    except Exception:
        dtypes = {}
    try:
        declared = pipe.get_dtypes(infer=False) or {}
    except Exception:
        declared = {}
    roles: Dict[str, List[str]] = {}
    for role, column in (pipe.columns or {}).items():
        if column:
            roles.setdefault(str(column), []).append(str(role))
    names = list(dict.fromkeys([*db_types, *dtypes, *roles]))
    if not names:
        return dbc.Alert(error, color='danger') if error else ui.empty_state('No columns yet')
    return ui.table(['Column', 'Role', 'Dtype', 'Database type'], [
        html.Tr([
            html.Td(html.Code(name)),
            html.Td(', '.join(roles.get(name, []))),
            html.Td([
                html.Code(str(dtypes[name])) if dtypes.get(name) else '',
                ui.tag('declared') if name in declared else '',
            ], className='pipe-column-dtype'),
            html.Td(html.Code(str(db_types[name]).replace('_', ' ')) if name in db_types else '—'),
        ])
        for name in names
    ], id='pipe-columns-table')


def overview_tab(pipe: mrsm.Pipe, allowed: bool = False, can_sync: bool = False) -> Any:
    """The last sync, then the rows, times, target, tags and jobs, then the columns and indices."""
    from meerschaum.api.dash.pipes import build_indices_table, build_rowcount_button, get_target_label
    ref = pipe_ref(pipe)
    try:
        exists = pipe.exists()
    except Exception:
        exists = False
    rows, estimated, rows_error = 0, False, ''
    try:
        if exists:
            rows, estimated = pipes_table.get_rowcount(pipe)
    except Exception as e:
        rows, rows_error = None, read_error(pipe, e)
    try:
        newest = pipe.get_sync_time(newest=True) if exists else None
        oldest = pipe.get_sync_time(newest=False) if exists else None
    except Exception:
        newest, oldest = None, None
    time_text = lambda value: pipes_table.sync_time_text(pipes_table._sync_time_fields(value, pipe=pipe))
    try:
        jobs = pipes_table.get_jobs_index(str(pipe.instance_keys), [pipes_table._row_from_pipe(pipe)]).get(ref, [])
    except Exception:
        jobs = []

    rows_value = [html.Span(pipes_table.rows_text({'rows': rows, 'estimated': estimated}))]
    if allowed and estimated:
        rows_value.append(build_rowcount_button(pipe, label='Count'))
    facts = [_fact('Rows', rows_value, title=rows_error)]
    if newest is not None:
        facts.append(_fact('Sync time', time_text(newest), title=str(newest)))
    if oldest is not None:
        facts.append(_fact('Oldest', time_text(oldest), title=str(oldest)))
    facts += [
        _fact('Target', html.Code(get_target_label(pipe))),
        _fact('Instance', html.Code(str(pipe.instance_keys))),
    ]
    declared_precision = (pipe.get_parameters(apply_symlinks=False) or {}).get('precision', None)
    precision = pipe.precision if declared_precision else None
    if precision:
        facts.append(_fact('Precision', f"{precision.get('interval', 1)} {precision.get('unit', '')}".strip()))
    if pipe.tags:
        facts.append(_fact('Tags', html.Div([ui.tag(tag) for tag in pipe.tags], className='pipe-fact-list')))
    if jobs:
        facts.append(_fact('Jobs', html.Div(pipes_table.job_badges(jobs), className='pipe-fact-list')))
    sections = [
        last_sync(pipes_table.get_sync_status(pipe), has_data=bool(rows) or newest is not None, can_sync=can_sync),
        html.Dl(facts, className='mrsm-panel pipe-facts'),
        ui.section('Columns', columns_table(pipe)),
    ]
    indices = build_indices_table(pipe)
    if indices is not None:
        sections.append(ui.section('Indices', indices))
    return html.Div(sections, id='pipe-overview')


def data_tab(
    pipe: mrsm.Pipe,
    allowed: bool = False,
    edit: bool = False,
    can_sync: Optional[bool] = None,
    view: Optional[Dict[str, Any]] = None,
) -> Any:
    """
    The chart and the rows (`pipe_data`), with Download CSV and (in Edit mode, for a viewer who
    may write to the pipe: `can_sync`) Sync rows.
    """
    from meerschaum.api.dash import pipe_data
    from meerschaum.api.dash.pipes import build_sync_documents_body
    can_sync = allowed if can_sync is None else can_sync
    download = dbc.Button(
        'Download CSV', id={'type': 'pipe-download-csv-button', 'index': json.dumps(pipe.meta)},
        size='sm', color='secondary',
    ) if allowed else None
    footer = (
        ui.section('Sync rows', build_sync_documents_body(pipe, authenticated=True))
        if can_sync and edit else None
    )
    return pipe_data.build_tab(pipe, view=view, download=download, footer=footer)


def parameters_tab(pipe: mrsm.Pipe, allowed: bool = False, edit: bool = False) -> Any:
    """The parameters editor; Update only in Edit mode."""
    from meerschaum.api.dash.pipes import build_parameters_body
    editing = allowed and edit
    return build_parameters_body(
        pipe,
        authenticated=allowed,
        read_only=not editing,
        include_relatives=False,
        show_resolve=not editing,
    )


def fetch_text(pipe: mrsm.Pipe) -> str:
    """A non-SQL pipe's `fetch` parameters as YAML."""
    from meerschaum.utils.yaml import yaml
    parameters = pipe.get_parameters(apply_symlinks=False, refresh=True) or {}
    fetch = parameters.get('fetch', None) or {}
    return yaml.dump(fetch) if fetch else '{}\n'


def definition_of(pipe: mrsm.Pipe) -> Dict[str, Any]:
    """
    What says where a pipe's rows come from: its `query`, the `plugin` it is fetched with and
    the `parameters` they read (all empty for a pipe that only receives rows).
    """
    from meerschaum.api.dash._support import get_pipe_query
    kind, _, name = str(pipe.connector_keys).partition(':')
    parameters = pipe.get_parameters(apply_symlinks=False, refresh=True) or {}
    query = get_pipe_query(pipe, apply_symlinks=False, warn=False) if kind == 'sql' else None
    own = {
        key: value for key, value in parameters.items()
        if value not in (None, {}, [], '') and (key == 'fetch' or key not in COMMON_PARAMETERS)
    }
    return {'query': query, 'plugin': (name if kind == 'plugin' else None), 'parameters': own}


def definition_tab(pipe: mrsm.Pipe, allowed: bool = False, edit: bool = False) -> Any:
    """
    The SQL definition of a `sql:` pipe, else the connector or plugin its rows come from and the
    parameters that configure it. In Edit mode, the query or the `fetch` parameters with Update.
    """
    from meerschaum.api.dash.pipes import build_editor, build_sql_body
    from meerschaum.utils.yaml import yaml
    editing = allowed and edit
    definition = definition_of(pipe)
    if str(pipe.connector_keys).startswith('sql:') and (editing or definition['query']):
        ### As written (its `{{ Pipe(...) }}` references kept); Update saves exactly this.
        return build_sql_body(pipe, read_only=not editing, resolve_symlinks=False,
                              show_resolve=not editing)
    plugin = definition['plugin']
    source = (
        _fact('Plugin', dcc.Link(plugin, href='/dash/plugins/installed/' + quote(plugin, safe='')))
        if plugin else _fact('Connector', html.Code(str(pipe.connector_keys)))
    )
    children = [html.Dl(source, className='mrsm-panel pipe-facts')]
    if editing:
        children.append(ui.section('Fetch parameters', [
            build_editor('pipe-fetch-editor', fetch_text(pipe)),
            html.Div(
                html.Div(dbc.Button('Update', id='pipe-fetch-update', n_clicks=0, size='sm'),
                         className='mrsm-page-actions'),
                className='pipes-editor-actions',
            ),
            html.Div(id='pipe-fetch-alert'),
        ]))
    elif definition['parameters']:
        children.append(ui.section('Parameters', build_editor(
            'pipe-definition-parameters', yaml.dump(definition['parameters']), read_only=True,
        )))
    return html.Div(children)


def lineage_tab(pipe: mrsm.Pipe, allowed: bool = False, edit: bool = False, viewer: Any = None) -> Any:
    """The graph of the pipes around this one; in Edit mode, its parents and children to change."""
    from meerschaum.api.dash import pipe_lineage
    from meerschaum.api.dash.pipes import _relation_rows, build_relations_body
    try:
        graph = pipe_lineage.build_lineage(pipe, viewer=viewer, relations=_relation_rows(pipe, viewer=viewer))
    except Exception as e:
        graph = dbc.Alert(read_error(pipe, e), color='danger')
    explore = dcc.Link(
        'Explore graph', href=pipe_lineage.explore_href(pipe),
        className='btn btn-sm btn-secondary pipes-explore-link',
    )
    return html.Div([
        html.Div(explore, className='pipe-lineage-actions'),
        graph,
        (ui.section('Parents and children', build_relations_body(pipe, authenticated=True, new_tab=False))
         if allowed and edit else None),
    ])


def runs_available(instance: Any) -> bool:
    """Whether the instance keeps engine runs the console can read."""
    cached = pipes_table._cache_get(('runs-available', str(instance)), 60.0)
    if cached is not None:
        return cached
    from meerschaum.api.dash import engine
    try:
        engine.get_runs(instance, limit=1)
        available = True
    except Exception:
        available = False
    pipes_table._cache_set(('runs-available', str(instance)), available)
    return available


def _run_pipeline_name(run: Dict[str, Any]) -> Optional[str]:
    record = run.get('run') or {}
    selection = record.get('selection')
    if isinstance(selection, str):
        try:
            selection = json.loads(selection)
        except ValueError:
            selection = None
    if isinstance(selection, dict):
        for snapshot in selection.get('pipeline_definitions') or []:
            if isinstance(snapshot, dict) and snapshot.get('name'):
                return str(snapshot['name'])
    return None


def runs_tab(pipe: mrsm.Pipe) -> Any:
    """The engine runs that selected or synced this pipe, newest first."""
    from meerschaum.api.dash import engine
    try:
        runs = engine.get_runs(pipe.instance_connector, pipe=pipe_ref(pipe), limit=RUNS_LIMIT)
    except Exception as e:
        return dbc.Alert(read_error(pipe, e), color='danger')
    if not runs:
        return ui.empty_state('No runs yet')
    rows = []
    for run in runs:
        record = run.get('run') or {}
        run_id = str(record.get('run_id', ''))
        pipeline = _run_pipeline_name(run)
        started = str(record.get('started', '') or '')
        when = html.Span(pipes_table.time_ago(started) or started[:19].replace('T', ' ') or '—', title=started)
        if pipeline:
            when = dcc.Link(when, href='/dash/pipelines/' + quote(pipeline, safe='') + '?' + urlencode({
                'run_id': run_id, 'instance': str(pipe.instance_keys),
            }), title=run_id)
        try:
            duration = f"{float(run.get('duration_seconds') or 0.0):,.1f} s"
        except (TypeError, ValueError):
            duration = ''
        rows.append(html.Tr([
            html.Td(ui.status(run.get('status'))),
            html.Td(when),
            html.Td(duration, className='mrsm-num'),
            html.Td(', '.join(
                f"{value:,} {key.replace('_', ' ')}"
                for key, value in (run.get('counts') or {}).items() if value
            )),
            html.Td(pipeline or ''),
            html.Td(html.Code(run_id)),
        ]))
    return ui.table(
        ['Status', 'Started', html.Th('Duration', className='mrsm-num'), 'Stages', 'Pipeline', 'Run'],
        rows, id='pipe-runs-table',
    )


def unregistered_state(pipe: mrsm.Pipe, can_register: bool = False) -> Any:
    """`Pipe(...) is not registered.`, with Register (New pipe with its keys) for those who may."""
    register = dbc.Button(
        'Register', id='pipe-detail-register', href=register_href(pipe), color='primary', size='sm',
    ) if can_register else None
    title = pipes_table.pipe_title(pipe.connector_keys, pipe.metric_key, pipe.location_key)
    return ui.empty_state([title, ' is not registered.'], actions=register, id='pipe-detail-unregistered')


def build_tab(
    tab: str,
    pipe: mrsm.Pipe,
    allowed: bool = False,
    edit: bool = False,
    state: Optional[Tuple[Optional[bool], str]] = None,
    can_register: bool = False,
    rights: Optional[Dict[str, bool]] = None,
    view: Optional[Dict[str, Any]] = None,
    viewer: Any = None,
) -> Any:
    """
    The content of one tab (`state`: the pipe's `registration()` when already read). A pipe whose
    instance cannot be read says why; an unregistered pipe offers Register when `can_register`.
    `rights` (`pipe_rights()`) decide what may be changed; without them `allowed` decides all.
    `view` is what the Data tab shows; `viewer` (else the request's) decides the pipes Lineage names.
    """
    registered, problem = state if state is not None else registration(pipe)
    if registered is None:
        return dbc.Alert(problem, color='danger', id='pipe-detail-read-error',
                         className='pipes-read-error')
    if not registered:
        return unregistered_state(pipe, can_register=can_register)
    if rights is None:
        rights = {key: bool(allowed) for key in ('edit', 'sync', 'define_sql', 'read')}
    read = rights.get('read', True)
    write = bool(rights.get('edit'))
    sql = str(pipe.connector_keys).startswith('sql:')
    builders = {
        'overview': lambda: overview_tab(pipe, allowed=read, can_sync=bool(rights.get('sync'))),
        'data': lambda: data_tab(pipe, allowed=read, edit=edit, can_sync=bool(rights.get('sync')), view=view),
        'parameters': lambda: parameters_tab(pipe, allowed=write, edit=edit),
        'definition': lambda: definition_tab(
            pipe, allowed=(write and (not sql or bool(rights.get('define_sql')))), edit=edit,
        ),
        'lineage': lambda: lineage_tab(pipe, allowed=write, edit=edit, viewer=viewer),
        'runs': lambda: runs_tab(pipe),
    }
    return builders.get(tab, builders['overview'])()


# ------------------------------------------------------------------------------------------------
# Actions
# ------------------------------------------------------------------------------------------------

def action_sysargs(
    meta: Dict[str, Any],
    action: str,
    begin: Optional[str] = None,
    end: Optional[str] = None,
) -> Tuple[Optional[List[str]], str]:
    """
    `(sysargs, message)` of a header or Manage action on this pipe: `<action> pipes -c -m -l -i`
    (destructive actions with `--yes`: they were confirmed in the dialog; Clear may take bounds).
    """
    from meerschaum.api.dash.execute import build_pipe_sysargs
    sysargs, message = build_pipe_sysargs(meta, action, confirmed=True)
    if sysargs is None:
        return None, message
    if action == 'clear':
        for flag, value in (('--begin', begin), ('--end', end)):
            value = str(value or '').strip()
            if value:
                sysargs += [flag, value]
    return sysargs, ''


def copy_destination(
    pipe: mrsm.Pipe,
    connector_keys: Optional[str],
    metric_key: Optional[str],
    location_key: Optional[str],
    instance_keys: Optional[str],
) -> Tuple[Optional[Dict[str, Any]], str]:
    """
    `(destination, message)` of the Copy dialog: the new keys and instance (`same_keys` when only
    the instance changes), or `None` and why they cannot be used.
    """
    connector_keys = str(connector_keys or '').strip()
    metric_key = str(metric_key or '').strip()
    location_key = str(location_key or '').strip() or None
    if location_key in ('None', '[None]'):
        location_key = None
    instance_keys = str(instance_keys or pipe.instance_keys).strip()
    if not connector_keys or not metric_key:
        return None, "Enter the new pipe's connector and metric."
    same_keys = (
        connector_keys == str(pipe.connector_keys)
        and metric_key == str(pipe.metric_key)
        and location_key == pipe.location_key
    )
    if same_keys and instance_keys == str(pipe.instance_keys):
        return None, "Change the keys or the instance to copy this pipe."
    new_pipe = mrsm.Pipe(connector_keys, metric_key, location_key, instance=instance_keys)
    registered, problem = registration(new_pipe)
    if registered is None:
        return None, problem
    if registered:
        return None, f"{new_pipe} is already registered."
    return {
        'connector_keys': connector_keys,
        'metric_key': metric_key,
        'location_key': location_key,
        'instance_keys': instance_keys,
        'same_keys': same_keys,
    }, ''


def copy_pipe(
    pipe: mrsm.Pipe,
    destination: Dict[str, Any],
    viewer: Any = None,
) -> Tuple[mrsm.SuccessTuple, mrsm.Pipe]:
    """
    Register a copy of `pipe` with the same parameters under `destination`'s keys. An explicit
    `target` is left out when the keys change, so the copy gets its own table. The copy keeps the
    pipe's locks; its access is the viewer's (`pipe_writes.register_pipe`: they own it, in their
    primary team), as `copy pipes` resets it.
    """
    from copy import deepcopy
    from meerschaum.api.dash import pipe_writes
    parameters = deepcopy(pipe.get_parameters(apply_symlinks=False, refresh=True) or {})
    if not destination.get('same_keys'):
        for key in ('target', 'target_name', 'target_table', 'target_table_name'):
            parameters.pop(key, None)
    parameters.pop('access', None)
    new_pipe = mrsm.Pipe(
        destination['connector_keys'],
        destination['metric_key'],
        destination['location_key'],
        instance=destination['instance_keys'],
    )
    success, message = pipe_writes.register_pipe(new_pipe, parameters, viewer=viewer)
    if not success:
        return (False, message), new_pipe
    return (True, f"Copied {pipe} to {new_pipe}."), new_pipe


def copy_sysargs(pipe: mrsm.Pipe, instance_keys: str, copy_rows: bool = True) -> List[str]:
    """
    `copy pipes <instance>`: register this pipe on another instance under the same keys and
    (with `copy_rows`) copy its rows.
    """
    return [
        'copy', 'pipes', str(instance_keys),
        '-c', str(pipe.connector_keys),
        '-m', str(pipe.metric_key),
        '-l', str(pipe.location_key) if pipe.location_key is not None else 'None',
        '-i', str(pipe.instance_keys),
        '--sync-data', ('all' if copy_rows else 'nothing'),
        '--yes',
    ]
