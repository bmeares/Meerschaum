#! /usr/bin/env python3
# vim:fenc=utf-8

"""
The Pipelines pages, backed by the Syncing Engine:

- `/dash/pipelines`: the Pipelines registered on the console's global instance (the registry);
- `/dash/pipelines/new`: the New Pipeline stepper (Name, Members, Traversal, Review);
- `/dash/pipelines/explore`: the connected graph of a Pipe chosen there (or by `?pipe=`), read-only;
- `/dash/pipelines/<name>`: one Pipeline (Canvas and Runs, read-only until Edit).

Each is built per request (`route`), so it carries its registry and name.
"""

from urllib.parse import parse_qs, urlparse, unquote, urlencode, quote

from meerschaum.api import CHECK_UPDATE
from meerschaum.utils.packages import import_html, import_dcc
from meerschaum.api.dash import ui
from meerschaum.api.dash.components import build_icon, build_pages_navbar
from meerschaum.api.dash.pipeline_management import (
    build_member_panel, build_detail_header, build_manage_dialogs, build_view_tabs, field, find_input,
)
html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)
import dash_bootstrap_components as dbc

from meerschaum.connectors import instance_types
from meerschaum.utils.misc import get_connector_labels

STATUS_OPTIONS = [
    {'label': 'Any status', 'value': 'any'},
    {'label': 'Running', 'value': 'running'},
    {'label': 'Succeeded', 'value': 'succeeded'},
    {'label': 'Failed', 'value': 'failed'},
]

#: Path segments that are pages, not Pipeline names.
RESERVED = ('new', 'explore')


def _query(href):
    return parse_qs(urlparse(href or '').query)


def _registry(query):
    from meerschaum.api.dash.instances import display_instance_keys
    return display_instance_keys(query.get('instance', [None])[0])


def _instance_options():
    from meerschaum.api.dash.components import usable_instance_keys
    return [
        {'label': key, 'value': key}
        for key in usable_instance_keys(list(get_connector_labels(*instance_types)))
    ]


def _navbar(registry):
    navbar = build_pages_navbar(instance_select=True)
    for component in _walk(navbar):
        if getattr(component, 'id', None) == 'pages-instance-select':
            component.value = registry
    return navbar


def _walk(node):
    if isinstance(node, (list, tuple)):
        for child in node:
            yield from _walk(child)
        return
    if node is None or isinstance(node, (str, int, float)):
        return
    yield node
    yield from _walk(getattr(node, 'children', None))


def route(pathname, href=None):
    """The layout of a Pipelines path. Legacy `?pipeline=` / `?name=` links redirect."""
    query = _query(href)
    rest = (pathname or '')[len('/dash/pipelines'):].strip('/')
    if not rest:
        legacy = (query.get('pipeline') or query.get('name') or [None])[0]
        # Old standalone lineage links carried a pipe and sometimes the literal `None` name.
        # They describe a Pipe graph, not a saved Pipeline.
        if query.get('pipe') and legacy in (None, '', 'None', 'null'):
            keep = {key: values[0] for key, values in query.items()
                    if key in ('pipe', 'instance') and values and values[0]}
            return [html.Div(**{'data-mrsm-redirect': '/dash/pipelines/explore?' + urlencode(keep)})]
        if legacy:
            keep = {key: values[0] for key, values in query.items()
                    if key in ('instance', 'run_id', 'run') and values and values[0]}
            if 'run' in keep:
                keep['run_id'] = keep.pop('run')
            target = '/dash/pipelines/' + quote(legacy, safe='') + (('?' + urlencode(keep)) if keep else '')
            return [html.Div(**{'data-mrsm-redirect': target})]
    if rest == 'explore' and not query.get('instance'):
        ref = (query.get('pipe') or [''])[0]
        if ref.count('|') == 3:
            query['instance'] = [ref.split('|', 1)[0]]
    registry = _registry(query)
    if not rest:
        layout = list_layout(registry)
    elif rest == 'new':
        layout = new_layout(registry, query)
    elif rest == 'explore':
        layout = explore_layout(registry, query)
    else:
        layout = detail_layout(unquote(rest.split('/', 1)[0]), registry, query)
    return _with_instance_alert(layout, query)


def _with_instance_alert(layout, query):
    """A refused (or invalid) requested or global instance is named above the page."""
    from meerschaum.api.dash.instances import instance_problem
    problem = instance_problem(query.get('instance', [None])[0])
    if not problem:
        return layout
    main = layout[-1]
    main.children = [dbc.Alert(problem, color='danger', id='pipelines-instance-alert')] + list(main.children)
    return layout


def _may_register() -> bool:
    """Whether the viewer may create Pipelines (`pipes:register`)."""
    from meerschaum.api.dash import access
    try:
        return access.current_viewer().can('pipes:register')
    except Exception:
        return False


def list_layout(registry):
    """The registry's Pipelines: searched, filtered and sorted in the browser (`assets/pipeline_list.js`)."""
    actions = [dcc.Link('Explore', href='/dash/pipelines/explore', className='btn btn-secondary')]
    if _may_register():
        actions.append(dbc.Button('New Pipeline', href='/dash/pipelines/new', id='pipelines-new-button'))
    return [
        _navbar(registry),
        dcc.Location('pipelines-list-location', refresh=False),
        ui.page('Pipelines', [
            html.Div(id='pipelines-list-alert'),
            ui.filters(
                find_input('pipelines-search', 'Search'),
                html.Div(dcc.Dropdown(id='pipelines-find-pipe', options=[], placeholder='Any pipe', clearable=True),
                         className='pipelines-find-pipe'),
                html.Select([
                    html.Option('Name A to Z', value='name'),
                    html.Option('Name Z to A', value='name-desc'),
                    html.Option('Most recent run', value='recent'),
                    html.Option('Run status', value='status'),
                    html.Option('Most members', value='members'),
                ], id='pipelines-sort', className='form-select', **{'aria-label': 'Sort Pipelines'}),
            ),
            ### Lazy row history never hides or replaces the runbook.
            dcc.Loading(html.Div(id='pipelines-list', className='pipelines-list'), type='dot',
                        target_components={'pipelines-list': 'children'}),
        ], actions=actions,
            meta=html.Span(id='pipelines-visible-count', role='status', **{'aria-live': 'polite'}),
            id='pipelines-list-page', **{'data-registry': registry}),
    ]


def _access_fields():
    """The New Pipeline stepper's Team and Visibility, prefilled with the viewer's primary team."""
    from meerschaum.api.dash import access
    from meerschaum.api.dash.new_pipe import team_options
    try:
        teams, team = team_options(access.current_viewer())
    except Exception:
        teams, team = [{'label': access.EVERYONE, 'value': access.EVERYONE}], access.EVERYONE
    return [
        field('Team', dbc.Select(id='pipeline-new-team', options=teams, value=team)),
        field('Visibility', dbc.Select(id='pipeline-new-visibility', value='team', options=[
            {'label': label, 'value': value} for value, label in access.VISIBILITIES])),
    ]


def _traversal_fields(kind):
    """Whether the new Pipeline follows its members' parents (or children), and how far."""
    return html.Div([
        dbc.Checkbox(id=f'pipeline-new-{kind}', label=f'Include {kind}', value=False),
        field('Levels', dbc.Input(id=f'pipeline-new-{kind}-depth', type='number', min=1, step=1,
                                  placeholder='All')),
    ], className='mrsm-panel pipeline-traversal')


def new_layout(registry, query):
    """The New Pipeline stepper; nothing is saved before Create."""
    members = [ref for value in query.get('members', []) for ref in value.split(',') if ref]
    steps = [('name', 'Name'), ('members', 'Members'), ('traversal', 'Traversal'), ('review', 'Review')]
    step = lambda key, *children: html.Section(list(children), className='pipeline-new-step', **{'data-step': key})
    return [
        _navbar(registry),
        dcc.Location('pipeline-new-location', refresh=False),
        dcc.Store(id='pipelines-navigate'),
        dcc.Store(id='pipeline-new-prefill', data={'members': members, 'registry': registry}),
        dcc.Store(id='pipeline-new-drafts', storage_type='local'),
        dcc.Store(id='pipeline-new-draft', data=None),
        ui.page('New Pipeline', [
            html.Div([
                dbc.Button('Resume draft', id='pipeline-new-resume', size='sm', color='secondary'),
                dbc.Button('Start over', id='pipeline-new-start-over', size='sm', color='secondary'),
            ], id='pipeline-new-restore', className='pipeline-draft-restore', hidden=True),
            html.Ol([
                html.Li(html.Button(label, id={'type': 'pipeline-new-step', 'index': key}, n_clicks=0),
                        **{'data-step': key})
                for key, label in steps
            ], className='pipeline-stepper', id='pipeline-new-stepper'),
            html.Div(id='pipeline-new-alert'),
            step('name',
                 field('Name', dbc.Input(id='pipeline-new-name', debounce=False, autoComplete='off')),
                 ### Who the new Pipeline belongs to: the viewer's primary team, visible to it.
                 html.Div(_access_fields(), className='pipeline-fields')),
            step('members', build_member_panel('pipeline-new', registry, _instance_options())),
            step('traversal', html.Div([_traversal_fields('parents'), _traversal_fields('children')],
                                       className='pipeline-fields')),
            step('review',
                 dcc.Loading(html.Div(id='pipeline-new-review'), type='dot',
                             target_components={'pipeline-new-review': 'children'}),
                 dbc.Checkbox(id='pipeline-new-apply-tags', label='Apply these tags', value=True)),
            html.Div([
                dbc.Button('Back', id='pipeline-new-back', color='secondary'),
                dbc.Button('Next', id='pipeline-new-next'),
                dbc.Button('Create', id='pipeline-new-create'),
            ], className='pipeline-new-actions'),
        ], narrow=True, back=('Pipelines', '/dash/pipelines'), id='pipeline-new-page',
            **{'data-step': 'name', 'data-registry': registry}),
    ]


def explore_layout(registry, query):
    """One Pipe's connected graph, read-only, with Save as Pipeline. The Pipe is chosen here."""
    from meerschaum.api.dash.pipe_refs import ref_label
    ref = (query.get('pipe') or [''])[0]
    ### Shown with a graph (`render_explore`).
    actions = [
        dbc.Button('Open pipe', id='pipeline-explore-open', color='secondary', style={'display': 'none'}),
        dbc.Button('Save as Pipeline', id='pipeline-explore-save', style={'display': 'none'}),
    ]
    return [
        _navbar(registry),
        dcc.Location('pipeline-explore-location', refresh=False),
        ui.page('Explore', [
            ui.filters(html.Div(dcc.Dropdown(
                id='pipeline-explore-pipe', value=ref or None, placeholder='Choose a pipe', clearable=False,
                ### A value without its option would be dropped before the options arrive.
                options=[{'label': ref_label(ref), 'value': ref}] if ref.count('|') == 3 else [],
            ), className='pipeline-explore-pipe')),
            dcc.Loading(html.Div(id='pipeline-explore-graph', className='pipeline-workspace pipeline-explore'),
                        target_components={'pipeline-explore-graph': 'children'},
                        type='dot'),
        ], actions=actions, back=('Pipelines', '/dash/pipelines'),
            id='pipeline-explore-page', **{'data-registry': registry}),
    ]


def _pipeline_rights(name, registry):
    from meerschaum.api.dash import access
    from meerschaum.api.dash.pipeline_management import pipeline_rights
    try:
        return pipeline_rights(access.current_viewer(), name, registry)
    except Exception:
        return {}


def _stores(state, view):
    """The page's state, from what it opens with (`opening_state`)."""
    from meerschaum.api.dash.pipeline_editing import initial_draft
    dummies = ('pipeline-run-stream-dummy', 'pipeline-edit-mode-dummy', 'pipeline-inspector-guard',
               'pipeline-current-run-dummy', 'pipeline-stage-status-dummy', 'pipeline-run-follow-dummy')
    definition = state['definition']
    of_run = lambda key, empty: dcc.Store(id=key, **state['props'].get(key, {'data': empty}))
    return [
        dcc.Store(id='pipelines-navigate'),
        dcc.Interval(id='pipelines-interval', interval=(15 * 1000), n_intervals=0),
        dcc.Store(id='pipeline-definition', data=definition),
        dcc.Store(id='pipeline-draft', data=initial_draft(definition) if definition else None),
        dcc.Store(id='pipeline-layout-draft'),
        ### The tab shown (`assets/pipelines.js`): Runs is read only once it is open.
        dcc.Store(id='pipeline-view', data=view),
        dcc.Store(id='pipeline-live-run', data=None),
        dcc.Store(id='pipeline-edit-mode', data=False),
        dcc.Store(id='pipeline-edge-proposal', data=None),
        dcc.Store(id='pipeline-canvas-prefs', storage_type='local'),
        dcc.Store(id='pipeline-selection'),
        dcc.Store(id='pipeline-selected-run'),
        dcc.Store(id='pipeline-inspector-result'),
        dcc.Store(id='pipeline-context'),
        dcc.Store(id='pipeline-node-run'),
        dcc.Store(id='pipeline-node-runs', data=[]),
        dcc.Store(id='pipeline-node-events'),
        ### The selected run of this Pipeline: its members' outputs are scoped to it.
        of_run('pipeline-current-run', None),
        dcc.Store(id='pipeline-member-output', data=None),
        dcc.Store(id='pipeline-node-statuses', data={}),
        dcc.Store(id='pipeline-analysis'),
        of_run('pipeline-stage-statuses', {}),
        of_run('pipeline-stage-reasons', {}),
        dcc.Store(id='pipelines-events-store', data={} if state['opened'] is None else {'opened': state['opened']}),
        ### Live runs: the run to follow over `/engine/runs/{run_id}/events/stream`, which
        ### runs stream (`assets/pipeline_events.js`), and the refresh its events ask for.
        dcc.Store(id='pipeline-run-follow', data=None),
        dcc.Store(id='pipeline-run-streams', data={}),
        dcc.Store(id='pipeline-run-tick', data=0),
        *[html.Div(id=dummy, hidden=True) for dummy in dummies],
    ]


def _canvas_panel(registry, definition):
    """The Canvas tab: the graph, the pipe chosen on it, Add Pipe and the output of a sync."""
    definition = definition or {}
    return html.Section(html.Div([
        html.Details([
            html.Summary('Add Pipe', title='Close'),
            build_member_panel('pipeline', registry, _instance_options()),
            dbc.Checkbox(id='pipeline-draft-parents', label='Include parents', value=bool(definition.get('parents'))),
            dbc.Checkbox(id='pipeline-draft-children', label='Include children',
                         value=bool(definition.get('children'))),
        ], id='pipeline-draft-editor'),
        html.Div(id='pipelines-graph-div'),
        html.Aside(id='pipeline-inspector', hidden=True, **{'aria-label': 'Pipe'}),
        html.Div([
            html.Div([
                dbc.Button('Cancel sync', id='pipeline-cancel-node-run', color='danger', outline=True,
                           size='sm', style={'display': 'none'}),
                html.Button(build_icon('x'), id='pipeline-output-close', title='Close output',
                            className='btn btn-secondary btn-sm', **{'aria-label': 'Close output'}),
            ], className='pipeline-output-header'),
            html.Div([
                dcc.Dropdown(id='pipeline-output-tab', options=[], placeholder='Pipe output',
                             clearable=False),
                html.Div(id='pipeline-node-run-label'),
                html.Div(id='pipeline-cancel-alert'),
                html.Div(id='pipeline-node-stream-dummy', hidden=True),
                html.Pre(id='pipeline-node-output', className='mrsm-output', tabIndex=0),
                html.Div(id='pipeline-node-alert'),
            ], id='pipeline-pipe-output'),
            html.Div([html.Div(id='pipeline-command-label'),
                      html.Pre(id='pipeline-command-output', className='mrsm-output', tabIndex=0)],
                     id='pipeline-whole-output'),
        ], id='pipeline-output-dock', className='pipeline-output-empty'),
    ], className='pipeline-workspace', id='pipeline-workspace',
        **{'data-pane': 'graph', 'data-edit': 'false', 'data-dirty': 'false'}),
        id='pipeline-workspace-panel', role='tabpanel', **{'aria-labelledby': 'pipeline-view-workspace'})


def _runs_panel(options=None):
    """The Runs tab: the history, then the chosen run's timeline or table and its output."""
    return html.Section([
        ui.filters(
            find_input('pipelines-run-id-input', 'Run ID', type='text', debounce=True),
            find_input('pipelines-pipe-input', 'Pipe', placeholder="Pipe('sql:main', 'counts')", type='text',
                       debounce=True),
            html.Div(dbc.Select(id='pipelines-status-select', options=STATUS_OPTIONS, value='any'),
                     role='group', **{'aria-label': 'Run status'}),
            dbc.Button('Filter', id='pipelines-filter-button', color='secondary'),
        ),
        html.Div(id='pipelines-runs-div', className='pipelines-runs'),
        html.Div(id='pipelines-gantt-div'),
        ui.section('Output', [
            html.Pre('', id='pipelines-events-pre', className='mrsm-output pipeline-run-output', tabIndex=0),
        ], actions=html.Div(dcc.Dropdown(
            id='pipeline-log-stage', options=options or [], placeholder='All members', clearable=True,
        ), className='pipeline-log-stage')),
    ], id='pipeline-runs-panel', role='tabpanel', **{'aria-labelledby': 'pipeline-view-runs'})


def detail_layout(name, registry, query=None):
    """One Pipeline: header, why its last run failed, Canvas | Runs, Edit mode and Manage dialogs."""
    from meerschaum.api.dash.pipeline_runs import opening_state, failure_notice, run_state
    query = query or {}
    view = ('runs' if query.get('tab') == ['runs'] or any(query.get(key) for key in ('run_id', 'status', 'pipe'))
            else 'workspace')
    state = opening_state(name, registry, view)
    return [
        _navbar(registry),
        dcc.Location('pipelines-location', refresh=False),
        html.Main(
            [
                build_detail_header(name, registry, rights=_pipeline_rights(name, registry), last_run=run_state(state['run'])),
                html.Div(id='pipelines-alert-div'),
                html.Div(id='pipeline-run-alert'),
                html.Div(id='pipeline-manage-alert'),
                html.Div(id='pipeline-edit-alert'),
                html.Div(failure_notice(state['detail'], registry), id='pipeline-failure', className='pipeline-read-only'),
                ### Compatibility: the selected Pipeline and its saved name, fixed by the path.
                dcc.Dropdown(id='pipeline-saved-name', options=[{'label': name, 'value': name}],
                             value=name, clearable=False, style={'display': 'none'}),
                dbc.Input(id='pipeline-name-input', value=name, type='hidden'),
                *_stores(state, view),
                build_view_tabs(view),
                _canvas_panel(registry, state['definition']),
                _runs_panel(**state['props'].get('pipeline-log-stage', {})),
                build_manage_dialogs(),
            ],
            id='pipelines-page', className='mrsm-page pipeline-detail-page',
            **{'data-view': view, 'data-pipeline': name, 'data-registry': registry},
        ),
    ]
