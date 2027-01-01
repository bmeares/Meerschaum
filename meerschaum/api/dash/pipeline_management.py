"""
The pieces of the Pipelines pages: the styled `Pipeline('name')`, the member panel shared by the
New Pipeline stepper and Edit mode, the detail page's header, Edit bar and Manage dialogs.
"""
import json
from urllib.parse import quote, urlencode

from meerschaum.api.dash import ui
from meerschaum.utils.packages import import_html, import_dcc
import dash_bootstrap_components as dbc
html, dcc = import_html(), import_dcc()


def pipeline_path(name, **query) -> str:
    """The detail page of a Pipeline, with optional query parameters."""
    query = {key: value for key, value in query.items() if value}
    return '/dash/pipelines/' + quote(str(name), safe='') + (('?' + urlencode(query)) if query else '')


def pipeline_title(name):
    """
    `Pipeline('name')` styled like the CLI's `pipeline_repr()` (a bold `Pipeline(` and `)`, the
    name like a metric key).
    """
    return html.Span([
        html.Span('Pipeline(', className='mrsm-repr-type'),
        html.Span(repr(str(name)), className='mrsm-repr-name'),
        html.Span(')', className='mrsm-repr-type'),
    ], className='mrsm-pipeline-repr')


def _icon_button(icon, label, **kwargs):
    """A quiet button with only an icon, named for screen readers."""
    from meerschaum.api.dash.components import build_icon
    return html.Button(build_icon(icon), title=label, className='btn btn-secondary btn-sm pipeline-icon-button',
                       **{'aria-label': label}, **kwargs)


def field(label, control, **kwargs):
    """A form field: its label above the control."""
    return html.Div([dbc.Label(label, html_for=control.id), control],
                    className=('pipeline-field ' + kwargs.pop('className', '')).strip(), **kwargs)


def find_input(id, label, **kwargs):
    """A row's text filter, its label read by screen readers and shown as the placeholder."""
    return html.Div([
        dbc.Label(label, html_for=id, class_name='visually-hidden'),
        dbc.Input(id=id, **{'type': 'search', 'placeholder': label, **kwargs}),
    ], className='mrsm-search')


def runs_placeholder():
    """A card's Runs before they load: a fixed-height slot, replaced in place."""
    return html.Div(dbc.Spinner(size='sm', color='secondary'), className='pipeline-runs-placeholder',
                    role='status', **{'aria-label': 'Loading runs'})


def count_label(count, noun):
    """`1 member`, `2 members`."""
    return f"{count} {noun}" + ('' if count == 1 else 's')


def resolved_refs(run):
    """The pipes a run of a Pipeline synced, its followed parents and children included."""
    selection = ((run or {}).get('run') or {}).get('selection')
    if isinstance(selection, str):
        try:
            selection = json.loads(selection)
        except ValueError:
            return []
    refs = selection.get('resolved_targets') if isinstance(selection, dict) else None
    return [str(ref) for ref in refs] if isinstance(refs, list) else []


def pipes_label(definition, latest_run=None):
    """
    How many Pipes a Pipeline syncs: its members, with the parents or children it follows
    counted from its latest run when there is one (`3 Pipes`), else named (`1 Pipe + children`).
    """
    definition = definition or {}
    targets = definition.get('targets') or []
    parents, children = definition.get('parents'), definition.get('children')
    if not parents and not children:
        return count_label(len(targets), 'Pipe')
    resolved = resolved_refs(latest_run)
    if resolved:
        return count_label(len(resolved), 'Pipe')
    follows = 'parents and children' if parents and children else ('parents' if parents else 'children')
    return f"{count_label(len(targets), 'Pipe')} + {follows}"


def build_member_panel(prefix, registry, instance_options):
    """
    Search existing Pipes on any instance and register new ones (applied when the draft is
    saved or created). `prefix` keeps the stepper's and Edit mode's ids apart.
    """
    return html.Div([
        field('Members', dcc.Dropdown(id=f'{prefix}-draft-members', options=[], multi=True, closeOnSelect=True,
                                      placeholder='Choose pipes')),
        html.Div([
            field('Instance', dcc.Dropdown(id=f'{prefix}-add-instance', options=instance_options,
                                           value=str(registry), clearable=False)),
            dbc.Button('Find Pipes', id=f'{prefix}-add-find', color='secondary'),
        ], className='pipeline-add-find-row'),
        html.Details([
            html.Summary('New pipe'),
            html.Div([
                field('Connector', dbc.Input(id=f'{prefix}-add-connector', placeholder='sql:main')),
                field('Metric', dbc.Input(id=f'{prefix}-add-metric', placeholder='orders')),
                field('Location', dbc.Input(id=f'{prefix}-add-location', placeholder='None')),
            ], className='pipeline-fields'),
            field('Parameters', dbc.Textarea(id=f'{prefix}-add-parameters', value='{}')),
            dbc.Button('Add new Pipe', id=f'{prefix}-add-register', color='secondary'),
        ], className='pipeline-add-new'),
        html.Div(id=f'{prefix}-add-alert'),
        dcc.Store(id=f'{prefix}-member-options', data={'options': []}),
    ], className='pipeline-member-panel')


#: What a Pipeline's page may offer: `(right, label)` of its header's Manage menu.
MANAGE_ITEMS = (
    ('analyze', 'Analyze tags', 'pipeline-analyze'),
    ('schedule', 'Schedule', 'pipeline-manage-schedule'),
    ('copy', 'Copy', 'pipeline-manage-copy'),
    ('rename', 'Rename', 'pipeline-manage-rename'),
    ('clear', 'Clear', 'pipeline-manage-clear'),
    ('drop', 'Drop', 'pipeline-manage-drop'),
    ('delete', 'Delete', 'pipeline-delete'),
)


def pipeline_rights(viewer, name, registry):
    """
    What the viewer may do on a Pipeline's page: `sync`, `edit`, and each Manage item (every
    member visible and theirs to change for the ones that touch members).
    """
    from meerschaum.api.dash import access
    rights = {key: False for key in ('sync', 'edit') + tuple(item for item, _, _ in MANAGE_ITEMS)}
    if viewer is None:
        return {key: True for key in rights}
    try:
        parameters = access.pipeline_registry_parameters(name, registry)
        if parameters and not access.can_see_pipe(viewer, parameters, instance=registry):
            return rights
        members_ok = access.may_sync_pipeline(viewer, name, registry)[0] if parameters else True
        editable = access.can_edit_pipe(viewer, parameters or {}, 'pipes:write', instance=registry)
    except Exception:
        return rights
    rights.update({
        'sync': members_ok and viewer.can('pipes:write'),
        'edit': editable,
        'analyze': members_ok and editable,
        'schedule': members_ok and viewer.can('jobs:write'),
        'copy': members_ok and viewer.can('pipes:register'),
        'rename': editable,
        'clear': members_ok and viewer.can('pipes:delete'),
        'drop': members_ok and viewer.can('pipes:drop'),
        'delete': access.can_edit_pipe(viewer, parameters or {}, 'pipes:delete', instance=registry),
    })
    return rights


def build_detail_header(name, registry, rights=None, last_run=None):
    """
    The header of a Pipeline's page: its name, the state of its `last_run`, then what the viewer
    may do (`rights`, from `pipeline_rights`): Manage, Edit, Plan and Sync, or Edit mode's own.
    """
    rights = rights if rights is not None else {}
    shown = lambda key: (None if rights.get(key, True) else {'display': 'none'})
    items = [
        dbc.DropdownMenuItem(label, id=item_id, n_clicks=0, style=shown(key),
                             class_name='text-danger' if key in ('clear', 'drop', 'delete') else None)
        for key, label, item_id in MANAGE_ITEMS
    ]
    items.insert(4, dbc.DropdownMenuItem(divider=True))
    any_item = any(rights.get(key, True) for key, _, _ in MANAGE_ITEMS)
    return html.Div([
        ui.page_header(
            pipeline_title(name), title_id='pipeline-title', back=('Pipelines', '/dash/pipelines'),
            meta=[
                html.Span(last_run, id='pipeline-last-run', className='pipeline-read-only'),
                dbc.Badge('Draft', id='pipeline-draft-badge', color='warning', className='pipeline-edit-only'),
                html.Span(id='pipeline-draft-notice', className='pipeline-unsaved-count'),
            ],
            actions=[
                dbc.DropdownMenu(items, label='Manage', color='secondary', align_end=True,
                                 id='pipeline-manage-menu', className='pipeline-read-only',
                                 style=(None if any_item else {'display': 'none'})),
                dbc.Button('Edit', id='pipeline-edit-toggle', n_clicks=0, color='secondary',
                           className='pipeline-read-only', style=shown('edit')),
                dbc.Button('Plan', id='pipeline-plan-open', n_clicks=0, color='secondary',
                           className='pipeline-read-only'),
                dbc.Button('Cancel run', id='pipeline-cancel-current', n_clicks=0, color='danger',
                           outline=True, style={'display': 'none'}),
                dbc.Button('Sync', id='pipeline-run-now', n_clicks=0, className='pipeline-read-only',
                           style=shown('sync')),
                dbc.Button('Undo', id='pipeline-draft-undo', color='secondary', className='pipeline-edit-only'),
                dbc.Button('Redo', id='pipeline-draft-redo', color='secondary', className='pipeline-edit-only'),
                dbc.Button('Discard', id='pipeline-draft-discard', color='secondary', className='pipeline-edit-only'),
                dbc.Button('Save', id='pipeline-draft-save', color='primary', className='pipeline-edit-only'),
            ],
        ),
        html.Div([
            dbc.Button('Resume draft', id='pipeline-draft-resume', size='sm', color='secondary'),
            dbc.Button('Start over', id='pipeline-draft-start-over', size='sm', color='secondary'),
        ], id='pipeline-draft-restore', className='pipeline-draft-restore', hidden=True),
    ], className='pipeline-detail-header')


def build_view_tabs(view='workspace'):
    """The page's tabs (Canvas and Runs), with Output and Refresh at the end of their row."""
    tab = lambda label, key: html.Li(html.Button(
        label, id=f'pipeline-view-{key}', role='tab',
        className='nav-link' + (' active' if view == key else ''),
        **{'aria-selected': str(view == key).lower()}), className='nav-item', role='presentation')
    return html.Div([
        html.Ul([tab('Canvas', 'workspace'), tab('Runs', 'runs')], className='nav nav-tabs', role='tablist',
                **{'aria-label': 'Pipeline views'}),
        dbc.Button('Output', id='pipeline-view-output', size='sm', color='secondary', disabled=True),
        _icon_button('refresh', 'Refresh', id='pipelines-refresh-button'),
    ], className='pipeline-tabs-row')


def job_buttons(name, status, viewer):
    """What the viewer may do with a job of the Pipeline: start or stop it, or copy its settings."""
    button = lambda label, kind: dbc.Button(label, id={'type': f'pipeline-job-{kind}', 'index': name}, size='sm',
                                            color='secondary')
    active = status in ('running', 'paused')
    return html.Div([
        button('Start', 'start') if not active and viewer.can('jobs:execute') else None,
        button('Stop', 'stop') if active and viewer.can('jobs:stop') else None,
        button('Use settings', 'copy') if viewer.can('jobs:write') else None,
    ])


def build_manage_dialogs():
    """Plan, Analyze, Schedule, Copy and Rename dialogs, and the destructive confirmations."""
    modal = lambda id, title, body, footer=None, size='lg': dbc.Modal([
        dbc.ModalHeader(dbc.ModalTitle(title)),
        dbc.ModalBody(body),
        *([dbc.ModalFooter(footer)] if footer else []),
    ], id=id, is_open=False, size=size, scrollable=True, className='pipeline-dialog')
    return html.Div([
        modal('pipeline-plan-modal', 'Plan', html.Div(id='pipeline-plan-body'), size='xl'),
        modal('pipeline-analyze-modal', 'Analyze tags', [
            html.Div(id='pipeline-analysis-alert'),
            html.Div(id='pipeline-analysis-preview'),
        ], dbc.Button('Apply proposed tags', id='pipeline-apply-tags', color='primary', disabled=True)),
        modal('pipeline-schedule-modal', 'Schedule', [
            html.Div(id='pipeline-job-settings-notice'),
            html.Div([
                field('Job name', dbc.Input(id='pipeline-job-name')),
                field('Schedule', dbc.Input(id='pipeline-job-schedule', placeholder='every 5 minutes')),
                field('Workers', dbc.Input(id='pipeline-job-workers', type='number', min=1, step=1, value=4)),
                field('Retries', dbc.Input(id='pipeline-job-retries', type='number', min=0, step=1, value=0)),
            ], className='pipeline-fields'),
            dbc.Checkbox(id='pipeline-job-force', label='Allow flushes', value=False),
            html.Div(id='pipeline-jobs', className='pipeline-jobs'),
        ], dbc.Button('Create scheduled job', id='pipeline-job-create')),
        modal('pipeline-copy-modal', 'Copy', [
            field('New name', dbc.Input(id='pipeline-copy-name')),
            html.Div(id='pipeline-copy-alert'),
        ], dbc.Button('Copy', id='pipeline-copy-confirm'), size='md'),
        modal('pipeline-rename-modal', 'Rename', [
            field('New name', dbc.Input(id='pipeline-rename-name')),
            html.Div(id='pipeline-rename-alert'),
        ], dbc.Button('Rename', id='pipeline-rename-confirm'), size='md'),
        dcc.ConfirmDialog(id='pipeline-destructive-confirm'),
        dcc.Store(id='pipeline-destructive-action'),
        dcc.ConfirmDialog(id='pipeline-delete-confirm'),
        dcc.Store(id='pipeline-delete-target'),
    ])
