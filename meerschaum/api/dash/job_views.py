"""Render job cards, the Jobs and Runs tables, one job's page, and their controls."""

from __future__ import annotations

import json
import time
from datetime import datetime, timezone

from meerschaum.utils.typing import List, Dict, Any, Optional, Tuple, WebState
from meerschaum.utils.packages import attempt_import, import_html, import_dcc
from meerschaum.api import CHECK_UPDATE
from meerschaum.jobs import Job, get_jobs
from meerschaum.api.dash import jobs as console_jobs, ui
from meerschaum.api.dash.components import build_icon
from meerschaum.api.dash.job_logs import JOB_LOGS_REFRESH_MS, build_log_viewer, job_error
from meerschaum.api.dash.jobs import (
    EXECUTOR_KEYS, JOB_GROUPS, JOBS_REFRESH_MS, STATE_LABELS, _parse_ts, _stamp,
    job_group, job_health, job_last_result, job_last_run, job_next_run, job_status_summary,
    time_ago,
)

dbc = attempt_import('dash_bootstrap_components', lazy=False, check_update=CHECK_UPDATE)
html, dcc = import_html(), import_dcc()


def get_jobs_cards(state: WebState):
    """
    Build cards and alerts lists for jobs (the web terminal page's Jobs button): the jobs the
    session's viewer may see.
    """
    jobs = (
        console_jobs.get_job_snapshots()
        if EXECUTOR_KEYS in ('local', 'systemd')
        else get_jobs(executor_keys=EXECUTOR_KEYS, include_hidden=False)
    )
    session_id = state['session-store.data'].get('session-id', None)
    is_authenticated = console_jobs.may_manage_jobs(session_id) or console_jobs.job_rights().get('logs', False)

    cards = []

    for name, job in jobs.items():
        if console_jobs.is_automatic_job(job) or not console_jobs.job_visible_to_session(job, session_id):
            continue
        cards.append(build_job_card(job, authenticated=is_authenticated))

    return cards, []


def build_archived_run_row(record: Dict[str, Any], now: Optional[datetime] = None) -> Any:
    """
    A run whose output has expired, as a row of the Runs table: its result, when it ended and its
    command, with the identity the server retains (it has no logs and no actions).
    """
    from urllib.parse import urlencode
    metadata = record.get('metadata', {})
    execution = metadata.get('daemon', {}).get('properties', {}).get('mrsm_execution', {})
    execution = execution if isinstance(execution, dict) else {}
    pipeline = execution.get('pipeline') or {}
    result = metadata.get('result')
    succeeded = bool(result[0]) if isinstance(result, (list, tuple)) and result else None
    ended = record.get('ended', '')
    pipeline_link = (
        html.A(pipeline['name'], href='/dash/pipelines?' + urlencode({
            'pipeline': pipeline['name'], 'instance': pipeline.get('registry', ''),
        }))
        if isinstance(pipeline, dict) and pipeline.get('name') else None
    )
    details = {'run': execution.get('run_id', 'legacy'), 'result': result, 'pipeline': pipeline}
    return _table_row(
        [
            html.Span(record['name'], className='job-run-name'),
            ui.status(
                'none' if succeeded is None else ('succeeded' if succeeded else 'failed'),
                'Unknown' if succeeded is None else None,
            ),
            html.Span(ui.sentence(time_ago(ended, now=now)), title=_stamp(ended), className='job-last-run'),
            None,
            html.Div([
                html.Code(' '.join(str(arg) for arg in metadata.get('sysargs') or []), className='job-command'),
                html.Details([
                    html.Summary('Details'),
                    pipeline_link,
                    html.Pre(json.dumps(details, indent=2)),
                ]),
            ]),
            None,
            None,
        ],
        className='job-row job-group-archived',
    )


def build_status_children(job: Optional[Job]) -> Any:
    """The state of a job card and of a job's page."""
    if job is None:
        return ui.status('none', STATE_LABELS['dne'])
    state, word = job_status_summary(job)
    return ui.status(state, word, className=f'job-state-{state}')


def build_row_status(job: Optional[Job], health: Optional[Dict[str, Any]] = None) -> Tuple[str, str]:
    """`(word, className)` of a table row's status (`ui.status`, which the refresh updates)."""
    state, word = job_status_summary(job, health)
    return word, f"mrsm-status mrsm-status-{ui.state_kind(state)} job-status job-state-{state}"


def build_row_result(result: str) -> Tuple[Any, str]:
    """`(children, className)` of the mark beside a row's last run (`job_last_result`)."""
    if not result:
        return [], 'job-result'
    return (
        [build_icon('check' if result == 'succeeded' else 'x'),
         html.Span(result.capitalize(), className='visually-hidden')],
        f'job-result job-result-{result}',
    )


########################################################################################
# Cards and the table.
########################################################################################

def actions_class_name(job: Optional[Job], variant: str = 'card') -> str:
    """
    The class of a job's actions container: the variant (`card` buttons, a table `row`'s button
    and menu, or a job's `page` header) and the status they were built for (the refresh rebuilds
    them only when it changed).
    """
    status = job.status if job is not None else 'dne'
    base = {'row': 'job-row-actions', 'page': 'job-page-actions'}.get(variant, 'job-card-actions')
    return f"{base} job-actions-{status}"


def build_job_card(
    job: Job,
    authenticated: bool = False,
    include_follow: bool = True,
    rights: Optional[Dict[str, bool]] = None,
):
    """
    Return a card for a given job: its logs menu and controls for an authenticated session,
    each one the viewer's permissions allow (`rights`, by default the request's: `job_rights`).
    """
    rights = (rights if rights is not None else console_jobs.job_rights()) if authenticated else {}
    footer_children = html.Dl(
        build_process_timestamps_children(job),
        id={'type': 'process-timestamps-div', 'index': job.name},
        className='job-facts',
    )
    follow_logs_button = dbc.DropdownMenuItem(
        "Follow logs",
        id={'type': 'follow-logs-button', 'index': job.name},
    )
    view_logs_button = dbc.DropdownMenuItem(
        "View",
        id={'type': 'job-view-logs-button', 'index': job.name},
    )
    download_logs_button = dbc.DropdownMenuItem(
        "Download",
        id={'type': 'job-download-logs-button', 'index': job.name},
    )
    logs_menu_children = (
        [view_logs_button] + ([follow_logs_button] if include_follow else []) + [download_logs_button]
        if rights.get('logs')
        else []
    )
    header_children = [
        html.Div(
            build_status_children(job),
            id={'type': 'manage-job-status-div', 'index': job.name},
            className='job-card-status',
        ),
    ] + ([
        html.Div(
            dbc.DropdownMenu(
                logs_menu_children,
                label="Logs",
                size="sm",
                align_end=True,
                color="secondary",
                class_name='job-logs-menu',
            ),
        ),
    ] if logs_menu_children else [])

    body_children = [
        html.H5(
            html.A(job.name, href=f"/dash/jobs/{job.name}", className='job-name-link console-name-link'),
            className='card-title job-title',
        ),
        html.Div(
            html.Code(
                job.label,
                className='job-command',
                id={'type': 'job-label-p', 'index': job.name},
            ),
            className='job-card-command',
        ),
        html.Div(
            (
                build_manage_job_buttons_div_children(job, rights=rights)
                if authenticated
                else []
            ),
            id={'type': 'manage-job-buttons-div', 'index': job.name},
            className=actions_class_name(job, 'card'),
        ),
        html.Div(id={'type': 'manage-job-alert-div', 'index': job.name}),
        build_delete_job_modal(job),
    ]

    return dbc.Card(
        [
            dbc.CardHeader(header_children, class_name='job-card-header'),
            dbc.CardBody(body_children),
            dbc.CardFooter(footer_children),
        ],
        class_name='job-card',
        id={'type': 'job-card', 'index': job.name},
    )


def row_class_name(job: Optional[Job], gone: bool = False) -> str:
    """A table row's class: its group (`job-group-running`, ... `jobs.css` orders the groups)."""
    return f"job-row job-group-{job_group(job)}" + (' job-row-gone' if gone else '')


def _table_row(cells: List[Any], **kwargs: Any) -> Any:
    """A row of the jobs table: a cell for each column, then the one for its error line."""
    names = ('name', 'status', 'last-run', 'next-run', 'command', 'menu-cell', 'error')
    return html.Tr(
        [html.Td(cell, className=f'job-row-{name}', role='cell') for name, cell in zip(names, cells)],
        role='row',
        **kwargs
    )


def build_job_row(
    job: Job,
    authenticated: bool = False,
    rights: Optional[Dict[str, bool]] = None,
    now: Optional[datetime] = None,
) -> Any:
    """
    Return a row of the jobs table: the job's name (its page, with its logs), its status, its
    last run and how it ended, its next run, its command, the button and menu of its actions and,
    when it fails, the error line of its logs (for a viewer who may read them). The refresh
    updates the row in place (`callbacks/jobs.py`).
    """
    rights = (rights if rights is not None else console_jobs.job_rights()) if authenticated else {}
    health = job_health(job)
    state = console_jobs.job_state(job, health)
    word, status_class = build_row_status(job, health)
    last_run, last_run_title = job_last_run(job, health, now=now)
    next_run, next_run_title = job_next_run(job, health, now=now)
    result, result_class = build_row_result(job_last_result(job, health, state))
    try:
        command = str(job.label).strip()
    except Exception:
        command = ''
    cell_id = lambda kind: {'type': f'job-row-{kind}', 'index': job.name}
    return _table_row(
        [
            html.A(job.name, href=f"/dash/jobs/{job.name}", className='job-name-link console-name-link'),
            html.Span(word, id=cell_id('status'), className=status_class),
            [
                html.Span(last_run, id=cell_id('last-run'), title=last_run_title, className='job-last-run'),
                html.Span(result, id=cell_id('result'), className=result_class),
            ],
            html.Span(next_run, id=cell_id('next-run'), title=next_run_title, className='job-next-run'),
            html.Code(command, className='job-command'),
            html.Div(
                build_job_row_actions(job, rights=rights) if authenticated else [],
                id=cell_id('actions'),
                className=actions_class_name(job, 'row'),
            ),
            html.Span(
                job_error(job, state, health) if rights.get('logs') else '',
                id=cell_id('error'),
                className='job-error',
            ),
        ],
        id={'type': 'job-row', 'index': job.name},
        className=row_class_name(job),
    )


def build_jobs_table(
    jobs: List[Job],
    authenticated: bool = False,
    now: Optional[datetime] = None,
    archived: Optional[List[Any]] = None,
    recent_first: bool = False,
) -> Any:
    """
    The table of the Jobs and Runs tabs: a header row per group (`JOB_GROUPS`, each with its
    count; an empty group is hidden) and a row per job, by name (`recent_first`: the last begun
    first). The rows stay in that order in the document and
    `jobs.css` orders them by their group's class, so the refresh moves a job to another group by
    changing its class. `archived` are the expired runs' rows (`build_archived_run_row`), a group.
    """
    rights = console_jobs.job_rights() if authenticated else {}
    jobs = sorted(jobs, key=lambda job: job.name.lower())
    if recent_first:
        oldest = datetime.min.replace(tzinfo=timezone.utc)
        jobs.sort(key=lambda job: _parse_ts(job.began) or oldest, reverse=True)
    counts = {group: 0 for group, _ in JOB_GROUPS}
    for job in jobs:
        counts[job_group(job)] += 1

    def group_row(group: str, label: str, count: int, **kwargs: Any) -> Any:
        count_id = {'id': {'type': 'jobs-group-count', 'index': group}} if kwargs else {}
        return html.Tr(
            html.Th(
                [
                    html.Span(label, className='jobs-group-label'),
                    html.Span(str(count), className='jobs-group-count', **count_id),
                ],
                colSpan=6,
                role='rowheader',
            ),
            className=group_class_name(group, count),
            role='row',
            **kwargs
        )

    group_rows = [
        group_row(group, label, counts[group], id={'type': 'jobs-group', 'index': group})
        for group, label in JOB_GROUPS
    ]
    if archived:
        group_rows.append(group_row('archived', 'Output expired', len(archived)))
    header = [
        html.Th(label, role='columnheader')
        for label in (
            'Run' if recent_first else 'Job', 'Status', 'Last run', 'Next run', 'Command',
            html.Span('Actions', className='visually-hidden'),
        )
    ]
    return html.Div(
        html.Table(
            [
                html.Thead(html.Tr(header, className='jobs-columns-row', role='row'), role='rowgroup'),
                html.Tbody(
                    group_rows
                    + [
                        build_job_row(job, authenticated=authenticated, rights=rights, now=now)
                        for job in jobs
                    ]
                    + list(archived or []),
                    role='rowgroup',
                ),
            ],
            className='mrsm-table jobs-grid' + (' jobs-grid-runs' if recent_first else ''),
            id='jobs-table',
            role='table',
        ),
        className='mrsm-table-frame jobs-table-frame',
    )


def group_class_name(group: str, count: int) -> str:
    """A group header row's class (`jobs-group-empty` hides it)."""
    return f"jobs-group-row jobs-group-{group}" + ('' if count else ' jobs-group-empty')


def _job_action_specs(job: Job, rights: Optional[Dict[str, bool]] = None) -> List[Tuple[str, str, str]]:
    """
    The `(action, label, color)` of the actions a job's current status allows (not Delete) and
    the viewer may run (`rights`; every one without).
    """
    specs = _status_action_specs(job)
    if rights is None:
        return specs
    return [spec for spec in specs if rights.get(spec[0])]


def _status_action_specs(job: Job) -> List[Tuple[str, str, str]]:
    status = job.status
    specs = []
    if console_jobs.is_automatic_job(job) and status == 'stopped':
        return specs
    if status == 'stopped':
        specs.append(('start', 'Start', 'success'))
    if status == 'paused':
        specs.append(('start', 'Resume', 'success'))
    if status == 'running':
        specs.append(('pause', 'Pause', 'warning'))
    if status in ('running', 'paused'):
        specs.append(('stop', 'Stop', 'danger'))
        specs.append(('restart', 'Restart', 'info'))
    return specs


def build_manage_job_buttons_div_children(job: Job, rights: Optional[Dict[str, bool]] = None):
    """
    Return the children for the manage job buttons div of a card (the controls the viewer may
    use: `rights`, by default the request's).
    """
    if job is None:
        return []
    rights = rights if rights is not None else console_jobs.job_rights()
    buttons = build_manage_job_buttons(job, rights=rights)
    if rights.get('delete'):
        buttons.append(
            dbc.Button(
                'Delete',
                size='sm',
                color='danger',
                outline=True,
                id={'type': 'job-delete-button', 'index': job.name},
                class_name='job-action-button',
            )
        )
    return html.Div(buttons, className='job-actions')


def build_manage_job_buttons(job: Job, rights: Optional[Dict[str, bool]] = None):
    """
    Return the currently available job management buttons for a given Job (besides Delete, see
    `build_manage_job_buttons_div_children`) that the viewer may use.
    """
    if job is None:
        return []
    rights = rights if rights is not None else console_jobs.job_rights()

    buttons = []
    if console_jobs.is_automatic_job(job) and job.status == 'stopped' and rights.get('retain'):
        buttons.append(dbc.Button('Keep as job', size='sm', color='info',
            id={'type': 'retain-run-button', 'index': job.name}, class_name='job-action-button'))
    for action, label, color in _job_action_specs(job, rights=rights):
        buttons.append(
            dbc.Button(
                label,
                size='sm',
                color=color,
                id={'type': 'manage-job-button', 'action': action, 'index': job.name},
                class_name='job-action-button',
            )
        )
    return buttons


def _primary_action(specs: List[Tuple[str, str, str]]) -> Optional[Tuple[str, str, str]]:
    """The one action a row or a page shows as a button: Start or Resume, else Stop."""
    by_action = {spec[0]: spec for spec in specs}
    return by_action.get('start') or by_action.get('stop')


def _menu_items(groups: List[List[Any]]) -> List[Any]:
    """The items of a `⋮` menu, with a line between its groups."""
    items: List[Any] = []
    for group in groups:
        if group and items:
            items.append(dbc.DropdownMenuItem(divider=True))
        items += group
    return items


def build_job_row_actions(job: Optional[Job], rights: Optional[Dict[str, bool]] = None) -> List[Any]:
    """
    The actions of a row of the jobs table the viewer may use: Start, Resume or Stop as a button,
    the rest in its `⋮` menu (the logs, and Delete, which asks first in the page's one dialog).
    One callback handles them for the whole table (`callbacks/jobs.py::jobs_table_action`).
    """
    if job is None:
        return []
    rights = rights if rights is not None else console_jobs.job_rights()
    specs = _job_action_specs(job, rights=rights)
    primary = _primary_action(specs)
    action_id = lambda action: {'type': 'job-row-action', 'action': action, 'index': job.name}
    actions = [
        dbc.DropdownMenuItem(label, id=action_id(action))
        for action, label, _ in specs
        if primary is None or action != primary[0]
    ]
    if console_jobs.is_automatic_job(job) and job.status == 'stopped' and rights.get('retain'):
        actions.append(dbc.DropdownMenuItem('Keep as job', id=action_id('retain')))
    logs = [
        dbc.DropdownMenuItem('View logs', id={'type': 'job-view-logs-button', 'index': job.name}),
        dbc.DropdownMenuItem('Download logs', id={'type': 'job-download-logs-button', 'index': job.name}),
    ] if rights.get('logs') else []
    delete = [
        dbc.DropdownMenuItem('Delete', id=action_id('delete'), class_name='text-danger'),
    ] if rights.get('delete') else []
    items = _menu_items([actions, logs, delete])
    return ([
        dbc.Button(primary[1], id=action_id(primary[0]), size='sm', color='secondary', class_name='job-row-button'),
    ] if primary else []) + ([ui.row_menu(items, 'More actions')] if items else [])


def build_job_page_actions(job: Optional[Job], rights: Optional[Dict[str, bool]] = None) -> List[Any]:
    """The actions in the header of a job's page: its `⋮` menu, then Start, Resume or Stop."""
    if job is None:
        return []
    rights = rights if rights is not None else console_jobs.job_rights()
    specs = _job_action_specs(job, rights=rights)
    primary = _primary_action(specs)
    action_id = lambda action: {'type': 'manage-job-button', 'action': action, 'index': job.name}
    actions = [
        dbc.DropdownMenuItem(label, id=action_id(action))
        for action, label, _ in specs
        if primary is None or action != primary[0]
    ]
    if console_jobs.is_automatic_job(job) and job.status == 'stopped' and rights.get('retain'):
        actions.append(dbc.DropdownMenuItem(
            'Keep as job', id={'type': 'retain-run-button', 'index': job.name},
        ))
    delete = [dbc.DropdownMenuItem(
        'Delete', id={'type': 'job-delete-button', 'index': job.name}, class_name='text-danger',
    )] if rights.get('delete') else []
    items = _menu_items([actions, delete])
    return ([ui.row_menu(items, 'More actions')] if items else []) + ([
        dbc.Button(primary[1], id=action_id(primary[0]), color='primary'),
    ] if primary else [])


def build_job_page(job: Job, rights: Dict[str, bool], logs: Optional[Dict[str, Any]] = None) -> Any:
    """
    One job's page (`/dash/jobs/{name}`): its state and actions, its runs, its command and its
    logs (`logs`: what `callbacks/jobs.py` read for a viewer who may).
    """
    part_id = lambda kind: {'type': kind, 'index': job.name}
    children = [
        html.Div(id=part_id('manage-job-alert-div')),
        html.Div(
            [
                html.Dl(
                    build_process_timestamps_children(job),
                    id=part_id('process-timestamps-div'),
                    className='job-facts',
                ),
                html.Code(job.label, id=part_id('job-label-p'), className='job-command'),
            ],
            className='mrsm-panel job-summary',
        ),
        build_delete_job_modal(job),
        dcc.Interval(id='refresh-jobs-interval', interval=JOBS_REFRESH_MS, n_intervals=0),
    ]
    if logs is not None:
        children += [
            ui.section('Logs', build_log_viewer('job-page-logs-view')),
            dcc.Store(id='job-page-logs-meta', data={key: logs[key] for key in ('job', 'status', 'digest')}),
            dcc.Store(id='job-page-logs-text', data={
                'job': logs['job'], 'text': logs['text'], 'opened': time.time(),
            }),
            dcc.Interval(id='job-page-logs-interval', interval=JOB_LOGS_REFRESH_MS),
            html.Div(id='job-page-logs-dummy', hidden=True),
        ]
    return ui.page(
        job.name,
        children,
        back=(('Runs', '/dash/runs') if console_jobs.is_automatic_job(job) else ('Jobs', '/dash/jobs')),
        meta=html.Div(build_status_children(job), id=part_id('manage-job-status-div')),
        actions=html.Div(
            build_job_page_actions(job, rights=rights),
            id=part_id('manage-job-buttons-div'),
            className=actions_class_name(job, 'page'),
        ),
        class_name='jobs-page',
    )


def build_delete_job_modal(job: Job) -> dbc.Modal:
    """
    Return the confirmation modal for deleting a job: typing the job's name enables Delete.
    """
    return dbc.Modal(
        [
            dbc.ModalHeader(dbc.ModalTitle(["Delete job ", html.B(job.name), "?"])),
            dbc.ModalBody([
                html.Div(id={'type': 'job-delete-alert-div', 'index': job.name}),
                dbc.Label(['Type ', html.Code(job.name), ' to confirm']),
                dbc.Input(
                    id={'type': 'job-delete-name-input', 'index': job.name},
                    placeholder=job.name,
                    autoComplete='off',
                    debounce=False,
                ),
            ]),
            dbc.ModalFooter([
                dbc.Button(
                    "Cancel",
                    color='secondary',
                    id={'type': 'job-delete-cancel-button', 'index': job.name},
                ),
                dbc.Button(
                    "Delete",
                    color='danger',
                    disabled=True,
                    id={'type': 'job-delete-confirm-button', 'index': job.name},
                ),
            ]),
        ],
        is_open=False,
        id={'type': 'job-delete-modal', 'index': job.name},
    )


def build_jobs_delete_modal() -> Any:
    """
    The Jobs table's one delete dialog (a row's menu > Delete opens it for that job): typing the
    job's name enables Delete.
    """
    return html.Div([
        dbc.Modal(
            [
                dbc.ModalHeader(dbc.ModalTitle(id='jobs-delete-title')),
                dbc.ModalBody([
                    html.Div(id='jobs-delete-alert-div'),
                    dbc.Label(id='jobs-delete-label', html_for='jobs-delete-name-input'),
                    dbc.Input(id='jobs-delete-name-input', autoComplete='off', debounce=False),
                ]),
                dbc.ModalFooter([
                    dbc.Button('Cancel', color='secondary', id='jobs-delete-cancel-button'),
                    dbc.Button('Delete', color='danger', disabled=True, id='jobs-delete-confirm-button'),
                ]),
            ],
            id='jobs-delete-modal',
            is_open=False,
        ),
        dcc.Store(id='jobs-delete-target', data=None),
    ])


def build_process_timestamps_children(job: Optional[Job]) -> List[Any]:
    """
    The times of a job's card and page (a `dl`'s terms): when it last ran and runs next, then
    when it began, paused and ended.
    """
    if job is None:
        return []
    facts = [
        ('Last run', *job_last_run(job)),
        ('Next run', *job_next_run(job)),
    ] + [
        (label, _stamp(value), '')
        for label, value in (('Began', job.began), ('Paused', job.paused), ('Ended', job.ended))
    ]
    return [
        html.Div([html.Dt(label), html.Dd(value, title=title or None)])
        for label, value, title in facts
        if value
    ]
