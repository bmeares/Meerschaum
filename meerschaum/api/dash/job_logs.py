#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
A job's logs in the console: the viewer (Follow, Wrap, search, Copy and Download, all in the
browser: `assets/jobs.js`), the dialog that shows it on the pages that list jobs, and the line of
a failing job's logs that says why (`job_error`).
"""

from __future__ import annotations

import re

from meerschaum.utils.typing import Any, Dict, List, Optional, Tuple
from meerschaum.utils.packages import attempt_import, import_html, import_dcc
from meerschaum.api import CHECK_UPDATE
from meerschaum.api.dash.components import build_icon
dbc = attempt_import('dash_bootstrap_components', lazy=False, check_update=CHECK_UPDATE)
html, dcc = import_html(), import_dcc()

#: How often (ms) the logs of a running job are read again.
JOB_LOGS_REFRESH_MS: int = 1500

#: The longest error line a page shows.
MAX_ERROR_CHARS: int = 300

#: How many of the last lines of a job's logs are searched for its error.
ERROR_TAIL_LINES: int = 600

_ANSI = re.compile(r'\x1b(?:\[[0-?]*[ -/]*[@-~]|\][^\x07\x1b]*(?:\x07|\x1b\\))')
_TIMESTAMP = re.compile(r'^\d{4}-\d\d-\d\d[ T]\d\d:\d\d(?::\d\d(?:\.\d+)?)? \| ?')
_LEADING_MARKS = re.compile(r'^[^\w\'"(\[{</]+')
### `Pipe('a', 'b'): ...`, of a message which names the pipe again.
_PIPE_PREFIX = re.compile(r"^(Pipe\([^()]*?)(?:, instance=[^()]*)?\):\s+(?=.*\1[,)])")
_NOISE = re.compile(
    r'^(?:it took |\(\d+ succeeded|failed:$|slowest:$|rows: |sleeping for |press ctrl)', re.IGNORECASE,
)
_ERROR_WORDS = re.compile(
    r'\b(?:error|exception|fail(?:ed|s|ure)?|could not|cannot|can\'t|unable|not found|no such|'
    r'does not|invalid|refused|denied|timed? ?out|unavailable|not installed|undefined|missing|panicked)\b|'
    r'\w(?:Error|Exception)\b',
    re.IGNORECASE,
)

#: The error line of each failing job, for the run it was read for.
_errors: Dict[str, Tuple[Any, str]] = {}


def _clean_line(line: str) -> str:
    return _LEADING_MARKS.sub('', _TIMESTAMP.sub('', line).strip())


def error_line(text: Optional[str]) -> str:
    """
    The last line of a command's output that says what went wrong (`''` when none does): without
    its colors, time and marks, with the line after it when it ends in a colon.
    """
    lines = _ANSI.sub('', str(text or '')).splitlines()[-ERROR_TAIL_LINES:]
    following = ''
    for line in reversed(lines):
        ### The summary table wraps its cells and pads them: the same message is whole above it.
        if line.endswith('  '):
            continue
        cleaned = _clean_line(line)
        if not cleaned or _NOISE.match(cleaned):
            continue
        if _ERROR_WORDS.search(cleaned):
            if cleaned.endswith(':') and following:
                cleaned = f'{cleaned} {following}'
            return _PIPE_PREFIX.sub('', cleaned)
        following = cleaned
    return ''


def job_error(job: Any, state: str, health: Optional[Dict[str, Any]] = None) -> str:
    """
    Why a `failing` or `failed` job fails, on one line (`''` for another state): from its result,
    else its logs, with secrets masked. It comes from the job's output: show it only to a viewer
    who may read the job's logs.
    """
    if job is None or state not in ('failing', 'failed'):
        return ''
    from meerschaum.api.dash.connector_listing import mask_text
    run = (state, (health or {}).get('last_lap'), str(getattr(job, 'ended', None)))
    known = _errors.get(job.name)
    if known is not None and known[0] == run:
        return known[1]
    line = ''
    try:
        ### A running job's result is an earlier run's.
        if state == 'failed':
            line = error_line(job.result[1])
        if not line:
            from meerschaum.api.dash._support import get_job
            line = error_line(get_job(job.name).get_logs())
    except Exception:
        line = ''
    line = mask_text(line)
    if len(line) > MAX_ERROR_CHARS:
        line = line[:MAX_ERROR_CHARS - 1].rstrip() + '…'
    if len(_errors) > 1000:
        _errors.clear()
    _errors[job.name] = (run, line)
    return line


def _tool(action: str, children: Any, **kwargs: Any) -> Any:
    return html.Button(
        children, type='button', className='btn btn-sm btn-secondary', **{'data-log-action': action}, **kwargs
    )


def build_log_viewer(view_id: str, children: Any = None) -> Any:
    """
    A job's logs under their toolbar. `assets/jobs.js` draws the text (`mrsmJobLogs.render`) and
    runs the toolbar: a page shows as many viewers as it needs.
    """
    toolbar: List[Any] = [
        html.Label([
            html.Span('Search logs', className='visually-hidden'),
            dbc.Input(
                type='search', placeholder='Search logs', size='sm', autoComplete='off',
                class_name='job-logs-search',
            ),
        ], className='job-logs-search-field'),
        html.Span(className='job-logs-matches', **{'aria-live': 'polite'}),
        html.Div(
            [
                _tool('follow', 'Follow', **{'aria-pressed': 'true'}),
                _tool('wrap', 'Wrap', **{'aria-pressed': 'true'}),
                _tool('copy', [build_icon('copy'), html.Span('Copy')]),
                _tool('download', [build_icon('download'), html.Span('Download')]),
            ],
            className='job-logs-tools',
        ),
    ]
    return html.Div(
        [
            html.Div(toolbar, className='job-logs-toolbar'),
            html.Pre(children, id=view_id, className='job-logs-view', tabIndex=0, **{'aria-label': 'Logs'}),
        ],
        className='job-logs',
    )


def build_job_logs_modal() -> Any:
    """
    The logs dialog ("View logs" of a job, "View output" of a plugin action): the job's logs,
    opened at the end and following new lines while the job runs (see `callbacks/job_logs.py`). One
    per page that shows job logs.
    """
    return html.Div([
        dbc.Modal(
            [
                dbc.ModalHeader(dbc.ModalTitle(id='job-logs-modal-title')),
                dbc.ModalBody(build_log_viewer('job-logs-view')),
            ],
            id='job-logs-modal',
            size='xl',
            is_open=False,
            fullscreen='sm-down',
        ),
        dcc.Store(id='job-logs-meta', data=None),
        dcc.Store(id='job-logs-text', data=None),
        dcc.Interval(id='job-logs-interval', interval=JOB_LOGS_REFRESH_MS, disabled=True),
        html.Div(id='job-logs-dummy', hidden=True),
    ])


#: The logs dialog of the Jobs and web terminal pages.
job_logs_modal = build_job_logs_modal()
