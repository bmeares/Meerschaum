#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The console's New job form: what it offers (actions, the instance's pipes), the command it
builds (`build_new_job_sysargs`), when a schedule runs next and the dialog itself. Its callbacks
are in `callbacks/jobs.py`.
"""

from __future__ import annotations

import json
import re
import shlex
from datetime import datetime, timedelta, timezone

from meerschaum.utils.typing import List, Dict, Any, Optional, Tuple
from meerschaum.utils.packages import attempt_import, import_html, import_dcc
from meerschaum.api import CHECK_UPDATE
dbc = attempt_import('dash_bootstrap_components', lazy=False, check_update=CHECK_UPDATE)
html, dcc = import_html(), import_dcc()

#: The action the New job form starts with.
DEFAULT_JOB_ACTION: str = 'sync pipes'

#: Flags the New job form sets itself (its Name and Repeat fields), refused in its Arguments.
FORM_OWNED_FLAGS = frozenset({
    '-d', '--daemon', '--name', '--job-name', '-s', '--schedule', '--cron', '--loop',
    '--min-seconds', '--restart',
})

#: How long (ms) after the last key a text field of the form updates the command.
NEW_JOB_DEBOUNCE_MS: int = 300

#: Flags that name the instance (the form adds the console's instance unless one is given).
INSTANCE_FLAGS = frozenset({'-i', '-I', '--instance', '--mrsm-instance'})


def job_action_options(omitted: Optional[frozenset] = None) -> List[Dict[str, str]]:
    """
    The actions the New job form offers: every action and subaction (`sync pipes`, `verify
    pipes`, `show version`, a plugin's action, ...) the console does not omit, `sync pipes` first.
    """
    import textwrap
    from meerschaum.actions import actions, get_subactions
    if omitted is None:
        from meerschaum.api.dash.execute import omit_actions
        omitted = omit_actions()
    options = []
    for action_name, function in actions.items():
        action = action_name.replace('_', ' ')
        if action_name in omitted or action.split(' ')[0] in omitted:
            continue
        try:
            subactions = get_subactions(action_name)
        except Exception:
            subactions = {}
        if not subactions:
            doc = textwrap.dedent(function.__doc__ or '').strip().split('\n')[0]
            options.append({'label': action, 'value': action, 'title': doc})
            continue
        for sub_name, sub_function in subactions.items():
            value = f"{action} {sub_name.replace('_', ' ')}"
            doc = textwrap.dedent(sub_function.__doc__ or '').strip().split('\n')[0]
            options.append({'label': value, 'value': value, 'title': doc})
    seen = set()
    unique = []
    for option in sorted(options, key=lambda o: o['label']):
        if option['value'] in seen:
            continue
        seen.add(option['value'])
        unique.append(option)
    first = [o for o in unique if o['value'] == DEFAULT_JOB_ACTION]
    if not first:
        first = [{'label': DEFAULT_JOB_ACTION, 'value': DEFAULT_JOB_ACTION}]
    return first + [o for o in unique if o['value'] != DEFAULT_JOB_ACTION]


def action_selects_pipes(action: Optional[str]) -> bool:
    """Whether an action works on pipes (`sync pipes`, `verify pipes`, ...): the form asks which."""
    words = str(action or '').split()
    return len(words) >= 2 and words[1] in ('pipes', 'pipe')


def action_selects_pipeline(action: Optional[str]) -> bool:
    """Whether an action syncs a saved Pipeline (`sync pipelines`): the form asks which one."""
    words = str(action or '').split()
    return len(words) >= 2 and words[0] == 'sync' and words[1] in ('pipelines', 'pipeline')


def pipes_keys_options(keys: Any) -> Tuple[Dict[str, List[str]], bool]:
    """
    Return `(options, with_parameters)`: the New job form's Connectors, Metrics, Locations and
    Tags options from what `fetch_pipes_keys('registered', instance)` returns, a dict of pipe IDs
    to key tuples or a list of them. Each tuple is `(connector_keys, metric_key, location_key)`,
    optionally with the pipe's parameters (or its tags) as a fourth item; a pipe without a
    location is `'None'`. Internal `mrsm` pipes are left out. `with_parameters` says whether the
    tuples had that fourth item (without it the tags are not known from the keys).
    """
    items = list(keys.values()) if isinstance(keys, dict) else list(keys or [])
    connectors, metrics, locations, tags = set(), set(), set(), set()
    with_parameters = False
    for item in items:
        if not isinstance(item, (list, tuple)) or len(item) < 3:
            continue
        connector_keys, metric_key, location_key = item[0], item[1], item[2]
        if str(connector_keys) == 'mrsm':
            continue
        connectors.add(str(connector_keys))
        metrics.add(str(metric_key))
        locations.add(str(location_key))
        if len(item) < 4:
            continue
        with_parameters = True
        extra = item[3]
        if isinstance(extra, str):
            try:
                extra = json.loads(extra)
            except ValueError:
                extra = None
        pipe_tags = extra.get('tags', None) if isinstance(extra, dict) else extra
        if isinstance(pipe_tags, str):
            pipe_tags = [pipe_tags]
        if isinstance(pipe_tags, (list, tuple, set)):
            tags.update(str(tag) for tag in pipe_tags if tag is not None and str(tag) != '')
    key = lambda value: value.lower()
    return {
        'connector_keys': sorted(connectors, key=key),
        'metric_keys': sorted(metrics, key=key),
        'location_keys': sorted(locations, key=key),
        'tags': sorted(tags, key=key),
    }, with_parameters


def read_pipes_options(instance: Any) -> Tuple[Dict[str, List[str]], Optional[str]]:
    """
    The connectors, metrics, locations and tags of the instance's pipes (internal ones aside),
    from one `fetch_pipes_keys()`, and why they could not be read (`None` when they could).
    """
    from meerschaum.api.dash import access
    try:
        ### Only the pipes the viewer may see name their keys and tags here.
        viewer = access.current_viewer()
        visible = access.visible_registrations(viewer, instance)
        options, _ = pipes_keys_options(visible)
    except Exception as e:
        empty = {'connector_keys': [], 'metric_keys': [], 'location_keys': [], 'tags': []}
        return empty, f"Failed to read the pipes of '{instance}': {e}"
    return options, None


def read_pipelines(instance: Any) -> List[str]:
    """The saved Pipelines of the instance (its registry) the viewer may see."""
    try:
        from meerschaum.api.dash.access import visible_pipelines
        return sorted(visible_pipelines(instance))
    except Exception:
        return []


#: How many steps `next_schedule_runs` takes for a schedule that joins others with `and` before
#: it says there is no next run (`jan & feb` never comes).
SCHEDULE_STEPS_LIMIT: int = 400

#: The clauses after a schedule's frequency.
_SCHEDULE_CLAUSES = re.compile(r'\b(?:starting|beginning|tz|jitter)\b', re.IGNORECASE)


def _parse_schedule(schedule: str, now: datetime) -> Any:
    """The schedule as the job supervisor reads it (`mrsm ... -s <schedule>`), or a `ValueError`."""
    from meerschaum.jobs import _native
    trigger, _ = _native.core().jobs_parse_schedule(schedule, now.isoformat())
    return trigger


def _schedule_problem(error: Exception) -> str:
    """Why a schedule was refused, on one line and without the terminal's marks."""
    text = re.sub(r'\x1b\[[0-9;]*m', '', str(error)).replace('🛑', '')
    return ' '.join(text.split())


def next_schedule_runs(
    schedule: str,
    count: int = 3,
    now: Optional[datetime] = None,
) -> List[datetime]:
    """
    The next times (at most `count`) a job with this schedule runs, `now` included; a
    `ValueError` for a schedule `mrsm` refuses.
    """
    now = now or datetime.now(timezone.utc)
    schedule = str(schedule or '').strip()
    trigger = _parse_schedule(schedule, now)
    triggers = [trigger]
    clause = _SCHEDULE_CLAUSES.search(schedule)
    frequency = schedule[:clause.span()[0]] if clause else schedule
    parts = re.split(r'&|\band\b', frequency, flags=re.IGNORECASE)
    if len(parts) > 1:
        ### The parser looks for a time every part shares without a limit (seconds or more for
        ### parts that never meet): walk the parts here instead, a limited number of steps.
        clauses = schedule[clause.span()[0]:] if clause else ''
        if re.search(r'\bjitter\b', clauses, re.IGNORECASE):
            return []
        triggers = [_parse_schedule(f"{part.strip()} {clauses}".strip(), now) for part in parts]

    tick = timedelta(microseconds=1)
    runs: List[datetime] = []
    after = now - tick
    for _ in range(SCHEDULE_STEPS_LIMIT):
        texts = [part.next_after(after.isoformat()) for part in triggers]
        if len(runs) >= count or not all(texts):
            break
        times = [datetime.fromisoformat(text) for text in texts]
        latest = max(times)
        if min(times) == latest:
            runs.append(latest)
            after = latest
        else:
            after = latest - tick
    return runs


def schedule_summary(schedule: Optional[str], now: Optional[datetime] = None) -> Any:
    """What the form shows under its Schedule field: the next three runs, or what is wrong."""
    if not str(schedule or '').strip():
        return []
    now = now or datetime.now(timezone.utc)
    try:
        runs = next_schedule_runs(str(schedule), now=now)
    except Exception as e:
        return html.Span(_schedule_problem(e), className='new-job-problem', role='alert')
    if not runs:
        return html.Span('No next run', className='new-job-problem')
    return html.Ul([html.Li(_run_time(run, now)) for run in runs], className='new-job-runs')


def _run_time(run: datetime, now: datetime) -> str:
    """`Now`, or a run's time in its schedule's zone (`Thu 24 Dec 06:00 UTC`)."""
    if abs((run - now).total_seconds()) < 1:
        return 'Now'
    offset = run.utcoffset() or timedelta(0)
    zone = 'UTC' if not offset else run.strftime('UTC%z')
    seconds = ':%S' if run.second and (run - now).total_seconds() < 3600 else ''
    year = ' %Y' if run.year != now.year else ''
    return run.strftime(f'%a %d %b{year} %H:%M{seconds} ') + zone


def build_new_job_sysargs(
    action: Optional[str] = DEFAULT_JOB_ACTION,
    connector_keys: Optional[List[str]] = None,
    metric_keys: Optional[List[str]] = None,
    location_keys: Optional[List[Optional[str]]] = None,
    tags: Optional[List[str]] = None,
    pipeline: Optional[str] = None,
    arguments: Optional[str] = None,
    repeat: Optional[str] = 'once',
    schedule: Optional[str] = None,
    min_seconds: Any = None,
    restart: bool = False,
    instance: Optional[str] = None,
    omitted: Optional[frozenset] = None,
) -> Tuple[Optional[List[str]], str]:
    """
    Return `(sysargs, message)`: the command the New job form describes (what `start job` runs),
    or `(None, why)` when the form is not complete or not valid.

    The selection applies to actions on pipes (`-c`, `-m`, `-l`, `-t`) and to `sync pipelines`
    (the saved Pipeline's name); the console's instance is added (`-i`) for both unless the
    arguments name one. `repeat` is `once` (optionally `--restart`), `schedule` (`-s <schedule>`)
    or `loop` (`--loop`, optionally `--min-seconds`).
    """
    if omitted is None:
        from meerschaum.api.dash.execute import omit_actions
        omitted = omit_actions()
    try:
        words = shlex.split(str(action or '').strip())
    except ValueError as e:
        return None, f"Invalid action: {e}"
    if not words:
        return None, "Choose an action."
    if words[0].startswith('-'):
        return None, "Choose an action."
    if words[0] in omitted:
        return None, f"The action '{words[0]}' cannot run as a job from the console."

    try:
        extra = shlex.split(str(arguments or '').strip())
    except ValueError as e:
        return None, f"Invalid arguments: {e}"
    for arg in extra:
        flag = arg.split('=', 1)[0]
        if flag in FORM_OWNED_FLAGS:
            return None, f"Remove '{flag}' from the arguments: the form sets it."

    sysargs: List[str] = list(words)
    if action_selects_pipeline(action):
        if not pipeline:
            return None, "Choose a Pipeline."
        sysargs = ['sync', 'pipelines', str(pipeline)]
    elif action_selects_pipes(action):
        for flag, values in (
            ('-c', connector_keys),
            ('-m', metric_keys),
            ('-l', location_keys),
            ('-t', tags),
        ):
            values = [
                ('None' if value is None else str(value))
                for value in (values or [])
                if value is None or str(value).strip()
            ]
            if values:
                sysargs += [flag] + values

    sysargs += extra
    if (
        instance
        and (action_selects_pipes(action) or action_selects_pipeline(action))
        and not any(arg.split('=', 1)[0] in INSTANCE_FLAGS for arg in extra)
    ):
        sysargs += ['-i', str(instance)]

    repeat = (repeat or 'once').lower()
    if repeat == 'schedule':
        schedule = str(schedule or '').strip()
        if not schedule:
            return None, 'Enter a schedule, for example "every 10 minutes".'
        try:
            _parse_schedule(schedule, datetime.now(timezone.utc))
        except Exception as e:
            return None, f"Invalid schedule '{schedule}': {_schedule_problem(e)}"
        sysargs += ['-s', schedule]
    elif repeat == 'loop':
        sysargs.append('--loop')
        if min_seconds not in (None, ''):
            try:
                seconds = float(min_seconds)
            except (TypeError, ValueError):
                return None, "The seconds between runs must be a number."
            if seconds < 0:
                return None, "The seconds between runs cannot be negative."
            sysargs += ['--min-seconds', str(int(seconds)) if seconds.is_integer() else str(seconds)]
    elif repeat == 'once':
        if restart:
            sysargs.append('--restart')
    else:
        return None, f"Unknown repeat option '{repeat}'."

    return sysargs, ''


def job_command_preview(sysargs: Optional[List[str]], name: Optional[str] = None) -> str:
    """The terminal command that creates the same job: `mrsm <sysargs> --name <name> -d`."""
    if not sysargs:
        return ''
    args = list(sysargs)
    if name:
        args += ['--name', str(name)]
    args.append('-d')
    return 'mrsm ' + shlex.join(args)


def validate_new_job_name(name: Optional[str], existing: Optional[List[str]] = None) -> Tuple[bool, str]:
    """Whether `name` may name a new job (allowed characters, not taken)."""
    from meerschaum.jobs._Job import BANNED_CHARS
    name = str(name or '').strip()
    if not name:
        return False, "Enter a name for the job."
    for char in BANNED_CHARS:
        if char in name:
            return False, f"Job names cannot contain '{char}'."
    if any(c.isspace() for c in name) or '/' in name or '\\' in name or name in ('.', '..'):
        return False, "Job names cannot contain spaces or slashes."
    if existing is not None and name in existing:
        return False, f"A job named '{name}' already exists."
    return True, ''


def _dropdown(field_id: str, **kwargs: Any) -> Any:
    return dcc.Dropdown(id=field_id, className='dbc_dark new-job-dropdown', **kwargs)


def _text_input(field_id: str, **kwargs: Any) -> Any:
    """A field that updates the command as it is typed (after a short pause)."""
    return dbc.Input(id=field_id, autoComplete='off', debounce=NEW_JOB_DEBOUNCE_MS, **kwargs)


def _field(label: str, control: Any, field_id: str) -> Any:
    return html.Div([dbc.Label(label, html_for=field_id), control], className='new-job-field')


def build_new_job_modal() -> dbc.Modal:
    """The New job form (filled each time it opens, see `callbacks/jobs.py`)."""
    pipes_fields = [
        _field(label, _dropdown(field_id, multi=True, placeholder=placeholder), field_id)
        for label, field_id, placeholder in (
            ('Connectors', 'new-job-connector-keys', 'All'),
            ('Metrics', 'new-job-metric-keys', 'All'),
            ('Locations', 'new-job-location-keys', 'All'),
            ('Tags', 'new-job-tags', 'Any'),
        )
    ]
    return dbc.Modal(
        [
            dbc.ModalHeader(dbc.ModalTitle('New job')),
            dbc.ModalBody([
                html.Div(id='new-job-alert-div'),
                html.Div([
                    _field('Name', _text_input('new-job-name'), 'new-job-name'),
                    _field('Action', _dropdown(
                        'new-job-action',
                        options=[{'label': DEFAULT_JOB_ACTION, 'value': DEFAULT_JOB_ACTION}],
                        value=DEFAULT_JOB_ACTION, clearable=False, searchable=True,
                    ), 'new-job-action'),
                ], className='new-job-grid'),
                html.Div(html.Div(pipes_fields, className='new-job-grid'), id='new-job-pipes-div'),
                html.Div(
                    _field(
                        'Pipeline', _dropdown('new-job-pipeline', placeholder='Choose a Pipeline'),
                        'new-job-pipeline',
                    ),
                    id='new-job-pipeline-div',
                    hidden=True,
                ),
                _field(
                    'Arguments', _text_input('new-job-arguments', placeholder='--workers 4'),
                    'new-job-arguments',
                ),
                _field('Repeat', dbc.RadioItems(
                    id='new-job-repeat',
                    options=[
                        {'label': 'Once', 'value': 'once'},
                        {'label': 'On a schedule', 'value': 'schedule'},
                        {'label': 'Continuously', 'value': 'loop'},
                    ],
                    value='schedule',
                    inline=True,
                    class_name='new-job-repeat',
                ), 'new-job-repeat'),
                html.Div(
                    html.Div([
                        _field('Schedule', _text_input(
                            'new-job-schedule', placeholder='every 10 minutes',
                        ), 'new-job-schedule'),
                        html.Div([
                            html.Div('Next runs', className='form-label'),
                            html.Div(id='new-job-schedule-next', **{'aria-live': 'polite'}),
                        ], className='new-job-field'),
                    ], className='new-job-grid'),
                    id='new-job-schedule-div',
                ),
                html.Div(
                    _field('Seconds between runs', _text_input(
                        'new-job-min-seconds', type='number', min=0, placeholder='60',
                    ), 'new-job-min-seconds'),
                    id='new-job-loop-div',
                    hidden=True,
                ),
                html.Div(
                    dbc.Switch(id='new-job-restart', label='Restart if it stops', value=False),
                    id='new-job-restart-div',
                    hidden=True,
                    className='new-job-field',
                ),
                html.Div([
                    html.Div('Command', className='form-label'),
                    html.Pre(id='new-job-preview', className='mrsm-output new-job-preview'),
                ], className='new-job-field'),
            ]),
            dbc.ModalFooter([
                dbc.Button('Cancel', id='new-job-cancel-button', color='secondary'),
                dbc.Button('Create job', id='new-job-create-button', color='primary', disabled=True),
            ]),
        ],
        id='new-job-modal',
        is_open=False,
        size='lg',
        fullscreen='sm-down',
        scrollable=True,
    )
