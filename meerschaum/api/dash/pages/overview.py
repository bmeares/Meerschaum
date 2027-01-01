#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The Overview (`/dash`): the console's home page. Whether everything is OK, and if not, what fails,
why, and Retry; then the pipes, Pipelines and jobs by state, the recent runs, the last day's syncs
and the next runs. On an instance without pipes it also shows New pipe and Open terminal.

The page is built per request (`route`) for its instance: the console's global instance, or a
`?instance=` link's. Its parts load after the page (`callbacks/overview.py`) and refresh every
`OVERVIEW_REFRESH_MS`.
"""

from __future__ import annotations

from urllib.parse import parse_qs, urlparse

from meerschaum.utils.typing import Any, List, Optional
from meerschaum.api import CHECK_UPDATE
from meerschaum.utils.packages import import_html, import_dcc
html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)
import dash_bootstrap_components as dbc

from meerschaum.api.dash import ui
from meerschaum.api.dash.attention import RETRY_REFRESH_MS
from meerschaum.api.dash.components import build_pages_navbar, get_nav_state
from meerschaum.api.dash.overview import OVERVIEW_REFRESH_MS


def _part(key: str) -> Any:
    """Where `callbacks/overview.py` draws a part of the page (`PARTS`)."""
    return html.Div(id=f'overview-{key}-body', className=f'overview-part overview-part-{key}')


def _can_register_pipes(session_id: Optional[str]) -> bool:
    from meerschaum.api.dash import access
    viewer = access.resolve_viewer({'session-id': session_id} if session_id else {})
    allowed, _ = viewer.can_register_pipes()
    return bool(allowed)


def build_empty_state(state: dict) -> Any:
    """An instance without pipes: New pipe and Open terminal (each for a user who may use it)."""
    actions: List[Any] = []
    if state.get('terminal', False):
        actions.append(dbc.Button(
            'Open terminal', href='/dash/terminal', color='secondary', id='overview-open-terminal',
        ))
    if _can_register_pipes(state.get('session_id', None)):
        actions.append(dbc.Button('New pipe', href='/dash/pipes/new', color='primary', id='overview-new-pipe'))
    return ui.empty_state('No pipes yet', actions, id='overview-empty', className='mrsm-panel', hidden=True)


def route(pathname: Optional[str] = None, href: Optional[str] = None) -> List[Any]:
    """The Overview of the requested (`?instance=`) or global instance."""
    from meerschaum.api.dash.instances import page_instance
    query = parse_qs(urlparse(href or '').query)
    requested = (query.get('instance', None) or [None])[0] or None
    instance_keys, problem, _ = page_instance(requested)
    return [
        build_pages_navbar(instance_keys=instance_keys),
        dcc.Store(
            id='overview-store',
            data={'instance': instance_keys, 'query': (instance_keys if requested else None)},
        ),
        ### Empty, not left out: coming back before another page was drawn updates this one in place,
        ### where a store without `data` keeps its old value, which says that nothing changed.
        dcc.Store(id='overview-digests', data={}),
        ### The rows of Needs attention that were retried (`start_retry`), and the job of Retry all.
        dcc.Store(id='overview-retries', data={}),
        dcc.Store(id='overview-retry-all', data={}),
        dcc.Interval(id='overview-interval', interval=OVERVIEW_REFRESH_MS, n_intervals=0),
        dcc.Interval(id='overview-retry-interval', interval=RETRY_REFRESH_MS, disabled=True),
        ui.page('Overview', [
            (
                dbc.Alert(problem, color='danger', id='overview-instance-alert')
                if problem else html.Div(id='overview-instance-alert')
            ),
            ### The parts appear together, so none of them pushes another one down.
            html.Div(dbc.Spinner(size='sm'), id='overview-loading', role='status', **{'aria-label': 'Loading'}),
            build_empty_state(get_nav_state()),
            html.Div([
                html.Div(id='overview-retry-alert', className='overview-retry-alert', **{'aria-live': 'polite'}),
                _part('attention'),
                html.Div([_part('pipes'), _part('pipelines'), _part('jobs')], className='overview-numbers'),
                html.Div([
                    _part('runs'),
                    html.Div([_part('activity'), _part('next')], className='overview-side'),
                ], className='overview-recent'),
            ], id='overview-content', hidden=True),
        ], id='overview-page', class_name='overview-page', **{'data-instance': instance_keys}),
    ]
