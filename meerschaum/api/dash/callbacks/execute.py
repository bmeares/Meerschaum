#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Callbacks of the Terminal page's action builder (its flags, the command it previews and Run), the
pipe cards' "Manage" menu, and "Follow logs".

Run validates server policy and submits to the mounted terminal. Management actions use
server execution workers; the output pane follows their logs over the event stream.
"""

from __future__ import annotations

import json
import shlex
import time

from dash.dependencies import Input, Output, State, ALL
from dash.exceptions import PreventUpdate
from dash import no_update

import meerschaum as mrsm
from meerschaum.utils.packages import attempt_import, import_html, import_dcc
from meerschaum.api import CHECK_UPDATE
from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.sessions import get_username_from_session
from meerschaum.api.dash.sessions import is_state_authenticated
from meerschaum.api.dash.components import alert_from_success_tuple
from meerschaum.api.dash.callbacks.dashboard import keys_state
from meerschaum.api.dash.keys import build_flags_options, build_flags_row
from meerschaum.api.dash import execute as _execute
from meerschaum.api.dash.pages.terminal import VIEW_TABS
import dash
dbc = attempt_import('dash_bootstrap_components', lazy=False, check_update=CHECK_UPDATE)
html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)

group = CallbackGroup()

#: The buttons that show something else in the Terminal page's right column, and so hide the output.
HIDING_TRIGGERS = tuple(tab_id for tab_id, _ in VIEW_TABS)

_VISIBLE = {'display': 'block'}
_HIDDEN = {'display': 'none'}


def _allowed_flags() -> list:
    omitted = _execute.omit_flags()
    return [
        flag
        for flag in (
            [option['value'] for option in build_flags_options()]
            + [option['value'] for option in build_flags_options(is_input=True)]
        )
        if flag not in omitted
    ]


def _failure(message: str):
    """The outputs of `start_exec()` for an action that did not start."""
    return {'visible': True}, alert_from_success_tuple((False, message))


def _may_exec(session_data) -> bool:
    """Whether the session's viewer may run the builder's command in the terminal."""
    from meerschaum.api.dash.components import get_nav_state
    session_id = session_data.get('session-id') if isinstance(session_data, dict) else None
    return bool(get_nav_state(session_id=session_id).get('terminal_exec'))


@group.callback(
    Output('go-button', 'disabled'),
    Output('go-button', 'style'),
    Input('session-store', 'data'),
)
def terminal_exec_control(session_data):
    """Action permission alone never exposes Run."""
    allowed = _may_exec(session_data)
    return not allowed, {'width': '100%', 'display': 'block' if allowed else 'none'}


@group.callback(
    Output('input-flags-div', 'children'),
    Output('flags-dropdown', 'options'),
    Input('add-flag-button', 'n_clicks'),
    Input({'type': 'input-flags-remove-button', 'index': ALL}, 'n_clicks'),
    State({'type': 'input-flags-remove-button', 'index': ALL}, 'id'),
    State({'type': 'input-flags-dropdown', 'index': ALL}, 'value'),
)
def update_flags(add_clicks, remove_clicks, row_ids, flags):
    """
    Add a row for a flag no other row has, or remove one. Only that row changes: drawing the
    others again would undo what is being typed in them.
    """
    context = dash.callback_context
    trigger = context.triggered_id
    if trigger is None:
        return dash.no_update, build_flags_options()
    ### A new row's button also triggers this, with no click.
    if not context.triggered[0]['value']:
        raise PreventUpdate
    rows = dash.Patch()
    if trigger == 'add-flag-button':
        rows.append(build_flags_row(add_clicks, [flag for flag in flags if flag]))
    else:
        del rows[[row_id['index'] for row_id in row_ids].index(trigger['index'])]
    return rows, dash.no_update


@group.callback(
    Output('command-preview', 'children'),
    Input('connector-keys-dropdown', 'value'),
    Input('metric-keys-dropdown', 'value'),
    Input('location-keys-dropdown', 'value'),
    Input('tags-dropdown', 'value'),
    Input('action-dropdown', 'value'),
    Input('subaction-dropdown', 'value'),
    Input('subaction-dropdown-text', 'value'),
    Input('flags-dropdown', 'value'),
    Input({'type': 'input-flags-dropdown', 'index': ALL}, 'value'),
    Input({'type': 'input-flags-dropdown-text', 'index': ALL}, 'value'),
    Input('instance-select', 'value'),
    State('session-store', 'data'),
)
def preview_command(
    connector_keys,
    metric_keys,
    location_keys,
    tags,
    action,
    subaction,
    subaction_text,
    flags,
    input_flags,
    input_flags_texts,
    instance,
    session_store_data,
):
    """The command Run submits, or why there is none; only for whoever may run it."""
    if not _may_exec(session_store_data):
        return ''
    if not action:
        raise PreventUpdate
    sysargs, message = _execute.build_sysargs(
        connector_keys=connector_keys,
        metric_keys=metric_keys,
        location_keys=location_keys,
        tags=tags,
        action=action,
        subaction=subaction,
        subaction_text=subaction_text,
        flags=flags,
        input_flags=input_flags,
        input_flags_texts=input_flags_texts,
        instance=instance,
        allowed_flags=_allowed_flags(),
    )
    return message if sysargs is None else shlex.join(['mrsm', *sysargs])


### Run and a change of the instance show the terminal, as their own tab does.
group.clientside_callback(
    """
    function(...args) {
        const tabs = %s;
        const triggered = dash_clientside.callback_context.triggered_id;
        const current = tabs.includes(triggered) ? triggered : tabs[0];
        return tabs.map(tab => 'nav-link' + (tab === current ? ' active' : ''));
    }
    """ % str([tab_id for tab_id, _ in VIEW_TABS]),
    [Output(tab_id, 'className') for tab_id, _ in VIEW_TABS],
    [Input(tab_id, 'n_clicks') for tab_id, _ in VIEW_TABS]
    + [Input('go-button', 'n_clicks'), Input('instance-select', 'value')],
    prevent_initial_call=True,
)


@group.callback(
    Output('exec-hide', 'data'),
    *[Input(trigger, 'n_clicks') for trigger in HIDING_TRIGGERS],
    prevent_initial_call=True,
)
def hide_exec(*clicks):
    """
    Note that the dashboard shows something else in its right column (the output pane hides and
    stops following its job; see `exec-div`).
    """
    if not any(clicks):
        raise PreventUpdate
    return time.time()


@group.callback(
    Output('exec-store', 'data'),
    Output('exec-alert-div', 'children'),
    Input('go-button', 'n_clicks'),
    Input({'type': 'follow-logs-button', 'index': ALL}, 'n_clicks'),
    Input({'type': 'manage-pipe-button', 'index': ALL, 'action': ALL}, 'n_clicks'),
    Input('manage-confirm-button', 'n_clicks'),
    State('manage-confirm-store', 'data'),
    *keys_state,
    prevent_initial_call=True,
)
def start_exec(
    go_clicks,
    follow_clicks,
    manage_clicks,
    confirm_clicks,
    confirm_data,
    connector_keys,
    metric_keys,
    location_keys,
    tags,
    tags_style,
    action,
    subaction,
    subaction_options,
    subaction_hidden,
    subaction_text,
    flags,
    input_flags,
    input_flags_texts,
    instance,
    session_store_data,
):
    """
    Start an action (Exec, a pipe's Manage menu) or follow a job's logs ("Follow logs"). The store
    holds what the output pane follows: `job`, `command`, `stream` (the server's event stream of
    the job's log), `follow` and `started`.
    """
    ctx = dash.callback_context
    if not ctx.triggered:
        raise PreventUpdate
    trigger_id = ctx.triggered_id
    is_manage = isinstance(trigger_id, dict) and trigger_id.get('type') == 'manage-pipe-button'
    is_follow = isinstance(trigger_id, dict) and trigger_id.get('type') == 'follow-logs-button'

    ### Nothing was clicked: components appeared (the cards of `Pipes` or `Jobs`).
    if is_follow and not any(follow_clicks or []):
        raise PreventUpdate
    if is_manage and not any(manage_clicks or []):
        raise PreventUpdate
    if trigger_id == 'go-button' and not go_clicks:
        raise PreventUpdate
    if trigger_id == 'manage-confirm-button' and not confirm_clicks:
        raise PreventUpdate

    ### Following a job needs `logs:read` on a job the viewer sees; a pipe card's Manage action
    ### its pipe permission and edit rights; Exec runs any action (`actions:execute`).
    from meerschaum.api.dash.access import resolve_viewer
    viewer = resolve_viewer(session_store_data)
    if is_follow:
        from meerschaum.api.dash._support import get_job
        from meerschaum.api.dash.jobs import job_visible_to_session
        try:
            job = get_job(trigger_id['index'])
        except Exception:
            job = None
        if (
            not viewer.can('logs:read') or job is None
            or not job_visible_to_session(job, (session_store_data or {}).get('session-id'))
        ):
            return _failure("You may not read this job's logs.")
    elif is_manage or trigger_id == 'manage-confirm-button':
        from meerschaum.api.dash.access import visible_pipe_from_meta, may_run_pipe_action
        try:
            meta = (
                (confirm_data or {}).get('meta') if trigger_id == 'manage-confirm-button'
                else json.loads(trigger_id['index'])
            )
            action_name = (
                (confirm_data or {}).get('action') if trigger_id == 'manage-confirm-button'
                else trigger_id.get('action')
            )
        except (ValueError, TypeError):
            raise PreventUpdate
        ### "Open in Python" types into the terminal (its own permission, on the server).
        if action_name == 'python':
            raise PreventUpdate
        pipe = visible_pipe_from_meta(meta, viewer=viewer)
        if pipe is None:
            raise PreventUpdate
        allowed, reason = may_run_pipe_action(viewer, pipe, action_name)
        if not allowed:
            return _failure(reason)
        from meerschaum.api.dash._native_execution import api_only, pipe_action
        if api_only(viewer):
            if action_name not in ('sync', 'verify'):
                return _failure('This operation has no native API-only console adapter.')
            from meerschaum.api.dash.pipe_detail import meta_of
            success, message = pipe_action(
                viewer, (session_store_data or {}).get('session-id'), meta_of(pipe), action_name,
            )
            # This native request has completed. It grants no public Job/log scope and
            # never supplies a command to the terminal's readiness/ack bridge.
            return {'visible': True, 'typed_pipe': True, 'completed': success}, alert_from_success_tuple((success, message))
    elif not is_state_authenticated(session_store_data):
        return _failure("You are not authorized to run actions.")
    elif trigger_id == 'go-button':
        from meerschaum.api.dash._native_execution import api_only
        if api_only(viewer):
            return _failure('The API-only terminal is unavailable; use a typed pipe operation.')

    session_id = (session_store_data or {}).get('session-id', None)
    username = get_username_from_session(session_id)
    started = time.time()

    if is_follow:
        job_name = trigger_id['index']
        from meerschaum.api.host._server_client import get_client
        if not get_client().available:
            return _failure("The console has no server to follow logs through.")
        return (
            {
                'job': job_name,
                'command': f"show logs {job_name}",
                'follow': True,
                'stream': f"/logs/{job_name}/stream",
                'started': started,
            },
            [],
        )

    if trigger_id == 'manage-confirm-button':
        if not confirm_data:
            raise PreventUpdate
        sysargs, message = _execute.build_pipe_sysargs(
            confirm_data['meta'], confirm_data['action'], confirmed=True,
        )
    elif is_manage:
        action_name = trigger_id.get('action')
        if action_name in _execute.DESTRUCTIVE_PIPE_ACTIONS or action_name == 'python':
            ### Confirmed in the modal (`confirm_manage_pipe`); "Open in Python" is the terminal's.
            raise PreventUpdate
        try:
            meta = json.loads(trigger_id['index'])
        except ValueError:
            raise PreventUpdate
        sysargs, message = _execute.build_pipe_sysargs(meta, action_name)
    else:
        sysargs, message = _execute.build_sysargs(
            connector_keys=connector_keys,
            metric_keys=metric_keys,
            location_keys=location_keys,
            tags=tags,
            action=action,
            subaction=subaction,
            subaction_text=subaction_text,
            flags=flags,
            input_flags=input_flags,
            input_flags_texts=input_flags_texts,
            instance=instance,
            allowed_flags=_allowed_flags(),
        )
    if sysargs is None:
        return _failure(message)

    if trigger_id == 'go-button' or is_manage or trigger_id == 'manage-confirm-button':
        try:
            allowed = _execute.execution_request('/execute/validate', username, method='POST',
                                                 body={'sysargs': sysargs})
            if not allowed or not allowed[0]:
                return _failure(allowed[1] if allowed else 'The server cannot authorize this command.')
        except Exception as exc:
            return _failure(f'The server refused this command: {exc}')
        import shlex
        return ({'terminal': True, 'command': shlex.join(sysargs),
                 'request_id': f'{session_id}:{started}:{go_clicks}', 'started': started}, [])

    try:
        result = _execute.run_action(sysargs, username)
    except Exception as e:
        result = {'success': False, 'msg': str(e), 'job': None, 'stream': None}
    if not result['success']:
        return _failure(result['msg'])
    return (
        {
            'job': result['job'],
            'command': ' '.join(sysargs),
            'follow': False,
            'stream': result.get('stream', None),
            'started': started,
        },
        [],
    )


@group.callback(
    Output('manage-confirm-modal', 'is_open'),
    Output('manage-confirm-store', 'data'),
    Output('manage-confirm-body', 'children'),
    Input({'type': 'manage-pipe-button', 'index': ALL, 'action': ALL}, 'n_clicks'),
    Input('manage-cancel-button', 'n_clicks'),
    Input('manage-confirm-button', 'n_clicks'),
    prevent_initial_call=True,
)
def confirm_manage_pipe(manage_clicks, cancel_clicks, confirm_clicks):
    """
    Ask before a pipe's destructive action (delete, drop, clear) runs.
    """
    trigger_id = dash.callback_context.triggered_id
    if trigger_id in ('manage-cancel-button', 'manage-confirm-button'):
        ### The confirm click keeps its store: `exec_controller` reads it in the same round.
        return False, (no_update if trigger_id == 'manage-confirm-button' else None), no_update
    if not (isinstance(trigger_id, dict) and trigger_id.get('type') == 'manage-pipe-button'):
        raise PreventUpdate
    if not any(manage_clicks or []):
        raise PreventUpdate
    action_name = trigger_id.get('action')
    if action_name not in _execute.DESTRUCTIVE_PIPE_ACTIONS:
        raise PreventUpdate
    try:
        meta = json.loads(trigger_id['index'])
    except ValueError:
        raise PreventUpdate
    pipe_label = str(mrsm.Pipe(
        meta['connector_keys'], meta['metric_key'], meta.get('location_key'),
        instance=meta.get('instance_keys'),
    ))
    return (
        True,
        {'meta': meta, 'action': action_name},
        [
            html.P([
                "Are you sure you want to ", html.B(action_name),
                " the pipe ", html.Code(pipe_label), "?",
            ]),
            html.P(html.B("This action cannot be undone!")),
        ],
    )


### Show the output pane while the store names a job (or holds a failure), hide it on `exec-hide`.
group.clientside_callback(
    """
    function(store, hidden_at){
        var triggered = dash_clientside.callback_context.triggered_id;
        if (triggered === 'exec-hide'){
            if (window._mrsmExecSource){
                window._mrsmExecSource.close();
                window._mrsmExecSource = null;
            }
            return {display: 'none'};
        }
        if (store && store.terminal) return {display: 'none'};
        if (store && (store.job || store.visible)){ return {display: 'block'}; }
        return dash_clientside.no_update;
    }
    """,
    Output('exec-div', 'style'),
    Input('exec-store', 'data'),
    Input('exec-hide', 'data'),
)


### The header of the output pane: the command and the job's status (`exec-status-store`, which the
### event stream's script sets).
group.clientside_callback(
    """
    function(store, status){
        if (!store || !store.job){ return []; }
        var state = (status && status.job === store.job) ? status.status : 'running';
        var emoji = {
            running: %(running)s, paused: %(paused)s, stopped: %(stopped)s, dne: %(failure)s
        }[state] || '';
        return [
            {namespace: 'dash_html_components', type: 'Code',
             props: {children: store.command || '', id: 'exec-command'}},
            {namespace: 'dash_html_components', type: 'Span',
             props: {children: ' ' + emoji + ' ' + state, id: 'exec-status', className: 'text-muted'}},
        ];
    }
    """ % {
        'running': json.dumps(mrsm.get_config('formatting', 'emoji', 'running')),
        'paused': json.dumps(mrsm.get_config('formatting', 'emoji', 'paused')),
        'stopped': json.dumps(mrsm.get_config('formatting', 'emoji', 'success')),
        'failure': json.dumps(mrsm.get_config('formatting', 'emoji', 'failure')),
    },
    Output('exec-header', 'children'),
    Input('exec-store', 'data'),
    Input('exec-status-store', 'data'),
)


### Follow a job's log over the server's event stream (`/logs/<job>/stream`): each message is a line.
group.clientside_callback(
    """
    function(store){
        if (window._mrsmExecSource){
            window._mrsmExecSource.close();
            window._mrsmExecSource = null;
        }
        var view = document.getElementById("exec-view");
        if (!store || !store.stream || !view){ return dash_clientside.no_update; }
        var ansi_up = new AnsiUp;
        var raw = "";
        view.innerHTML = "<pre id=\\"exec-pre\\"></pre>";
        function draw(){
            var follow = (view.scrollHeight - view.scrollTop - view.clientHeight) < 40;
            view.innerHTML = "<pre id=\\"exec-pre\\">" + ansi_up.ansi_to_html(raw) + "</pre>";
            if (follow){ view.scrollTop = view.scrollHeight; }
        }
        function status(state){
            dash_clientside.set_props('exec-status-store', {data: {job: store.job, status: state}});
        }
        status('running');
        var source = new EventSource(store.stream);
        window._mrsmExecSource = source;
        var prefix = /^\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2} \\| ?/;
        source.onmessage = function(e){
            // the server ends each line with a newline of its own
            var line = e.data.replace(/\\n$/, "");
            raw += (store.follow ? line : line.replace(prefix, "")) + "\\n";
            draw();
        };
        source.addEventListener("stopped", function(e){
            source.close();
            if (window._mrsmExecSource === source){ window._mrsmExecSource = null; }
            status("stopped");
        });
        source.onerror = function(){
            if (source.readyState === 2){ status("dne"); }
        };
        return dash_clientside.no_update;
    }
    """,
    Output('exec-dummy-3', 'children'),
    Input('exec-store', 'data'),
)


group.clientside_callback(
    """
    function(style, store){
        if (style && style.display === 'block' && store && store.job){
            dash_clientside.set_props('webterm-div', {style: {display: 'none'}});
        }
        return dash_clientside.no_update;
    }
    """,
    Output('exec-dummy-2', 'children'),
    Input('exec-div', 'style'),
    State('exec-store', 'data'),
)


# Submit only from a deliberate Exec click. No queue or automatic reconnect replay.
group.clientside_callback(
    """
    function(store) {
        if (!store || !store.terminal) return dash_clientside.no_update;
        if (window._mrsmExecSubmitted === store.request_id) return dash_clientside.no_update;
        window._mrsmExecSubmitted = store.request_id;
        const frame = document.getElementById('webterm-iframe');
        if (!frame) return 'Terminal is unavailable. Open the Terminal tab and try again.';
        dash_clientside.set_props('content-div-right', {style: {display: 'none'}});
        dash_clientside.set_props('webterm-div', {style: {display: 'block'}});
        const request = store.request_id;
        function receive(event) {
            if (event.origin !== location.origin || event.source !== frame.contentWindow) return;
            if (!event.data || event.data.request_id !== request || event.data.action !== '__EXEC_ACK') return;
            window.removeEventListener('message', receive);
            clearTimeout(timer);
            dash_clientside.set_props('terminal-exec-status', {children: event.data.accepted ? '' : event.data.message});
        }
        const timer = setTimeout(function() {
            window.removeEventListener('message', receive);
            dash_clientside.set_props('terminal-exec-status', {children: 'Terminal did not acknowledge this command. Check the terminal before submitting again.'});
        }, 3000);
        window.addEventListener('message', receive);
        frame.contentWindow.postMessage({action: '__EXEC', request_id: request, command: store.command}, location.origin);
        return '';
    }
    """,
    Output('terminal-exec-status', 'children'),
    Input('exec-store', 'data'),
)
