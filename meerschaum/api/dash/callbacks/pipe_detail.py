#! /usr/bin/env python3
# vim:fenc=utf-8

"""
A pipe's tabs, edits and actions, including the Manage dialogs for access and locks.
"""

import time
from typing import List, Optional, Dict, Any

import dash
from dash.dependencies import Input, Output, State
from dash.exceptions import PreventUpdate
import dash_bootstrap_components as dbc

import meerschaum as mrsm
from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.components import alert_from_success_tuple
from meerschaum.api.dash import access, editors, pipe_detail, pipe_refs
from meerschaum.api.dash.pipes_cache import clear_cache
from meerschaum.api.dash.pipes_table import pipe_path, pipe_title
from meerschaum.api import CHECK_UPDATE
from meerschaum.utils.packages import import_dcc

dcc = import_dcc(check_update=CHECK_UPDATE)


group = CallbackGroup()


def _meta_pipe(meta: Optional[Dict[str, Any]], session_data: Optional[Dict[str, Any]] = None) -> mrsm.Pipe:
    """
    The pipe of a page's `pipe-detail-meta` (the browser's store) if the session's viewer may
    see it on an instance the API allows, else no update.
    """
    if not meta:
        raise PreventUpdate
    viewer = access.resolve_viewer(session_data)
    pipe = access.visible_pipe_from_meta(meta, viewer=viewer)
    if pipe is None:
        raise PreventUpdate
    return pipe


@group.callback(
    Output('pipe-detail-result', 'data'),
    Input('pipe-detail-tabs', 'active_tab'),
    Input('pipe-detail-edit', 'data'),
    Input('pipe-detail-refresh', 'data'),
    State('pipe-detail-meta', 'data'),
    State('session-store', 'data'),
    State('pipe-data-view', 'data'),
)
def render_pipe_detail_tab(active_tab, edit, refresh, meta, session_data, view=None):
    """
    The active tab (re-read after an action finishes), tagged with the tab and Edit mode it was
    built for: a slow tab answered after the next one was chosen is not shown (see below). It
    also carries whether the pipe is registered (`None`: its instance could not be read).
    """
    viewer = access.resolve_viewer(session_data)
    if not viewer.can_read_pipes or not meta:
        raise PreventUpdate
    try:
        pipe, error = access.resolve_visible_pipe(
            meta['connector_keys'], meta['metric_key'], meta.get('location_key', None),
            meta.get('instance_keys', None), viewer=viewer,
        )
    except (KeyError, TypeError):
        raise PreventUpdate
    tab = active_tab or 'overview'
    if pipe is None:
        ### A pipe the viewer may not see reads as one that is not registered; an instance that
        ### could not be read to tell says so (that names no pipe).
        pipe = pipe_detail.pipe_from_meta(meta)
        state = (None, pipe_detail.read_error(pipe, error)) if error is not None else (False, '')
        rights = {}
    else:
        if dash.callback_context.triggered_id == 'pipe-detail-refresh':
            clear_cache(pipe_refs.ref_from_pipe(pipe))
        state = pipe_detail.registration(pipe)
        rights = (
            {
                **pipe_detail.pipe_rights(viewer, pipe),
                'read': True,
                'define_sql': viewer.can('pipes:define_sql'),
            }
            if state[0] else {}
        )
    registered = state[0]
    can_register = registered is False and viewer.can_register_pipes()[0]
    try:
        children = pipe_detail.build_tab(
            tab, pipe, edit=bool(edit), state=state, can_register=can_register, rights=rights,
            view=view, viewer=viewer,
        )
    except Exception as e:
        children = alert_from_success_tuple((False, f"Could not load this tab: {e}"))
    return {'tab': tab, 'edit': bool(edit), 'children': children, 'registered': registered}


### Responses may arrive out of order (the Overview reads the database; Lineage plans a graph):
### only the answer for the tab and mode on screen replaces the content. Any answer says whether
### the pipe is registered: Sync, Verify, Edit and Manage show only for a pipe that is.
group.clientside_callback(
    """
    function(result, tab, edit) {
        if (!result) {
            return [dash_clientside.no_update, dash_clientside.no_update];
        }
        const hidden = result.registered !== true;
        if (result.tab !== (tab || 'overview') || result.edit !== !!edit) {
            return [dash_clientside.no_update, hidden];
        }
        return [result.children, hidden];
    }
    """,
    Output('pipe-detail-content', 'children'),
    Output('pipe-detail-actions', 'hidden'),
    Input('pipe-detail-result', 'data'),
    State('pipe-detail-tabs', 'active_tab'),
    State('pipe-detail-edit', 'data'),
)


group.clientside_callback(
    """
    function(tab) {
        // The active tab is in the URL (`?tab=`), so a reload or a shared link opens it.
        if (!tab) return dash_clientside.no_update;
        const url = new URL(window.location.href);
        if (tab === 'overview') url.searchParams.delete('tab');
        else url.searchParams.set('tab', tab);
        // The Data tab's view stays in its store and returns to the URL with the tab.
        if (tab !== 'data') dash_clientside.mrsmPipeData.keys.forEach((key) => url.searchParams.delete(key));
        if (url.href !== window.location.href) window.history.replaceState(window.history.state, '', url.href);
        const page = document.getElementById('pipe-detail-page');
        if (page) page.dataset.tab = tab;
        return dash_clientside.no_update;
    }
    """,
    Output('pipe-detail-dummy', 'children'),
    Input('pipe-detail-tabs', 'active_tab'),
)


@group.callback(
    Output('pipe-detail-edit', 'data'),
    Output('pipe-edit-toggle', 'children'),
    Output('pipe-edit-toggle', 'color'),
    Output('pipe-detail-tabs', 'active_tab'),
    Output('pipe-detail-page', 'className'),
    Input('pipe-edit-toggle', 'n_clicks', allow_optional=True),
    State('pipe-detail-edit', 'data'),
    State('pipe-detail-tabs', 'active_tab'),
    State('session-store', 'data'),
    State('pipe-detail-meta', 'data'),
    prevent_initial_call=True,
)
def toggle_pipe_edit(n_clicks, edit, active_tab, session_data, meta=None):
    """Edit makes the parameters, definition, lineage and rows editable; Done ends it."""
    if not n_clicks:
        raise PreventUpdate
    viewer = access.resolve_viewer(session_data)
    pipe = _meta_pipe(meta, session_data)
    if not access.can_edit_pipe(viewer, pipe, instance=pipe.instance_keys):
        raise PreventUpdate
    edit = not bool(edit)
    tab = active_tab
    if edit and active_tab not in pipe_detail.EDITABLE_TABS:
        tab = pipe_detail.EDIT_TAB
    return (
        edit,
        ('Done' if edit else 'Edit'),
        ('warning' if edit else 'secondary'),
        (tab if tab != active_tab else dash.no_update),
        pipe_detail.PAGE_CLASS + (' pipes-editing' if edit else ''),
    )


def _start_action(sysargs: List[str], action: str, session_data, ref: str):
    """Run `sysargs` on the server; return `(store, alert)`."""
    from meerschaum.api.dash.execute import run_action
    import shlex
    viewer = access.resolve_viewer(session_data)
    try:
        result = run_action(sysargs, viewer.username)
    except Exception as e:
        result = {'success': False, 'msg': str(e), 'job': None, 'stream': None}
    if not result.get('success'):
        return dash.no_update, alert_from_success_tuple((False, result.get('msg') or f"Could not {action}."))
    return {
        'job': result.get('job'),
        'stream': result.get('stream'),
        'command': shlex.join(sysargs),
        'action': action,
        'ref': ref,
        'started': time.time(),
    }, []


@group.callback(
    Output('pipe-action-store', 'data'),
    Output('pipe-detail-alert', 'children'),
    Output('pipe-confirm-modal', 'is_open', allow_duplicate=True),
    Input('pipe-action-sync', 'n_clicks', allow_optional=True),
    Input('pipe-action-verify', 'n_clicks', allow_optional=True),
    Input('pipe-confirm-button', 'n_clicks'),
    State('pipe-confirm-store', 'data'),
    State('pipe-confirm-input', 'value'),
    State('pipe-confirm-begin', 'value'),
    State('pipe-confirm-end', 'value'),
    State('pipe-detail-meta', 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def run_pipe_action(sync_clicks, verify_clicks, confirm_clicks, confirm, typed, begin, end, meta, session_data):
    """Sync, Verify, or the confirmed Clear, Drop or Delete, run on the server with streamed output."""
    trigger = dash.callback_context.triggered_id
    clicks = {
        'pipe-action-sync': sync_clicks,
        'pipe-action-verify': verify_clicks,
        'pipe-confirm-button': confirm_clicks,
    }
    if not clicks.get(trigger):
        raise PreventUpdate
    pipe = _meta_pipe(meta, session_data)
    ref = pipe_refs.ref_from_pipe(pipe)
    if trigger == 'pipe-confirm-button':
        action = (confirm or {}).get('action')
        if action not in pipe_detail.DESTRUCTIVE_ACTIONS or (confirm or {}).get('ref') != ref:
            raise PreventUpdate
        if str(typed or '').strip() != str(pipe.metric_key):
            raise PreventUpdate
    else:
        action = 'sync' if trigger == 'pipe-action-sync' else 'verify'
    ### Its permission, edit rights on this pipe and its locks (the server checks them again).
    viewer = access.resolve_viewer(session_data)
    allowed, reason = access.may_run_pipe_action(viewer, pipe, action)
    if not allowed:
        return dash.no_update, alert_from_success_tuple((False, reason)), False
    from meerschaum.api.dash._native_execution import api_only, pipe_action
    if api_only(viewer):
        if action not in ('sync', 'verify'):
            return dash.no_update, alert_from_success_tuple((False, 'This operation has no native API-only console adapter.')), False
        success, message = pipe_action(
            viewer, (session_data or {}).get('session-id'), pipe_detail.meta_of(pipe),
            action, begin=begin, end=end,
        )
        store = ({'completed': True, 'action': action, 'ref': ref, 'started': time.time()}
                 if success else dash.no_update)
        return store, alert_from_success_tuple((success, message)), False
    sysargs, message = pipe_detail.action_sysargs(pipe_detail.meta_of(pipe), action, begin=begin, end=end)
    if sysargs is None:
        return dash.no_update, alert_from_success_tuple((False, message)), dash.no_update
    store, alert = _start_action(sysargs, action, session_data, ref)
    return store, alert, (False if trigger == 'pipe-confirm-button' else dash.no_update)


@group.callback(
    Output('pipe-confirm-modal', 'is_open'),
    Output('pipe-confirm-store', 'data'),
    Output('pipe-confirm-title', 'children'),
    Output('pipe-confirm-consequence', 'children'),
    Output('pipe-confirm-bounds', 'hidden'),
    Output('pipe-confirm-input', 'value'),
    Output('pipe-confirm-button', 'children'),
    Output('pipe-detail-alert', 'children', allow_duplicate=True),
    Input('pipe-manage-clear', 'n_clicks', allow_optional=True),
    Input('pipe-manage-drop', 'n_clicks', allow_optional=True),
    Input('pipe-manage-delete', 'n_clicks', allow_optional=True),
    Input('pipe-confirm-cancel', 'n_clicks'),
    State('pipe-detail-meta', 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def open_pipe_confirm(clear_clicks, drop_clicks, delete_clicks, cancel_clicks, meta, session_data):
    """
    Ask before Clear, Drop or Delete: the pipe's keys, what happens, and its metric typed. A
    locked pipe (or one the viewer may not change) says why instead.
    """
    no = dash.no_update
    trigger = dash.callback_context.triggered_id
    if trigger == 'pipe-confirm-cancel':
        if not cancel_clicks:
            raise PreventUpdate
        return False, None, no, no, no, '', no, no
    clicks = {
        'pipe-manage-clear': clear_clicks,
        'pipe-manage-drop': drop_clicks,
        'pipe-manage-delete': delete_clicks,
    }
    if not clicks.get(trigger):
        raise PreventUpdate
    pipe = _meta_pipe(meta, session_data)
    action = trigger[len('pipe-manage-'):]
    viewer = access.resolve_viewer(session_data)
    allowed, reason = access.may_run_pipe_action(viewer, pipe, action)
    if not allowed:
        return no, no, no, no, no, no, no, alert_from_success_tuple((False, reason))
    title, button, consequence = pipe_detail.DESTRUCTIVE_ACTIONS[action]
    return (
        True,
        {'action': action, 'ref': pipe_refs.ref_from_pipe(pipe)},
        title,
        consequence,
        action != 'clear',
        '',
        button,
        [],
    )


group.clientside_callback(
    """
    function(typed, meta) {
        // The destructive button waits for the pipe's metric key.
        return !(meta && typed !== undefined && typed !== null && typed.trim() === String(meta.metric_key));
    }
    """,
    Output('pipe-confirm-button', 'disabled'),
    Input('pipe-confirm-input', 'value'),
    State('pipe-detail-meta', 'data'),
)


@group.callback(
    Output('pipe-copy-modal', 'is_open'),
    Output('pipe-copy-alert', 'children'),
    Input('pipe-manage-copy', 'n_clicks', allow_optional=True),
    Input('pipe-copy-cancel', 'n_clicks'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def open_pipe_copy(copy_clicks, cancel_clicks, session_data):
    trigger = dash.callback_context.triggered_id
    if trigger == 'pipe-copy-cancel':
        if not cancel_clicks:
            raise PreventUpdate
        return False, []
    if not copy_clicks or not access.resolve_viewer(session_data).can_register_pipes()[0]:
        raise PreventUpdate
    return True, []


group.clientside_callback(
    """
    function(connector, metric, location, instance, meta) {
        // Rows are copied with the registration to another instance under the same keys.
        if (!meta) return dash_clientside.no_update;
        const same = (connector || '').trim() === meta.connector_keys
            && (metric || '').trim() === meta.metric_key
            && (((location || '').trim() || null) === (meta.location_key || null)
                || ((location || '').trim() === 'None' && !meta.location_key));
        return (same && instance && instance !== meta.instance_keys) ? {} : {display: 'none'};
    }
    """,
    Output('pipe-copy-rows', 'style'),
    Input('pipe-copy-connector', 'value'),
    Input('pipe-copy-metric', 'value'),
    Input('pipe-copy-location', 'value'),
    Input('pipe-copy-instance', 'value'),
    State('pipe-detail-meta', 'data'),
)


@group.callback(
    Output('pipe-copy-alert', 'children', allow_duplicate=True),
    Output('pipe-copy-modal', 'is_open', allow_duplicate=True),
    Output('pipe-copy-store', 'data'),
    Output('pipe-detail-alert', 'children', allow_duplicate=True),
    Input('pipe-copy-button', 'n_clicks'),
    State('pipe-copy-connector', 'value'),
    State('pipe-copy-metric', 'value'),
    State('pipe-copy-location', 'value'),
    State('pipe-copy-instance', 'value'),
    State('pipe-copy-rows', 'value'),
    State('pipe-detail-meta', 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def copy_pipe_click(n_clicks, connector_keys, metric_key, location_key, instance_keys, copy_rows, meta, session_data):
    """
    Copy: to another instance under the same keys, `copy pipes <instance>` (rows too, streamed);
    under new keys, a new registration with the same parameters.
    """
    if not n_clicks:
        raise PreventUpdate
    viewer = access.resolve_viewer(session_data)
    allowed, reason = viewer.can_register_pipes()
    if not allowed:
        return alert_from_success_tuple((False, reason)), dash.no_update, dash.no_update, dash.no_update
    pipe = _meta_pipe(meta, session_data)
    from meerschaum.api.dash import instances
    try:
        instances.get_instance(instance_keys, strict=True)
    except Exception as e:
        return alert_from_success_tuple((False, str(e))), dash.no_update, dash.no_update, dash.no_update
    destination, message = pipe_detail.copy_destination(
        pipe, connector_keys, metric_key, location_key, instance_keys,
    )
    if destination is None:
        return alert_from_success_tuple((False, message)), dash.no_update, dash.no_update, dash.no_update
    if destination['same_keys']:
        sysargs = pipe_detail.copy_sysargs(pipe, destination['instance_keys'], copy_rows=bool(copy_rows))
        store, alert = _start_action(sysargs, 'copy', session_data, pipe_refs.ref_from_pipe(pipe))
        if store is dash.no_update:
            return alert, dash.no_update, dash.no_update, dash.no_update
        return [], False, store, []
    (success, message), new_pipe = pipe_detail.copy_pipe(
        pipe, destination, viewer=viewer,
    )
    if not success:
        return alert_from_success_tuple((False, message)), dash.no_update, dash.no_update, dash.no_update
    link = dcc.Link(
        pipe_title(new_pipe.connector_keys, new_pipe.metric_key, new_pipe.location_key),
        href=pipe_path(new_pipe.connector_keys, new_pipe.metric_key, new_pipe.location_key,
                       str(new_pipe.instance_keys)),
        className='pipes-table-link',
    )
    alert = dbc.Alert(['Copied to ', link], color='success', dismissable=True, id='pipe-copy-success')
    return [], False, dash.no_update, alert


### Each action's store has one writer: a store written by two callbacks (`allow_duplicate`)
### does not trigger the callbacks listening to it under the console's `MultiplexerTransform`.
group.clientside_callback(
    """
    function(store, copy) {
        const triggered = (dash_clientside.callback_context.triggered || []).map(t => t.prop_id);
        const latest = triggered.includes('pipe-copy-store.data') ? copy : store;
        if (window.mrsmPipes) window.mrsmPipes.follow(latest);
        return dash_clientside.no_update;
    }
    """,
    Output('pipe-action-panel', 'className'),
    Input('pipe-action-store', 'data'),
    Input('pipe-copy-store', 'data'),
)


group.clientside_callback(
    """
    function(n_clicks) {
        if (!n_clicks) return dash_clientside.no_update;
        if (window.mrsmPipes) window.mrsmPipes.close();
        return true;
    }
    """,
    Output('pipe-action-panel', 'hidden'),
    Input('pipe-action-close', 'n_clicks'),
    prevent_initial_call=True,
)


@group.callback(
    Output('pipes-navigate-store', 'data'),
    Input('pipe-detail-refresh', 'data'),
    State('pipe-action-store', 'data'),
    State('pipe-detail-meta', 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def after_pipe_action(refresh, action_store, meta, session_data):
    """
    After Delete finishes, return to the table once the pipe is gone (read as unregistered: a
    failed read or a failed Delete stays on the page, which says why).
    """
    if not refresh or not action_store or action_store.get('action') != 'delete':
        raise PreventUpdate
    if not access.resolve_viewer(session_data).can_read_pipes:
        raise PreventUpdate
    pipe = _meta_pipe(meta, session_data)
    registered, _ = pipe_detail.registration(pipe)
    if registered is not False:
        raise PreventUpdate
    clear_cache()
    return '/dash/pipes'


group.clientside_callback(
    """
    function(follow, meta) {
        // Register and sync lands here: follow the sync it started (or say why it did not start).
        if (!follow || !meta) return dash_clientside.no_update;
        const ref = [meta.instance_keys, meta.connector_keys, meta.metric_key,
                     meta.location_key === null || meta.location_key === undefined ? 'None' : meta.location_key].join('|');
        if (follow.ref !== ref) return dash_clientside.no_update;
        dash_clientside.set_props('pipes-follow-store', {data: null});
        if (follow.error) {
            dash_clientside.set_props('pipe-detail-alert', {children: {
                namespace: 'dash_bootstrap_components', type: 'Alert',
                props: {children: follow.error, color: 'danger', dismissable: true, id: 'pipe-follow-alert'},
            }});
        } else if (window.mrsmPipes) {
            window.mrsmPipes.follow(follow);
        }
        return dash_clientside.no_update;
    }
    """,
    Output('pipe-detail-dummy', 'title'),
    Input('pipes-follow-store', 'data'),
    State('pipe-detail-meta', 'data'),
)


_NAVIGATE = """
    function(url) {
        if (url && window.mrsmNavigate) window.mrsmNavigate(url);
        else if (url) window.location.assign(url);
        return dash_clientside.no_update;
    }
"""
group.clientside_callback(
    _NAVIGATE,
    Output('pipes-navigate-store', 'modified_timestamp'),
    Input('pipes-navigate-store', 'data'),
    prevent_initial_call=True,
)
group.clientside_callback(
    _NAVIGATE,
    Output('new-pipe-navigate-store', 'modified_timestamp'),
    Input('new-pipe-navigate-store', 'data'),
    prevent_initial_call=True,
)


@group.callback(
    Output('pipe-fetch-alert', 'children'),
    Output('pipe-fetch-editor', 'value'),
    Output('pipe-fetch-base', 'data'),
    Input('pipe-fetch-update', 'n_clicks'),
    State('pipe-fetch-editor', 'value'),
    State('pipe-fetch-base', 'data'),
    State('pipe-detail-meta', 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def update_pipe_fetch(n_clicks, text, base_text, meta, session_data):
    """Save what was changed of a non-SQL pipe's `fetch` parameters (Definition, in Edit mode)."""
    if not n_clicks:
        raise PreventUpdate
    viewer = access.resolve_viewer(session_data)
    allowed, reason = viewer.can_write_pipes()
    if not allowed:
        return alert_from_success_tuple((False, reason)), dash.no_update, dash.no_update
    pipe = _meta_pipe(meta, session_data)
    result, text, base = editors.save_parameters_text(pipe, text, base_text, viewer, key='fetch')
    return alert_from_success_tuple(result), text, base


# ------------------------------------------------------------------------------------------------
# Manage > Access… and Locks…
# ------------------------------------------------------------------------------------------------

#: The space distinguishes this choice from every valid username.
NO_OWNER = 'No owner'


def owner_options(viewer: Any, parameters: Dict[str, Any], instance: Any) -> List[Dict[str, str]]:
    """
    Who the Access dialog may name as the owner: any user for administrators and the team's
    managers; otherwise the owner may only keep or give up ownership.
    """
    from meerschaum.api import get_api_connector
    none = {'label': NO_OWNER, 'value': NO_OWNER}
    current_owner = access.access_fields(parameters).get('owner')
    if access.can_assign_pipe_owner(viewer, parameters, instance=instance):
        try:
            names = sorted(str(name) for name in (get_api_connector().get_users() or []))
        except Exception:
            names = []
        if current_owner and current_owner not in names:
            names.insert(0, current_owner)
        return [none] + [{'label': name, 'value': name} for name in names]
    keep = [current_owner] if current_owner else []
    if viewer.username and viewer.username not in keep and not current_owner:
        keep.append(viewer.username)
    return [none] + [{'label': name, 'value': name} for name in keep]


@group.callback(
    Output('pipe-access-modal', 'is_open'),
    Output('pipe-access-owner', 'options'),
    Output('pipe-access-owner', 'value'),
    Output('pipe-access-team', 'options'),
    Output('pipe-access-team', 'value'),
    Output('pipe-access-visibility', 'value'),
    Output('pipe-access-edit', 'value'),
    Output('pipe-access-alert', 'children'),
    Input('pipe-manage-access', 'n_clicks', allow_optional=True),
    Input('pipe-access-cancel', 'n_clicks'),
    State('pipe-detail-meta', 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def open_pipe_access(access_clicks, cancel_clicks, meta, session_data):
    """Access…: the pipe's owner, team, visibility and edit mode (for those who manage it)."""
    from meerschaum.api.dash import access
    no = dash.no_update
    trigger = dash.callback_context.triggered_id
    if trigger == 'pipe-access-cancel':
        if not cancel_clicks:
            raise PreventUpdate
        return False, no, no, no, no, no, no, []
    if not access_clicks:
        raise PreventUpdate
    pipe = _meta_pipe(meta, session_data)
    viewer = access.resolve_viewer(session_data)
    parameters = access.read_pipe_parameters(pipe, refresh=True)
    if not access.can_manage_access(viewer, parameters, instance=pipe.instance_keys):
        raise PreventUpdate
    fields = access.access_fields(parameters)
    team = fields.get('team') or access.EVERYONE
    return (
        True,
        owner_options(viewer, parameters, pipe.instance_keys),
        fields.get('owner') or NO_OWNER,
        access.pipe_team_options(viewer, team, pipe.instance_keys),
        team,
        fields.get('visibility') or 'team',
        fields.get('edit') or 'team',
        [],
    )


@group.callback(
    Output('pipe-access-modal', 'is_open', allow_duplicate=True),
    Output('pipe-access-alert', 'children', allow_duplicate=True),
    Output('pipe-detail-badges', 'children'),
    Output('pipe-detail-alert', 'children', allow_duplicate=True),
    Input('pipe-access-save', 'n_clicks'),
    State('pipe-access-owner', 'value'),
    State('pipe-access-team', 'value'),
    State('pipe-access-visibility', 'value'),
    State('pipe-access-edit', 'value'),
    State('pipe-detail-meta', 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def save_pipe_access(n_clicks, owner, team, visibility, edit, meta, session_data):
    """Save the pipe's access (checked again here: `pipe_writes.set_access`)."""
    if not n_clicks:
        raise PreventUpdate
    from meerschaum.api.dash import pipe_writes
    pipe = _meta_pipe(meta, session_data)
    viewer = access.resolve_viewer(session_data)
    owner = None if owner in (None, '', NO_OWNER) else owner
    success, message = pipe_writes.set_access(pipe, owner, team, visibility, edit, viewer=viewer)
    if not success:
        return dash.no_update, alert_from_success_tuple((False, message)), dash.no_update, dash.no_update
    access.forget()
    clear_cache()
    parameters = access.read_pipe_parameters(pipe, refresh=True)
    return (
        False, [], pipe_detail.build_badges(parameters),
        alert_from_success_tuple((True, f"Saved the access of {pipe}.")),
    )


@group.callback(
    Output('pipe-locks-modal', 'is_open'),
    Output('pipe-locks-value', 'value'),
    Output('pipe-locks-alert', 'children'),
    Input('pipe-manage-locks', 'n_clicks', allow_optional=True),
    Input('pipe-locks-cancel', 'n_clicks'),
    State('pipe-detail-meta', 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def open_pipe_locks(locks_clicks, cancel_clicks, meta, session_data):
    """Locks…: what the pipe is locked against (for its owner, team managers and admins)."""
    from meerschaum.api.dash import access
    trigger = dash.callback_context.triggered_id
    if trigger == 'pipe-locks-cancel':
        if not cancel_clicks:
            raise PreventUpdate
        return False, dash.no_update, []
    if not locks_clicks:
        raise PreventUpdate
    pipe = _meta_pipe(meta, session_data)
    parameters = access.read_pipe_parameters(pipe, refresh=True)
    if not access.can_lock(access.resolve_viewer(session_data), parameters, instance=pipe.instance_keys):
        raise PreventUpdate
    return True, access.pipe_locks(parameters), []


@group.callback(
    Output('pipe-locks-modal', 'is_open', allow_duplicate=True),
    Output('pipe-locks-alert', 'children', allow_duplicate=True),
    Output('pipe-detail-badges', 'children', allow_duplicate=True),
    Output('pipe-detail-alert', 'children', allow_duplicate=True),
    Input('pipe-locks-save', 'n_clicks'),
    State('pipe-locks-value', 'value'),
    State('pipe-detail-meta', 'data'),
    State('session-store', 'data'),
    prevent_initial_call=True,
)
def save_pipe_locks(n_clicks, locks, meta, session_data):
    """Lock and unlock the pipe (checked again here: `pipe_writes.set_locks`)."""
    if not n_clicks:
        raise PreventUpdate
    from meerschaum.api.dash import pipe_writes
    pipe = _meta_pipe(meta, session_data)
    viewer = access.resolve_viewer(session_data)
    success, message = pipe_writes.set_locks(pipe, list(locks or []), viewer=viewer)
    if not success:
        return dash.no_update, alert_from_success_tuple((False, message)), dash.no_update, dash.no_update
    clear_cache()
    parameters = access.read_pipe_parameters(pipe, refresh=True)
    return False, [], pipe_detail.build_badges(parameters), alert_from_success_tuple((True, message))
