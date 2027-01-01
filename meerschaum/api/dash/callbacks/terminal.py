"""Build Terminal commands, select keys, display cards and control the terminal iframe."""

from __future__ import annotations

import textwrap

from dash.dependencies import Input, Output, State, ALL
from dash.exceptions import PreventUpdate

from meerschaum.actions import get_subactions, actions
from meerschaum.api import CHECK_UPDATE
from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.components import alert_from_success_tuple, console_div, build_cards_grid
from meerschaum.api.dash.connectors import get_web_connector, default_instance_keys
from meerschaum.api.dash.execute import omit_actions
from meerschaum.api.dash.job_views import get_jobs_cards
from meerschaum.api.dash.pipeline_cards import get_pipeline_cards
from meerschaum.api.dash.pipes import get_pipes_cards
from meerschaum.api.dash.sessions import is_session_authenticated
from meerschaum.api.dash.webterm import get_webterm
from meerschaum.connectors.parse import parse_instance_keys
from meerschaum.utils.misc import filter_keywords
from meerschaum.utils.packages import attempt_import
from meerschaum.utils.typing import List, Optional

dash = attempt_import('dash', lazy=False, check_update=CHECK_UPDATE)

group = CallbackGroup()


#: The Terminal page's paths.
TERMINAL_PATHS = frozenset({'/dash/terminal', '/dash/webterm'})

keys_state = (
    State('connector-keys-dropdown', 'value'),
    State('metric-keys-dropdown', 'value'),
    State('location-keys-dropdown', 'value'),
    State('tags-dropdown', 'value'),
    State('tags-dropdown-div', 'style'),
    State('action-dropdown', 'value'),
    State('subaction-dropdown', 'value'),
    State('subaction-dropdown', 'options'),
    State('subaction-dropdown-div', 'hidden'),
    State('subaction-dropdown-text', 'value'),
    State('flags-dropdown', 'value'),
    State({'type': 'input-flags-dropdown', 'index': ALL}, 'value'),
    State({'type': 'input-flags-dropdown-text', 'index': ALL}, 'value'),
    State('instance-select', 'value'),
    State('session-store', 'data'),
)


### The actions the console does not offer come from the server (`GET /execute/policy`), which
### also refuses them to non-administrators (`meerschaum.api.dash.execute.omit_actions`).

@group.callback(
    Output('content-div-right', 'children'),
    Output('success-alert-div', 'children'),
    Output('webterm-div', 'children'),
    Output('webterm-div', 'style'),
    Input('go-button', 'n_clicks'),
    Input('get-pipes-button', 'n_clicks'),
    Input('get-jobs-button', 'n_clicks'),
    Input('get-pipelines-button', 'n_clicks'),
    Input('show-webterm-button', 'n_clicks'),
    Input('instance-select', 'value'),
    State('mrsm-location', 'href'),
    State('session-store', 'data'),
    State('webterm-div', 'children'),
    *keys_state,
)
def update_content(*args):
    """
    Determine which trigger is seeking to update the content div of the Terminal page,
    and execute the appropriate function.
    """
    from urllib.parse import urlparse
    ctx = dash.callback_context
    session_id = ctx.states['session-store.data'].get('session-id', None)
    authenticated = is_session_authenticated(str(session_id))

    trigger = None
    initial_load = False
    ### Open the webterm on the initial load.
    if not ctx.triggered:
        initial_load = True
        trigger = 'instance-select'

    trigger = ctx.triggered[0]['prop_id'].split('.')[0] if not trigger else trigger

    session_data = args[-1]
    ### Only the Terminal page (or its old `/dash/webterm` URL) opens the terminal on load.
    current_path = urlparse(ctx.states.get('mrsm-location.href', None) or '').path.rstrip('/')
    if initial_load and current_path and current_path not in TERMINAL_PATHS:
        raise PreventUpdate

    ### NOTE: functions MUST return a list of content and a list of alerts
    triggers = {
        'go-button': lambda x: ([], []),
        'show-webterm-button': lambda x: ([], []),
        'get-pipes-button': get_pipes_cards,
        'get-jobs-button': get_jobs_cards,
        'get-pipelines-button': get_pipeline_cards,
        'instance-select': lambda x: ([], []),
    }
    ### Defaults to 3 if not in dict.
    trigger_num_cols = {
        'get-pipes-button': 1,
        'get-pipelines-button': 1,
        'get-jobs-button': 2,
    }

    ### Trigger functions return (content, alerts), but some return extra trailing
    ### values — take the first two.
    result = triggers[trigger](
        ctx.states,
        **filter_keywords(triggers[trigger], session_data=session_data)
    )
    content, alerts = result[0], result[1]
    dash.set_props('content-div-right', {'style': {'display': 'block' if trigger.startswith('get-') else 'none'}})
    ### Exec uses the mounted terminal; server management actions have their own output pane.
    webterm_style = {
        'display': (
            'none'
            if trigger not in (
                'instance-select',
                'cancel-button',
                'show-webterm-button',
                'go-button',
            )
            else 'block'
        )
    }

    ### If the webterm fails on initial load (e.g. insufficient permissions),
    ### don't display the alerts just yet.
    webterm_loaded = ctx.states.get('webterm-div.children', None) is not None
    if initial_load or not webterm_loaded or not authenticated:
        webterm, webterm_alerts = get_webterm(ctx.states)
        if webterm_style['display'] == 'block':
            alerts.extend(webterm_alerts)
    else:
        webterm = dash.no_update

    if initial_load and alerts:
        return console_div, [], [], {'display': 'none'}

    if trigger.startswith('get-') and trigger.endswith('-button'):
        content = build_cards_grid(content, num_columns=trigger_num_cols.get(trigger, 3))
    return content, alerts, webterm, webterm_style


### The `Exec` button runs the action through the server: see `callbacks/execute.py`.

@group.callback(
    Output('action-dropdown', 'value'),
    Output('subaction-dropdown', 'value'),
    Output('action-dropdown', 'options'),
    Output('subaction-dropdown', 'options'),
    Output('subaction-dropdown-div', 'hidden'),
    Input('action-dropdown', 'value'),
    Input('subaction-dropdown', 'value'),
)
def update_actions(action: str, subaction: str):
    """
    Update the subactions dropdown to reflect options for the primary action.
    """
    if not action:
        action, subaction = 'show', 'pipes'
    _omitted_actions = omit_actions()
    _actions_options = sorted([
        {
            'label': a.replace('_', ' '),
            'value': a.replace('_', ' '),
            'title': (textwrap.dedent(f.__doc__).lstrip() if f.__doc__ else 'No help available.'),
        }
        for a, f in actions.items() if a not in _omitted_actions
    ], key=lambda k: k['label'])
    _subactions_options = sorted([
        {
            'label': sa.replace('_', ' '),
            'value': sa.replace('_', ' '),
            'title': (textwrap.dedent(f.__doc__).lstrip() if f.__doc__ else 'No help available.'),
        }
        for sa, f in get_subactions(action).items()
    ], key=lambda k: k['label'])
    _subactions = [o['value'] for o in _subactions_options]
    ### A subaction the new action does not offer (`watch` has no `pipes`) becomes its first one,
    ### so Exec sends what the dropdown shows, not the previous action's subaction.
    if subaction not in _subactions:
        subaction = _subactions[0] if _subactions else ''

    return (
        action,
        subaction,
        _actions_options,
        _subactions_options,
        len(_subactions) == 0,
    )


@group.callback(
    Output('connector-keys-dropdown', 'options'),
    Output('metric-keys-dropdown', 'options'),
    Output('location-keys-dropdown', 'options'),
    Output('tags-dropdown', 'options'),
    Output('instance-select', 'value'),
    Output('instance-alert-div', 'children'),
    Input('connector-keys-dropdown', 'value'),
    Input('metric-keys-dropdown', 'value'),
    Input('location-keys-dropdown', 'value'),
    Input('tags-dropdown', 'value'),
    Input('instance-select', 'value'),
    *keys_state  ### NOTE: Necessary for `ctx.states`.
)
def update_keys_options(
    connector_keys: Optional[List[str]],
    metric_keys: Optional[List[str]],
    location_keys: Optional[List[str]],
    tags: Optional[List[str]],
    instance_keys: Optional[str],
    *keys
):
    """
    Update the keys dropdown menus' options.
    """
    ctx = dash.callback_context
    trigger = ctx.triggered[0]['prop_id'].split('.')[0]
    instance_click = trigger == 'instance-select'

    from meerschaum.api.dash import access
    viewer = access.resolve_viewer(ctx.states.get('session-store.data', None))

    ### Update the instance first.
    update_instance_keys = False
    if not instance_keys:
        ### NOTE: Set to `session_instance` to restore the last used session.
        ###       Choosing not to do this in order to keep the dashboard and webterm in sync.
        ### The console's global instance, else the viewer's team instance, else the API's.
        instance_keys = default_instance_keys(viewer)
        update_instance_keys = True

    if not trigger and not update_instance_keys:
        raise PreventUpdate

    instance_alerts = []
    try:
        parse_instance_keys(instance_keys)
    except Exception as e:
        instance_alerts += [alert_from_success_tuple((False, str(e)))]

    num_filter = 0
    if connector_keys:
        num_filter += 1
    if metric_keys:
        num_filter += 1
    if location_keys:
        num_filter += 1
    if tags:
        num_filter += 1

    _ck_alone = (connector_keys and num_filter == 1) or instance_click
    _mk_alone = (metric_keys and num_filter == 1) or instance_click
    _lk_alone = (location_keys and num_filter == 1) or instance_click
    _tags_alone = (tags and num_filter == 1) or instance_click

    try:
        ### Only the pipes the viewer may see name their keys and tags here.
        instance_connector = get_web_connector({'instance-select.value': instance_keys}, viewer)
        _all_visible = access.visible_registrations(viewer, instance_connector)
        _all_keys = [(ck, mk, lk) for ck, mk, lk, _ in _all_visible]
        _selected = access.visible_registrations(
            viewer,
            instance_connector,
            connector_keys=connector_keys,
            metric_keys=metric_keys,
            location_keys=location_keys,
            tags=tags,
        )
        _keys = [(ck, mk, lk) for ck, mk, lk, _ in _selected]
        _tags_pipes = {
            str(tag) for _, _, _, parameters in _selected
            for tag in (parameters.get('tags') or [])
        }
        _all_tags = list(
            {
                str(tag)
                for _, _, _, parameters in _all_visible
                for tag in (parameters.get('tags', None) or [])
            }.union(tags or [])
        ) if _tags_alone else []
    except Exception as e:
        import traceback
        traceback.print_exc()
        instance_alerts += [alert_from_success_tuple((False, str(e)))]
        _all_keys, _all_tags, _keys = [], [], []
        _tags_pipes = {}

    connectors_options = sorted(
        list(
            set(
                keys_tuple[0] for keys_tuple in (_all_keys if _ck_alone else _keys)
            ).union(set(connector_keys or []))
        ),
        key=(lambda x: str(x).lower()),
    )
    metrics_options = sorted(
        list(
            set(
                keys_tuple[1] for keys_tuple in (_all_keys if _mk_alone else _keys)
            ).union(set(metric_keys or []))
        ),
        key=(lambda x: str(x).lower()),
    )
    locations_options = sorted(
        list(
            set(
                (
                    str(keys_tuple[2])
                    for keys_tuple in (_all_keys if _lk_alone else _keys)
                )
            ).union(set((str(_lk) for _lk in (location_keys or []))))
        ),
        key=(lambda x: str(x).lower()),
    )

    tags_options = sorted(
        list(
            set(
                (_all_tags if _tags_alone else _tags_pipes)
            ).union(set(tags or []))
        ),
        key=(lambda x: str(x).lower()),
    )

    return (
        connectors_options,
        metrics_options,
        locations_options,
        tags_options,
        (instance_keys if update_instance_keys else dash.no_update),
        instance_alerts,
    )


@group.callback(
    Output('connector-keys-dropdown', 'value'),
    Output('metric-keys-dropdown', 'value'),
    Output('location-keys-dropdown', 'value'),
    Output('tags-dropdown', 'value'),
    Input('clear-all-keys-button', 'n_clicks'),
    prevent_initial_call=True,
)
def clear_all_keys_button_click(n_clicks):
    """
    Clear the keys dropdowns when the `Clear all` button is clicked.
    """
    if not n_clicks:
        raise PreventUpdate

    return [], [], [], []

group.clientside_callback(
    """
    function(
        instance,
        url,
    ){
        if (!window.instance){
            window.instance = instance;
            return url;
        }
        if (!instance){ return url; }
        iframe = document.getElementById('webterm-iframe');
        if (!iframe){ return url; }
        window.instance = instance;

        iframe.contentWindow.postMessage(
            {
                action: "instance",
                subaction_text: instance,
            },
            url
        );
        return url;
    }
    """,
    Output('mrsm-location', 'href'),
    Input('instance-select', 'value'),
    State('mrsm-location', 'href'),
)

group.clientside_callback(
    """
    function(n_clicks, url){
        if (!n_clicks) { return dash_clientside.no_update; }
        iframe = document.getElementById('webterm-iframe');
        if (!iframe){ return dash_clientside.no_update; }

        iframe.contentWindow.postMessage(
            {
                action: "__TMUX_NEW_WINDOW",
                instance: window.instance
            },
            url
        );
        return dash_clientside.no_update;
    }
    """,
    Output('mrsm-location', 'href'),
    Input('webterm-new-tab-button', 'n_clicks'),
    State('mrsm-location', 'href'),
)

group.clientside_callback(
    """
    function(n_clicks, url){
        if (!n_clicks) { return dash_clientside.no_update; }
        iframe = document.getElementById('webterm-iframe');
        if (!iframe){ return dash_clientside.no_update; }
        iframe.src = iframe.src;
        return dash_clientside.no_update;
    }
    """,
    Output('mrsm-location', 'href'),
    Input('webterm-refresh-button', 'n_clicks'),
    State('mrsm-location', 'href'),
)

group.clientside_callback(
    """
    function(n_clicks){
        if (!n_clicks) { return dash_clientside.no_update; }
        const iframe = document.getElementById('webterm-iframe');
        if (!iframe){ return dash_clientside.no_update; }
        const leftCol = document.getElementById('content-col-left');
        const rightCol = document.getElementById('content-col-right');
        const button = document.getElementById('webterm-fullscreen-button');

        // Track state explicitly and drive width via inline styles so the column's
        // responsive classes (col-md-12 col-lg-6) are preserved, not clobbered.
        // The button's icon follows `data-fullscreen` (`assets/nav.css`).
        const fullscreen = rightCol.getAttribute('data-fullscreen') === '1';
        if (fullscreen) {
            leftCol.style.display = '';
            rightCol.style.flex = '';
            rightCol.style.maxWidth = '';
            rightCol.style.width = '';
            rightCol.removeAttribute('data-fullscreen');
            if (button) { button.title = 'Fullscreen'; }
        } else {
            leftCol.style.display = 'none';
            rightCol.style.flex = '0 0 100%';
            rightCol.style.maxWidth = '100%';
            rightCol.style.width = '100%';
            rightCol.setAttribute('data-fullscreen', '1');
            if (button) { button.title = 'Exit fullscreen'; }
        }

        // The terminal sizes itself to its width on resize; nudge it to refit now
        // that the column width changed, so it fills (or releases) the new space.
        setTimeout(function(){
            try { iframe.contentWindow.dispatchEvent(new Event('resize')); } catch (e) {}
        }, 50);

        return dash_clientside.no_update;
    }
    """,
    Output('webterm-fullscreen-button', 'n_clicks'),
    Input('webterm-fullscreen-button', 'n_clicks'),
)

group.clientside_callback(
    """
    function(n_clicks_arr, url){
        const ctx = dash_clientside.callback_context;
        if (!ctx.triggered || !ctx.triggered.length) { return dash_clientside.no_update; }
        const t = ctx.triggered[0];
        // Mounting the key row (a new layout chunk) also runs this with `n_clicks` 0: not a tap.
        if (!t.value) { return dash_clientside.no_update; }
        const key = JSON.parse(t.prop_id.split('.n_clicks')[0]).index;
        const iframe = document.getElementById('webterm-iframe');
        if (!iframe){ return dash_clientside.no_update; }

        if (key === 'ctrl' || key === 'shift') {
            window._mod = window._mod || {ctrl: false, shift: false};
            window._mod[key] = !window._mod[key];
            iframe.contentWindow.postMessage(
                {action: "__TOGGLE_MOD", mod: key, on: window._mod[key]}, url
            );
            dash_clientside.set_props(
                {type: 'webterm-key-button', index: key}, {active: window._mod[key]}
            );
        } else {
            const seqs = {
                esc: "\\x1b", tab: "\\t",
                up: "\\x1b[A", down: "\\x1b[B", right: "\\x1b[C", left: "\\x1b[D"
            };
            iframe.contentWindow.postMessage({action: "__SEND_KEY", key: seqs[key]}, url);
        }
        return dash_clientside.no_update;
    }
    """,
    Output('mrsm-location', 'href'),
    Input({'type': 'webterm-key-button', 'index': ALL}, 'n_clicks'),
    State('mrsm-location', 'href'),
)

group.clientside_callback(
    """
    function(console_children, url){
        if (!console_children){
            return dash_clientside.no_update;
        }
        var ansi_up = new AnsiUp;
        var html = ansi_up.ansi_to_html(console_children);
        console_div = document.getElementById("console-div");
        console_div.innerHTML = (
            "<pre id=\\"console-pre\\">" + html + "</pre>"
        );
        console_div.scrollTop = console_div.scrollHeight;
        return dash_clientside.no_update;;
    }
    """,
    Output('mrsm-location', 'href'),
    Input('console-pre', 'children'),
    State('mrsm-location', 'href'),
)
