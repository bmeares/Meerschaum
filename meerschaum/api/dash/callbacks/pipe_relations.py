#! /usr/bin/env python3
# vim:fenc=utf-8

"""
Edit the parents and children on a pipe card or on the Lineage tab.
"""

import json
from typing import List, Optional, Dict, Any

import dash
from dash.dependencies import Input, Output, State, ALL, MATCH
from dash.exceptions import PreventUpdate

from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash import access, pipe_relations


group = CallbackGroup()


@group.callback(
    Output({'type': 'pipe-relations-div', 'index': MATCH}, 'children'),
    Input({'type': 'pipe-relation-add-dropdown', 'index': MATCH, 'relation': ALL}, 'value'),
    Input(
        {'type': 'pipe-relation-remove-button', 'index': MATCH, 'relation': ALL, 'other': ALL},
        'n_clicks',
    ),
    State({'type': 'pipe-relations-tabs', 'index': MATCH}, 'active_tab'),
    State('session-store', 'data'),
    State('pipe-detail-meta', 'data', allow_optional=True),
    prevent_initial_call=True,
)
def edit_pipe_relations(
    add_values: List[Optional[str]],
    remove_n_clicks: List[Optional[int]],
    active_tab: Optional[str],
    session_store_data: Optional[Dict[str, Any]],
    detail_meta: Optional[Dict[str, Any]] = None,
):
    """
    Add or remove a parent or child from a pipe card's Parents & Children tabs (or a pipe page's
    Lineage tab, whose links open in place).
    """
    triggered = dash.callback_context.triggered
    triggered_id = dash.callback_context.triggered_id
    if not triggered or not triggered_id or not any(trigger.get('value') for trigger in triggered):
        raise PreventUpdate

    viewer = access.resolve_viewer(session_store_data)
    try:
        pipe = access.visible_pipe_from_meta(json.loads(triggered_id['index']), viewer=viewer)
    except (TypeError, ValueError):
        pipe = None
    if pipe is None:
        raise PreventUpdate
    relation = triggered_id['relation']
    ### Changing a pipe's parents or children edits its parameters: edit rights, no lock.
    authenticated = access.can_edit_pipe(viewer, pipe, instance=pipe.instance_keys)
    refusal = access.lock_refusal(pipe, 'edit', pipe=pipe) if authenticated else None
    if not authenticated:
        feedback = (False, "You may not change this pipe.")
    elif refusal:
        feedback = (False, refusal)
    else:
        try:
            if triggered_id['type'] == 'pipe-relation-add-dropdown':
                value = next(
                    (trigger['value'] for trigger in triggered if trigger.get('value')),
                    None,
                )
                other = access.visible_pipe_from_meta(json.loads(value), viewer=viewer)
                feedback = (
                    pipe_relations.add_pipe_relation(pipe, relation, other)
                    if other is not None else (False, "That pipe is not available.")
                )
            else:
                other = access.visible_pipe_from_meta(json.loads(triggered_id['other']), viewer=viewer)
                feedback = (
                    pipe_relations.remove_pipe_relation(
                        pipe, relation, other,
                        edit_other=(access.can_edit_pipe(viewer, other, instance=other.instance_keys)
                                    and not access.lock_refusal(other, 'edit', pipe=other)),
                    )
                    if other is not None else (False, "That pipe is not available.")
                )
        except Exception as e:
            feedback = (False, f"Failed to edit the {relation} of {pipe}:\n{e}")

    body = pipe_relations.build_relations_body(
        pipe,
        authenticated=authenticated,
        active_tab=(active_tab or relation),
        feedback=feedback,
        new_tab=(not detail_meta),
    )
    return getattr(body, 'children', [body])
