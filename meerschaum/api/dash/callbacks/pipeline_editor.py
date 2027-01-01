"""Edit a Pipeline draft, add members, stage pipe edits and propose edges."""

from __future__ import annotations

import dash
from dash import Input, Output, State
from dash.exceptions import PreventUpdate

from meerschaum.api.dash import access, engine, instances, pipe_refs, pipeline_access
from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.components import alert_from_success_tuple

group = CallbackGroup()


def _draft_changes(draft, definition, layout=None):
    """How many changes an Edit-mode draft holds against its saved definition."""
    draft, definition = draft or {}, definition or {}
    saved, current = set(definition.get('targets', [])), set(draft.get('targets', []))
    count = len(saved ^ current)
    count += sum(bool(draft.get(key) != definition.get(key) and (draft.get(key) or definition.get(key)))
                 for key in ('parents', 'children'))
    count += len(draft.get('pipe_edits') or {})
    if layout and layout != (definition.get('layout') or {}):
        count += 1
    return count


@group.callback(
    Output('pipeline-draft', 'data'),
    Output('pipeline-draft-members', 'value'),
    Output('pipeline-draft-parents', 'value'), Output('pipeline-draft-children', 'value'),
    Output('pipeline-draft-members', 'options'),
    Output('pipeline-draft-notice', 'children'),
    Input('pipeline-definition', 'data'), Input('pipeline-draft-members', 'value'),
    Input('pipeline-draft-parents', 'value'), Input('pipeline-draft-children', 'value'),
    Input('pipeline-draft-discard', 'n_clicks'), Input('pipeline-draft-undo', 'n_clicks'),
    Input('pipeline-draft-redo', 'n_clicks'), Input('pipeline-context', 'data'),
    Input('pipeline-member-options', 'data'),
    State('pipeline-draft', 'data'), State('session-store', 'data'), prevent_initial_call=True,
)
def edit_draft(definition, members, parents, children, discard, undo, redo, context, available, draft, session):
    pipeline_access.require_session(session)
    from copy import deepcopy
    trigger = dash.ctx.triggered_id
    from meerschaum.api.dash.pipeline_editing import draft_snapshot as snapshot, initial_draft
    baseline = snapshot(definition)
    if trigger in ('pipeline-definition', 'pipeline-draft-discard') or draft is None:
        state = initial_draft(definition)
    else:
        state = deepcopy(draft)
        old = snapshot(state)
        if trigger == 'pipeline-member-options':
            ref = (available or {}).get('add')
            if ref and ref not in state['targets']:
                state.setdefault('undo', []).append(old)
                state['undo'] = state['undo'][-50:]
                state['redo'] = []
                state['targets'] = state['targets'] + [ref]
                if (available or {}).get('new'):
                    state['new_pipes'] = {**(state.get('new_pipes') or {}), **available['new']}
        elif trigger == 'pipeline-context' and (context or {}).get('action') == 'restore':
            restored = (context or {}).get('draft') or {}
            if (context or {}).get('revision') != (definition or {}).get('revision'):
                raise PreventUpdate
            state.setdefault('undo', []).append(old)
            state['redo'] = []
            state.update(snapshot(restored))
        elif trigger == 'pipeline-draft-undo' and state.get('undo'):
            state.setdefault('redo', []).append(old)
            state.update(state['undo'].pop())
        elif trigger == 'pipeline-draft-redo' and state.get('redo'):
            state.setdefault('undo', []).append(old)
            state.update(state['redo'].pop())
        else:
            new = {'targets': members or [],
                   'parents': (parents or None) if trigger == 'pipeline-draft-parents' else state.get('parents'),
                   'children': (children or None) if trigger == 'pipeline-draft-children' else state.get('children'),
                   'pipe_edits': deepcopy(state.get('pipe_edits') or {}),
                   'new_pipes': deepcopy(state.get('new_pipes') or {})}
            if trigger == 'pipeline-context':
                if not context:
                    raise PreventUpdate
                if context.get('action') == 'remove':
                    new['targets'] = [ref for ref in new['targets'] if ref != context['ref']]
                elif context.get('action') == 'add':
                    ref = context.get('ref')
                    if not ref or not access.ref_is_visible(pipeline_access.viewer_of(session), ref):
                        raise PreventUpdate
                    new['targets'] = list(dict.fromkeys([*new['targets'], ref]))
                elif context.get('action') == 'edit_pipe':
                    new['pipe_edits'][context['ref']] = context['edit']
                else:
                    raise PreventUpdate
            if new != old:
                state.setdefault('undo', []).append(old)
                state['undo'] = state['undo'][-50:]
                state['redo'] = []
                state.update(new)
    dirty = snapshot(state) != baseline
    state['active'] = bool(definition) or dirty
    state['definition_id'] = (definition or {}).get('id', (definition or {}).get('name'))
    # Options and values must hydrate atomically. Retain unavailable members too.
    options = {row['value']: row for row in (available or {}).get('options', [])}
    for ref in state['targets']:
        options.setdefault(ref, {'label': pipe_refs.ref_label(ref), 'value': ref})
    changes = _draft_changes(state, definition)
    return (state if state != draft else dash.no_update,
            state['targets'], bool(state['parents']), bool(state['children']), list(options.values()),
            (f"{changes} unsaved change" + ('' if changes == 1 else 's')) if dirty else '')


def find_or_add_pipe(trigger, instance, connector, metric, location, parameters, existing, prefix,
                     viewer=None):
    """
    The member panel: `Find Pipes` lists an instance's Pipes (those `viewer` may see); `Add new
    Pipe` proposes a new Pipe, registered only when the draft is saved (Edit mode) or created
    (New pipeline), with the viewer's access.
    """
    import json
    import meerschaum as mrsm
    options = {row['value']: row for row in (existing or {}).get('options', [])}
    try:
        instance = instance or str(instances.get_instance())
        if trigger == f'{prefix}-add-register':
            if not connector or not metric:
                raise ValueError('Connector and metric keys are required.')
            values = json.loads(parameters or '{}')
            if not isinstance(values, dict):
                raise ValueError('Parameters must be a JSON object.')
            pipe = mrsm.Pipe(connector, metric, location or None, instance=instance, parameters=values)
            if pipe.get_id() is not None:
                raise ValueError(f'{pipe} already exists. Use Find Pipes.')
            ref = pipe_refs.pipe_ref(pipe.instance_keys, connector, metric, location or None)
            options[ref] = {'label': pipe_refs.ref_label(ref) + ' (new)', 'value': ref}
            return {'options': list(options.values()), 'add': ref, 'new': {ref: values}}, []
        for pipe in engine._instance_pipes(instances.get_instance(instance, strict=True), viewer=viewer):
            ref = pipe_refs.pipe_ref(
                pipe.instance_keys, pipe.connector_keys, pipe.metric_key, pipe.location_key or None,
            )
            options[ref] = {'label': pipe_refs.ref_label(ref), 'value': ref}
        return {'options': list(options.values()), 'add': None}, []
    except Exception as exc:
        return {'options': list(options.values())}, alert_from_success_tuple((False, str(exc)))


def _register_member_panel(prefix):
    @group.callback(
        Output(f'{prefix}-member-options', 'data'), Output(f'{prefix}-add-alert', 'children'),
        Input(f'{prefix}-add-find', 'n_clicks'),
        Input(f'{prefix}-add-register', 'n_clicks'),
        Input(f'{prefix}-add-instance', 'value'), State(f'{prefix}-add-connector', 'value'),
        State(f'{prefix}-add-metric', 'value'), State(f'{prefix}-add-location', 'value'),
        State(f'{prefix}-add-parameters', 'value'), State(f'{prefix}-member-options', 'data'),
        State('session-store', 'data'),
        ### A Pipeline's page lists the instance's pipes once Edit mode needs them.
        *([Input('pipeline-edit-mode', 'data')] if prefix == 'pipeline' else []),
    )
    def add_draft_pipe(find, register, instance, connector, metric, location, parameters,
                       existing, session, edit=True):
        pipeline_access.require_session(session)
        if not edit:
            raise PreventUpdate
        return find_or_add_pipe(dash.ctx.triggered_id, instance, connector, metric, location,
                                parameters, existing, prefix, viewer=pipeline_access.viewer_of(session))
    return add_draft_pipe


add_draft_pipe = _register_member_panel('pipeline')
add_new_pipeline_pipe = _register_member_panel('pipeline-new')


@group.callback(
    Output('pipeline-stage-edit-alert', 'children'),
    Input('pipeline-stage-edit', 'n_clicks', allow_optional=True),
    State('pipeline-edit-baseline', 'data', allow_optional=True),
    State('pipeline-edit-parents', 'value', allow_optional=True),
    State('pipeline-edit-children', 'value', allow_optional=True),
    State('pipeline-edit-query', 'value', allow_optional=True),
    State('pipeline-draft', 'data'), State('session-store', 'data'), prevent_initial_call=True,
)
def stage_pipe_edit(clicks, baseline, parents, children, query, draft, session):
    pipeline_access.require_session(session)
    if not clicks or not baseline:
        raise PreventUpdate
    from copy import deepcopy
    import json
    from meerschaum.api.dash.pipeline_editing import validate_edits, raw_query, set_raw_query
    try:
        parameters = deepcopy(baseline['parameters'])
        for plural, singular, value in (('parents', 'parent', parents), ('children', 'child', children)):
            parameters.pop(singular, None)
            parameters[plural] = json.loads(value or '[]')
        original_query = raw_query(parameters)
        if query != original_query:
            set_raw_query(parameters, query or '')
        edit = {'baseline': baseline['baseline'], 'parameters': parameters}
        edits = {**((draft or {}).get('pipe_edits') or {}), baseline['ref']: edit}
        validate_edits(edits, (draft or {}).get('targets', []))
        dash.set_props('pipeline-context', {'data': {'action': 'edit_pipe', 'ref': baseline['ref'],
                                                   'edit': edit, 'token': __import__('time').time_ns()}})
        return alert_from_success_tuple((True, 'Validated and staged shared Pipe changes. Save pipeline applies them.'))
    except Exception as exc:
        return alert_from_success_tuple((False, str(exc)))


group.clientside_callback(
    """function(session) {
        const id = (session || {})['session-id'] || null;
        if (window._mrsmExecutionOutputSession === id) return dash_clientside.no_update;
        window._mrsmExecutionOutputSession = id;
        if (window._mrsmNodeOutput) {
            window._mrsmNodeOutput.forEach(item => item.source?.close());
            window._mrsmNodeOutput.clear();
        }
        if (window._mrsmPipelineSource) window._mrsmPipelineSource.close();
        window._mrsmPipelineSource = null; window._mrsmPipelineJob = null;
        window._mrsmNodeOutputSelected = null;
        document.getElementById('pipeline-output-dock')?.classList.add('pipeline-output-empty');
        window._mrsmNodeOutputSession = id; window._mrsmPipelineOutputSession = id;
        for (const key of ['pipeline-node-output', 'pipeline-command-output', 'pipeline-node-run-label']) {
            const node = document.getElementById(key); if (node) node.textContent = '';
        }
        if (document.getElementById('pipeline-output-tab')) {
            dash_clientside.set_props('pipeline-output-tab', {options:[], value:null});
            dash_clientside.set_props('pipeline-node-run', {data:null});
            dash_clientside.set_props('pipeline-node-runs', {data:[]});
            dash_clientside.set_props('pipeline-live-run', {data:null});
            dash_clientside.set_props('pipeline-selection', {data:null});
            dash_clientside.set_props('pipeline-inspector', {hidden:true, children:[]});
            window._mrsmPipelineSelectedRef = null;
        }
        return dash_clientside.no_update;
    }""",
    Output('session-store', 'clear_data'), Input('session-store', 'data'),
)


@group.callback(
    Output('pipeline-edit-mode', 'data'),
    Input('pipeline-edit-toggle', 'n_clicks'), Input('pipeline-draft-discard', 'n_clicks'),
    State('pipeline-definition', 'data'), State('session-store', 'data'), prevent_initial_call=True,
)
def toggle_edit_mode(edit, discard, definition, session):
    """A Pipeline is read-only until Edit; Discard (or Save) leaves Edit mode."""
    pipeline_access.require_session(session)
    if dash.ctx.triggered_id == 'pipeline-edit-toggle':
        if not edit or not definition:
            raise PreventUpdate
        try:
            pipeline_access.require_pipeline_rights(session, definition['name'], definition.get('registry'), 'pipes:write')
        except PermissionError as exc:
            dash.set_props('pipeline-edit-alert', {'children': alert_from_success_tuple((False, str(exc)))})
            raise PreventUpdate
        return True
    if not discard:
        raise PreventUpdate
    dash.set_props('pipeline-layout-draft', {'data': None})
    dash.set_props('pipeline-draft-editor', {'open': False})
    return False


group.clientside_callback(
    """function(edit, draft, definition, layout) {
        // Edit mode shows its own controls; a dirty draft is kept in the browser
        // (Resume draft / Start over) and asks before the page is left.
        const page = document.getElementById('pipelines-page');
        const workspace = document.getElementById('pipeline-workspace');
        if (!page || !definition) return dash_clientside.no_update;
        page.dataset.loaded = 'true';
        // Unsaved moves stay in place when the canvas re-renders (`assets/pipelines.js`).
        if (!layout && window._mrsmLayoutDraft) document.getElementById('pipeline-canvas')?._mrsmResetLayout?.();
        window._mrsmLayoutDraft = layout ? {key: definition.registry + '|' + definition.name, layout: layout} : null;
        const key = 'mrsm-pipeline-draft:' + definition.registry + '|' + definition.name;
        const pick = value => ({targets: (value || {}).targets || [], parents: (value || {}).parents || null,
            children: (value || {}).children || null, pipe_edits: (value || {}).pipe_edits || {},
            new_pipes: (value || {}).new_pipes || {}});
        const dirty = !!edit && (JSON.stringify(pick(draft)) !== JSON.stringify(pick(definition)) || !!layout);
        for (const node of [page, workspace]) if (node) {
            node.dataset.edit = String(!!edit);
            node.dataset.dirty = String(dirty);
        }
        let stored = null;
        try { stored = JSON.parse(localStorage.getItem(key) || 'null'); } catch (_) {}
        if (edit && dirty) {
            try { localStorage.setItem(key, JSON.stringify({revision: definition.revision, draft: pick(draft), layout: layout || null})); } catch (_) {}
            stored = null;
        } else if (!edit) {
            const restore = document.getElementById('pipeline-draft-restore');
            if (restore) restore.hidden = true;
        }
        if (edit && !dirty && stored && !window._mrsmDraftOffered) {
            window._mrsmDraftOffered = key;
            const restore = document.getElementById('pipeline-draft-restore');
            if (restore) {
                restore.hidden = false;
                const resume = document.getElementById('pipeline-draft-resume');
                if (resume) resume.hidden = stored.revision !== definition.revision;
            }
        }
        return dash_clientside.no_update;
    }""",
    Output('pipeline-edit-mode-dummy', 'children'),
    Input('pipeline-edit-mode', 'data'), Input('pipeline-draft', 'data'),
    Input('pipeline-definition', 'data'), Input('pipeline-layout-draft', 'data'),
)


group.clientside_callback(
    """function(resume, startOver, definition) {
        const triggered = (dash_clientside.callback_context.triggered || []).map(t => t.prop_id);
        if (!definition) return dash_clientside.no_update;
        const key = 'mrsm-pipeline-draft:' + definition.registry + '|' + definition.name;
        const restore = document.getElementById('pipeline-draft-restore');
        if (restore) restore.hidden = true;
        if (triggered.includes('pipeline-draft-resume.n_clicks') && resume) {
            let stored = null;
            try { stored = JSON.parse(localStorage.getItem(key) || 'null'); } catch (_) {}
            if (stored && stored.revision === definition.revision) {
                dash_clientside.set_props('pipeline-context', {data: {action: 'restore', draft: stored.draft,
                    revision: stored.revision, token: Date.now()}});
                if (stored.layout) dash_clientside.set_props('pipeline-layout-draft', {data: stored.layout});
            }
            return dash_clientside.no_update;
        }
        if (triggered.includes('pipeline-draft-start-over.n_clicks') && startOver) {
            try { localStorage.removeItem(key); } catch (_) {}
        }
        return dash_clientside.no_update;
    }""",
    Output('pipeline-draft-restore', 'title'),
    Input('pipeline-draft-resume', 'n_clicks'), Input('pipeline-draft-start-over', 'n_clicks'),
    State('pipeline-definition', 'data'), prevent_initial_call=True,
)


group.clientside_callback(
    """function(plan, analyze, schedule, copy, rename) {
        const triggered = (dash_clientside.callback_context.triggered || []).map(t => t.prop_id.split('.')[0]);
        const open = id => triggered.includes(id);
        if (!triggered.length) return Array(5).fill(dash_clientside.no_update);
        return [
            open('pipeline-plan-open') ? true : dash_clientside.no_update,
            open('pipeline-analyze') ? true : dash_clientside.no_update,
            open('pipeline-manage-schedule') ? true : dash_clientside.no_update,
            open('pipeline-manage-copy') ? true : dash_clientside.no_update,
            open('pipeline-manage-rename') ? true : dash_clientside.no_update,
        ];
    }""",
    Output('pipeline-plan-modal', 'is_open'), Output('pipeline-analyze-modal', 'is_open'),
    Output('pipeline-schedule-modal', 'is_open'), Output('pipeline-copy-modal', 'is_open'),
    Output('pipeline-rename-modal', 'is_open'),
    Input('pipeline-plan-open', 'n_clicks'), Input('pipeline-analyze', 'n_clicks'),
    Input('pipeline-manage-schedule', 'n_clicks'), Input('pipeline-manage-copy', 'n_clicks'),
    Input('pipeline-manage-rename', 'n_clicks'), prevent_initial_call=True,
)


def propose_edge(proposal, draft):
    """
    Dragging from one node to another proposes `parent -> child`: the child's `parents` gain the
    parent, staged in the draft and applied on Save.
    """
    if not proposal or not proposal.get('parent') or not proposal.get('child'):
        raise PreventUpdate
    from copy import deepcopy
    from meerschaum.api.dash.pipeline_editing import (
        make_pipe, fingerprint, validate_edits, dependencies,
    )
    parent, child = proposal['parent'], proposal['child']
    try:
        if parent == child:
            raise ValueError('A Pipe cannot be its own parent.')
        edits = deepcopy((draft or {}).get('pipe_edits') or {})
        pipe = make_pipe(child)
        if pipe.get_id() is None:
            raise ValueError(f'{pipe} is not registered yet; save it first.')
        actual = dict(pipe.get_parameters(apply_symlinks=False))
        edit = edits.get(child) or {'baseline': fingerprint(actual), 'parameters': deepcopy(actual)}
        parameters = edit['parameters']
        if (parent, child) in dependencies(child, parameters):
            raise ValueError(f'{pipe_refs.ref_label(parent)} is already a parent of {pipe_refs.ref_label(child)}.')
        instance, connector, metric, location = pipe_refs.split_ref(parent)
        reference = {'connector_keys': connector, 'metric_key': metric}
        if location is not None:
            reference['location_key'] = location
        if instance != str(pipe.instance_keys):
            reference['instance'] = instance
        existing = parameters.pop('parent', None)
        values = parameters.get('parents', existing if existing is not None else [])
        values = [values] if isinstance(values, (str, dict)) else list(values or [])
        parameters['parents'] = values + [reference]
        edits[child] = edit
        validate_edits(edits, (draft or {}).get('targets', []))
        dash.set_props('pipeline-context', {'data': {'action': 'edit_pipe', 'ref': child, 'edit': edit,
                                                   'token': __import__('time').time_ns()}})
        return []
    except Exception as exc:
        return alert_from_success_tuple((False, str(exc)))
