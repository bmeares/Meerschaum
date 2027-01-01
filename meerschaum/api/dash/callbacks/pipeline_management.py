"""Select, save, delete, run, schedule and analyze a saved Pipeline."""

from __future__ import annotations

from urllib.parse import parse_qs, urlencode, unquote

import dash
import dash_bootstrap_components as dbc
from dash import Input, Output, State, ALL, html
from dash.exceptions import PreventUpdate

from meerschaum.api.dash import access, ui, instances, pipe_refs, pipeline_access
from meerschaum.api.dash.callback_group import CallbackGroup
from meerschaum.api.dash.components import alert_from_success_tuple
from meerschaum.api.dash.pipeline_management import job_buttons
from meerschaum.core.Pipeline._saved import (
    list_pipelines, save_pipeline, delete_pipeline, job_arguments, derivative_job_settings,
)

group = CallbackGroup()


def name_from_path(pathname, search=''):
    """The Pipeline of `/dash/pipelines/<name>` (or a legacy `?pipeline=` link)."""
    rest = str(pathname or '')[len('/dash/pipelines'):].strip('/')
    if rest:
        first = rest.split('/', 1)[0]
        return None if first in ('new', 'explore') else unquote(first)
    return parse_qs((search or '').lstrip('?')).get('pipeline', [None])[0]


@group.callback(
    Output('pipeline-saved-name', 'options'),
    Output('pipeline-saved-name', 'value'),
    Output('pipeline-definition', 'data'),
    Output('pipeline-name-input', 'value'),
    Input('pipelines-location', 'pathname'), Input('pipeline-saved-name', 'value'),
    Input('pipelines-location', 'search'),
    Input('pipelines-refresh-button', 'n_clicks'), State('session-store', 'data'),
    State('pipeline-definition', 'data'), State('pipeline-saved-name', 'options'),
)
def read_selection(pathname, name, search, refresh, session, current=None, current_options=None):
    if (not str(pathname).startswith('/dash/pipelines')
        or str(pathname).rstrip('/').split('/')[-1] in ('new', 'explore')):
        raise PreventUpdate
    pipeline_access.require_session(session)
    query = parse_qs((search or '').lstrip('?'))
    instance = instances.get_instance(query.get('instance', [None])[0])
    requested = name_from_path(pathname, search)
    if requested and dash.ctx.triggered_id in ('pipelines-location', None):
        name = requested
    elif not name and requested:
        name = requested
    ### Only the Pipelines the viewer may see, without their hidden members.
    definitions = access.visible_pipelines(
        instance, viewer=pipeline_access.viewer_of(session), definitions=list_pipelines(instance),
    )
    definition = definitions.get(name)
    dash.set_props('pipelines-alert-div', {'children': [] if definition or not name else
        alert_from_success_tuple((False, f"Pipeline '{name}' is not registered on {instance}."))})
    unchanged = current == definition
    if not unchanged:
        dash.set_props('pipeline-analysis', {'data': None})
        dash.set_props('pipeline-analysis-preview', {'children': []})
        dash.set_props('pipeline-apply-tags', {'disabled': True})
    options = [{'label': key, 'value': key} for key in sorted(definitions)]
    if name and name not in definitions:
        options.append({'label': f'{name} (unavailable)', 'value': name})
    return (options, name,
            dash.no_update if unchanged else definition,
            dash.no_update if unchanged else name or '')


@group.callback(
    Output('pipeline-delete', 'disabled'),
    Input('pipeline-definition', 'data'),
)
def disable_delete(definition):
    return not bool(definition)


@group.callback(
    Output('pipeline-delete-confirm', 'displayed'),
    Output('pipeline-delete-confirm', 'message'),
    Output('pipeline-delete-target', 'data'),
    Input('pipeline-delete', 'n_clicks'),
    State('pipeline-definition', 'data'), State('session-store', 'data'),
    prevent_initial_call=True,
)
def confirm_delete(clicks, definition, session):
    pipeline_access.require_session(session)
    if not clicks or not definition:
        raise PreventUpdate
    return True, (
        f"Delete Pipeline '{definition['name']}' on {definition['registry']}? "
        "Member Pipes, their data, and execution history will be kept."
    ), {key: definition.get(key) for key in ('name', 'registry', 'id', 'revision')}


@group.callback(
    Output('pipeline-manage-alert', 'children'),
    Input('pipeline-delete-confirm', 'submit_n_clicks'),
    Input('pipeline-draft-save', 'n_clicks'),
    State('pipeline-name-input', 'value'), State('pipeline-saved-name', 'value'),
    State('pipeline-draft', 'data'), State('pipeline-definition', 'data'), State('pipelines-location', 'search'), State('session-store', 'data'),
    State('pipeline-draft-members', 'value'), State('pipeline-draft-parents', 'value'),
    State('pipeline-draft-children', 'value'), State('pipeline-delete-target', 'data'),
    State('pipeline-layout-draft', 'data'),
    prevent_initial_call=True,
)
def manage_selection(delete_clicks, draft_save, name, selected, draft, current, search, session,
                     members=..., parents=..., children=..., delete_target=None, layout=None):
    pipeline_access.require_session(session)
    completed = []
    try:
        instance = instances.get_instance(parse_qs((search or '').lstrip('?')).get('instance', [None])[0])
        from meerschaum.core.Pipeline._saved import _mutation_lock, validate_name
        with _mutation_lock(instance):
            validate_name(selected if dash.ctx.triggered_id == 'pipeline-delete-confirm' else name or selected)
            if dash.ctx.triggered_id == 'pipeline-delete-confirm':
                if not selected:
                    raise ValueError('Select a saved pipeline to delete.')
                pipeline_access.require_pipeline_rights(session, selected, instance, 'pipes:delete')
                saved = list_pipelines(instance).get(selected) or {}
                expected = {key: saved.get(key) for key in ('name', 'registry', 'id', 'revision')}
                if not delete_target or delete_target != expected:
                    raise ValueError('Pipeline selection changed. Review and confirm deletion again.')
                result = delete_pipeline(selected, instance)
                if result[0]:
                    result = True, f"Deleted Pipeline '{selected}' on {instance}. Member Pipes, data, and history were kept."
                    dash.set_props('pipeline-definition', {'data': None})
                    dash.set_props('pipeline-selected-run', {'data': None})
                    dash.set_props('pipeline-live-run', {'data': None})
                    dash.set_props('pipelines-navigate', {'data': '/dash/pipelines'})
            else:
                draft = dict(draft or {})
                # The form can be ahead of its asynchronous draft/history callback.
                if members is not ...:
                    draft['targets'] = members or []
                for key, value in (('parents', parents), ('children', children)):
                    if value is not ... and bool(value) != bool(draft.get(key)):
                        draft[key] = value or None
                from meerschaum.api.dash.pipeline_editing import apply_edits, make_pipe
                edits = draft.get('pipe_edits') or {}
                definitions = list_pipelines(instance)
                if not selected and name in definitions:
                    raise ValueError('That Pipeline name is already registered. Choose another name.')
                viewer = pipeline_access.viewer_of(session)
                if selected:
                    pipeline_access.require_pipeline_rights(session, selected, instance, 'pipes:write')
                elif not viewer.can('pipes:register'):
                    raise PermissionError('Your account may not register Pipelines.')
                ### Members the viewer may not see stay (they cannot remove what they cannot see),
                ### and they may add only pipes they can see.
                kept_hidden = access.hidden_members(selected, instance, viewer=viewer) if selected else []
                for ref in draft.get('targets', []):
                    new = ref in (draft.get('new_pipes') or {}) and access.is_new_ref(viewer, ref)
                    if not new and not access.ref_is_visible(viewer, ref):
                        raise PermissionError(f'{pipe_refs.ref_label(ref)} is not available.')
                shown_draft = dict(draft)
                draft['targets'] = list(dict.fromkeys([*draft.get('targets', []), *kept_hidden]))
                previous = definitions.get(selected) if selected else None
                if selected and (previous or {}).get('revision') != (current or {}).get('revision'):
                    raise ValueError('Pipeline revision changed; reload before saving.')
                for ref, parameters in sorted((draft.get('new_pipes') or {}).items()):
                    if ref not in draft.get('targets', []):
                        continue
                    from meerschaum.api.dash import pipe_writes
                    pipe = make_pipe(ref, parameters)
                    if pipe.get_id() is None:
                        registered, message = pipe_writes.register_pipe(
                            pipe, dict(pipe.get_parameters(apply_symlinks=False) or {}), viewer=viewer,
                        )
                        if not registered:
                            raise ValueError(f'Could not register {pipe}: {message}')
                        completed.append(f'Registered {pipe}')
                results = apply_edits(edits, draft.get('targets', []), viewer=viewer) if edits else []
                completed.extend(f'Saved shared Pipe {ref}' for ref, success, message in results if success)
                if results:
                    remaining = {ref: edit for ref, edit in edits.items()
                                 if not any(saved_ref == ref and success for saved_ref, success, _ in results)}
                    dash.set_props('pipeline-draft', {'data': {**shown_draft, 'pipe_edits': remaining, 'undo': [], 'redo': []}})
                failed = [f'{ref}: {message}' for ref, success, message in results if not success]
                if failed:
                    return alert_from_success_tuple((False, 'Partial shared Pipe edit results: ' + '; '.join(
                        f'{ref}: {"saved" if success else message}' for ref, success, message in results)))
                definition = save_pipeline(name, draft.get('targets', []), instance,
                    parents=draft.get('parents'), children=draft.get('children'),
                    expected_revision=(current or {}).get('revision'), create=not bool(selected),
                    layout=_clean_layout(layout) if layout else None,
                    access=(access.new_pipe_access(viewer) if not selected else None))
                result = True, f"Saved Pipeline('{name}')."
                dash.set_props('pipeline-definition', {'data': access.visible_members(viewer, definition)})
                dash.set_props('pipeline-layout-draft', {'data': None})
                dash.set_props('pipeline-draft-editor', {'open': False})
                dash.set_props('pipeline-edit-mode', {'data': False})
            dash.set_props('pipelines-refresh-button', {'n_clicks': __import__('time').time_ns()})
            return alert_from_success_tuple(result)
    except Exception as exc:
        return alert_from_success_tuple((False, str(exc) + ('. Already applied: ' + '; '.join(completed) if completed else '')))


def _clean_layout(layout):
    """Shared node positions, validated before they are saved."""
    import math
    clean = {}
    for key, position in (layout or {}).items():
        x, y = float(position['x']), float(position['y'])
        if not math.isfinite(x) or not math.isfinite(y) or max(abs(x), abs(y)) > 100000:
            raise ValueError('Layout coordinates are outside the supported range.')
        clean[key] = {'x': x, 'y': y}
    return clean


@group.callback(
    Output('pipeline-jobs', 'children'),
    Input('pipeline-saved-name', 'value'), Input('pipelines-interval', 'n_intervals'),
    Input('pipeline-job-create', 'n_clicks'),
    Input({'type': 'pipeline-job-start', 'index': ALL}, 'n_clicks'),
    Input({'type': 'pipeline-job-stop', 'index': ALL}, 'n_clicks'),
    State('pipeline-job-name', 'value'), State('pipeline-job-schedule', 'value'),
    State('pipeline-job-workers', 'value'), State('pipeline-job-retries', 'value'),
    State('pipeline-job-force', 'value'), State('pipelines-location', 'search'), State('session-store', 'data'),
    Input('pipeline-schedule-modal', 'is_open'),
)
def manage_jobs(pipeline, ticks, create, starts, stops, name, schedule, workers, retries, force, search, session,
                is_open=True):
    """The Pipeline's jobs in the Schedule dialog, read while it is open."""
    pipeline_access.require_session(session)
    if not pipeline or not is_open:
        raise PreventUpdate
    from meerschaum.jobs import Job, get_jobs
    message = None
    try:
        instance = instances.get_instance(parse_qs((search or '').lstrip('?')).get('instance', [None])[0])
        jobs = get_jobs()
        def belongs(job):
            args = job.sysargs
            return (args[:3] in (['sync', 'pipeline', pipeline], ['sync', 'pipelines', pipeline]) and '-i' in args
                    and args.index('-i') + 1 < len(args)
                    and args[args.index('-i') + 1] == str(instance))
        related = {key: job for key, job in jobs.items() if belongs(job)}
        trigger = dash.ctx.triggered_id
        viewer = pipeline_access.viewer_of(session)
        if not access.visible_pipeline(pipeline, instance, viewer=viewer):
            raise PermissionError(f"Pipeline '{pipeline}' is not available.")
        ### The jobs of this Pipeline the viewer may see.
        related = access.filter_jobs(viewer, related)
        if trigger == 'pipeline-job-create' and create:
            if not viewer.can('jobs:write'):
                raise PermissionError('Your account may not create jobs.')
            pipeline_access.require_members_rights(session, pipeline, instance, 'pipes:write')
            if pipeline not in list_pipelines(instance):
                raise ValueError('Save the pipeline before scheduling it.')
            from meerschaum.core.Pipeline._saved import validate_name
            validate_name(name)
            if name in jobs:
                raise ValueError('That Job name already exists. Use a new name.')
            from meerschaum.utils.schedule import parse_schedule
            parse_schedule(schedule or '')
            args = job_arguments(pipeline, instance, schedule, workers, retries or 0, force)
            ### The Main API admits and starts the job as the session user's, in their primary team.
            from meerschaum.api.dash._server_jobs import create_job
            result = create_job(name, args, None if viewer.no_auth else viewer.username)
            message = alert_from_success_tuple(result)
            if result[0]:
                related[name] = Job(name)
        elif isinstance(trigger, dict) and any((starts or []) + (stops or [])):
            job = related.get(trigger['index'])
            if job is None:
                raise ValueError('This Job does not belong to the selected pipeline.')
            starting = trigger['type'] == 'pipeline-job-start'
            permission = 'jobs:execute' if starting else 'jobs:stop'
            if not viewer.can(permission):
                raise PermissionError(f"Your account may not {'start' if starting else 'stop'} jobs.")
            from meerschaum.api.dash._server_jobs import job_action
            result = job_action(
                job.name, 'start' if starting else 'stop', None if viewer.no_auth else viewer.username,
            )
            message = alert_from_success_tuple(result)
        rows = [html.Tr([
            html.Td(html.A(key, href='/dash/jobs', target='_blank')),
            html.Td(ui.status(job.status)),
            html.Td(html.Code(job.label)),
            html.Td(job_buttons(key, job.status, viewer), className='mrsm-cell-actions'),
        ]) for key, job in sorted(related.items())]
        return [message, ui.table(['Job', 'Status', 'Runs', ''], rows) if rows else html.P('No scheduled jobs')]
    except Exception as exc:
        return alert_from_success_tuple((False, str(exc)))


@group.callback(
    Output('pipeline-job-name', 'value'), Output('pipeline-job-schedule', 'value'),
    Output('pipeline-job-workers', 'value'), Output('pipeline-job-retries', 'value'),
    Output('pipeline-job-force', 'value'), Output('pipeline-job-settings-notice', 'children'),
    Input({'type': 'pipeline-job-copy', 'index': ALL}, 'n_clicks'),
    State('pipeline-saved-name', 'value'), State('pipelines-location', 'search'), State('session-store', 'data'),
    prevent_initial_call=True,
)
def copy_job_settings(clicks, pipeline, search, session):
    pipeline_access.require_session(session)
    trigger = dash.ctx.triggered_id
    if not isinstance(trigger, dict) or not any(clicks or []):
        raise PreventUpdate
    from meerschaum.jobs import get_jobs
    jobs = get_jobs()
    source = jobs.get(trigger['index'])
    if source is None:
        raise PreventUpdate
    args = source.sysargs
    instance = instances.get_instance(parse_qs((search or '').lstrip('?')).get('instance', [None])[0])
    if (args[:3] not in (['sync', 'pipeline', pipeline], ['sync', 'pipelines', pipeline]) or '-i' not in args
            or args.index('-i') + 1 >= len(args) or args[args.index('-i') + 1] != str(instance)):
        raise PreventUpdate
    settings = derivative_job_settings(trigger['index'], args, jobs)
    notice = dbc.Alert([
        'Copied settings from ', html.Strong(trigger['index']),
        '. Change the interval or behavior, then create the new Job. '
        'The previous Job keeps its schedule and logs. Use Stop on that Job to retire its schedule.',
    ], color='info', class_name='mt-2')
    return (settings['name'], settings['schedule'], settings['workers'], settings['retries'],
            settings['force'], notice)


@group.callback(
    Output('pipeline-run-alert', 'children'),
    Input('pipeline-run-now', 'n_clicks'),
    State('pipeline-saved-name', 'value'), State('pipelines-location', 'search'), State('session-store', 'data'),
    prevent_initial_call=True,
)
def select_or_run_pipeline(run_clicks, name, search, session):
    pipeline_access.require_session(session)
    if not run_clicks or not name:
        raise PreventUpdate
    from meerschaum.api.dash.execute import run_action
    from meerschaum.api.dash.sessions import get_username_from_session
    from meerschaum.core.Pipeline._saved import validate_name
    try:
        validate_name(name)
        instance = instances.get_instance(parse_qs((search or '').lstrip('?')).get('instance', [None])[0])
        ### Every member it would sync must be the viewer's to change.
        pipeline_access.require_members_rights(session, name, instance, 'pipes:write')
        definition = list_pipelines(instance).get(name)
        if not definition:
            raise ValueError('Pipeline registration is missing.')
        from meerschaum.api.dash.execute import new_console_run_id
        run_id = new_console_run_id('pipeline')
        result = run_action(['sync', 'pipelines', name, '-i', str(instance),
                             '--run-id', run_id],
                            get_username_from_session((session or {}).get('session-id')),
                            metadata={'run_id': run_id, 'pipeline': {
                                'name': name, 'registry': str(instance),
                                'id': definition.get('id'), 'revision': definition.get('revision')}})
        if result['success']:
            query = parse_qs((search or '').lstrip('?'))
            query.pop('run_id', None)
            dash.set_props('pipeline-selected-run', {'data': run_id})
            dash.set_props('pipelines-location', {'search': '?' + urlencode(query, doseq=True) if query else ''})
            dash.set_props('pipeline-live-run', {'data': {
                'pipeline': name, 'registry': str(instance), 'pipeline_id': definition.get('id'),
                'run_id': run_id, 'job': result['job'], 'stream': result['stream'],
                'session_id': (session or {}).get('session-id'),
                'status': 'running',
            }})
            ### The new run's members, at once: a member's output can be opened before the run
            ### history lists the run (`render_pipelines` writes the same store from then on).
            targets = [str(ref) for ref in (definition.get('targets') or [])]
            if targets:
                dash.set_props('pipeline-current-run', {'data': {
                    'run_id': run_id, 'instance': str(instance), 'pipeline': name,
                    'job': result['job'],
                    'labels': {ref: pipe_refs.ref_label(ref) for ref in sorted(targets)},
                }})
            dash.set_props('pipelines-interval', {'interval': 2000})
        return [] if result['success'] else alert_from_success_tuple((False, result['msg']))
    except Exception as exc:
        return alert_from_success_tuple((False, str(exc)))


@group.callback(
    Output('pipeline-cancel-current', 'style'),
    Output('pipeline-run-now', 'disabled'),
    Output('pipeline-view-output', 'disabled'),
    Input('pipeline-definition', 'data'), Input('pipeline-live-run', 'data'),
    Input('pipeline-node-runs', 'data'),
)
def pipeline_summary(definition, live_run=None, node_runs=None):
    """Cancel only while this Pipeline's own run is active; Output reopens retained output."""
    own = bool(definition and live_run and live_run.get('pipeline_id') == definition.get('id'))
    active = own and live_run.get('status') == 'running'
    return {'display': '' if active else 'none'}, not bool(definition), not (own or bool(node_runs))


group.clientside_callback(
    """
    function(store, definition, session) {
        const sessionId = (session || {})['session-id'] || null;
        if (window._mrsmPipelineOutputSession !== sessionId) {
            if (window._mrsmPipelineSource) window._mrsmPipelineSource.close();
            window._mrsmPipelineSource = null; window._mrsmPipelineJob = null;
            window._mrsmPipelineOutputSession = sessionId;
            dash_clientside.set_props('pipeline-live-run', {data:null});
            const output = document.getElementById('pipeline-command-output');
            if (output) output.textContent = '';
            return dash_clientside.no_update;
        }
        const name = definition && definition.name;
        if (!store || store.session_id !== sessionId || !store.stream || store.pipeline !== name ||
            store.registry !== (definition || {}).registry || store.pipeline_id !== (definition || {}).id) {
            if (window._mrsmPipelineSource) window._mrsmPipelineSource.close();
            window._mrsmPipelineSource = null;
            window._mrsmPipelineJob = null;
            window._mrsmPipelineRun = null;
            if (document.getElementById('pipeline-output-dock')?.dataset.outputMode === 'pipeline') window.mrsmClosePipelineOutput?.();
            const output = document.getElementById('pipeline-command-output');
            if (output) output.textContent = '';
            return dash_clientside.no_update;
        }
        window._mrsmPipelineRun = store;
        const label = document.getElementById('pipeline-command-label');
        if (label) label.textContent = `Pipeline('${store.pipeline}') · ${store.run_id} · ${store.status === 'stopped' ? 'execution finished' : store.status}`;
        if (window._mrsmPipelineSource && window._mrsmPipelineJob === store.job)
            return dash_clientside.no_update;
        if (window._mrsmPipelineSource) window._mrsmPipelineSource.close();
        window._mrsmPipelineJob = store.job;
        window.mrsmShowPipelineOutput?.(store);
        const source = new EventSource(store.stream);
        window._mrsmPipelineSource = source;
        let current = {...store}, lines = [];
        const initial = document.getElementById('pipeline-command-output');
        if (initial) { initial.textContent = ''; initial._mrsmText = null; initial._mrsmFollow = true; }
        function visible() { return window._mrsmPipelineSource === source; }
        source.onmessage = function(e) {
            if (!visible()) return;
            const line = e.data.replace(/\\n$/, '');
            lines.push(line);
            if (lines.length > 1000) lines.shift();
            const view = document.getElementById('pipeline-command-output');
            if (view) {
                const follow = view.scrollHeight - view.scrollTop - view.clientHeight < 40;
                if (window.mrsmRenderPipelineOutput) window.mrsmRenderPipelineOutput(view, lines.join('\\n'));
                else { view.textContent = lines.join('\\n'); if (follow) view.scrollTop = view.scrollHeight; }
            }

        };
        source.addEventListener('stopped', function() {
            source.close();
            if (!visible()) return;
            current = {...current, status: 'stopped', ended: new Date().toISOString()};
            dash_clientside.set_props('pipeline-live-run', {data: current});
        });
        source.onerror = function() {
            if (source.readyState === 2) {
                current = {...current, status: 'disconnected'};
                dash_clientside.set_props('pipeline-live-run', {data: current});
            }
        };
        return dash_clientside.no_update;
    }
    """,
    Output('pipeline-run-stream-dummy', 'children'), Input('pipeline-live-run', 'data'), Input('pipeline-definition', 'data'), Input('session-store', 'data'),
)


@group.callback(
    Output('pipeline-analysis-preview', 'children'),
    Output('pipeline-analysis', 'data'),
    Output('pipeline-analysis-alert', 'children'),
    Input('pipeline-analyze', 'n_clicks'), Input('pipeline-apply-tags', 'n_clicks'),
    State('pipeline-saved-name', 'value'), State('pipeline-analysis', 'data'),
    State('pipelines-location', 'search'), State('session-store', 'data'), prevent_initial_call=True,
)
def analyze_selection(analyze, apply, name, proposal, search, session):
    """Analyze is read-only; only the separately named Apply button approves edits."""
    pipeline_access.require_session(session)
    from meerschaum.core.Pipeline._saved import analyze_pipeline, apply_pipeline_analysis
    if not name:
        return [], None, alert_from_success_tuple((False, 'Select a registered Pipeline first.'))
    try:
        instance = instances.get_instance(parse_qs((search or '').lstrip('?')).get('instance', [None])[0])
        ### Analyze lists every pipe the Pipeline reaches, and Apply edits their tags: both are for
        ### a viewer who may change each of them.
        pipeline_access.require_members_rights(session, name, instance, 'pipes:write')
        if dash.ctx.triggered_id == 'pipeline-apply-tags':
            if not proposal or proposal.get('definition', {}).get('name') != name:
                raise ValueError('Analyze this Pipeline before approving tags.')
            result = apply_pipeline_analysis(proposal, instance)
            dash.set_props('pipeline-apply-tags', {'disabled': True})
            return [], None, alert_from_success_tuple((result['success'], result['message']))
        proposal = analyze_pipeline(name, instance)
        reasons = {row['pipe_ref']: row.get('reason', '') for row in proposal.get('resolved', [])}
        changes = {}
        for change in proposal.get('changes', []):
            changes.setdefault(change['pipe_ref'], []).append(f"{change['action']} {change['tag']}")
        rows = [html.Tr([
            html.Td(html.Code(pipe_refs.ref_label(ref))), html.Td(reasons.get(ref, 'No longer selected')),
            html.Td('; '.join(changes.get(ref, [])) or 'No tag change'),
            html.Td(', '.join(proposal.get('shared', {}).get(ref, [])) or '—'),
        ]) for ref in sorted(set(reasons) | set(changes))]
        preview = [
            ui.table(['Pipe', 'Included as', 'Proposed tags', 'Also in'], rows),
            *[dbc.Alert(message, color='warning') for message in proposal.get('errors', [])],
        ]
        dash.set_props('pipeline-apply-tags', {'disabled': not bool(changes)})
        return preview, proposal, []
    except Exception as exc:
        return dash.no_update, dash.no_update, alert_from_success_tuple((False, str(exc)))
