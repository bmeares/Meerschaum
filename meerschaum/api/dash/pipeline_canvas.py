"""
A Pipeline's canvas: its pipes as cards placed by dependency, and the same stages as an ordered list
for a phone. `assets/pipelines.js` draws the edges, paints the states and moves the canvas.
"""
from __future__ import annotations

import json

import dash_bootstrap_components as dbc

from meerschaum.utils.typing import Any, Dict, List, Optional
from meerschaum.utils.packages import import_html
from meerschaum.api import CHECK_UPDATE
from meerschaum.api.dash import engine as _engine, ui, pipe_refs
from meerschaum.api.dash.components import build_icon
html = import_html(check_update=CHECK_UPDATE)

#: Above this many Pipes, a Pipeline's canvas starts grouped by connector.
GROUP_THRESHOLD: int = 25


def classify_nodes(graph: Dict[str, Any], targets: List[str]) -> Dict[str, str]:
    """
    Each node's role in a Pipeline: `explicit` (a member), or a traversal Pipe `upstream` (an
    ancestor of a member) or `downstream`.
    """
    refs = {node['pipe_ref'] for node in graph['nodes']}
    explicit = refs & set(targets) if targets else set(refs)
    parents_of, children_of = {}, {}
    for edge in graph['edges']:
        parents_of.setdefault(edge['child'], set()).add(edge['parent'])
        children_of.setdefault(edge['parent'], set()).add(edge['child'])
    def reach(start, links):
        found, frontier = set(), set(start)
        while frontier:
            frontier = {ref for current in frontier for ref in links.get(current, ())} - found - explicit
            found |= frontier
        return found
    upstream = reach(explicit, parents_of)
    downstream = reach(explicit, children_of) - upstream
    return {ref: ('explicit' if ref in explicit else 'downstream' if ref in downstream else 'upstream')
            for ref in refs}


def dependency_label(count: int) -> str:
    """`1 dependency`, `3 dependencies`: the canvas's links between Pipes."""
    return f"{count} dependenc{'y' if count == 1 else 'ies'}"


def build_pipeline_canvas(
    graph: Dict[str, Any],
    targets: List[str],
    expanded: Optional[Dict[str, bool]] = None,
    definition: Optional[Dict[str, Any]] = None,
    registry: Optional[str] = None,
    read_only: bool = False,
) -> List[Any]:
    """
    One Pipeline's canvas: its explicit members, with traversal Pipes collapsed into
    "+N upstream" / "+N downstream" nodes until expanded; over `GROUP_THRESHOLD` Pipes it is
    grouped by connector. Members on another instance than the registry carry its badge.
    """
    expanded = expanded or {}
    roles = classify_nodes(graph, targets)
    hidden = {ref for ref, role in roles.items()
              if role != 'explicit' and not expanded.get(role) and not expanded.get('family')}
    counts = {role: sum(1 for ref in hidden if roles[ref] == role) for role in ('upstream', 'downstream')}
    nodes = [node for node in graph['nodes'] if node['pipe_ref'] not in hidden]
    edges = [edge for edge in graph['edges'] if edge['parent'] not in hidden and edge['child'] not in hidden]
    placeholders = {}
    for role in ('upstream', 'downstream'):
        if not counts[role]:
            continue
        key = f'__{role}__'
        placeholders[key] = role
        nodes.append({'pipe_ref': key, 'label': f'+{counts[role]} {role}'})
        linked = set()
        for edge in graph['edges']:
            if role == 'upstream' and edge['parent'] in hidden and roles[edge['parent']] == role and edge['child'] not in hidden:
                linked.add((key, edge['child']))
            elif role == 'downstream' and edge['child'] in hidden and roles[edge['child']] == role and edge['parent'] not in hidden:
                linked.add((edge['parent'], key))
        edges.extend({'parent': parent, 'child': child} for parent, child in sorted(linked))
    ### The members the viewer may not see: one card with their count (`engine.plan_graph`).
    hidden_count = int(graph.get('hidden', 0) or 0)
    if hidden_count:
        from meerschaum.api.dash.pipe_refs import hidden_label
        placeholders['__hidden__'] = 'hidden'
        nodes.append({'pipe_ref': '__hidden__', 'label': hidden_label(hidden_count)})
    real = [node for node in nodes if node['pipe_ref'] not in placeholders]
    if len(real) > GROUP_THRESHOLD:
        by_connector = {}
        for node in real:
            by_connector.setdefault(pipe_refs.split_ref(node['pipe_ref'])[1], set()).add(node['pipe_ref'])
        groups = [(connector, refs) for connector, refs in sorted(by_connector.items())]
        groups[0] = (groups[0][0], groups[0][1] | set(placeholders))
    else:
        groups = [('', {node['pipe_ref'] for node in nodes})]
    cards, connections = [], []
    offset, width = 0, 390
    for name, refs in groups:
        subset = {'nodes': [node for node in nodes if node['pipe_ref'] in refs],
                  'edges': [edge for edge in edges if edge['parent'] in refs and edge['child'] in refs]}
        positions = _engine.canvas_positions(subset) if subset['nodes'] else {}
        group_width = (max(x for x, _ in positions.values()) * 380 + 390) if positions else 390
        group_height = (max(y for _, y in positions.values()) * 190 + 240) if positions else 240
        top = offset + (56 if name else 16)
        if name:
            cards.append(html.Div(html.Span(name, className='pipeline-group-title'),
                className='pipeline-group', style={'left': '12px', 'top': f'{offset + 8}px',
                'width': f'{group_width - 12}px', 'height': f'{group_height + 24}px'},
                **{'data-group': name}))
        for node in subset['nodes']:
            ref = node['pipe_ref']
            x, y = positions[ref]
            key = json.dumps([name, ref])
            style = {'left': f'{32 + x * 380}px', 'top': f'{top + y * 190}px'}
            if ref in placeholders and placeholders[ref] == 'hidden':
                cards.append(html.Div(
                    html.Strong(node['label']),
                    className='pipeline-stage pipeline-placeholder pipeline-hidden-members',
                    title=node['label'], style=style,
                    **{'data-ref': ref, 'data-node': key, 'aria-label': node['label']},
                ))
                continue
            if ref in placeholders:
                role = placeholders[ref]
                cards.append(html.Button(html.Strong(node['label']),
                    id={'type': 'pipeline-expand', 'index': role}, n_clicks=0,
                    className='pipeline-stage pipeline-placeholder', title=f'Show {role} Pipes', style=style,
                    **{'data-ref': ref, 'data-node': key, 'aria-label': f"Show {node['label']} Pipes"}))
                continue
            instance = pipe_refs.split_ref(ref)[0]
            role = roles.get(ref, 'explicit')
            related = bool(node.get('context'))
            shared = node.get('shared_with') or []
            ### A read-only card holds a link, so it is not itself a button.
            card_type = (lambda children, **kwargs: html.Div(children, tabIndex=0, **{
                key: value for key, value in kwargs.items() if key not in ('id', 'n_clicks')})) if read_only else html.Button
            badges = [
                *([html.Small(instance, className='pipeline-instance-badge')]
                  if registry and instance != registry else []),
                *([html.Small(role, className='pipeline-traversal-badge')] if role != 'explicit' else []),
                *([html.Small('Not included', className='pipeline-context-badge')] if related else []),
                *([html.Small('Shared', className='pipeline-shared-badge',
                              title='Also in: ' + ', '.join(shared),
                              **{'aria-label': 'Also in: ' + ', '.join(shared)})] if shared else []),
            ]
            cards.append(card_type([
                *([] if read_only else [html.Span([
                    ### Painted from the last run and the live events (`mrsmPaintPipelineStatuses`).
                    html.Span('Not run', className='mrsm-status mrsm-status-none pipeline-live-status'),
                    html.Span(build_icon('terminal'), className='pipeline-node-output-icon', role='button',
                              tabIndex=0, title='View Pipe output', **{'aria-label': 'View Pipe output'}),
                ], className='pipeline-stage-head')]),
                html.Code(node['label']),
                *([] if read_only else [html.Small(className='pipeline-stage-reason')]),
                *([html.Span(badges, className='pipeline-stage-badges')] if badges else []),
                *([html.A('Open Pipe', href=pipe_refs.pipe_href(ref), className='pipe-link pipeline-stage-open')] if read_only else
                  [html.Span('', className='pipeline-edge-handle pipeline-edit-only',
                             title='Drag to a Pipe to make it a child', **{'aria-hidden': 'true'})]),
            ], id={'type': 'pipeline-explore-stage' if read_only else 'pipeline-stage', 'index': key}, n_clicks=0,
                className='pipeline-stage', title=node['label'], style=style,
                **{'data-ref': ref, 'data-node': key, 'data-role': role,
                   'data-context': str(related).lower(), 'data-grouped': 'true' if name else 'false',
                   'aria-label': f"Inspect {node['label']}"}))
        connections.extend({'parent': json.dumps([name, e['parent']]),
                            'child': json.dumps([name, e['child']])} for e in subset['edges'])
        width = max(width, group_width)
        offset += group_height + (64 if name else 16)
    node_keys = {}
    for card in cards:
        props = card.to_plotly_json()['props']
        if props.get('data-ref'):
            node_keys.setdefault(props['data-ref'], props['data-node'])
    for edge in edges:
        if edge['parent'] in node_keys and edge['child'] in node_keys:
            pair = {'parent': node_keys[edge['parent']], 'child': node_keys[edge['child']]}
            if pair not in connections:
                connections.append(pair)
    from meerschaum.api.dash.pipeline_management import count_label, find_input
    collapsible = [role for role in ('upstream', 'downstream') if expanded.get(role)
                   and any(value == role for value in roles.values())]
    layout = (definition or {}).get('layout') or {}
    related_count = sum(bool(node.get('context')) for node in real)
    tool = lambda label, id, title=None, **kwargs: html.Button(
        label, id=id, title=title, className='btn btn-secondary btn-sm', **kwargs)
    return [
        html.Div([
            html.Div([
                html.Span(f"{count_label(len(graph['nodes']) - related_count, 'Pipe')}"
                          + (f' + {related_count} related' if related_count else '')
                          + f" · {dependency_label(len(graph['edges']))}", className='pipeline-canvas-count'),
                *([html.Span(count_label(definition['defaults']['workers'], 'worker'),
                             className='pipeline-canvas-count', title='Saved worker limit')]
                  if ((definition or {}).get('defaults') or {}).get('workers') is not None else []),
                html.Div([
                    ### A phone shows the stages as a list, and the canvas when asked.
                    html.Div([tool('List', 'pipeline-show-list'), tool('Canvas', 'pipeline-show-canvas')],
                             className='btn-group pipeline-stages-choice', role='group',
                             **{'aria-label': 'Show the stages as'}),
                    find_input('pipeline-canvas-search', 'Find Pipe', size='sm'),
                    *([] if read_only else [html.Button(
                        'Add Pipe', id='pipeline-add-node', className='btn btn-secondary btn-sm pipeline-edit-only')]),
                    tool('Fit', 'pipeline-fit', 'Fit to view'),
                    html.Details([
                        html.Summary('View options', className='btn btn-secondary btn-sm',
                                     **{'aria-controls': 'pipeline-view-options-panel'}),
                        html.Div([
                            *([] if read_only else [dbc.Checkbox(id='pipeline-show-related',
                                label='Show related pipes', value=bool(expanded.get('family')))]),
                            html.Div([
                                tool('−', 'pipeline-zoom-out', 'Zoom out', **{'aria-label': 'Zoom out'}),
                                tool('+', 'pipeline-zoom-in', 'Zoom in', **{'aria-label': 'Zoom in'}),
                            ], className='btn-group', role='group', **{'aria-label': 'Zoom'}),
                            tool('Center selected', 'pipeline-center'),
                            *[tool(f'Collapse {role}', {'type': 'pipeline-expand', 'index': role + '-collapse'},
                                   n_clicks=0) for role in collapsible],
                            *([tool('Collapse groups', 'pipeline-collapse-groups')]
                              if any(name for name, _ in groups) else []),
                            *([] if read_only else [html.Select([
                                html.Option(label, value=value) for label, value in [('All statuses', '')] + [
                                    (ui.state_label(state), state) for state in (
                                        'pending', 'running', 'succeeded', 'failed', 'skipped', 'upstream_failed')]
                            ], id='pipeline-canvas-status', className='form-select form-select-sm',
                                **{'aria-label': 'Filter Pipe status'})]),
                        ], id='pipeline-view-options-panel', className='pipeline-view-options-body'),
                    ], className='pipeline-view-options'),
                    html.Button(build_icon('fullscreen'), id='pipeline-fullscreen', title='Toggle fullscreen',
                                className='btn btn-secondary btn-sm', **{'aria-label': 'Toggle fullscreen'}),
                ], className='pipeline-canvas-controls'),
            ], className='pipeline-canvas-toolbar'),
            html.Div(html.Div(cards, id='pipeline-canvas-world',
                key=json.dumps([graph, targets, expanded, layout], sort_keys=True, default=str),
                style={'width': f'{width}px', 'height': f'{offset}px'},
                **{'data-edges': json.dumps(connections), 'data-focus': graph.get('focus', ''),
                   'data-layout': json.dumps(layout),
                   'data-pipeline': (definition or {}).get('name', ''),
                   'data-registry': registry or '', 'data-state-kinds': json.dumps(ui.STATE_KINDS)}),
                id='pipeline-canvas', tabIndex=0,
            **{'aria-label': 'Pipeline canvas. Drag to pan, pinch with two fingers to zoom, or use the zoom controls.'}),
            build_stage_list(nodes, edges, placeholders, read_only=read_only),
        ], className='pipeline-canvas-shell'),
        ui.empty_state('No members') if not real and not hidden_count else None,
        *[dbc.Alert(message, color='warning') for message in graph['warnings']],
    ]


def build_stage_list(nodes, edges, placeholders, read_only: bool = False) -> Any:
    """
    The canvas's stages in the order they sync, which a phone shows instead of it. A row opens what
    its card opens (`assets/pipelines.js`); a read-only one opens the pipe's page.
    """
    positions = _engine.canvas_positions({'nodes': nodes, 'edges': edges}) if nodes else {}
    rows = []
    for node in sorted(nodes, key=lambda node: positions.get(node['pipe_ref'], (0, 0))):
        ref = node['pipe_ref']
        if ref in placeholders:
            rows.append(html.Li(node['label']) if placeholders[ref] == 'hidden' else html.Li(
                html.Button(node['label'], className='pipeline-stage-row', **{'data-stage': ref})))
        elif read_only:
            rows.append(html.Li(html.A(html.Code(node['label']), href=pipe_refs.pipe_href(ref),
                                       className='pipe-link pipeline-stage-row')))
        else:
            rows.append(html.Li(html.Button([
                html.Span('Not run', className='mrsm-status mrsm-status-none pipeline-live-status'),
                html.Code(node['label']),
                html.Small(className='pipeline-stage-reason'),
            ], className='pipeline-stage-row', **{'data-stage': ref})))
    return html.Ol(rows, className='pipeline-stage-list')
