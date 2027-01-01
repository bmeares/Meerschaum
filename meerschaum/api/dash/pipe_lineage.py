#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The graph of a pipe's Lineage tab: every pipe upstream of it to the left, every pipe downstream
to the right, each with the state of its last sync, or of a newer run that did not sync it (as a
Pipeline's page shows it). Bounded (`MAX_NODES`, the nearest first) and
drawn as one block of escaped HTML with an SVG of its edges (`assets/pipe_page.css`); on a
phone the same nodes are an indented list.
"""

from __future__ import annotations

import re
from datetime import datetime, timedelta, timezone
from urllib.parse import quote

import meerschaum as mrsm
from meerschaum.utils.typing import Any, Dict, List, Optional, Tuple
from meerschaum.api.dash import pipes_table, pipes_table_html, ui

#: The most pipes drawn, this one included; the rest are counted.
MAX_NODES: int = 60
#: How far back, and through how many recorded stages, the runs that did not sync a pipe are looked for.
RUNS_WINDOW: timedelta = timedelta(days=7)
RUNS_LIMIT: int = 5_000

#: The drawing's grid, in pixels (`pipe_page.css` sizes the nodes to match).
NODE_WIDTH, NODE_HEIGHT = 250, 84
GAP_X, GAP_Y = 56, 14


def _ref(pipe: mrsm.Pipe) -> str:
    return pipes_table.make_ref(pipe.instance_keys, pipe.connector_keys, pipe.metric_key, pipe.location_key)


def explore_href(pipe: mrsm.Pipe) -> str:
    """The Pipelines explorer on this pipe."""
    return (
        '/dash/pipelines/explore?pipe=' + quote(_ref(pipe), safe='')
        + '&instance=' + quote(str(pipe.instance_keys), safe='')
    )


def _side(pipe: mrsm.Pipe, ref: str, upstream: bool, viewer: Any) -> Dict[str, Any]:
    """
    The pipes on one side of `ref` that `viewer` may see: `{depths: {ref: depth}, edges, hidden}`.
    A pipe reached only through a hidden one is drawn beyond the pipes that are connected.
    """
    from meerschaum.api.dash import engine
    graph = engine.dependency_graph(
        pipe.instance_connector, [pipe], parents=upstream, children=(not upstream), viewer=viewer,
    )
    near, far = ('child', 'parent') if upstream else ('parent', 'child')
    neighbours: Dict[str, List[str]] = {}
    for edge in graph['edges']:
        neighbours.setdefault(edge[near], []).append(edge[far])
    depths, frontier = {ref: 0}, [ref]
    while frontier:
        following = []
        for current in frontier:
            for other in neighbours.get(current, []):
                if other not in depths:
                    depths[other] = depths[current] + 1
                    following.append(other)
        frontier = following
    beyond = max(depths.values()) + 1
    for node in graph['nodes']:
        depths.setdefault(node['pipe_ref'], beyond)
    return {
        'depths': {other: depth for other, depth in depths.items() if other != ref},
        'edges': [(edge['parent'], edge['child']) for edge in graph['edges']],
        'hidden': int(graph.get('hidden') or 0),
    }


def read_lineage(
    pipe: mrsm.Pipe,
    viewer: Any = None,
    limit: int = MAX_NODES,
    relations: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """
    `{nodes: [{ref, layer, kind}], edges: [(parent, child)]}`: layer 0 is this pipe, negative
    ones are upstream. `kind` is `pipe`, `unregistered`, `more` or `hidden` (the last two with a
    `count`). Only pipes `viewer` may see are named. `relations` (`pipes._relation_rows`) has the
    declared parents and children that are not registered, which the engine leaves out.
    """
    from meerschaum.api.dash import access
    viewer = viewer if viewer is not None else access.current_viewer()
    this = _ref(pipe)
    sides = {True: _side(pipe, this, True, viewer), False: _side(pipe, this, False, viewer)}
    layers: Dict[str, Tuple[int, str]] = {this: (0, 'pipe')}
    edges = set()
    for upstream, side in sides.items():
        sign = -1 if upstream else 1
        for ref, depth in side['depths'].items():
            layers.setdefault(ref, (sign * depth, 'pipe'))
        edges.update(side['edges'])
    for relation, rows in (relations or {}).items():
        for row in rows if relation in ('parents', 'children') else ():
            if row.get('registered') is not False:
                continue
            ref, upstream = _ref(row['pipe']), relation == 'parents'
            layers.setdefault(ref, (-1 if upstream else 1, 'unregistered'))
            edges.add((ref, this) if upstream else (this, ref))

    ordered = sorted(layers, key=lambda ref: (abs(layers[ref][0]), layers[ref][0], ref.lower()))
    kept = set(ordered[:limit])
    nodes = [{'ref': ref, 'layer': layers[ref][0], 'kind': layers[ref][1]} for ref in ordered[:limit]]
    for sign, upstream in ((-1, True), (1, False)):
        far = [node['layer'] * sign for node in nodes if node['layer'] * sign > 0]
        more = sum(1 for ref in ordered[limit:] if layers[ref][0] * sign > 0)
        if more:
            nodes.append({'ref': None, 'layer': sign * (max(far, default=0) + 1), 'kind': 'more', 'count': more})
        if sides[upstream]['hidden']:
            nodes.append({'ref': None, 'layer': sign * max(far, default=1), 'kind': 'hidden',
                          'count': sides[upstream]['hidden']})
    return {
        'nodes': nodes,
        'edges': sorted(edge for edge in edges if edge[0] in kept and edge[1] in kept and edge[0] != edge[1]),
    }


def _states(refs: List[str]) -> Tuple[Dict[str, Dict[str, Any]], Dict[str, Dict[str, Any]]]:
    """
    `(statuses, unsynced)`: the recorded last sync of each pipe, and the stage of the pipes whose
    newest run did not sync them (`_unsynced`). Two reads per instance, however many pipes.
    """
    from meerschaum.api.dash.engine import get_engine_health
    from meerschaum.api.dash.instances import get_instance
    statuses: Dict[str, Dict[str, Any]] = {}
    stages: List[Dict[str, Any]] = []
    for keys in {ref.split('|', 1)[0] for ref in refs}:
        try:
            instance = get_instance(keys, strict=True)
            statuses.update(pipes_table.get_sync_statuses(instance))
        except Exception:
            ### An instance that cannot be read has no states to show.
            continue
        try:
            stages += get_engine_health(
                instance, since=(datetime.now(timezone.utc) - RUNS_WINDOW), buckets=1,
                visible_refs=refs, limit=RUNS_LIMIT,
            ).get('nodes') or []
        except Exception:
            ### An instance without run history shows the last syncs alone.
            continue
    return statuses, _unsynced(stages, statuses)


def _unsynced(
    stages: List[Dict[str, Any]],
    statuses: Dict[str, Dict[str, Any]],
) -> Dict[str, Dict[str, Any]]:
    """
    The pipes of `stages` (the engine's failed and unrun ones) whose newest run started after their
    last sync, by `pipe_ref`: what that run says of them is newer. A pipe held back by its parent
    is not any more once that parent synced.
    """
    from meerschaum.api.dash.overview import parse_timestamp
    newest: Dict[str, Tuple[datetime, Dict[str, Any]]] = {}
    for stage in stages:
        ref, started = str(stage.get('pipe_ref') or ''), parse_timestamp(stage.get('run_started'))
        if started is not None and (ref not in newest or started > newest[ref][0]):
            newest[ref] = (started, stage)
    since = lambda ref, key: parse_timestamp((statuses.get(ref) or {}).get(key))
    waiting = {
        ref: (started, stage) for ref, (started, stage) in newest.items()
        if since(ref, 'last_attempt') is None or started > since(ref, 'last_attempt')
    }
    held = {ref for ref, (_, stage) in waiting.items() if stage.get('status') == 'upstream_failed'}
    ### The engine names the parent by its keys as they are, with its instance if that is another one.
    labels = {}
    for ref in statuses if held else ():
        instance_keys, *keys = pipes_table.split_ref(ref)
        labels[instance_keys, ', '.join(f"'{key}'" for key in keys if key)] = ref

    def parent_synced(ref: str) -> bool:
        started, stage = waiting[ref]
        match = re.search(r"Pipe\((.*?)(?:, instance='([^']*)')?\) failed", str(stage.get('reason') or ''))
        parent = labels.get((match.group(2) or ref.split('|', 1)[0], match.group(1))) if match else None
        synced = since(parent, 'last_success') if parent else None
        return synced is not None and synced > started

    return {ref: stage for ref, (_, stage) in waiting.items() if ref not in held or not parent_synced(ref)}


def _state(status: Optional[Dict[str, Any]], stage: Optional[Dict[str, Any]] = None) -> Tuple[str, str]:
    """`(state, label)` of a node (`ui.status`): of `stage`, a run newer than the last sync, if any."""
    if stage:
        when = pipes_table.time_ago(stage.get('run_started'))
        return stage['status'], ui.state_label(stage['status']) + (f' · {when}' if when else '')
    if not status:
        return 'none', 'No sync recorded'
    text, _, kind = pipes_table.status_cell({'status': status})
    when = pipes_table.time_ago(status.get('last_failure') or status.get('last_attempt'))
    if kind == 'failing':
        return 'failed', f'{text} · {when}' if when else text
    return 'synced', text


def _positions(nodes: List[Dict[str, Any]], edges: List[Tuple[str, str]]) -> Tuple[int, int]:
    """Give each node its `x` and `y` (rows follow the pipes they connect to); the drawing's size."""
    columns: Dict[int, List[Dict[str, Any]]] = {}
    for node in nodes:
        columns.setdefault(node['layer'], []).append(node)
    neighbours: Dict[str, List[str]] = {}
    for parent, child in edges:
        neighbours.setdefault(parent, []).append(child)
        neighbours.setdefault(child, []).append(parent)
    tallest = max(len(column) for column in columns.values())
    height = tallest * (NODE_HEIGHT + GAP_Y) - GAP_Y
    left = min(columns)
    placed: Dict[str, float] = {}
    for layer in sorted(columns, key=abs):
        column = columns[layer]

        def order(node):
            rows = [placed[ref] for ref in neighbours.get(node['ref'], []) if ref in placed]
            return (node['kind'] in ('more', 'hidden'), sum(rows) / len(rows) if rows else height, str(node['ref']))

        column.sort(key=order)
        top = (height - (len(column) * (NODE_HEIGHT + GAP_Y) - GAP_Y)) / 2
        for index, node in enumerate(column):
            node['x'] = (layer - left) * (NODE_WIDTH + GAP_X)
            node['y'] = round(top + index * (NODE_HEIGHT + GAP_Y))
            if node['ref']:
                placed[node['ref']] = node['y']
    return (max(columns) - left + 1) * (NODE_WIDTH + GAP_X) - GAP_X, height


def _edges_svg(nodes: List[Dict[str, Any]], edges: List[Tuple[str, str]], this: str, size: Tuple[int, int]) -> str:
    at = {node['ref']: node for node in nodes if node['ref']}
    paths = []
    for parent, child in edges:
        a, b = at[parent], at[child]
        x, y = a['x'] + NODE_WIDTH, a['y'] + NODE_HEIGHT // 2
        u, v = b['x'], b['y'] + NODE_HEIGHT // 2
        ### An edge back to an earlier layer (a cycle) still leaves on the right and lands on the left.
        bend = max(GAP_X // 2, abs(u - x) // 2)
        near = ' className="pipe-lineage-near"' if this in (parent, child) else ''
        paths.append(f'<path{near} d="M{x},{y} C{x + bend},{y} {u - bend},{v} {u - 5},{v}"></path>')
        paths.append(f'<path{near} d="M{u - 9},{v - 5} L{u - 3},{v} L{u - 9},{v + 5}"></path>')
    return (
        f'<svg width="{size[0]}" height="{size[1]}" viewBox="0 0 {size[0]} {size[1]}" '
        f'aria-hidden="true" focusable="false">{"".join(paths)}</svg>'
    )


def lineage_html(pipe: mrsm.Pipe, lineage: Dict[str, Any]) -> str:
    """
    The graph as escaped HTML: nodes in reading order, upstream first. (`dccLink` keeps only
    its `href` and `title`, so the styles hang on the items.)
    """
    esc, this = ui.esc, _ref(pipe)
    nodes, edges = lineage['nodes'], lineage['edges']
    size = _positions(nodes, edges)
    statuses, unsynced = _states([node['ref'] for node in nodes if node['kind'] == 'pipe'])
    left = min(node['layer'] for node in nodes)
    items = []
    for node in sorted(nodes, key=lambda node: (node['layer'], node['y'])):
        place = f'left: {node["x"]}px; top: {node["y"]}px'
        ### Past a few levels a phone's list stops indenting.
        level = min(node['layer'] - left, 6)
        if node['kind'] in ('more', 'hidden'):
            count = node['count']
            if node['kind'] == 'more':
                body = f'<dccLink href="{esc(explore_href(pipe))}">{count:,} more</dccLink>'
            else:
                body = f'<span>{count:,} hidden</span>'
            items.append(
                f'<li className="pipe-lineage-item pipe-lineage-rest pipe-lineage-level-{level}" style="{place}">'
                f'{body}</li>'
            )
            continue
        instance, connector, metric, location = pipes_table.split_ref(node['ref'])
        title = pipes_table_html.pipe_title_html(connector, metric, location)
        if instance != str(pipe.instance_keys):
            title += f'<span className="pipe-lineage-instance">{esc(instance)}</span>'
        state, label = (
            _state(statuses.get(node['ref']), unsynced.get(node['ref'])) if node['kind'] == 'pipe'
            else ('none', 'Not registered')
        )
        content = f'<span className="pipe-lineage-title">{title}</span>{ui.status_html(state, label)}'
        if node['ref'] == this:
            body = f'<span aria-current="page">{content}</span>'
        else:
            href = pipes_table.pipe_path(connector, metric, location, instance)
            text = esc(pipes_table.pipe_label(connector, metric, location))
            body = f'<dccLink href="{esc(href)}" title="{text}">{content}</dccLink>'
        current = ' pipe-lineage-this' if node['ref'] == this else ''
        items.append(
            f'<li className="pipe-lineage-item{current} pipe-lineage-level-{level}" style="{place}">{body}</li>'
        )
    return (
        f'<div className="pipe-lineage-drawing" style="width: {size[0]}px; height: {size[1]}px">'
        + _edges_svg(nodes, edges, this, size) + '<ul>' + ''.join(items) + '</ul></div>'
    )


def build_lineage(pipe: mrsm.Pipe, viewer: Any = None, relations: Optional[Dict[str, Any]] = None) -> Any:
    """The graph in its frame, or why there is none."""
    from meerschaum.utils.packages import import_html, import_dcc
    html, dcc = import_html(), import_dcc()
    lineage = read_lineage(pipe, viewer=viewer, relations=relations)
    if len(lineage['nodes']) == 1:
        return ui.empty_state('No parents or children')
    return html.Div(
        dcc.Markdown(lineage_html(pipe, lineage), dangerously_allow_html=True),
        className='pipe-lineage', id='pipe-lineage', tabIndex=0, role='region', **{'aria-label': 'Lineage'},
    )
