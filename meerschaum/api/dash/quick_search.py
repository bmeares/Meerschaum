#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
What the quick search (Ctrl+K, `assets/quick_search.js`) may offer one viewer: the pipes,
Pipelines, jobs, connectors, plugins and pages their pages list, and the commands they may run.

`answer()` serves `GET /dash/_quick-search`. The first answer of an opening holds everything on
a small instance, and the browser ranks it alone. With more pipes than `MAX_LOCAL_PIPES` it says
`complete: false` and the browser asks again with `q` for the pipes that match. `score()` and
the browser's copy of it must agree.
"""

from __future__ import annotations

from typing import Set
from urllib.parse import quote

from meerschaum.utils.typing import Any, Callable, Dict, List, Optional, Tuple
from meerschaum.utils.warnings import warn
from meerschaum.api.dash import ui

#: Pipes the first answer may hold.
MAX_LOCAL_PIPES: int = 500
#: Items of any other group in an answer.
MAX_GROUP_ITEMS: int = 500
#: Pipes in the answer to a search.
MAX_MATCHES: int = 20
MAX_QUERY_LENGTH: int = 200
MAX_WORDS: int = 8
#: Recent choices the browser may ask about.
MAX_RECENT: int = 8
#: The age of the pipes' listing behind an answer: an opening, then its keystrokes.
OPENING_MAX_AGE_SECONDS: float = 5.0
TYPING_MAX_AGE_SECONDS: float = 60.0

SEPARATORS: str = ' /:_-.|'

#: What finds the pipes whose last sync failed (`FAILING` in `assets/quick_search.js`).
FAILING_WORDS: str = 'failing failed'


def query_words(query: Optional[str]) -> List[str]:
    """The lower-case words of a search, bounded."""
    return str(query or '')[:MAX_QUERY_LENGTH].lower().split()[:MAX_WORDS]


def score(label: str, also: str, words: List[str]) -> Optional[int]:
    """
    How well an item matches every word (lower is better), or `None`: a whole part of its label
    is 0, the start of a part 1, any other text of the label 2, and text only in `also` 4.
    """
    label = label.lower()
    total = 0
    for word in words:
        best = 4 if word in also else None
        at = label.find(word)
        while at != -1:
            end = at + len(word)
            starts = at == 0 or label[at - 1] in SEPARATORS
            ends = end == len(label) or label[end] in SEPARATORS
            value = (0 if ends else 1) if starts else 2
            best = value if best is None else min(best, value)
            at = label.find(word, at + 1)
        if best is None:
            return None
        total += best
    return total


def _pipe_item(row: Dict[str, Any], failing: Set[str]) -> Dict[str, Any]:
    keys = [str(key) for key in (row['ck'], row['mk'], row['lk']) if key is not None]
    item = {
        'group': 'Pipes',
        'label': ' / '.join(keys),
        'keys': keys,
        'also': row['search'],
        'href': row['href'],
    }
    if row['ref'] in failing:
        item.update(also=f"{row['search']} {FAILING_WORDS}", state='Failed', kind=ui.state_kind('failed'))
    return item


def _failing_refs(instance: Any) -> Set[str]:
    """The pipes whose last sync failed (one read, kept for a few seconds); empty when unknown."""
    from meerschaum.api.dash import pipe_stats, pipes_table
    try:
        statuses = pipe_stats.get_sync_statuses(instance)
    except Exception:
        return set()
    return {ref for ref, status in statuses.items() if pipes_table.status_kind({'status': status}) == 'failing'}


def matching_pipes(
    rows: List[Dict[str, Any]],
    words: List[str],
    failing: Set[str] = frozenset(),
) -> Tuple[List[Dict[str, Any]], int]:
    """The best `MAX_MATCHES` pipes for `words`, and how many match."""
    ranked = []
    for row in rows:
        ### The Pipes page finds the same pipes: `row['search']` holds the keys, target,
        ### team and tags; `failing` is its status filter.
        item = _pipe_item(row, failing)
        if not all(word in item['also'] for word in words):
            continue
        ranked.append((score(item['label'], item['also'], words) or 0, len(item['label']), item['label'], item))
    ranked.sort(key=lambda entry: entry[:3])
    return [entry[3] for entry in ranked[:MAX_MATCHES]], len(ranked)


def _pipelines(viewer: Any, instance: Any) -> List[Dict[str, Any]]:
    from meerschaum.api.dash.access import visible_pipelines
    suffix = '?instance=' + quote(str(instance), safe='')
    return [
        {'label': str(name), 'href': '/dash/pipelines/' + quote(str(name), safe='') + suffix}
        for name in sorted(visible_pipelines(instance, viewer, include_members=False))
    ]


def _jobs(viewer: Any) -> List[Dict[str, Any]]:
    from meerschaum.api.dash.access import filter_jobs
    from meerschaum.api.dash.jobs import get_job_snapshots, is_automatic_job, job_state
    items = []
    for name, job in sorted(filter_jobs(viewer, get_job_snapshots()).items()):
        if is_automatic_job(job):
            continue
        state = job_state(job)
        item = {'label': str(name), 'href': '/dash/jobs/' + quote(str(name), safe=''), 'also': state}
        if state != 'stopped':
            item.update(state=ui.state_label(state), kind=ui.state_kind(state))
        if state in FAILING_WORDS.split():
            item['also'] = FAILING_WORDS
        items.append(item)
    return items


def _connectors(viewer: Any) -> List[Dict[str, Any]]:
    from meerschaum.api.dash.connector_listing import list_connectors
    if not viewer.can_view_connectors:
        return []
    ### The keys only: a connector's attributes stay on its page.
    return [
        {'label': row['keys'], 'href': '/dash/connectors', 'reveal': row['keys']}
        for row in list_connectors(viewer=viewer)
    ]


def _plugins(viewer: Any) -> List[Dict[str, Any]]:
    from meerschaum.api.dash._plugins._fs import discover_plugin_files
    from meerschaum.api.dash._plugins._policy import visible_plugin_names
    return [
        {'label': name, 'href': '/dash/plugins/installed/' + quote(name, safe='')}
        for name in visible_plugin_names(viewer, sorted(discover_plugin_files()))
    ]


def _pages(state: Dict[str, Any], is_served: Callable[[str], bool]) -> List[Dict[str, Any]]:
    from meerschaum.api.dash.components import (
        CONSOLE_NAV_LINKS, CONSOLE_USER_LINKS, get_plugin_nav_pages, nav_section_allowed,
    )
    links = (('overview', 'Overview', '/dash'),) + CONSOLE_NAV_LINKS + CONSOLE_USER_LINKS
    items = [
        {'label': label, 'href': href}
        for section, label, href in links
        if is_served(href) and nav_section_allowed(section, state)
    ]
    for group, pages in get_plugin_nav_pages(state['viewer']).items():
        items.extend(
            {'label': (label if group in ('Pages', label) else f"{group} / {label}"), 'href': href}
            for label, href in pages
        )
    return items


def _commands(state: Dict[str, Any], is_served: Callable[[str], bool]) -> List[Dict[str, Any]]:
    from meerschaum.api.dash.components import nav_section_allowed
    from meerschaum.api.dash.jobs import job_rights
    viewer = state['viewer']
    items = []
    if viewer.can_register_pipes()[0] and is_served('/dash/pipes'):
        items.append({'label': 'New pipe', 'href': '/dash/pipes/new'})
    if (
        is_served('/dash/jobs')
        and nav_section_allowed('jobs', state)
        and job_rights(viewer).get('create', False)
    ):
        items.append({'label': 'New job', 'href': '/dash/jobs', 'press': 'jobs-new-button'})
    if viewer.can('pipes:register') and is_served('/dash/pipelines'):
        items.append({'label': 'New Pipeline', 'href': '/dash/pipelines/new'})
    items.append({'label': 'Switch theme', 'command': 'theme'})
    return items


def answer(
    state: Dict[str, Any],
    query: Optional[str] = None,
    recent: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """
    The items the viewer of `state` (`components.get_nav_state()`) may choose, on their acting
    team and instance: `{items, complete, instance, failed}`; with `query`, only the pipes that
    match and their number (`matching`). `recent` names pipes (their links) to include even when
    the instance has too many to send. `failed` names the groups that could not be read.
    """
    from meerschaum.api.dash import pipes_table, instances
    from meerschaum.api.dash.components import _console_tables, _is_served, nav_section_allowed
    viewer = state['viewer']
    words = query_words(query)
    paths, _ = _console_tables()
    failed: List[str] = []

    def _served(path: str) -> bool:
        return _is_served(path, paths)

    def _read(group: str, section: Optional[str], function: Callable[[], List[Dict[str, Any]]]):
        """One group's items; a group that cannot be read never hides the others."""
        if section and not (_served(f'/dash/{section}') and nav_section_allowed(section, state)):
            return []
        try:
            return [{'group': group, **item} for item in function()[:MAX_GROUP_ITEMS]]
        except Exception as e:
            warn(f"Quick search could not read the {group.lower()}: {e}", stack=False)
            failed.append(group)
            return []

    ### As on the pages: an instance the viewer may not use is never read.
    try:
        instance_keys, _, blocked = instances.page_instance()
        instance = None if blocked else instances.get_instance(instance_keys, strict=True)
    except Exception:
        instance_keys, instance = '', None
        failed.append('Pipes')
    rows: List[Dict[str, Any]] = []
    if instance is not None and _served('/dash/pipes') and nav_section_allowed('pipes', state):
        try:
            rows = pipes_table.listing(
                instance,
                viewer,
                max_age=(TYPING_MAX_AGE_SECONDS if words else OPENING_MAX_AGE_SECONDS),
            )
        except Exception as e:
            warn(f"Quick search could not read the pipes: {e}", stack=False)
            failed.append('Pipes')

    failing = _failing_refs(instance) if rows else set()
    result: Dict[str, Any] = {'instance': instance_keys, 'failed': failed}
    if words:
        result['items'], result['matching'] = matching_pipes(rows, words, failing)
        return result

    complete = len(rows) <= MAX_LOCAL_PIPES
    if complete:
        pipes = [_pipe_item(row, failing) for row in rows]
    else:
        wanted = {str(href) for href in (recent or [])[:MAX_RECENT]}
        pipes = [_pipe_item(row, failing) for row in rows if row['href'] in wanted]
    result['complete'] = complete
    result['items'] = [
        *pipes,
        *(_read('Pipelines', 'pipelines', lambda: _pipelines(viewer, instance))
          if instance is not None else []),
        *_read('Jobs', 'jobs', lambda: _jobs(viewer)),
        *_read('Connectors', 'connectors', lambda: _connectors(viewer)),
        *_read('Plugins', 'plugins', lambda: _plugins(viewer)),
        *_read('Pages', None, lambda: _pages(state, _served)),
        *_read('Commands', None, lambda: _commands(state, _served)),
    ]
    return result
