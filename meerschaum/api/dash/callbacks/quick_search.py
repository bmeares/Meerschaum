#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
`GET /dash/_quick-search`: the quick search's answers (`meerschaum.api.dash.quick_search`). A
plain route rather than a callback, so a page holds no component for it until it is opened.
"""

from __future__ import annotations

from typing import Any


def serve_quick_search():
    """The items the request's viewer may choose (`?q=` searches the pipes), or `401`."""
    from flask import jsonify, request
    from meerschaum.api.dash.components import get_nav_state
    from meerschaum.api.dash.quick_search import answer
    state = get_nav_state()
    if not state['signed_in']:
        response = jsonify({'error': 'Sign in to search.'})
        response.status_code = 401
    else:
        response = jsonify(answer(
            state,
            query=request.args.get('q', None),
            recent=request.args.getlist('recent'),
        ))
    response.headers['Cache-Control'] = 'no-store'
    return response


def register_route(app: Any) -> None:
    """Serve the route on `app` once."""
    if 'mrsm_quick_search' in app.server.view_functions:
        return
    app.server.add_url_rule(
        '/_quick-search',
        endpoint='mrsm_quick_search',
        view_func=serve_quick_search,
        methods=['GET'],
    )
