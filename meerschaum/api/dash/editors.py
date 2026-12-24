#! /usr/bin/env python3
# vim:fenc=utf-8

"""
What the parameters and SQL editors of a pipe show (`callbacks/dashboard.py`).
"""

from __future__ import annotations

import json

from dash.exceptions import PreventUpdate

from meerschaum.utils.typing import Any, Dict
from meerschaum.utils.yaml import yaml


def parameters_text(parameters: Dict[str, Any], as_json: bool) -> str:
    """A pipe's parameters as the parameters editor shows them."""
    if not as_json:
        return yaml.dump(parameters)
    return json.dumps(parameters, indent=4, separators=(',', ': '), default=str)


def resolved_view(resolved, text, read_only, draft, pipe, session_store_data, show):
    """
    `(text, read only, draft)` of an editor whose **Show resolved** switch changed: what `show`
    makes of the pipe, which cannot be edited (saving it would replace the references with what
    they are now), then the editor's own text again (`draft`, with what was changed in it).
    """
    if not resolved:
        if not draft:
            raise PreventUpdate
        return draft['text'], draft['read_only'], None
    ### The pipe's parameters and SQL definition are not public.
    from meerschaum.api.dash import access
    if pipe is None or draft or not access.resolve_viewer(session_store_data).can_read_pipes:
        raise PreventUpdate
    return show(pipe), True, {'text': text, 'read_only': bool(read_only)}
