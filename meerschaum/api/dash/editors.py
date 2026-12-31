#! /usr/bin/env python3
# vim:fenc=utf-8

"""
What the parameters and SQL editors of a pipe show, and what saving one does.
"""

from __future__ import annotations

from copy import deepcopy
import json

import meerschaum as mrsm
from dash import no_update
from dash.exceptions import PreventUpdate

from meerschaum.utils.typing import Any, Dict, Optional, SuccessTuple, Tuple
from meerschaum.utils.yaml import yaml


def parameters_text(parameters: Dict[str, Any], as_json: bool) -> str:
    """A pipe's parameters as the parameters editor shows them."""
    if not as_json:
        return yaml.dump(parameters)
    return json.dumps(parameters, indent=4, separators=(',', ': '), default=str)


def save_parameters_text(
    pipe: mrsm.Pipe, text: Optional[str], base_text: Optional[str], viewer: Any, key: Optional[str] = None,
) -> Tuple[SuccessTuple, Any, Any]:
    """
    `(result, text, base)`: save what was changed in an editor of a pipe's parameters, or of the
    dictionary under `key`, since it showed `base_text`. The editor then shows what is saved, when
    others changed something too, and the next changes are made to that (`base`).
    """
    from meerschaum.api.dash import pipe_writes
    from meerschaum.api.dash.new_pipe import parse_parameters_text
    name = f'`{key}` parameters' if key else 'parameters'
    edited, message = parse_parameters_text(text, required=True)
    base, _ = parse_parameters_text(base_text, required=True)
    if edited is None or base is None:
        message = message.replace('parameters', name) or f"Reload the page to edit the {name}."
        return (False, message), no_update, no_update

    def whole(part):
        return part if key is None else {key: part} if part else {}

    try:
        success, message = pipe_writes.replace_parameters(pipe, whole(edited), whole(base), viewer=viewer)
        if not success:
            return (False, message), no_update, no_update
    except Exception as e:
        return (False, str(e)), no_update, no_update
    try:
        saved = pipe.get_parameters(apply_symlinks=False, refresh=True) or {}
    except Exception:
        return (True, f"{message} Reload the page to edit the {name} again."), no_update, no_update
    saved = saved if key is None else saved.get(key) or {}
    if pipe_writes.same(edited, saved):
        return (True, message), no_update, text
    shown = parameters_text(saved, as_json=str(text).lstrip().startswith('{'))
    return (True, message), shown, shown


def shown(viewer: Any, pipe: mrsm.Pipe) -> mrsm.Pipe:
    """
    The pipe as the viewer may see it. What a config reference stands for may be a password, so only
    administrators see it: for others the references stay as they are written.
    """
    if viewer.no_auth or viewer.is_admin:
        return pipe
    pipe = mrsm.Pipe(
        pipe.connector_keys, pipe.metric_key, pipe.location_key, instance=pipe.instance_keys,
        parameters=deepcopy(pipe.get_parameters(apply_symlinks=False) or {}),
    )
    pipe._follows_config = False
    return pipe


def shown_precision(viewer: Any, pipe: mrsm.Pipe) -> Optional[Dict[str, Any]]:
    """The pipe's precision, or `None` when it has a reference that the viewer may not follow."""
    try:
        return shown(viewer, pipe).precision
    except ValueError:
        return None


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
    viewer = access.resolve_viewer(session_store_data)
    if pipe is None or draft or not viewer.can_read_pipes:
        raise PreventUpdate
    return show(shown(viewer, pipe)), True, {'text': text, 'read_only': bool(read_only)}
