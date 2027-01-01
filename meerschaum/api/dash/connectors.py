#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Functions for interacting with Meerschaum connectors via the Web Interface.
"""

from __future__ import annotations

import meerschaum as mrsm
from meerschaum.utils.typing import WebState, Union, Any
from meerschaum.connectors.parse import parse_instance_keys
from meerschaum.api import debug

def get_web_connector(state: WebState, viewer: Any = None) -> Union[
    mrsm.connectors.api.APIConnector,
    mrsm.connectors.sql.SQLConnector,
]:
    """
    Parse the web instance keys into a connector. Without a selected instance, the console's
    default for `viewer` (`default_instance_keys`).
    """
    instance_keys = state.get('instance-select.value', None) or default_instance_keys(viewer)
    return parse_instance_keys(instance_keys, debug=debug)


def default_instance_keys(viewer: Any = None) -> str:
    """
    The instance keys the console uses when no instance is selected (an empty instance selector,
    a page before its selector is filled): the console's global instance when the viewer may use
    it, else the viewer's team instance (their primary team's wins), else the API's own instance.
    The instance selectors start from this value too. `viewer` defaults to the current request's.
    """
    from meerschaum.api.dash.instances import display_instance_keys
    try:
        return display_instance_keys(viewer=viewer)
    except Exception as e:
        from meerschaum.api import get_api_connector
        from meerschaum.api.dash.viewer import current_viewer
        from meerschaum.utils.warnings import warn
        viewer = viewer if viewer is not None else current_viewer()
        fallback = str(getattr(viewer, 'default_instance', None) or get_api_connector())
        warn(f"Could not read the console's instance, so it uses '{fallback}': {e}", stack=False)
        return fallback
