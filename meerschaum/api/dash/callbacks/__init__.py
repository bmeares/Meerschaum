#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Define callbacks for pages.
"""

import meerschaum.api.dash.callbacks.dashboard
import meerschaum.api.dash.callbacks.overview
import meerschaum.api.dash.callbacks.connectors_page
import meerschaum.api.dash.callbacks.execute
import meerschaum.api.dash.callbacks.login
import meerschaum.api.dash.callbacks.plugins
import meerschaum.api.dash.callbacks.users
import meerschaum.api.dash.callbacks.tokens
import meerschaum.api.dash.callbacks.jobs
import meerschaum.api.dash.callbacks.register
import meerschaum.api.dash.callbacks.pipes
import meerschaum.api.dash.callbacks.pipes_bulk
import meerschaum.api.dash.callbacks.quick_search
import meerschaum.api.dash.callbacks.pipeline_flush
import meerschaum.api.dash.callbacks.pipelines
import meerschaum.api.dash.callbacks.pipeline_management
import meerschaum.api.dash.callbacks.pipeline_pages
import meerschaum.api.dash.callbacks.performance
import meerschaum.api.dash.callbacks.settings
from meerschaum.api.dash.callbacks.custom import (
    init_dash_plugins,
    add_plugin_pages,
    register_plugins,
)
