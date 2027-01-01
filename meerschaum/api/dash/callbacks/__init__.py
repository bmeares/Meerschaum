#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The callbacks of the console's pages. `register_callbacks(app)` is the one place they meet the app.
"""

from typing import Any

from meerschaum.api.dash.callbacks import (
    connectors_page,
    dashboard,
    execute,
    job_controls,
    job_logs,
    jobs,
    login,
    navbar,
    new_job,
    new_pipe,
    overview,
    performance,
    pipe_cards,
    pipe_data,
    pipe_detail,
    pipe_editors,
    pipe_relations,
    pipeline_actions,
    pipeline_cards,
    pipeline_editor,
    pipeline_flush,
    pipeline_management,
    pipeline_pages,
    pipelines,
    pipes,
    pipes_bulk,
    pipes_filters,
    plugins,
    quick_search,
    register,
    teams,
    terminal,
    tokens,
    users,
)
from meerschaum.api.dash.callbacks.settings import password_reset
from meerschaum.api.dash.callbacks.custom import (
    init_dash_plugins,
    add_plugin_pages,
    register_plugins,
)

#: Every module that declares callbacks (its `group`), in the order they are registered.
CALLBACK_MODULES = (
    dashboard,
    terminal,
    pipe_cards,
    navbar,
    pipe_editors,
    pipeline_cards,
    overview,
    connectors_page,
    execute,
    login,
    plugins,
    users,
    teams,
    tokens,
    job_controls,
    jobs,
    new_job,
    job_logs,
    register,
    pipe_data,
    pipes_bulk,
    pipes_filters,
    pipes,
    pipe_detail,
    new_pipe,
    pipe_relations,
    pipeline_flush,
    pipelines,
    pipeline_management,
    pipeline_editor,
    pipeline_actions,
    pipeline_pages,
    performance,
    password_reset,
)


def register_callbacks(app: Any) -> None:
    """Register the console's own callbacks, and the quick search's route, on `app`."""
    quick_search.register_route(app)
    for module in CALLBACK_MODULES:
        module.group.register(app)
