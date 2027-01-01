#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The callbacks of one console module, declared before there is an app to register them on.

A module in `meerschaum/api/dash/callbacks/` creates one `group` and uses it as it would the app
(`@group.callback(...)`, `group.clientside_callback(...)`). `callbacks.register_callbacks(app)`
registers the groups, so no callback module imports the app, or builds it by being imported.
"""

from __future__ import annotations

from typing import Any, Callable, List


class CallbackGroup:
    """Callbacks kept in the order they were declared, until `register()` adds them to an app."""

    def __init__(self) -> None:
        self._registrations: List[Callable[[Any], Any]] = []

    def callback(self, *args: Any, **kwargs: Any) -> Callable[[Callable[..., Any]], Callable[..., Any]]:
        """Declare a server callback. It takes what `dash_app.callback()` takes, and returns the function as it is."""
        def _declare(function: Callable[..., Any]) -> Callable[..., Any]:
            self._registrations.append(lambda app: app.callback(*args, **kwargs)(function))
            return function
        return _declare

    def clientside_callback(self, *args: Any, **kwargs: Any) -> None:
        """Declare a browser callback. It takes what `dash_app.clientside_callback()` takes."""
        self._registrations.append(lambda app: app.clientside_callback(*args, **kwargs))

    def register(self, app: Any) -> None:
        """Add the callbacks to `app`, in the order they were declared."""
        for registration in self._registrations:
            registration(app)
