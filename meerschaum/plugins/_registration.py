"""Register plugin actions, arguments, sync hooks and API routes."""

from __future__ import annotations

import functools

from meerschaum.utils.typing import Any, Callable, List, Optional, Union
from ._registry import (
    _get_parent_plugin, _locks, _action_words, _actions_daemon_enabled, _pre_sync_hooks,
    _post_sync_hooks, _api_plugins,
)


def _action_name_words(name: Any) -> List[str]:
    """
    Return the words of an explicit action name (`'weather wait'` -> `['weather', 'wait']`),
    or raise a `ValueError` for a name that cannot be typed as an action.
    """
    if not isinstance(name, str) or not name.strip():
        raise ValueError(f"An action name must be a non-empty string, not {name!r}.")
    words = name.split()
    for word in words:
        if word.startswith('-'):
            raise ValueError(
                f"Invalid action name {name!r}: the word '{word}' would be read as a flag."
            )
        ### The action is registered as the words joined by `_`, which is how the dispatcher
        ### finds and strips them: a `_` inside a word would split it there.
        if '_' in word:
            raise ValueError(
                f"Invalid action name {name!r}: write '{word}' as separate words "
                f"('{word.replace('_', ' ')}') or with a hyphen ('{word.replace('_', '-')}')."
            )
    return words


def _named_action(func: Callable[[Any], Any], action_key: str) -> Callable[[Any], Any]:
    """
    Return `func` registered under `action_key` (its `__name__`), as an underscore action is:
    the dispatcher strips the action's words from `action` by the function's name.
    The signature and docstring are `func`'s (`functools.wraps`).
    """

    @functools.wraps(func)
    def _action(*args, **kwargs):
        return func(*args, **kwargs)

    _action.__name__ = action_key
    _action.__qualname__ = action_key
    return _action


def make_action(
    function: Union[Callable[[Any], Any], str, None] = None,
    shell: bool = False,
    activate: bool = True,
    deactivate: bool = True,
    debug: bool = False,
    daemon: bool = True,
    skip_if_loaded: bool = True,
    name: Optional[str] = None,
    _plugin_name: Optional[str] = None,
) -> Callable[[Any], Any]:
    """
    Make a function a Meerschaum action. Useful for plugins that are adding multiple actions.

    Parameters
    ----------
    function: Callable[[Any], Any]
        The function to become a Meerschaum action. Must accept all keyword arguments.

    shell: bool, default False
        Not used.

    daemon: bool, default True
        If `False`, the action may not be detached with `-d`.

    name: Optional[str], default None
        The words that run the action, e.g. `'weather wait'` for `mrsm weather wait` (and
        `mrsm weather wait other words`, which arrive as `action=['other', 'words']`).
        Defaults to the function's name, where an underscore separates words: `def weather_wait`
        also runs as `mrsm weather wait`. `@make_action('weather wait')` is the same as
        `@make_action(name='weather wait')`.

    Returns
    -------
    Another function (this is a decorator function).

    Examples
    --------
    >>> from meerschaum.plugins import make_action
    >>>
    >>> @make_action
    ... def my_action(**kw):
    ...     print('foo')
    ...     return True, "Success"
    >>>
    >>> @make_action(name='weather wait')
    ... def wait_for_counts(action=None, **kw):
    ...     return True, f"Waited for {action}."
    >>>
    """
    if isinstance(function, str):
        name, function = function, None
    words = _action_name_words(name) if name is not None else None

    def _decorator(func: Callable[[Any], Any]) -> Callable[[Any], Any]:
        from meerschaum.core.Plugin import Plugin
        from meerschaum.actions import actions, _custom_actions_plugins, _plugins_actions
        action_key = '_'.join(words) if words else func.__name__
        plugin_name = _plugin_name or _get_parent_plugin(function=func)

        if skip_if_loaded and action_key in actions:
            existing = actions[action_key]
            same_function = existing is func or getattr(existing, '__wrapped__', None) is func
            if words and not same_function and _custom_actions_plugins.get(action_key) != plugin_name:
                from meerschaum.utils.warnings import warn
                warn(
                    f"The action '{' '.join(words)}' already exists; "
                    f"plugin '{plugin_name}' does not replace it.",
                    stack=False,
                )
            return func

        plugin = Plugin(plugin_name) if plugin_name else None

        if debug:
            from meerschaum.utils.debug import dprint
            dprint(
                f"Adding action '{action_key}' from plugin "
                f"'{plugin}'..."
            )

        registered = func if action_key == func.__name__ else _named_action(func, action_key)
        actions[action_key] = registered
        _custom_actions_plugins[action_key] = plugin_name
        if plugin_name not in _plugins_actions:
            _plugins_actions[plugin_name] = []
        _plugins_actions[plugin_name].append(action_key)
        _action_words[action_key] = list(words) if words else [
            word for word in action_key.split('_') if word
        ] or [action_key]
        if not daemon:
            _actions_daemon_enabled[action_key] = False
        return func

    if function is None:
        return _decorator
    return _decorator(function)


def pre_sync_hook(
    function: Callable[[Any], Any],
) -> Callable[[Any], Any]:
    """
    Register a function as a sync hook to be executed right before sync.

    Parameters
    ----------
    function: Callable[[Any], Any]
        The function to execute right before a sync.

    Returns
    -------
    Another function (this is a decorator function).

    Examples
    --------
    >>> from meerschaum.plugins import pre_sync_hook
    >>>
    >>> @pre_sync_hook
    ... def log_sync(pipe, **kwargs):
    ...     print(f"About to sync {pipe} with kwargs:\n{kwargs}.")
    >>>
    """
    with _locks['_pre_sync_hooks']:
        plugin_name = _get_parent_plugin(function=function)
        try:
            if plugin_name not in _pre_sync_hooks:
                _pre_sync_hooks[plugin_name] = []
            _pre_sync_hooks[plugin_name].append(function)
        except Exception as e:
            from meerschaum.utils.warnings import warn
            warn(e)
    return function


def post_sync_hook(
    function: Callable[[Any], Any],
) -> Callable[[Any], Any]:
    """
    Register a function as a sync hook to be executed upon completion of a sync.

    Parameters
    ----------
    function: Callable[[Any], Any]
        The function to execute upon completion of a sync.

    Returns
    -------
    Another function (this is a decorator function).

    Examples
    --------
    >>> from meerschaum.plugins import post_sync_hook
    >>> from meerschaum.utils.misc import interval_str
    >>> from datetime import timedelta
    >>>
    >>> @post_sync_hook
    ... def log_sync(pipe, success_tuple, duration=None, **kwargs):
    ...     duration_delta = timedelta(seconds=duration)
    ...     duration_text = interval_str(duration_delta)
    ...     print(f"It took {duration_text} to sync {pipe}.")
    >>>
    """
    with _locks['_post_sync_hooks']:
        try:
            plugin_name = _get_parent_plugin(function=function)
            if plugin_name not in _post_sync_hooks:
                _post_sync_hooks[plugin_name] = []
            _post_sync_hooks[plugin_name].append(function)
        except Exception as e:
            from meerschaum.utils.warnings import warn
            warn(e)
    return function


def api_plugin(function: Callable[[Any], Any]) -> Callable[[Any], Any]:
    """
    Execute the function when initializing the Meerschaum API module.
    Useful for lazy-loading heavy plugins only when the API is started,
    such as when editing the `meerschaum.api.app` FastAPI app.

    The FastAPI app will be passed as the only parameter.

    Examples
    --------
    >>> from meerschaum.plugins import api_plugin
    >>>
    >>> @api_plugin
    >>> def initialize_plugin(app):
    ...     @app.get('/my/new/path')
    ...     def new_path():
    ...         return {'message': 'It works!'}
    >>>
    """
    with _locks['_api_plugins']:
        try:
            plugin_name = _get_parent_plugin(function=function)
            if plugin_name not in _api_plugins:
                _api_plugins[plugin_name] = []
            _api_plugins[plugin_name].append(function)
        except Exception as e:
            from meerschaum.utils.warnings import warn
            warn(e)
    return function


def add_plugin_argument(*args, **kwargs) -> None:
    """
    Add argparse arguments under the 'Plugins options' group.
    Takes the same parameters as the regular argparse `add_argument()` function.

    Examples
    --------
    >>> add_plugin_argument('--foo', type=int, help="This is my help text!")
    >>>
    """
    from meerschaum._internal.arguments._parser import groups, _seen_plugin_args, parser
    from meerschaum.utils.warnings import warn
    _parent_plugin_name = _get_parent_plugin()
    title = f"Plugin '{_parent_plugin_name}' options" if _parent_plugin_name else 'Custom options'
    group_key = 'plugin_' + (_parent_plugin_name or '')
    if group_key not in groups:
        groups[group_key] = parser.add_argument_group(
            title = title,
        )
        _seen_plugin_args[group_key] = set()
    try:
        if str(args) not in _seen_plugin_args[group_key]:
            groups[group_key].add_argument(*args, **kwargs)
            _seen_plugin_args[group_key].add(str(args))
    except Exception as e:
        warn(e)
