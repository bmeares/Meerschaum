"""Plugin action, hook, API and console registries, their locks and plugin attribution."""

from __future__ import annotations

from meerschaum.utils.typing import Any, Callable, Dict, List, Optional, Tuple, Union
from meerschaum.utils.threading import RLock

_api_plugins: Dict[str, List[Callable[['fastapi.App'], Any]]] = {}
_plugins_import_errors: Dict[str, Exception] = {}
_pre_sync_hooks: Dict[Union[str, None], List[Callable[[Any], Any]]] = {}
_post_sync_hooks: Dict[Union[str, None], List[Callable[[Any], Any]]] = {}
_actions_daemon_enabled: Dict[str, bool] = {}
### The words of each plugin action (`{'weather_wait': ['weather', 'wait']}`):
### `@make_action(name=...)` sets them, an underscore name (`def weather_wait`) splits on `_`.
### The plugin manifest carries them so the CLI lists `wait` under `mrsm weather` in help and
### completion.
_action_words: Dict[str, List[str]] = {}
### Tags added to the head of every console page with `add_head()`, by plugin.
_console_head: Dict[Union[str, None], List[str]] = {}
_locks = {
    '_api_plugins': RLock(),
    '_dash_plugins': RLock(),
    '_pre_sync_hooks': RLock(),
    '_post_sync_hooks': RLock(),
    '_actions_daemon_enabled': RLock(),
    '_console_head': RLock(),
    '__path__': RLock(),
    'sys.path': RLock(),
    'internal_plugins': RLock(),
    '_synced_symlinks': RLock(),
    'PLUGINS_INTERNAL_LOCK_PATH': RLock(),
}
_plugin_endpoints_to_pages = {}
_plugins_web_pages = {}
_dash_plugins = {}


def _get_parent_plugin(
    stacklevel: Union[int, Tuple[int, ...]] = (1, 2, 3, 4),
    function: Optional[Callable[[Any], Any]] = None,
) -> Union[str, None]:
    """If this function is called from outside a Meerschaum plugin, it will return None."""
    import inspect
    module_name = getattr(function, '__module__', '')
    if module_name.startswith('plugins.'):
        return module_name.split('.')[1]
    if not isinstance(stacklevel, tuple):
        stacklevel = (stacklevel,)

    for _level in stacklevel:
        try:
            parent_globals = inspect.stack()[_level][0].f_globals
            global_name = parent_globals.get('__name__', '')
            if global_name.startswith('meerschaum.'):
                continue
            plugin_name = global_name.replace('plugins.', '').split('.')[0]
            if plugin_name.startswith('_') or plugin_name == 'importlib':
                continue
            return plugin_name
        except Exception:
            continue

    return None
