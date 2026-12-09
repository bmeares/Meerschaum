#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Create connectors with `meerschaum.connectors.get_connector()`.
For ease of use, you can also import from the root `meerschaum` module:
```
>>> from meerschaum import get_connector
>>> conn = get_connector()
```
"""

from __future__ import annotations

import meerschaum as mrsm
from meerschaum.utils.typing import Any, Union, List, Dict, Optional
from meerschaum.utils.threading import RLock
from meerschaum.utils.warnings import warn

from meerschaum.connectors._Connector import Connector, InvalidAttributesError
from meerschaum.connectors.instance._InstanceConnector import InstanceConnector
from meerschaum.connectors.sql._SQLConnector import SQLConnector
from meerschaum.connectors.api._APIConnector import APIConnector

__all__ = (
    "make_connector",
    "Connector",
    "InstanceConnector",
    "SQLConnector",
    "APIConnector",
    "get_connector",
    "is_connected",
    "allow_protected",
    "poll",
    "api",
    "sql",
    "valkey",
    "parse",
)

### store connectors partitioned by
### type, label for reuse
connectors: Dict[str, Dict[str, Connector]] = {
    'api'    : {},
    'sql'    : {},
    'plugin' : {},
    'valkey' : {},
}
instance_types: List[str] = ['sql', 'api']
_locks: Dict[str, RLock] = {
    'connectors'               : RLock(),
    'types'                    : RLock(),
    'custom_types'             : RLock(),
    'plugins_types'            : RLock(),
    '_loaded_plugin_connectors': RLock(),
    'instance_types'           : RLock(),
    'native_types'             : RLock(),
}

### Fill this with objects only when connectors are first referenced.
types: Dict[str, Any] = {}
custom_types: set = set()
plugins_types: Dict[str, List[str]] = {}
_known_custom_types: set = set()
_loaded_plugin_connectors: bool = False

### Connector types declared by native (Rust) plugins: `{type: info}` from the core, read on the
### first lookup of a type Python does not know, and the plugin of each type registered here.
_native_types: Optional[Dict[str, Dict[str, Any]]] = None
_native_types_refresh: bool = False
_native_type_plugins: Dict[str, str] = {}


def get_connector(
    type: str = None,
    label: str = None,
    refresh: bool = False,
    debug: bool = False,
    _load_plugins: bool = True,
    _warn_undefined: bool = True,
    **kw: Any
) -> Connector:
    """
    Return existing connector or create new connection and store for reuse.
    
    You can create new connectors if enough parameters are provided for the given type and flavor.

    Parameters
    ----------
    type: Optional[str], default None
        Connector type (sql, api, etc.).
        Defaults to the type of the configured `instance_connector`.

    label: Optional[str], default None
        Connector label (e.g. main). Defaults to `'main'`.

    refresh: bool, default False
        Refresh the Connector instance / construct new object. Defaults to `False`.

    kw: Any
        Other arguments to pass to the Connector constructor.
        If the Connector has already been constructed and new arguments are provided,
        `refresh` is set to `True` and the old Connector is replaced.

    Returns
    -------
    A new Meerschaum connector (e.g. `meerschaum.connectors.api.APIConnector`,
    `meerschaum.connectors.sql.SQLConnector`).
    
    Examples
    --------
    The following parameters would create a new
    `meerschaum.connectors.sql.SQLConnector` that isn't in the configuration file.

    ```
    >>> conn = get_connector(
    ...     type = 'sql',
    ...     label = 'newlabel',
    ...     flavor = 'sqlite',
    ...     database = '/file/path/to/database.db'
    ... )
    >>>
    ```

    """
    from meerschaum.connectors.parse import parse_instance_keys
    from meerschaum.config import get_config
    from meerschaum._internal.static import STATIC_CONFIG
    from meerschaum.utils.warnings import warn
    global _loaded_plugin_connectors
    if isinstance(type, str) and not label and ':' in type:
        type, label = type.split(':', maxsplit=1)

    if type is None and label is None:
        default_instance_keys = get_config('meerschaum', 'instance', patch=True)
        ### recursive call to get_connector
        return parse_instance_keys(default_instance_keys)

    ### NOTE: the default instance connector may not be main.
    ### Only fall back to 'main' if the type is provided by the label is omitted.
    label = label if label is not None else STATIC_CONFIG['connectors']['default_label']

    ### Work the API server runs for an isolated team may use only that team's connectors (5.1).
    from meerschaum._internal.team_scope import check_connector
    check_connector(type, label)

    ### Resolve a logical API alias before discovering plugins or creating a native client.
    ### Its exact configured descriptor takes precedence over cached/ad hoc DB attributes.
    configured = get_config('meerschaum', 'connectors', patch=True) or {}
    attributes = (configured.get(type, {}) or {}).get(label, {}) or {}
    if 'mrsm_api_alias' in attributes or 'mrsm_api_alias' in kw:
        from meerschaum.connectors.api._execution import APIExecutionConnector
        alias_attributes = dict(attributes)
        alias_attributes.update(kw)
        if kw and alias_attributes != attributes:
            raise ValueError('API execution connector attributes cannot be overridden.')
        keys = f'{type}:{label}'
        with _locks['connectors']:
            cached = connectors.setdefault(type, {}).get(label)
            if (
                not refresh
                and isinstance(cached, APIExecutionConnector)
                and cached.__dict__.get('_attributes') == alias_attributes
            ):
                return cached
            conn = APIExecutionConnector(keys, alias_attributes)
            connectors[type][label] = conn
            return conn

    if _load_plugins:
        with _locks['_loaded_plugin_connectors']:
            if not _loaded_plugin_connectors:
                load_plugin_connectors()
                _load_builtin_custom_connectors()
                _loaded_plugin_connectors = True

    ### A type declared by a native (Rust) plugin is registered on first use.
    if type not in connectors and _load_plugins and isinstance(type, str):
        _load_native_connector_type(type)

    ### type might actually be a label. Check if so and raise a warning.
    if type not in connectors:
        possibilities, poss_msg = [], ""
        for _type in get_config('meerschaum', 'connectors'):
            if type in get_config('meerschaum', 'connectors', _type):
                possibilities.append(f"{_type}:{type}")
        if len(possibilities) > 0:
            poss_msg = " Did you mean"
            for poss in possibilities[:-1]:
                poss_msg += f" '{poss}',"
            if poss_msg.endswith(','):
                poss_msg = poss_msg[:-1]
            if len(possibilities) > 1:
                poss_msg += " or"
            poss_msg += f" '{possibilities[-1]}'?"

        warn(f"Cannot create Connector of type '{type}'." + poss_msg, stack=False)
        return None

    if 'sql' not in types:
        from meerschaum.connectors.plugin import PluginConnector
        from meerschaum.connectors.valkey import ValkeyConnector
        with _locks['types']:
            types.update({
                'api': APIConnector,
                'sql': SQLConnector,
                'plugin': PluginConnector,
                'valkey': ValkeyConnector,
            })

    ### determine if we need to call the constructor
    if not refresh:
        ### see if any user-supplied arguments differ from the existing instance
        if label in connectors[type]:
            warning_message = None
            for attribute, value in kw.items():
                if attribute not in connectors[type][label].meta:
                    import inspect
                    cls = connectors[type][label].__class__
                    cls_init_signature = inspect.signature(cls)
                    cls_init_params = cls_init_signature.parameters
                    if attribute not in cls_init_params:
                        warning_message = (
                            f"Received new attribute '{attribute}' not present in connector " +
                            f"{connectors[type][label]}.\n"
                        )
                elif connectors[type][label].__dict__[attribute] != value:
                    warning_message = (
                        f"Mismatched values for attribute '{attribute}' in connector "
                        + f"'{connectors[type][label]}'.\n" +
                        f"  - Keyword value: '{value}'\n" +
                        f"  - Existing value: '{connectors[type][label].__dict__[attribute]}'\n"
                    )
            if warning_message is not None:
                warning_message += (
                    "\nSetting `refresh` to True and recreating connector with type:"
                    + f" '{type}' and label '{label}'."
                )
                refresh = True
                warn(warning_message)
        else: ### connector doesn't yet exist
            refresh = True

    ### only create an object if refresh is True
    ### (can be manually specified, otherwise determined above)
    if refresh:
        ### A connector defined nowhere: say where connectors come from (not "Missing flavor").
        undefined = _undefined_connector_message(type, label, kw)
        if undefined is not None:
            if _warn_undefined:
                warn(undefined, stack=False)
            return None
        with _locks['connectors']:
            try:
                ### will raise an error if configuration is incorrect / missing
                conn = types[type](label=label, **kw)
                connectors[type][label] = conn
            except InvalidAttributesError as ie:
                warn(
                    f"Incorrect attributes for connector '{type}:{label}'.\n"
                    + str(ie),
                    stack = False,
                )
                conn = None
            except Exception as e:
                from meerschaum.connectors.plugin.PluginConnector import PluginNotInstalledError
                if isinstance(e, PluginNotInstalledError):
                    warn(str(e), stack=False)
                else:
                    from meerschaum.utils.formatting import print_exception
                    print_exception()
                    warn(
                        f"Exception when creating connector '{type}:{label}'.\n" + str(e),
                        stack = False,
                    )
                conn = None
        if conn is None:
            return None

    return connectors[type][label]


def _undefined_connector_message(
    type: Optional[str],
    label: Optional[str],
    attributes: Optional[Dict[str, Any]] = None,
) -> Optional[str]:
    """
    The message for a `sql:`, `api:` or `valkey:` connector defined nowhere: no attributes were
    passed and the config has no section for it (which includes the `MRSM_<TYPE>_<LABEL>`
    environment connectors). `None` when the connector is defined. The text is the CLI's
    (`undefined_connector_message` in `crates/meerschaum-cli/src/native/connectors.rs`).
    """
    from meerschaum.config import get_config
    if type not in ('sql', 'api', 'valkey') or not label or attributes:
        return None
    if get_config('meerschaum', 'connectors', type, label, warn=False):
        return None
    return (
        f"Connector '{type}:{label}' is not defined. Add it to the config "
        f"(`mrsm bootstrap connectors`), set `MRSM_{type.upper()}_{label.upper()}`, "
        "or install the plugin that provides it."
    )


class allow_protected:
    """
    Allow writes to protected connectors (`protected: true`) inside a `with` block.

    Every mutation the core makes through a protected connector (sync, clear, drop, delete,
    register, edit, `verify schema`, `SQLConnector.exec()` / `to_sql()`) is refused unless writes
    are allowed: by `--allow-protected` on the command line, by `MRSM_ALLOW_PROTECTED=1` in the
    environment, or inside this context manager. The allowance is process-wide while the block
    runs (other threads see it too); child processes need `MRSM_ALLOW_PROTECTED=1`.

    Examples
    --------
    >>> import meerschaum as mrsm
    >>> from meerschaum.connectors import allow_protected
    >>> pipe = mrsm.Pipe('plugin:noaa', 'weather', instance='sql:prod')
    >>> with allow_protected():
    ...     success, msg = pipe.sync(df)
    """

    def __enter__(self) -> 'allow_protected':
        from meerschaum import _core
        _core.allow_protected_enter()
        return self

    def __exit__(self, *exc: Any) -> None:
        from meerschaum import _core
        _core.allow_protected_exit()


def is_protected_value(value: Any) -> bool:
    """
    Whether a connector attribute value marks the connector protected
    (`True`, a non-zero number, or a string like `'true'`, `'1'`, `'yes'`).
    """
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in ('1', 'true', 'yes', 'on', 'y', 't')
    return False


def uri_marks_protected(uri: Any) -> bool:
    """
    Whether a connector URI carries `?protected=true` (any truthy value), which marks the
    connector protected, e.g. `MRSM_VALKEY_PROD='valkey://host:6379/0?protected=true'`.
    """
    if not isinstance(uri, str) or '?' not in uri:
        return False
    from meerschaum import _core
    return _core.uri_marks_protected(uri)


def protected_refusal(connector: Any, op: str, pipe: Any = None) -> Optional[str]:
    """
    The refusal message for a write `op` through `connector` when it is protected and writes
    are not allowed, else `None`. Meerschaum's own internal pipes (connector keys `mrsm`) are
    never refused.
    """
    if pipe is not None and str(getattr(pipe, 'connector_keys', '')) == 'mrsm':
        return None
    if not is_protected_value(getattr(connector, 'protected', False)):
        return None
    from meerschaum import _core
    if _core.protected_allowed():
        return None
    what = f"{op} {pipe}" if pipe is not None else op
    return _core.protected_refusal_message(what, str(connector))


def is_connected(keys: str, **kw) -> bool:
    """
    Check if the connector keys correspond to an active connection.
    If the connector has not been created, it will immediately return `False`.
    If the connector exists but cannot communicate with the source, return `False`.
    
    **NOTE:** Only works with instance connectors (`SQLConnectors` and `APIConnectors`).
    Keyword arguments are passed to `meerschaum.connectors.poll.retry_connect`.

    Parameters
    ----------
    keys:
        The keys to the connector (e.g. `'sql:main'`).
        
    Returns
    -------
    A `bool` corresponding to whether a successful connection may be made.

    """
    import warnings
    if ':' not in keys:
        warn(f"Invalid connector keys '{keys}'")

    try:
        typ, label = keys.split(':')
    except Exception:
        return False
    if typ not in instance_types:
        return False
    if label not in connectors.get(typ, {}):
        return False

    from meerschaum.connectors.parse import parse_instance_keys
    conn = parse_instance_keys(keys)
    try:
        with warnings.catch_warnings():
            warnings.filterwarnings('ignore')
            return conn.test_connection(**kw)
    except Exception:
        return False


def make_connector(cls, _is_executor: bool = False):
    """
    Register a class as a `Connector`.
    The `type` will be the lower case of the class name, without the suffix `connector`.

    Parameters
    ----------
    instance: bool, default False
        If `True`, make this connector type an instance connector.
        This requires implementing the various pipes functions and lots of testing.

    Examples
    --------
    >>> import meerschaum as mrsm
    >>> from meerschaum.connectors import make_connector, Connector
    >>> 
    >>> @make_connector
    >>> class FooConnector(Connector):
    ...     REQUIRED_ATTRIBUTES: list[str] = ['username', 'password']
    ... 
    >>> conn = mrsm.get_connector('foo:bar', username='dog', password='cat')
    >>> print(conn.username, conn.password)
    dog cat
    >>> 
    """
    import re
    from meerschaum.plugins import _get_parent_plugin
    suffix_regex = (
        r'connector$'
        if not _is_executor
        else r'executor$'
    )
    plugin_name = _get_parent_plugin(2)
    typ = re.sub(suffix_regex, '', cls.__name__.lower())
    with _locks['types']:
        types[typ] = cls
    with _locks['custom_types']:
        custom_types.add(typ)
    if plugin_name:
        with _locks['plugins_types']:
            if plugin_name not in plugins_types:
                plugins_types[plugin_name] = []
            plugins_types[plugin_name].append(typ)
    with _locks['connectors']:
        if typ not in connectors:
            connectors[typ] = {}
    if getattr(cls, 'IS_INSTANCE', False):
        with _locks['instance_types']:
            if typ not in instance_types:
                instance_types.append(typ)

    return cls


def load_plugin_connectors():
    """
    If a plugin makes use of the `make_connector` decorator,
    load its module.
    """
    import os
    from meerschaum.plugins import get_plugins, import_plugins
    to_import = []
    for plugin in get_plugins():
        if plugin is None:
            continue

        plugin_file = plugin.__file__
        if not plugin_file:
            continue

        files_to_scan = []
        plugin_dir = os.path.dirname(plugin_file)
        if os.path.basename(plugin_file) == '__init__.py':
            for root, _, files in os.walk(plugin_dir):
                for fname in files:
                    if fname.endswith('.py'):
                        files_to_scan.append(os.path.join(root, fname))
        else:
            files_to_scan.append(plugin_file)

        found = False
        for fpath in files_to_scan:
            try:
                with open(fpath, encoding='utf-8') as f:
                    text = f.read()
            except (OSError, UnicodeDecodeError):
                continue
            if 'make_connector' in text or 'Connector' in text:
                found = True
                break

        if found:
            to_import.append(plugin.name)

    if not to_import:
        return

    import_plugins(*to_import)


def unload_plugin_connectors(
    plugin_names: Optional[List[str]] = None,
    debug: bool = False,
) -> None:
    """
    Unload custom connectors added by plugins.
    """
    from meerschaum.plugins import get_plugins_names
    global custom_types, _known_custom_types, types, plugins_types, connectors, _loaded_plugin_connectors

    plugin_names = plugin_names or get_plugins_names()

    for plugin_name in plugin_names:
        plugin_types = plugins_types.get(plugin_name, [])
        for typ in plugin_types:
            _ = types.pop(typ, None)
            _ = connectors.pop(typ, None)
            if typ in instance_types:
                instance_types.remove(typ)

    custom_types.clear()
    custom_types.update(_known_custom_types)
    _loaded_plugin_connectors = False
    _unload_native_connector_types()


def get_connector_plugin(
    connector: Connector,
) -> Union[str, None, mrsm.Plugin]:
    """
    Determine the plugin for a connector.
    This is useful for handling virtual environments for custom instance connectors.

    Parameters
    ----------
    connector: Connector
        The connector which may require a virtual environment.

    Returns
    -------
    A Plugin, 'mrsm', or None.
    """
    if not hasattr(connector, 'type'):
        return None
    ### A native plugin has no virtual environment.
    if getattr(connector, 'IS_NATIVE', False):
        return None
    plugin_name = (
        connector.__module__.replace('plugins.', '').split('.')[0]
        if connector.type in custom_types else (
            connector.label
            if connector.type == 'plugin'
            else 'mrsm'
        )
    )
    plugin = mrsm.Plugin(plugin_name)
    return plugin if plugin.is_installed() else None


def _load_builtin_custom_connectors():
    """
    Import custom connectors decorated with `@make_connector` or `@make_executor`.
    """
    import meerschaum.jobs.systemd
    import meerschaum.connectors.valkey
    _known_custom_types.add('valkey')
    _known_custom_types.add('systemd')


def get_native_connector_types(refresh: bool = False) -> Dict[str, Dict[str, Any]]:
    """
    Return the connector types declared by native (Rust) plugins in the plugins directories,
    as `{type: {'plugin', 'is_instance', 'is_streaming', 'is_thread_safe', 'methods'}}`.
    Read once per process (like Python plugins' connector types) until
    `unload_plugin_connectors()` or `refresh=True`.
    """
    global _native_types, _native_types_refresh
    with _locks['native_types']:
        if _native_types is not None and not refresh:
            return _native_types
        from meerschaum import _core
        try:
            _native_types = {
                str(typ): dict(info)
                for typ, info in _core.native_connector_types(
                    refresh or _native_types_refresh
                ).items()
            }
        except Exception as e:
            from meerschaum.utils.debug import dprint
            dprint(f"Could not read the native plugins' connector types: {e}")
            _native_types = {}
        _native_types_refresh = False
        return _native_types


def _load_native_connector_type(typ: str) -> bool:
    """
    Register the native connector type `typ` (a `NativeConnector` class) if a native plugin
    declares it. Return whether `typ` is now a known type.
    """
    info = get_native_connector_types().get(typ, None)
    if not info:
        return False
    from meerschaum.connectors.native import make_native_connector_class
    cls = make_native_connector_class(typ, info)
    plugin_name = str(info.get('plugin', ''))
    with _locks['types']:
        if typ in types:
            return True
        types[typ] = cls
    with _locks['custom_types']:
        custom_types.add(typ)
    with _locks['plugins_types']:
        plugins_types.setdefault(plugin_name, []).append(typ)
    _native_type_plugins[typ] = plugin_name
    with _locks['connectors']:
        if typ not in connectors:
            connectors[typ] = {}
    if getattr(cls, 'IS_INSTANCE', False):
        with _locks['instance_types']:
            if typ not in instance_types:
                instance_types.append(typ)
    return True


def _unload_native_connector_types() -> None:
    """
    Forget the native connector types (re-read from the core on the next unknown type).
    """
    global _native_types, _native_types_refresh
    with _locks['native_types']:
        for typ, plugin_name in list(_native_type_plugins.items()):
            _ = types.pop(typ, None)
            _ = connectors.pop(typ, None)
            custom_types.discard(typ)
            if typ in instance_types:
                instance_types.remove(typ)
            plugin_types = plugins_types.get(plugin_name, [])
            if typ in plugin_types:
                plugin_types.remove(typ)
            _ = _native_type_plugins.pop(typ, None)
        _native_types = None
        _native_types_refresh = True
