#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8
"""System and terminal utilities, legacy SDK entry points and exports for utility functions."""

from __future__ import annotations

import os
import sys
import pathlib
from datetime import datetime

from meerschaum.utils.typing import (
    Union,
    Any,
    Optional,
    List,
    Dict,
    Tuple,
    TYPE_CHECKING,
)
from ._arguments import (
    add_method_to_class, filter_arguments, filter_keywords, filter_positionals, async_wrap,
    parse_arguments_str, parametrized,
)
from ._collections import (
    string_to_dict, to_simple_dict, parse_config_substitution, iterate_chunks, sorted_dict,
    get_val_from_dict_path, set_val_in_dict_path, replace_password, dict_from_od,
    separate_negation_values, get_in_ex_params, flatten_list,
)
from ._text import (
    _TIMESPAN_UNITS, is_int,
    string_width, remove_ansi, items_str, _format_timespan, interval_str,
    truncate_string_sections, truncate_text_for_display, to_snake_case,
)
from ._files import (
    _pyinstaller_traverse_dir, get_last_n_lines, tail, make_symlink, is_symlink,
    safely_extract_tar, get_directory_size,
)

if TYPE_CHECKING:
    import collections

__pdoc__: Dict[str, bool] = {
    'to_pandas_dtype': False,
    'filter_unseen_df': False,
    'add_missing_cols_to_df': False,
    'parse_df_datetimes': False,
    'df_from_literal': False,
    'get_json_cols': False,
    'get_unhashable_cols': False,
    'enforce_dtypes': False,
    'get_datetime_bound_from_df': False,
    'df_is_chunk_generator': False,
    'choices_docstring': False,
    '_get_subaction_names': False,
    'is_pipe_registered': False,
    'replace_pipes_in_dict': False,
    'round_time': False,
}


def generate_password(length: int = 12) -> str:
    """
    Generate a secure password of given length.

    Parameters
    ----------
    length: int, default 12
        The length of the password.

    Returns
    -------
    A random password string.
    """
    import secrets
    import string
    return ''.join((secrets.choice(string.ascii_letters + string.digits) for i in range(length)))


def is_uuid(s: str) -> bool:
    """
    Check if a string is a valid UUID.

    Parameters
    ----------
    s: str
        The string to be checked.

    Returns
    -------
    A bool indicating whether the string is a valid UUID.
    """
    import uuid
    try:
        uuid.UUID(str(s))
        return True
    except Exception:
        return False


def edit_file(
    path: Union[pathlib.Path, str],
    default_editor: str = 'pyvim',
    debug: bool = False
) -> bool:
    """
    Open a file for editing.

    Attempt to launch the user's defined `$EDITOR`, otherwise use `pyvim`.

    Parameters
    ----------
    path: Union[pathlib.Path, str]
        The path to the file to be edited.

    default_editor: str, default 'pyvim'
        If `$EDITOR` is not set, use this instead.
        If `pyvim` is not installed, it will install it from PyPI.

    debug: bool, default False
        Verbosity toggle.

    Returns
    -------
    A bool indicating the file was successfully edited.
    """
    from subprocess import call
    from meerschaum.utils.debug import dprint
    from meerschaum.utils.packages import run_python_package, attempt_import, package_venv
    try:
        EDITOR = os.environ.get('EDITOR', default_editor)
        if debug:
            dprint(f"Opening file '{path}' with editor '{EDITOR}'...")
        from meerschaum.config.environment import get_child_env
        rc = call([EDITOR, path], env=get_child_env())
    except Exception as e: ### can't open with default editors
        if debug:
            dprint(str(e))
            dprint('Failed to open file with system editor. Falling back to pyvim...')
        pyvim = attempt_import('pyvim', lazy=False)
        rc = run_python_package('pyvim', [path], venv=package_venv(pyvim), debug=debug)
    return rc == 0


def get_cols_lines(default_cols: int = 100, default_lines: int = 120) -> Tuple[int, int]:
    """
    Determine the columns and lines in the terminal.
    If they cannot be determined, return the default values (100 columns and 120 lines).

    Parameters
    ----------
    default_cols: int, default 100
        If the columns cannot be determined, return this value.

    default_lines: int, default 120
        If the lines cannot be determined, return this value.

    Returns
    -------
    A tuple if integers for the columns and lines.
    """
    try:
        size = os.get_terminal_size()
        _cols, _lines = size.columns, size.lines
    except Exception:
        _cols, _lines = (
            int(os.environ.get('COLUMNS', str(default_cols))),
            int(os.environ.get('LINES', str(default_lines))),
        )
    return _cols, _lines


def timed_input(
    seconds: int = 10,
    timeout_message: str = "",
    prompt: str = "",
    icon: bool = False,
    **kw
) -> Union[str, None]:
    """
    Accept user input only for a brief period of time.

    Parameters
    ----------
    seconds: int, default 10
        The number of seconds to wait.

    timeout_message: str, default ''
        The message to print after the window has elapsed.

    prompt: str, default ''
        The prompt to print during the window.

    icon: bool, default False
        If `True`, print the configured input icon.


    Returns
    -------
    The input string entered by the user.

    """
    import signal, time

    class TimeoutExpired(Exception):
        """Raise this exception when the timeout is reached."""

    def alarm_handler(signum, frame):
        raise TimeoutExpired

    # set signal handler
    signal.signal(signal.SIGALRM, alarm_handler)
    signal.alarm(seconds) # produce SIGALRM in `timeout` seconds

    try:
        return input(prompt)
    except TimeoutExpired:
        return None
    except (EOFError, RuntimeError):
        try:
            print(prompt)
            time.sleep(seconds)
        except TimeoutExpired:
            return None
    finally:
        signal.alarm(0) # cancel alarm


def enforce_gevent_monkey_patch():
    """
    Check if gevent monkey patching is enabled, and if not, then apply patching.
    """
    from meerschaum.utils.packages import attempt_import
    import socket
    gevent, gevent_socket, gevent_monkey = attempt_import(
        'gevent', 'gevent.socket', 'gevent.monkey'
    )
    if not socket.socket is gevent_socket.socket:
        gevent_monkey.patch_all()

def is_valid_email(email: str) -> Union['re.Match', None]:
    """
    Check whether a string is a valid email.

    Parameters
    ----------
    email: str
        The string to be examined.

    Returns
    -------
    None if a string is not in email format, otherwise a `re.Match` object, which is truthy.

    Examples
    --------
    >>> is_valid_email('foo')
    >>> is_valid_email('foo@foo.com')
    <re.Match object; span=(0, 11), match='foo@foo.com'>

    """
    import re
    regex = r'^[a-z0-9]+[\._]?[a-z0-9]+[@]\w+[.]\w{2,3}$'
    return re.search(regex, email)


def get_connector_labels(
    *types: str,
    search_term: str = '',
    ignore_exact_match = True,
    _additional_options: Optional[List[str]] = None,
) -> List[str]:
    """
    Read connector labels from the configuration dictionary.

    Parameters
    ----------
    *types: str
        The connector types.
        If none are provided, use the defined types (`'sql'` and `'api'`) and `'plugin'`.

    search_term: str, default ''
        A filter on the connectors' labels.

    ignore_exact_match: bool, default True
        If `True`, skip a connector if the search_term is an exact match.

    Returns
    -------
    A list of the keys of defined connectors.

    """
    from meerschaum.config import get_config
    connectors = get_config('meerschaum', 'connectors')

    _types = list(types)
    if len(_types) == 0:
        _types = list(connectors.keys()) + ['plugin']

    conns = []
    for t in _types:
        if t == 'plugin':
            from meerschaum.plugins import get_data_plugins
            conns += [
                f'{t}:' + plugin.module.__name__.split('.')[-1]
                for plugin in get_data_plugins()
            ]
            continue
        conns += [ f'{t}:{label}' for label in connectors.get(t, {}) if label != 'default' ]

    if _additional_options:
        conns += _additional_options

    possibilities = [
        c
        for c in conns
        if c.startswith(search_term)
            and c != (
                search_term if ignore_exact_match else ''
            )
    ]
    return sorted(possibilities)


def wget(
    url: str,
    dest: Optional[Union[str, 'pathlib.Path']] = None,
    headers: Optional[Dict[str, Any]] = None,
    color: bool = True,
    debug: bool = False,
    **kw: Any
) -> 'pathlib.Path':
    """
    Mimic `wget` with `requests`.

    Parameters
    ----------
    url: str
        The URL to the resource to be downloaded.

    dest: Optional[Union[str, pathlib.Path]], default None
        The destination path of the downloaded file.
        If `None`, save to the current directory.

    color: bool, default True
        If `debug` is `True`, print color output.

    debug: bool, default False
        Verbosity toggle.

    Returns
    -------
    The path to the downloaded file.

    """
    from meerschaum.utils.warnings import warn, error
    from meerschaum.utils.debug import dprint
    import re, urllib.request
    if headers is None:
        headers = {}
    request = urllib.request.Request(url, headers=headers)
    if not color:
        dprint = print
    if debug:
        dprint(f"Downloading from '{url}'...")
    try:
        response = urllib.request.urlopen(request)
    except Exception as e:
        import ssl
        ssl._create_default_https_context = ssl._create_unverified_context
        try:
            response = urllib.request.urlopen(request)
        except Exception as _e:
            print(_e)
            response = None
    if response is None or response.code != 200:
        error_msg = f"Failed to download from '{url}'."
        if color:
            error(error_msg)
        else:
            print(error_msg)
            import sys
            sys.exit(1)

    d = response.headers.get('content-disposition', None)
    fname = (
        re.findall("filename=(.+)", d)[0].strip('"') if d is not None
        else url.split('/')[-1]
    )

    if dest is None:
        dest = pathlib.Path(os.path.join(os.getcwd(), fname))
    elif isinstance(dest, str):
        dest = pathlib.Path(dest)

    with open(dest, 'wb') as f:
        f.write(response.fp.read())

    if debug:
        dprint(f"Downloaded file '{dest}'.")

    return dest


def debug_trace(browser: bool = True):
    """
    Open a web-based debugger to trace the execution of the program.

    This is an alias import for `meerschaum.utils.debug.debug_trace`.
    """
    from meerschaum.utils.debug import trace
    trace(browser=browser)


def is_docker_available() -> bool:
    """Check if we can connect to the Docker engine."""
    import subprocess
    from meerschaum.config.environment import get_child_env
    try:
        has_docker = subprocess.call(
            ['docker', 'ps'], stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
            env=get_child_env()
        ) == 0
    except Exception:
        has_docker = False
    return has_docker


def is_android() -> bool:
    """Return `True` if the current platform is Android."""
    import sys
    return hasattr(sys, 'getandroidapilevel')


def is_bcp_available() -> bool:
    """Check if the MSSQL `bcp` utility is installed."""
    import subprocess
    from meerschaum.config.environment import get_child_env

    try:
        has_bcp = subprocess.call(
            ['bcp', '-v'], stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT,
            env=get_child_env()
        ) == 0
    except Exception:
        has_bcp = False
    return has_bcp


def is_systemd_available() -> bool:
    """Check if running on systemd."""
    return os.path.isdir('/run/systemd/system')


def is_tmux_available() -> bool:
    """
    Check if `tmux` is installed.
    """
    import subprocess
    from meerschaum.config.environment import get_child_env
    try:
        has_tmux = subprocess.call(
            ['tmux', '-V'],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.STDOUT,
            env=get_child_env()
        ) == 0
    except FileNotFoundError:
        has_tmux = False
    except Exception:
        has_tmux = False
    return has_tmux

##################
# Legacy imports #
##################

def choose_subaction(*args, **kwargs) -> Any:
    """
    Placeholder function to prevent breaking legacy behavior.
    See `meerschaum.actions.choose_subaction`.
    """
    from meerschaum.actions import choose_subaction as _choose_subactions
    return _choose_subactions(*args, **kwargs)


def print_options(*args, **kwargs) -> None:
    """
    Placeholder function to prevent breaking legacy behavior.
    See `meerschaum.utils.formatting.print_options`.
    """
    from meerschaum.utils.formatting import print_options as _print_options
    return _print_options(*args, **kwargs)


def to_pandas_dtype(*args, **kwargs) -> Any:
    """
    Placeholder function to prevent breaking legacy behavior.
    See `meerschaum.utils.dtypes.to_pandas_dtype`.
    """
    from meerschaum.utils.dtypes import to_pandas_dtype as _to_pandas_dtype
    return _to_pandas_dtype(*args, **kwargs)


def filter_unseen_df(*args, **kwargs) -> Any:
    """
    Placeholder function to prevent breaking legacy behavior.
    See `meerschaum.utils.dataframe.filter_unseen_df`.
    """
    from meerschaum.utils.dataframe import filter_unseen_df as real_function
    return real_function(*args, **kwargs)


def add_missing_cols_to_df(*args, **kwargs) -> Any:
    """
    Placeholder function to prevent breaking legacy behavior.
    See `meerschaum.utils.dataframe.add_missing_cols_to_df`.
    """
    from meerschaum.utils.dataframe import add_missing_cols_to_df as real_function
    return real_function(*args, **kwargs)


def parse_df_datetimes(*args, **kwargs) -> Any:
    """
    Placeholder function to prevent breaking legacy behavior.
    See `meerschaum.utils.dataframe.parse_df_datetimes`.
    """
    from meerschaum.utils.dataframe import parse_df_datetimes as real_function
    return real_function(*args, **kwargs)


def df_from_literal(*args, **kwargs) -> Any:
    """
    Placeholder function to prevent breaking legacy behavior.
    See `meerschaum.utils.dataframe.df_from_literal`.
    """
    from meerschaum.utils.dataframe import df_from_literal as real_function
    return real_function(*args, **kwargs)


def get_json_cols(*args, **kwargs) -> Any:
    """
    Placeholder function to prevent breaking legacy behavior.
    See `meerschaum.utils.dataframe.get_json_cols`.
    """
    from meerschaum.utils.dataframe import get_json_cols as real_function
    return real_function(*args, **kwargs)


def get_unhashable_cols(*args, **kwargs) -> Any:
    """
    Placeholder function to prevent breaking legacy behavior.
    See `meerschaum.utils.dataframe.get_unhashable_cols`.
    """
    from meerschaum.utils.dataframe import get_unhashable_cols as real_function
    return real_function(*args, **kwargs)


def enforce_dtypes(*args, **kwargs) -> Any:
    """
    Placeholder function to prevent breaking legacy behavior.
    See `meerschaum.utils.dataframe.enforce_dtypes`.
    """
    from meerschaum.utils.dataframe import enforce_dtypes as real_function
    return real_function(*args, **kwargs)


def get_datetime_bound_from_df(*args, **kwargs) -> Any:
    """
    Placeholder function to prevent breaking legacy behavior.
    See `meerschaum.utils.dataframe.get_datetime_bound_from_df`.
    """
    from meerschaum.utils.dataframe import get_datetime_bound_from_df as real_function
    return real_function(*args, **kwargs)


def df_is_chunk_generator(*args, **kwargs) -> Any:
    """
    Placeholder function to prevent breaking legacy behavior.
    See `meerschaum.utils.dataframe.df_is_chunk_generator`.
    """
    from meerschaum.utils.dataframe import df_is_chunk_generator as real_function
    return real_function(*args, **kwargs)


def choices_docstring(*args, **kwargs) -> Any:
    """
    Placeholder function to prevent breaking legacy behavior.
    See `meerschaum.actions.choices_docstring`.
    """
    from meerschaum.actions import choices_docstring as real_function
    return real_function(*args, **kwargs)


def _get_subaction_names(*args, **kwargs) -> Any:
    """
    Placeholder function to prevent breaking legacy behavior.
    See `meerschaum.actions._get_subaction_names`.
    """
    from meerschaum.actions import _get_subaction_names as real_function
    return real_function(*args, **kwargs)


def json_serialize_datetime(dt: datetime) -> Union[str, None]:
    """
    Serialize a datetime object into JSON (ISO format string).

    Examples
    --------
    >>> import json
    >>> from datetime import datetime
    >>> json.dumps({'a': datetime(2022, 1, 1)}, default=json_serialize_datetime)
    '{"a": "2022-01-01T00:00:00Z"}'

    """
    from meerschaum.utils.dtypes import serialize_datetime
    return serialize_datetime(dt)


def replace_pipes_in_dict(*args, **kwargs):
    """
    Placeholder function to prevent breaking legacy behavior.
    See `meerschaum.utils.pipes.replace_pipes_in_dict`.
    """
    from meerschaum.utils.pipes import replace_pipes_in_dict
    return replace_pipes_in_dict(*args, **kwargs)


def is_pipe_registered(*args, **kwargs):
    """
    Placeholder function to prevent breaking legacy behavior.
    See `meerschaum.utils.pipes.is_pipe_registered`.
    """
    from meerschaum.utils.pipes import is_pipe_registered
    return is_pipe_registered(*args, **kwargs)


def round_time(*args, **kwargs):
    """
    Placeholder function to prevent breaking legacy behavior.
    See `meerschaum.utils.dtypes.round_time`.
    """
    from meerschaum.utils.dtypes import round_time
    return round_time(*args, **kwargs)


def flatten_pipes_dict(*args, **kwargs):
    """
    Placeholder function to prevent breaking legacy behavior.
    See `meerschaum.utils.pipes.flatten_pipes_dict`.
    """
    from meerschaum.utils.pipes import flatten_pipes_dict
    return flatten_pipes_dict(*args, **kwargs)


_current_module = sys.modules[__name__]
__all__ = (
    'add_method_to_class', 'generate_password', 'is_int', 'is_uuid', 'string_to_dict',
    'to_simple_dict', 'parse_config_substitution', 'edit_file', 'get_cols_lines',
    'iterate_chunks', 'sorted_dict', 'timed_input', 'enforce_gevent_monkey_patch',
    'is_valid_email', 'string_width', 'get_val_from_dict_path', 'set_val_in_dict_path',
    'replace_password', 'filter_arguments', 'filter_keywords', 'filter_positionals',
    'dict_from_od', 'remove_ansi', 'get_connector_labels', 'wget', 'async_wrap', 'debug_trace',
    'items_str', 'interval_str', 'is_docker_available', 'is_android', 'is_bcp_available',
    'is_systemd_available', 'is_tmux_available', 'get_last_n_lines', 'tail',
    'truncate_string_sections', 'truncate_text_for_display', 'separate_negation_values',
    'get_in_ex_params', 'flatten_list', 'parse_arguments_str', 'make_symlink', 'is_symlink',
    'parametrized', 'safely_extract_tar', 'to_snake_case', 'get_directory_size',
    'choose_subaction', 'print_options', 'json_serialize_datetime', 'flatten_pipes_dict',
)
