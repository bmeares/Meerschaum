"""Parse and transform dictionaries, sequences and inclusion or exclusion parameters."""

from __future__ import annotations

import functools

from typing import TYPE_CHECKING

from meerschaum.utils.typing import Any, Dict, List, Optional, Tuple, Union

if TYPE_CHECKING:
    import collections


def string_to_dict(params_string: str) -> Dict[str, Any]:
    """
    Parse a string into a dictionary.

    If the string begins with '{', parse as JSON. Otherwise use simple parsing.

    Parameters
    ----------
    params_string: str
        The string to be parsed.

    Returns
    -------
    The parsed dictionary.

    Examples
    --------
    >>> string_to_dict("a:1,b:2")
    {'a': 1, 'b': 2}
    >>> string_to_dict('{"a": 1, "b": 2}')
    {'a': 1, 'b': 2}

    """
    if not params_string:
        return {}

    import json

    ### Kind of a weird edge case.
    ### In the generated compose file, there is some weird escaping happening,
    ### so the string to be parsed starts and ends with a single quote.
    if (
        isinstance(params_string, str)
        and len(params_string) > 4
        and params_string[1] == "{"
        and params_string[-2] == "}"
    ):
        return json.loads(params_string[1:-1])

    if str(params_string).startswith('{'):
        return json.loads(params_string)

    import ast
    params_dict = {}

    items = []
    bracket_level = 0
    brace_level = 0
    current_item = ''
    in_quotes = False
    quote_char = ''

    i = 0
    while i < len(params_string):
        char = params_string[i]

        if in_quotes:
            if char == quote_char and (i == 0 or params_string[i-1] != '\\'):
                in_quotes = False
        else:
            if char in ('"', "'"):
                in_quotes = True
                quote_char = char
            elif char == '[':
                bracket_level += 1
            elif char == ']':
                bracket_level -= 1
            elif char == '{':
                brace_level += 1
            elif char == '}':
                brace_level -= 1
            elif char == ',' and bracket_level == 0 and brace_level == 0:
                items.append(current_item)
                current_item = ''
                i += 1
                continue

        current_item += char
        i += 1

    if current_item:
        items.append(current_item)

    for param in items:
        param = param.strip()
        if not param:
            continue

        _keys = param.split(":", maxsplit=1)
        if len(_keys) != 2:
            continue

        keys = _keys[:-1]
        try:
            val = ast.literal_eval(_keys[-1])
        except Exception:
            val = str(_keys[-1])

        c = params_dict
        for _k in keys[:-1]:
            try:
                k = ast.literal_eval(_k)
            except Exception:
                k = str(_k)
            if k not in c:
                c[k] = {}
            c = c[k]

        c[keys[-1]] = val

    return params_dict


def to_simple_dict(doc: Dict[str, Any]) -> str:
    """
    Serialize a document dictionary in simple-dict format.
    """
    import json
    import ast
    from meerschaum.utils.dtypes import json_serialize_value

    def serialize_value(value):
        if isinstance(value, str):
            try:
                evaluated = ast.literal_eval(value)
                if not isinstance(evaluated, str):
                    return json.dumps(value, separators=(',', ':'), default=json_serialize_value)
                return value
            except (ValueError, SyntaxError, TypeError, MemoryError):
                return value

        return json.dumps(value, separators=(',', ':'), default=json_serialize_value)

    return ','.join(f"{key}:{serialize_value(val)}" for key, val in doc.items())


def parse_config_substitution(
    value: str,
    leading_key: str = 'MRSM',
    begin_key: str = '{',
    end_key: str = '}',
    delimeter: str = ':',
) -> List[Any]:
    """
    Parse Meerschaum substitution syntax
    E.g. MRSM{value1:value2} => ['value1', 'value2']
    NOTE: Not currently used. See `search_and_substitute_config` in `meerschaum.config._read_yaml`.
    """
    if not value.beginswith(leading_key):
        return value

    return leading_key[len(leading_key):][len():-1].split(delimeter)


def iterate_chunks(iterable, chunksize: int, fillvalue: Optional[Any] = None):
    """
    Iterate over a list in chunks.
    https://stackoverflow.com/questions/434287/what-is-the-most-pythonic-way-to-iterate-over-a-list-in-chunks

    Parameters
    ----------
    iterable: Iterable[Any]
        The iterable to iterate over in chunks.

    chunksize: int
        The size of chunks to iterate with.

    fillvalue: Optional[Any], default None
        If the chunks do not evenly divide into the iterable, pad the end with this value.

    Returns
    -------
    A generator of tuples of size `chunksize`.

    """
    from itertools import zip_longest
    args = [iter(iterable)] * chunksize
    return zip_longest(*args, fillvalue=fillvalue)

def sorted_dict(d: Dict[Any, Any]) -> Dict[Any, Any]:
    """
    Sort a dictionary's values and return a new dictionary.

    Parameters
    ----------
    d: Dict[Any, Any]
        The dictionary to be sorted.

    Returns
    -------
    A sorted dictionary.

    Examples
    --------
    >>> sorted_dict({'b': 1, 'a': 2})
    {'b': 1, 'a': 2}
    >>> sorted_dict({'b': 2, 'a': 1})
    {'a': 1, 'b': 2}

    """
    try:
        return {key: value for key, value in sorted(d.items(), key=lambda item: item[1])}
    except Exception:
        return d


def get_val_from_dict_path(d: Dict[Any, Any], path: Tuple[Any, ...]) -> Any:
    """
    Get a value from a dictionary with a tuple of keys.

    Parameters
    ----------
    d: Dict[Any, Any]
        The dictionary to search.

    path: Tuple[Any, ...]
        The path of keys to traverse.

    Returns
    -------
    The value from the end of the path.
    """
    return functools.reduce(lambda di, key: di[key], path, d)


def set_val_in_dict_path(d: Dict[Any, Any], path: Tuple[Any, ...], val: Any) -> None:
    """
    Set a value in a dictionary with a tuple of keys.

    Parameters
    ----------
    d: Dict[Any, Any]
        The dictionary to search.

    path: Tuple[Any, ...]
        The path of keys to traverse.

    val: Any
        The value to set at the end of the path.
    """
    get_val_from_dict_path(d, path[:-1])[path[-1]] = val


def replace_password(d: Dict[str, Any], replace_with: str = '*') -> Dict[str, Any]:
    """
    Recursively replace passwords in a dictionary.

    Parameters
    ----------
    d: Dict[str, Any]
        The dictionary to search through.

    replace_with: str, default '*'
        The string to replace each character of the password with.

    Returns
    -------
    Another dictionary where values to the keys `'password'`
    are replaced with `replace_with` (`'*'`).

    Examples
    --------
    >>> replace_password({'a': 1})
    {'a': 1}
    >>> replace_password({'password': '123'})
    {'password': '***'}
    >>> replace_password({'nested': {'password': '123'}})
    {'nested': {'password': '***'}}
    >>> replace_password({'password': '123'}, replace_with='!')
    {'password': '!!!'}

    """
    import copy
    _d = copy.deepcopy(d)
    for k, v in d.items():
        if isinstance(v, dict):
            _d[k] = replace_password(v)
        elif 'password' in str(k).lower():
            _d[k] = ''.join([replace_with for char in str(v)])
        elif str(k).lower() == 'uri':
            from meerschaum.connectors.sql import SQLConnector
            try:
                uri_params = SQLConnector.parse_uri(v)
            except Exception:
                uri_params = None
            if not uri_params:
                continue
            if not 'username' in uri_params or not 'password' in uri_params:
                continue
            _d[k] = v.replace(
                uri_params['username'] + ':' + uri_params['password'],
                uri_params['username'] + ':' + ''.join(
                    [replace_with for char in str(uri_params['password'])]
                )
            )
    return _d


def dict_from_od(od: collections.OrderedDict) -> Dict[Any, Any]:
    """
    Convert an ordered dict to a dict.
    Does not mutate the original OrderedDict.
    """
    from collections import OrderedDict
    _d = dict(od)
    for k, v in od.items():
        if isinstance(v, OrderedDict) or (
            issubclass(type(v), OrderedDict)
        ):
            _d[k] = dict_from_od(v)
    return _d


def separate_negation_values(
    vals: Union[List[str], Tuple[str]],
    negation_prefix: Optional[str] = None,
) -> Tuple[List[str], List[str]]:
    """
    Separate the negated values from the positive ones.
    Return two lists: positive and negative values.

    Parameters
    ----------
    vals: Union[List[str], Tuple[str]]
        A list of strings to parse.

    negation_prefix: Optional[str], default None
        Include values that start with this string in the second list.
        If `None`, use the system default (`_`).
    """
    if negation_prefix is None:
        from meerschaum._internal.static import STATIC_CONFIG
        negation_prefix = STATIC_CONFIG['system']['fetch_pipes_keys']['negation_prefix']
    _in_vals, _ex_vals = [], []
    for v in vals:
        if str(v).startswith(negation_prefix):
            _ex_vals.append(str(v)[len(negation_prefix):])
        else:
            _in_vals.append(v)

    return _in_vals, _ex_vals


def get_in_ex_params(params: Optional[Dict[str, Any]]) -> Dict[str, Tuple[List[Any], List[Any]]]:
    """
    Translate a params dictionary into lists of include- and exclude-values.

    Parameters
    ----------
    params: Optional[Dict[str, Any]]
        A params query dictionary.

    Returns
    -------
    A dictionary mapping keys to a tuple of lists for include and exclude values.

    Examples
    --------
    >>> get_in_ex_params({'a': ['b', 'c', '_d', 'e', '_f']})
    {'a': (['b', 'c', 'e'], ['d', 'f'])}
    """
    if not params:
        return {}
    return {
        col: separate_negation_values(
            (
                val
                if isinstance(val, (list, tuple, set)) or hasattr(val, 'astype')
                else [val]
            )
        )
        for col, val in params.items()
    }


def flatten_list(list_: List[Any]) -> List[Any]:
    """
    Recursively flatten a list.
    """
    for item in list_:
        if isinstance(item, list):
            yield from flatten_list(item)
        else:
            yield item
