"""Measure, shorten and format text, lists and time intervals."""

from __future__ import annotations

from datetime import timedelta

from meerschaum.utils.typing import Any, List, Union


def is_int(s: str) -> bool:
    """
    Check if string is an int.

    Parameters
    ----------
    s: str
        The string to be checked.

    Returns
    -------
    A bool indicating whether the string was able to be cast to an integer.

    """
    try:
        return float(s).is_integer()
    except Exception:
        return False


def string_width(string: str, widest: bool = True) -> int:
    """
    Calculate the width of a string, either by its widest or last line.

    Parameters
    ----------
    string: str:
        The string to be examined.

    widest: bool, default True
        No longer used because `widest` is always assumed to be true.

    Returns
    -------
    An integer for the text's visual width.

    Examples
    --------
    >>> string_width('a')
    1
    >>> string_width('a\\nbc\\nd')
    2

    """
    def _widest():
        words = string.split('\n')
        max_length = 0
        for w in words:
            length = len(w)
            if length > max_length:
                max_length = length
        return max_length

    return _widest()


def remove_ansi(s: str) -> str:
    """
    Remove ANSI escape characters from a string.

    Parameters
    ----------
    s: str:
        The string to be cleaned.

    Returns
    -------
    A string with the ANSI characters removed.

    Examples
    --------
    >>> remove_ansi("\x1b[1;31mHello, World!\x1b[0m")
    'Hello, World!'

    """
    import re
    return re.compile(r'\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])').sub('', s)


def items_str(
    items: List[Any],
    quotes: bool = True,
    quote_str: str = "'",
    commas: bool = True,
    comma_str: str = ',',
    and_: bool = True,
    and_str: str = 'and',
    oxford_comma: bool = True,
    spaces: bool = True,
    space_str = ' ',
) -> str:
    """
    Return a formatted string if list items separated by commas.

    Parameters
    ----------
    items: [List[Any]]
        The items to be printed as an English list.

    quotes: bool, default True
        If `True`, wrap items in quotes.

    quote_str: str, default "'"
        If `quotes` is `True`, prepend and append each item with this string.

    and_: bool, default True
        If `True`, include the word 'and' before the final item in the list.

    and_str: str, default 'and'
        If `and_` is True, insert this string where 'and' normally would in and English list.

    oxford_comma: bool, default True
        If `True`, include the Oxford Comma (comma before the final 'and').
        Only applies when `and_` is `True`.

    spaces: bool, default True
        If `True`, separate items with `space_str`

    space_str: str, default ' '
        If `spaces` is `True`, separate items with this string.

    Returns
    -------
    A string of the items as an English list.

    Examples
    --------
    >>> items_str([1,2,3])
    "'1', '2', and '3'"
    >>> items_str([1,2,3], quotes=False)
    '1, 2, and 3'
    >>> items_str([1,2,3], and_=False)
    "'1', '2', '3'"
    >>> items_str([1,2,3], spaces=False, and_=False)
    "'1','2','3'"
    >>> items_str([1,2,3], oxford_comma=False)
    "'1', '2' and '3'"
    >>> items_str([1,2,3], quote_str=":")
    ':1:, :2:, and :3:'
    >>> items_str([1,2,3], and_str="or")
    "'1', '2', or '3'"
    >>> items_str([1,2,3], space_str="_")
    "'1',_'2',_and_'3'"

    """
    if not items:
        return ''

    q = quote_str if quotes else ''
    s = space_str if spaces else ''
    a = and_str if and_ else ''
    c = comma_str if commas else ''

    if len(items) == 1:
        return q + str(list(items)[0]) + q

    if len(items) == 2:
        return q + str(list(items)[0]) + q + s + a + s + q + str(list(items)[1]) + q

    sep = q + c + s + q
    output = q + sep.join(str(i) for i in items[:-1]) + q
    if oxford_comma:
        output += c
    output += s + a + (s if and_ else '') + q + str(items[-1]) + q
    return output


_TIMESPAN_UNITS = (
    (1, 'second', 'seconds'),
    (60, 'minute', 'minutes'),
    (60 * 60, 'hour', 'hours'),
    (60 * 60 * 24, 'day', 'days'),
    (60 * 60 * 24 * 7, 'week', 'weeks'),
    (60 * 60 * 24 * 7 * 52, 'year', 'years'),
)


def _format_timespan(num_seconds: Union[int, float], max_units: int = 3) -> str:
    """
    Format a number of seconds as English text (`1 year, 2 days and 3 hours`): the output of
    `humanfriendly.format_timespan()` (10.0) without the package, which is not a dependency.
    """
    import re
    import decimal

    def _number(count: Any) -> str:
        text = '%.2f' % float(count)
        text = re.sub('0+$', '', text)
        return re.sub(r'\.$', '', text)

    def _unit(count: Any, singular: str, plural: str) -> str:
        return f"{count} {singular if float(count) == 1.0 else plural}"

    if num_seconds < 60:
        return _unit(_number(num_seconds), 'second', 'seconds')

    remaining = decimal.Decimal(str(num_seconds))
    result = []
    for divider, singular, plural in reversed(_TIMESPAN_UNITS):
        divider = decimal.Decimal(str(divider))
        count = remaining / divider
        remaining %= divider
        count = int(count) if divider != 1 else _number(count)
        if count not in (0, '0'):
            result.append(_unit(count, singular, plural))
    if len(result) == 1:
        return result[0]
    result = result[:max_units]
    if len(result) > 1:
        return ', '.join(result[:-1]) + ' and ' + result[-1]
    return result[0] if result else ''


def interval_str(delta: Union[timedelta, int], round_unit: bool = False) -> str:
    """
    Return a human-readable string for a `timedelta` (or `int` minutes).

    Parameters
    ----------
    delta: Union[timedelta, int]
        The interval to print. If `delta` is an integer, assume it corresponds to minutes.

    round_unit: bool, default False
        If `True`, round the output to a single unit.

    Returns
    -------
    A formatted string, fit for human eyes.
    """
    from meerschaum.utils.packages import attempt_import
    if is_int(str(delta)) and not round_unit:
        return str(delta)

    delta_seconds = (
        delta.total_seconds()
        if hasattr(delta, 'total_seconds')
        else (delta * 60)
    )

    is_negative = delta_seconds < 0
    delta_seconds = abs(delta_seconds)
    replace_units = {}

    if round_unit:
        if delta_seconds < 1:
            delta_seconds = round(delta_seconds, 2)
        elif delta_seconds < 60:
            delta_seconds = int(delta_seconds)
        elif delta_seconds < 3600:
            delta_seconds = int(delta_seconds / 60) * 60
        elif delta_seconds < 86400:
            delta_seconds = int(delta_seconds / 3600) * 3600
        elif delta_seconds < (86400 * 7):
            delta_seconds = int(delta_seconds / 86400) * 86400
        elif delta_seconds < (86400 * 7 * 4):
            delta_seconds = int(delta_seconds / (86400 * 7)) * (86400 * 7)
        elif delta_seconds < (86400 * 7 * 4 * 13):
            delta_seconds = int(delta_seconds / (86400 * 7 * 4)) * (86400 * 7)
            replace_units['weeks'] = 'months'
        else:
            delta_seconds = int(delta_seconds / (86400 * 364)) * (86400 * 364)

    delta_str = _format_timespan(delta_seconds)
    if ',' in delta_str and round_unit:
        delta_str = delta_str.split(',')[0]
    elif ' and ' in delta_str and round_unit:
        delta_str = delta_str.split(' and ')[0]

    for parsed_unit, replacement_unit in replace_units.items():
        delta_str = delta_str.replace(parsed_unit, replacement_unit)

    return delta_str + (' ago' if is_negative else '')


def truncate_string_sections(item: str, delimeter: str = '_', max_len: int = 128) -> str:
    """
    Remove characters from each section of a string until the length is within the limit.

    Parameters
    ----------
    item: str
        The item name to be truncated.

    delimeter: str, default '_'
        Split `item` by this string into several sections.

    max_len: int, default 128
        The max acceptable length of the truncated version of `item`.

    Returns
    -------
    The truncated string.

    Examples
    --------
    >>> truncate_string_sections('abc_def_ghi', max_len=10)
    'ab_de_gh'

    """
    if len(item) < max_len:
        return item

    def _shorten(s: str) -> str:
        return s[:-1] if len(s) > 1 else s

    sections = list(enumerate(item.split(delimeter)))
    sorted_sections = sorted(sections, key=lambda x: (-1 * len(x[1])))
    available_chars = max_len - len(sections)

    _sections = [(i, s) for i, s in sorted_sections]
    _sections_len = sum([len(s) for i, s in _sections])
    _old_sections_len = _sections_len
    while _sections_len > available_chars:
        _sections = [(i, _shorten(s)) for i, s in _sections]
        _old_sections_len = _sections_len
        _sections_len = sum([len(s) for i, s in _sections])
        if _old_sections_len == _sections_len:
            raise Exception(f"String could not be truncated: '{item}'")

    new_sections = sorted(_sections, key=lambda x: x[0])
    return delimeter.join([s for i, s in new_sections])


def truncate_text_for_display(
    text: str,
    max_length: int = 50,
    suffix: str = '…',
) -> str:
    """
    Truncate a potentially long string for display purposes.

    Parameters
    ----------
    text: str
        The string to be truncated.

    max_length: int, default 60
        The maximum length of `text` before truncation.

    suffix: str, default '…'
        The string to append to the length of `text` to indicate truncation.

    Returns
    -------
    A string of length `max_length` or less.
    """
    text_length = len(text)
    if text_length <= max_length:
        return text

    suffix_length = len(suffix)

    truncated_text = text[:max_length - suffix_length]
    return truncated_text + suffix


def to_snake_case(name: str) -> str:
    """
    Return the given string in snake-case-style.

    Parameters
    ----------
    name: str
        The input text to convert to snake case.

    Returns
    -------
    A snake-case version of `name`.

    Examples
    --------
    >>> to_snake_case("HelloWorld!")
    'hello_world'
    >>> to_snake_case("This has spaces in it.")
    'this_has_spaces_in_it'
    >>> to_snake_case("already_in_snake_case")
    'already_in_snake_case'
    """
    import re
    name = re.sub(r'(.)([A-Z][a-z]+)', r'\1_\2', name)
    name = re.sub(r'([a-z0-9])([A-Z])', r'\1_\2', name)
    name = re.sub(r'[^\w\s]', '', name)
    name = re.sub(r'\s+', '_', name)
    return name.lower()
