#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The Data tab of a pipe's page: a chart of its rows over time above a table of them
(`pipe_rows.py`).

Rows are read through `pipe.get_data()` only, newest first and never more than `ROW_CAP`, and
aggregated here. What the browser asks for (`callbacks/pipe_data.py`) is checked against the
pipe's own columns first: `get_data()` ignores a column it does not know, so an unknown filter
would otherwise show every row. The view (columns, range, split, filters) is in the URL
(`VIEW_KEYS`), written by `assets/pipe_data.js`.
"""

from __future__ import annotations

import html as _html
import json
import math
from datetime import date, datetime, timedelta, timezone

import meerschaum as mrsm
from meerschaum.utils.typing import Any, Dict, List, Optional, Tuple
from meerschaum.utils.packages import import_html, import_dcc
from meerschaum.api import CHECK_UPDATE
from meerschaum.api.dash import ui

html, dcc = import_html(check_update=CHECK_UPDATE), import_dcc(check_update=CHECK_UPDATE)
import dash_bootstrap_components as dbc

#: The most rows one read asks for, whatever the browser sends.
ROW_CAP: int = 50_000
#: The most lines (or bar colors) of a chart; the splits with the most rows are kept.
MAX_SERIES: int = 8
#: How many of the newest rows choose the first range and split.
PROBE_ROWS: int = 500
#: The columns the table shows before any are chosen, and the most it draws at once.
DEFAULT_COLUMNS: int = 20
MAX_COLUMNS: int = 60
#: Bounds of the `params` filter the browser may send.
MAX_PARAMS_TEXT: int = 20_000
MAX_PARAMS_VALUES: int = 500
#: A chart's points per series: one for every so many pixels.
PIXELS_PER_POINT: Dict[str, int] = {'line': 8, 'bar': 24}

DAY: int = 86_400
#: The ranges, `(value, label, seconds)`, counted back from the newest row.
RANGES: Tuple[Tuple[str, str, Optional[int]], ...] = (
    ('hour', 'Last hour', 3600),
    ('day', 'Last day', DAY),
    ('week', 'Last week', 7 * DAY),
    ('month', 'Last month', 30 * DAY),
    ('year', 'Last year', 365 * DAY),
    ('all', 'All time', None),
    ('newest', f'Newest {ROW_CAP:,} rows', None),
    ('custom', 'Custom', None),
)
RANGE_SECONDS: Dict[str, Optional[int]] = {value: seconds for value, _, seconds in RANGES}
AGGREGATES: Tuple[Tuple[str, str], ...] = (
    ('avg', 'Average'), ('sum', 'Sum'), ('min', 'Minimum'), ('max', 'Maximum'), ('count', 'Count'),
)
CHART_KINDS: Tuple[Tuple[str, str], ...] = (('line', 'Line'), ('bar', 'Bars'))

#: The URL's parameters of the view (`assets/pipe_data.js` writes the same names).
VIEW_KEYS: Tuple[str, ...] = (
    'y', 'split', 'agg', 'chart', 'range', 'begin', 'end', 'params', 'columns', 'sort', 'page',
)

#: Bucket widths in seconds, then the calendar's.
_STEPS: Tuple[Any, ...] = (
    1, 5, 15, 30, 60, 300, 900, 1800, 3600, 3 * 3600, 6 * 3600, 12 * 3600, DAY, 7 * DAY,
    'month', 'quarter', 'year',
)
_CALENDAR_SECONDS: Dict[str, int] = {'month': 31 * DAY, 'quarter': 92 * DAY, 'year': 366 * DAY}
_EPOCH = datetime(1970, 1, 1)


# ------------------------------------------------------------------------------------------------
# The view: what the URL and the browser ask for
# ------------------------------------------------------------------------------------------------

def _texts(value: Any, most: Optional[int] = MAX_COLUMNS) -> List[str]:
    values = value if isinstance(value, (list, tuple)) else ([] if value in (None, '') else [value])
    return list(dict.fromkeys(str(item) for item in values if item not in (None, '')))[:most]


def view_from_query(query: Dict[str, List[str]]) -> Dict[str, Any]:
    """The view in a parsed query string (`parse_qs`); unusable values are left out."""
    first = lambda key: str((query.get(key) or [''])[0] or '')
    view: Dict[str, Any] = {
        key: _texts(query.get(key), None if key == 'columns' else MAX_COLUMNS)
        for key in ('y', 'columns') if query.get(key)
    }
    view.update({
        key: first(key) for key in ('split', 'agg', 'chart', 'range', 'begin', 'end', 'sort')
        if first(key)
    })
    if first('params'):
        try:
            params = json.loads(first('params'))
        except ValueError:
            params = None
        if isinstance(params, dict):
            view['params'] = params
    if first('page').isdigit():
        view['page'] = int(first('page')[:9])
    return view


def column_kind(dtype: Any) -> str:
    """`number`, `int`, `bool`, `datetime`, `json`, `bytes` or `text`."""
    from meerschaum.utils.dtypes import are_dtypes_equal, is_dtype_numeric
    dtype = str(dtype or '').lower()
    if dtype.startswith('bool'):
        return 'bool'
    if 'datetime' in dtype or 'timestamp' in dtype or dtype.startswith('date'):
        return 'datetime'
    for kind in ('json', 'bytes', 'geometry', 'geography', 'uuid'):
        if dtype.startswith(kind):
            return kind if kind in ('json', 'bytes') else 'text'
    try:
        if are_dtypes_equal(dtype, 'int'):
            return 'int'
        return 'number' if is_dtype_numeric(dtype) else 'text'
    except Exception:
        return 'text'


def read_facts(pipe: mrsm.Pipe) -> Dict[str, Any]:
    """
    The pipe's columns (`{name: kind}`), its datetime axis (`datetime`, `None` without one, and
    whether it counts `time`: a plain integer axis does not) and the columns that identify rows.
    """
    dtypes = pipe.get_dtypes(infer=True) or {}
    try:
        existing = list(pipe.get_columns_types() or {})
    except Exception:
        existing = []
    names = [str(name) for name in (existing or dtypes)]
    roles = {str(role): str(column) for role, column in (pipe.columns or {}).items() if column}
    axis = roles.get('datetime')
    columns = {name: column_kind(dtypes.get(name)) for name in names}
    scale = None
    if axis in columns and columns[axis] in ('int', 'number'):
        parameters = pipe.get_parameters(apply_symlinks=False) or {}
        if parameters.get('precision'):
            from meerschaum.utils.dtypes import (
                MRSM_PRECISION_UNITS_ALIASES, MRSM_PRECISION_UNITS_SCALARS,
            )
            unit = pipe.precision['unit']
            scale = MRSM_PRECISION_UNITS_SCALARS.get(MRSM_PRECISION_UNITS_ALIASES.get(unit, unit))
    axis = axis if axis in columns else None
    return {
        'columns': columns,
        'datetime': axis,
        'time': bool(axis) and (columns[axis] == 'datetime' or scale is not None),
        'scale': scale,
        'ids': [column for role, column in roles.items() if role != 'datetime' and column in columns],
    }


def numeric_columns(facts: Dict[str, Any]) -> List[str]:
    """The columns a chart may measure."""
    return [
        name for name, kind in facts['columns'].items()
        if kind in ('number', 'int') and name != facts['datetime']
    ]


def split_columns(facts: Dict[str, Any]) -> List[str]:
    """The columns a chart may be split by."""
    return [
        name for name, kind in facts['columns'].items()
        if kind in ('text', 'int', 'bool') and name != facts['datetime']
    ]


def check_params(facts: Dict[str, Any], params: Any) -> Dict[str, Any]:
    """
    The browser's `params` filter, checked: known columns, and values, lists of values or JSON
    objects within bounds. Raises `ValueError` saying what is wrong; nothing is dropped quietly
    (a filter left out would show rows it should hide).
    """
    if params in (None, '', {}):
        return {}
    if not isinstance(params, dict):
        raise ValueError('The filter must be a JSON object of columns and values.')
    try:
        text = json.dumps(params)
    except (TypeError, ValueError) as e:
        raise ValueError(f'The filter is not JSON: {e}')
    if len(text) > MAX_PARAMS_TEXT:
        raise ValueError('The filter is too long.')
    if any(word in text.lower() for word in ('drop ', '--', ';')):
        ### `build_where` matches nothing for these; say so instead of showing an empty table.
        raise ValueError('A filter value may not contain “--”, “;” or “drop ”.')
    scalar = (str, int, float, bool, type(None))
    out = {}
    for column, value in params.items():
        if column not in facts['columns']:
            raise ValueError(f'There is no column {column!r} to filter by.')
        values = value if isinstance(value, list) else [value]
        if len(values) > MAX_PARAMS_VALUES:
            raise ValueError(f'Too many values for {column!r}.')
        if not all(isinstance(item, scalar) for item in values) and not isinstance(value, dict):
            raise ValueError(f'The values of {column!r} must be text, numbers or null.')
        if isinstance(value, list) and not value:
            raise ValueError(f'Enter a value for {column!r}.')
        if facts['columns'][column] == 'bool':
            values = [_flag(item) for item in values]
            value = values if isinstance(value, list) else values[0]
        out[str(column)] = value
    return out


def _flag(value: Any) -> Any:
    """`true` and `false` as every database stores or reads them (`1`, `0`), negated or not."""
    text = str(value).strip().lower()
    negated, text = text.startswith('_'), text.lstrip('_')
    if text not in ('true', 'false'):
        return value
    flag = '1' if text == 'true' else '0'
    return ('_' if negated else '') + flag


def _chosen(
    facts: Dict[str, Any], names: Any, allowed: List[str], what: str, most: Optional[int] = MAX_COLUMNS,
) -> List[str]:
    chosen = _texts(names, most)
    unknown = [name for name in chosen if name not in allowed]
    if unknown:
        raise ValueError(f'{unknown[0]!r} is not {what} of this pipe.')
    return chosen


# ------------------------------------------------------------------------------------------------
# The time axis
# ------------------------------------------------------------------------------------------------

def axis_number(value: Any, facts: Dict[str, Any]) -> Optional[float]:
    """A value of the datetime axis as UTC seconds (or as itself on a plain integer axis)."""
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, str):
        text = value.strip()
        try:
            value = datetime.fromisoformat(text.replace('Z', '+00:00'))
        except ValueError:
            try:
                value = float(text)
            except ValueError:
                return None
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            value = value.astimezone(timezone.utc).replace(tzinfo=None)
        return (value - _EPOCH).total_seconds()
    if isinstance(value, date):
        return (datetime(value.year, value.month, value.day) - _EPOCH).total_seconds()
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    if not math.isfinite(number):
        return None
    return number / facts['scale'] if facts.get('scale') else number


def axis_point(number: float, facts: Dict[str, Any]) -> Any:
    """`axis_number()` as a chart's x: an ISO timestamp, or the integer."""
    if not facts['time']:
        return int(number) if float(number).is_integer() else number
    return (_EPOCH + timedelta(seconds=number)).isoformat(sep=' ')


def _axis_bound(number: Optional[float], facts: Dict[str, Any], up: bool = False) -> Any:
    """`axis_number()` as a `begin` or `end` of `get_data()` (`up`: past fractions of a second)."""
    if number is None:
        return None
    if not facts['time']:
        return math.ceil(number) if up else math.floor(number)
    if up:
        return (_EPOCH + timedelta(seconds=math.ceil(number))).replace(tzinfo=timezone.utc)
    return (_EPOCH + timedelta(seconds=number)).replace(tzinfo=timezone.utc)


def _typed_bound(text: Any, facts: Dict[str, Any], label: str) -> Optional[float]:
    text = str('' if text is None else text).strip()[:40]
    if not text:
        return None
    number = None
    if facts['time']:
        try:
            parsed = datetime.fromisoformat(text.replace('Z', '+00:00'))
            number = axis_number(parsed, {})
        except ValueError:
            pass
    elif text.lstrip('-').isdigit():
        number = float(text)
    if number is None:
        raise ValueError(f'{label} is not a {"time" if facts["time"] else "whole number"}: {text}')
    return number


def _newest(pipe: mrsm.Pipe, facts: Dict[str, Any], params: Dict[str, Any], newest: bool = True) -> Optional[float]:
    """The newest (or oldest) value of the axis among the rows the filter keeps."""
    return axis_number(pipe.get_sync_time(params=(params or None), newest=newest), facts)


def resolve_range(
    pipe: mrsm.Pipe,
    facts: Dict[str, Any],
    query: Dict[str, Any],
    params: Dict[str, Any],
) -> Tuple[Optional[float], Optional[float]]:
    """
    `(begin, end)` of the chosen range (`end` exclusive), as `axis_number()`s. A range is
    counted back from the newest row the filter keeps, not from now.
    """
    if not facts['datetime']:
        return None, None
    chosen = str(query.get('range') or 'all')
    if chosen not in RANGE_SECONDS:
        raise ValueError(f'Unknown range: {chosen[:40]}')
    if chosen == 'custom':
        begin = _typed_bound(query.get('begin'), facts, 'Begin')
        end = _typed_bound(query.get('end'), facts, 'End')
        if begin is not None and end is not None and begin >= end:
            raise ValueError('Begin must be before End.')
        return begin, end
    seconds = RANGE_SECONDS[chosen]
    if seconds is None or not facts['time']:
        return None, None
    newest = _newest(pipe, facts, params)
    return (None if newest is None else newest - seconds), None


def _step_seconds(step: Any) -> float:
    return _CALENDAR_SECONDS.get(step, step) if isinstance(step, str) else step


def choose_step(span: float, points: int, spacing: float = 0.0, time: bool = True) -> Any:
    """
    The narrowest bucket that draws at most `points` of them over `span`, and is no narrower
    than the rows' own `spacing`.
    """
    wanted = max(span / max(points, 1), spacing * 0.98)
    if not time:
        if wanted <= 1:
            return 1
        power = 10 ** math.floor(math.log10(wanted))
        return next(int(power * factor) for factor in (1, 2, 5, 10) if power * factor >= wanted)
    return next((step for step in _STEPS if _step_seconds(step) >= wanted), 'year')


def step_after(start: float, step: Any) -> float:
    """The start of the bucket after the one that starts at `start`."""
    return floor_to_step(start + _step_seconds(step), step) if isinstance(step, str) else start + step


def floor_to_step(number: float, step: Any) -> float:
    """The start of the bucket holding `number` (weeks start on Monday)."""
    if isinstance(step, str):
        moment = _EPOCH + timedelta(seconds=number)
        month = {'month': moment.month, 'quarter': 3 * ((moment.month - 1) // 3) + 1, 'year': 1}[step]
        return (datetime(moment.year, month, 1) - _EPOCH).total_seconds()
    ### 1970-01-05 was the first Monday.
    offset = 4 * DAY if step == 7 * DAY else 0
    return math.floor((number - offset) / step) * step + offset


# ------------------------------------------------------------------------------------------------
# The chart
# ------------------------------------------------------------------------------------------------

def _number(value: Any) -> Optional[float]:
    if value is None or isinstance(value, bool):
        return None if value is None else float(value)
    try:
        number = float(value)
    except (TypeError, ValueError):
        return None
    return number if math.isfinite(number) else None


def _split_label(value: Any) -> str:
    text = 'NULL' if value is None else str(value)
    return text if len(text) <= 40 else text[:39] + '…'


def read_chart(pipe: mrsm.Pipe, query: Dict[str, Any]) -> Dict[str, Any]:
    """
    The figure of a chart query (`y`, `split`, `agg`, `chart`, `range`, `begin`, `end`,
    `params`, `width`), the range it really draws (`from`, `to`) and whether the row cap cut the
    range chosen. Raises `ValueError` for a query this pipe cannot answer.
    """
    query = query if isinstance(query, dict) else {}
    facts = read_facts(pipe)
    axis = facts['datetime']
    if not axis:
        raise ValueError('This pipe has no datetime column to draw.')
    measures = _chosen(facts, query.get('y'), numeric_columns(facts), 'a numeric column')[:MAX_SERIES]
    split = (_chosen(facts, query.get('split'), split_columns(facts), 'a column to split by') or [None])[0]
    aggregate = query.get('agg') if query.get('agg') in dict(AGGREGATES) else 'avg'
    kind = query.get('chart') if query.get('chart') in dict(CHART_KINDS) else 'line'
    params = check_params(facts, query.get('params'))
    try:
        width = max(200, min(int(query.get('width') or 1200), 4000))
    except (TypeError, ValueError):
        width = 1200

    begin, end = resolve_range(pipe, facts, query, params)
    if begin is None:
        ### With a lower bound, rows without a time (which some databases sort first) stay out.
        begin = _newest(pipe, facts, params, newest=False)
    if begin is None:
        return {'figure': None, 'rows': 0, 'cut': False}
    docs = pipe.get_data(
        select_columns=list(dict.fromkeys([axis, *measures, *([split] if split else [])])),
        begin=_axis_bound(begin, facts),
        end=_axis_bound(end, facts, up=True),
        params=(params or None),
        order='desc',
        limit=ROW_CAP + 1,
        as_docs=True,
    ) or []
    cut = len(docs) > ROW_CAP
    rows = []
    for doc in docs[:ROW_CAP]:
        at = axis_number(doc.get(axis), facts)
        if at is not None:
            rows.append((at, doc))
    if not rows:
        return {'figure': None, 'rows': 0, 'cut': False}
    result = _aggregate(rows, measures, split, aggregate, kind, width, facts, cut)
    first, last = result['first'], result['last']
    figure = _figure(result, measures, split, aggregate, kind, width, facts)
    return {
        'figure': figure,
        'rows': len(rows),
        'cut': cut,
        'from': axis_point(first, facts),
        'to': axis_point(last, facts),
    }


def _aggregate(
    rows: List[Tuple[float, Dict[str, Any]]],
    measures: List[str],
    split: Optional[str],
    aggregate: str,
    kind: str,
    width: int,
    facts: Dict[str, Any],
    cut: bool,
) -> Dict[str, Any]:
    """`{series: {(measure, split value): [(x, y), ...]}, splits, total_splits, step, first, last}`."""
    counts: Dict[Any, int] = {}
    if split:
        for _, doc in rows:
            value = doc.get(split)
            value = value if isinstance(value, (str, int, float, bool, type(None))) else str(value)
            counts[value] = counts.get(value, 0) + 1
        most = max(1, MAX_SERIES // max(len(measures), 1))
        largest = sorted(counts, key=lambda value: (-counts[value], str(value)))[:most]
        ### By name, so a value keeps its color when another range changes the counts.
        splits = sorted(largest, key=lambda value: (value is None, str(value)))
    else:
        splits = [None]

    times = sorted({at for at, _ in rows})
    points = max(4, width // PIXELS_PER_POINT[kind])
    step = None
    if len(times) > points:
        gaps = sorted(later - earlier for earlier, later in zip(times, times[1:]))
        step = choose_step(times[-1] - times[0], points, gaps[len(gaps) // 2], time=facts['time'])
    first = times[0]
    if cut and step is not None and floor_to_step(first, step) < floor_to_step(times[-1], step):
        ### The cap stopped inside the oldest bucket: its sum or count would be short.
        oldest = floor_to_step(first, step)
        first = min(at for at in times if floor_to_step(at, step) > oldest)

    kept = set(splits)
    names = measures or [None]
    cells: Dict[Any, Dict[float, List[float]]] = {
        (measure, value): {} for measure in names for value in splits
    }
    starts: Dict[float, float] = {}
    for at, doc in rows:
        if at < first:
            continue
        value = None
        if split:
            value = doc.get(split)
            value = value if isinstance(value, (str, int, float, bool, type(None))) else str(value)
            if value not in kept:
                continue
        x = starts.get(at)
        if x is None:
            x = starts[at] = at if step is None else floor_to_step(at, step)
        for measure in names:
            number = 1.0 if measure is None else _number(doc.get(measure))
            if number is None:
                continue
            cell = cells[(measure, value)].get(x)
            if cell is None:
                cells[(measure, value)][x] = [1, number, number, number]
            else:
                cell[0] += 1
                cell[1] += number
                cell[2] = min(cell[2], number)
                cell[3] = max(cell[3], number)

    def _value(cell, measure):
        if measure is None or aggregate == 'count':
            return cell[0]
        return {'avg': cell[1] / cell[0], 'sum': cell[1], 'min': cell[2], 'max': cell[3]}[aggregate]

    return {
        'series': {
            key: [(x, _value(cell, key[0])) for x, cell in sorted(buckets.items())]
            for key, buckets in cells.items()
        },
        'splits': splits,
        'total_splits': len(counts),
        'step': step,
        'first': first,
        'last': times[-1],
    }


def _with_gaps(points: List[Tuple[float, float]]) -> List[Tuple[float, Optional[float]]]:
    """A line's points, broken where several buckets in a row have no rows."""
    if len(points) < 4:
        return list(points)
    steps = sorted(later[0] - earlier[0] for earlier, later in zip(points, points[1:]))
    longest = 6 * steps[len(steps) // 2]
    out: List[Tuple[float, Optional[float]]] = [points[0]]
    for earlier, later in zip(points, points[1:]):
        if later[0] - earlier[0] > longest:
            out.append(((earlier[0] + later[0]) / 2, None))
        out.append(later)
    return out


def _hover_format(values: List[float]) -> str:
    largest = max((abs(value) for value in values), default=0)
    if all(float(value).is_integer() for value in values):
        return ',.0f'
    return ',.2~f' if largest >= 100 else (',.4~f' if largest >= 1 else '.4~g')


def _figure(
    data: Dict[str, Any],
    measures: List[str],
    split: Optional[str],
    aggregate: str,
    kind: str,
    width: int,
    facts: Dict[str, Any],
) -> Dict[str, Any]:
    """
    The Plotly figure, in tokens (`mrsmTheme.figure`): one panel per measured column on a shared
    time axis (never two scales on one plot), a color per split value.
    """
    panels = measures or [None]
    gap = 0.12 if len(panels) > 1 else 0.0
    height = (1 - gap * (len(panels) - 1)) / len(panels)
    traces, annotations = [], []
    layout: Dict[str, Any] = {
        'margin': {'l': 8, 'r': 8, 't': 30, 'b': 8},
        'hovermode': 'x unified',
        'bargap': 0.15,
        'barmode': 'stack' if aggregate in ('sum', 'count') or not measures else 'group',
        'showlegend': bool(split),
        'legend': {
            'orientation': 'h', 'x': 0, 'y': 0, 'yref': 'container', 'yanchor': 'bottom', 'title': {'text': ''},
        },
        ### Dragging across the chart chooses a range (`assets/pipe_data.js`): of time only.
        'dragmode': 'zoom',
        'xaxis': {
            'anchor': 'y' if len(panels) == 1 else f'y{len(panels)}',
            'automargin': True,
            'showgrid': False,
            'tickangle': 0,
            'nticks': max(3, width // 130),
            **({'type': 'date'} if facts['time'] else {}),
        },
    }
    if split:
        shown, total = len(data['splits']), data['total_splits']
        layout['legend']['title']['text'] = _html.escape(split) + (f' ({shown} of {total:,})' if total > shown else '')
    for number, measure in enumerate(panels):
        suffix = '' if number == 0 else str(number + 1)
        top = 1 - number * (height + gap)
        layout['yaxis' + suffix] = {
            'domain': [max(0.0, top - height), top],
            'anchor': 'x',
            'automargin': True,
            'fixedrange': True,
            'nticks': 6 if len(panels) == 1 else 4,
            **({'rangemode': 'tozero'} if kind == 'bar' else {}),
        }
        label = 'Rows' if measure is None else f'{dict(AGGREGATES)[aggregate]} of {measure}'
        annotations.append({
            'text': _html.escape(label), 'showarrow': False, 'xref': 'paper', 'yref': 'paper',
            'x': 0, 'y': top, 'xanchor': 'left', 'yanchor': 'bottom', 'yshift': 6,
            'font': {'color': 'token:text', 'size': 13},
        })
        for index, value in enumerate(data['splits']):
            points = data['series'][(measure, value)]
            if not points:
                continue
            slot = index if split else number
            color = f'token:chart-{slot % 6 + 1}'
            drawn = _with_gaps(points) if kind == 'line' else points
            trace = {
                'x': [axis_point(x, facts) for x, _ in drawn],
                'y': [y for _, y in drawn],
                'name': _html.escape(_split_label(value) if split else label),
                'legendgroup': str(index),
                'showlegend': bool(split) and number == 0,
                'yaxis': 'y' + suffix,
                'hovertemplate': '%{y:' + _hover_format([y for _, y in points]) + '}',
            }
            if kind == 'bar':
                trace.update({'type': 'bar', 'marker': {
                    'color': color, **({'pattern': {'shape': '/'}} if slot >= 6 else {}),
                }})
                if data['step'] is not None:
                    ### Over the bucket it counts, not centered on its start: a drag across bars
                    ### chooses their rows.
                    beside = 1 if layout['barmode'] == 'stack' else len(data['splits'])
                    unit = 1000 if facts['time'] else 1
                    lengths = [(step_after(x, data['step']) - x) * unit for x, _ in points]
                    trace['width'] = [0.85 * length / beside for length in lengths]
                    trace['offset'] = [
                        length * (0.075 + 0.85 * (0 if beside == 1 else index) / beside) for length in lengths
                    ]
            else:
                trace.update({
                    'type': 'scatter',
                    'mode': 'lines+markers' if len(points) <= 40 else 'lines',
                    'line': {'color': color, 'width': 2, **({'dash': 'dash'} if slot >= 6 else {})},
                    'marker': {'size': 6},
                })
            traces.append(trace)
    layout['annotations'] = annotations
    if data['first'] == data['last']:
        ### One moment: Plotly would label the fractions of a second around it.
        layout['xaxis']['tickvals'] = [axis_point(data['first'], facts)]
    return {'data': traces, 'layout': layout}


# ------------------------------------------------------------------------------------------------
# The tab
# ------------------------------------------------------------------------------------------------

def first_view(pipe: mrsm.Pipe, facts: Dict[str, Any], view: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """
    The view to open with: the URL's (`view`), and where it says nothing, one that shows
    something: the first measured column, split by the pipe's own id when it has a few values,
    over the shortest range that holds the newest `PROBE_ROWS` rows (all of a small pipe).
    """
    asked = dict(view or {})
    known = facts['columns']
    numeric = numeric_columns(facts)
    if _texts(asked.get('columns')) == ['*'] and '*' not in known:
        asked['columns'] = list(known)
    out: Dict[str, Any] = {
        'columns': [name for name in _texts(asked.get('columns'), None) if name in known] or list(known)[:DEFAULT_COLUMNS],
        'sort': asked['sort'] if str(asked.get('sort') or '').lstrip('-') in known else '',
        'page': asked.get('page') or 1,
        'params': asked['params'] if isinstance(asked.get('params'), dict) else {},
        'agg': asked['agg'] if asked.get('agg') in dict(AGGREGATES) else 'avg',
        'chart': asked['chart'] if asked.get('chart') in dict(CHART_KINDS) else ('line' if numeric else 'bar'),
        **{key: str('' if asked.get(key) is None else asked[key])[:40] for key in ('begin', 'end')},
        'range': asked['range'] if asked.get('range') in RANGE_SECONDS else '',
    }
    chosen = [name for name in _texts(asked.get('y')) if name in numeric]
    measured = [name for name in numeric if name not in facts['ids']]
    out['y'] = chosen if 'y' in asked else measured[:1]
    out['split'] = asked['split'] if asked.get('split') in split_columns(facts) else None
    if not facts['datetime'] or (out['range'] and view):
        out['range'] = out['range'] or 'all'
        return out

    identity = next((name for name in facts['ids'] if name in split_columns(facts)), None)
    try:
        docs = pipe.get_data(
            select_columns=list(dict.fromkeys([facts['datetime'], *([identity] if identity else [])])),
            begin=_axis_bound(_newest(pipe, facts, {}, newest=False), facts),
            order='desc', limit=PROBE_ROWS, as_docs=True,
        ) or []
    except Exception:
        ### The chart and the table read next and say what is wrong.
        docs = []
    times = [at for at in (axis_number(doc.get(facts['datetime']), facts) for doc in docs) if at is not None]
    span = (max(times) - min(times)) if times else 0
    out['range'] = 'all'
    if len(docs) >= PROBE_ROWS and facts['time']:
        out['range'] = next(
            (value for value, _, seconds in RANGES if seconds is not None and seconds >= span), 'all',
        )
    if not view and identity:
        values = {str(doc.get(identity)) for doc in docs}
        if 2 <= len(values) <= MAX_SERIES:
            out['split'] = identity
    return out


def _menu(label: str, children: List[Any], **kwargs: Any) -> Any:
    """A button that opens a panel (`<details>`: the keyboard works without a callback)."""
    return html.Details(
        [html.Summary(label, className='btn btn-sm btn-secondary'), html.Div(children, className='pipe-data-panel')],
        className='pipe-data-menu', **kwargs,
    )


def _labelled(label: str, component: Any, class_name: str = '') -> Any:
    ### `html.Label` around its control names it for a screen reader; the control shows its value.
    return html.Label(
        [html.Span(label, className='visually-hidden'), component],
        className=('pipe-data-control ' + class_name).strip(),
    )


def _select(id: str, options: Any, value: Any) -> Any:
    return dbc.Select(
        id=id, size='sm', value=value,
        options=[{'label': label, 'value': option} for option, label in options],
    )


def _filter_menu(facts: Dict[str, Any]) -> Any:
    names = list(facts['columns'])
    return _menu('Filter', [
        _labelled('Column', _select('pipe-data-filter-column', [(name, name) for name in names], names[0])),
        _labelled('Operator', _select('pipe-data-filter-op', (
            ('is', 'is'), ('not', 'is not'), ('in', 'is any of'), ('nin', 'is none of'),
            ('null', 'is NULL'), ('nnull', 'is not NULL'),
        ), 'is')),
        _labelled('Value', dbc.Input(id='pipe-data-filter-value', size='sm', placeholder='Value', autocomplete='off')),
        dbc.Button('Add filter', id='pipe-data-filter-add', size='sm', color='secondary', n_clicks=0),
        html.Details([
            html.Summary('JSON'),
            _labelled('Filter as JSON', dcc.Textarea(
                id='pipe-data-params-text', value='{}', className='form-control', spellCheck=False)),
            dbc.Button('Apply', id='pipe-data-params-apply', size='sm', color='secondary', n_clicks=0),
        ], className='pipe-data-json'),
        html.Div(id='pipe-data-filter-error', className='text-danger', role='alert'),
    ], id='pipe-data-filter-menu')


def range_options(shown: Optional[str] = None, time: bool = True) -> List[Tuple[str, str]]:
    """The ranges offered; the row cap's is offered once it applies (`shown`)."""
    return [
        (value, label) for value, label, seconds in RANGES
        if (value != 'newest' or shown == 'newest') and (time or seconds is None)
    ]


def build_tab(
    pipe: mrsm.Pipe,
    view: Optional[Dict[str, Any]] = None,
    download: bool = False,
    footer: Any = None,
) -> Any:
    """
    The tab's controls, filled in from `view`; the chart and the rows load by callback. `download`
    offers the rows as a CSV.
    """
    facts = read_facts(pipe)
    if not facts['columns'] or not pipe.exists():
        return html.Div([ui.empty_state('No rows yet', id='pipe-data-empty'), footer], id='pipe-data')
    view = first_view(pipe, facts, view)
    has_chart, time = facts['datetime'] is not None, facts['time']
    typed = 'datetime-local' if time else 'number'
    bounds = html.Div([
        _labelled('Begin (UTC)' if time else 'Begin', dbc.Input(
            id='pipe-data-begin', type=typed, size='sm', value=view['begin'], debounce=True, step=1)),
        html.Span('–', **{'aria-hidden': 'true'}),
        _labelled('End (UTC)' if time else 'End', dbc.Input(
            id='pipe-data-end', type=typed, size='sm', value=view['end'], debounce=True, step=1)),
    ], id='pipe-data-custom', className='pipe-data-custom', hidden=(view['range'] != 'custom'))
    scope = ([
        _labelled('Range', _select('pipe-data-range', range_options(view['range'], time), view['range'])),
        bounds,
        html.Span(id='pipe-data-drawn', className='pipe-data-drawn', role='status'),
    ] if has_chart else []) + [
        _filter_menu(facts),
        html.Div(id='pipe-data-chips', className='pipe-data-chips'),
    ]
    dropdown = lambda id, names, value, placeholder, **kw: dcc.Dropdown(
        id=id, options=[{'label': name, 'value': name} for name in names], value=value,
        placeholder=placeholder, **kw,
    )
    chart = html.Section([
        html.Div([
            _labelled('Aggregate', _select('pipe-data-agg', AGGREGATES, view['agg'])),
            _labelled('Columns to draw', dropdown(
                'pipe-data-y', numeric_columns(facts), view['y'], 'Rows', multi=True), 'pipe-data-wide'),
            _labelled('Split by', dropdown(
                'pipe-data-split', split_columns(facts), view['split'], 'Split by', clearable=True), 'pipe-data-wide'),
            html.Div([
                dbc.Button('Zoom out', id='pipe-data-zoom-out', size='sm', color='secondary', n_clicks=0,
                           style={'display': 'none'}),
                dbc.RadioItems(
                    id='pipe-data-kind', value=view['chart'], inline=True,
                    options=[{'label': label, 'value': value} for value, label in CHART_KINDS],
                    class_name='pipe-data-kind btn-group', input_class_name='btn-check',
                    label_class_name='btn btn-sm btn-outline-secondary',
                ),
            ], className='pipe-data-chart-actions'),
        ], className='pipe-data-controls'),
        html.Div(id='pipe-data-chart-alert'),
        dcc.Loading(
            ### `responsive` fills its parent, which has the height (`data-panels`).
            html.Div(dcc.Graph(
                id='pipe-data-graph', responsive=True,
                figure={'data': [], 'layout': {'xaxis': {'visible': False}, 'yaxis': {'visible': False},
                                               'paper_bgcolor': 'transparent', 'plot_bgcolor': 'transparent'}},
                config={'displayModeBar': False, 'displaylogo': False, 'doubleClick': False, 'showTips': False},
            ), className='pipe-data-graph'),
            type='dot', delay_show=400, target_components={'pipe-data-chart-result': 'data'},
            overlay_style={'visibility': 'visible', 'opacity': 0.5},
        ),
    ], className='mrsm-panel pipe-data-chart', id='pipe-data-chart',
        **{'data-panels': str(max(1, len(view['y'])))}) if has_chart else None
    if not has_chart:
        ### What the chart's callbacks write to, for a pipe with nothing to draw over.
        chart = html.Div([html.Div(id=id) for id in (
            'pipe-data-custom', 'pipe-data-drawn', 'pipe-data-chart', 'pipe-data-graph', 'pipe-data-chart-alert',
            'pipe-data-zoom-out',
        )], hidden=True)
    names = list(facts['columns'])
    chooser = _menu('Columns', [dbc.Checklist(
        id='pipe-data-columns', value=view['columns'],
        options=[{'label': name, 'value': name} for name in names],
    )], id='pipe-data-columns-menu')
    rows = ui.section('Rows', [
        dcc.Loading(
            html.Div(
                dcc.Markdown('', id='pipe-data-table', dangerously_allow_html=True),
                className='mrsm-table-frame pipe-data-frame', tabIndex=0, role='region',
                **{'aria-label': 'Rows'},
            ),
            type='dot', delay_show=400, target_components={'pipe-data-table': 'children'},
            overlay_style={'visibility': 'visible', 'opacity': 0.5},
        ),
        html.Div(id='pipe-data-table-alert'),
        html.Div(id='pipe-data-download-alert'),
        html.Div([
            html.Span(id='pipe-data-summary', className='pipe-data-summary', role='status'),
            dbc.Button('Previous', id='pipe-data-previous', size='sm', color='secondary', disabled=True, n_clicks=0),
            dbc.Button('Next', id='pipe-data-next', size='sm', color='secondary', disabled=True, n_clicks=0),
        ], className='pipe-data-pager'),
    ], actions=[chooser, *([
        dbc.Button('Download CSV', id='pipe-data-download', size='sm', color='secondary', n_clicks=0),
        dcc.Download(id='pipe-data-csv'),
    ] if download else [])], className='pipe-data-table-section')
    return html.Div([
        dcc.Store(id='pipe-data-params', data=view['params']),
        dcc.Store(id='pipe-data-sort', data=view['sort']),
        dcc.Store(id='pipe-data-page', data=view['page']),
        dcc.Store(id='pipe-data-chart-query', data=None),
        dcc.Store(id='pipe-data-table-query', data=None),
        dcc.Store(id='pipe-data-chart-result', data=None),
        ui.filters(*scope, className='pipe-data-scope'),
        chart,
        rows,
        footer,
    ], id='pipe-data')
