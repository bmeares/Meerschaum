#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
A pipe page's Data tab, Lineage and Definition, in process on the sandbox's SQLite instance:

- a chart and a page of rows answer only a viewer who may see the (registered) pipe;
- a filter, column or sort the pipe does not have is refused, never ignored, and a value is never SQL;
- no read passes the row cap, and a range it cuts is reported as the range drawn;
- Download CSV holds every row of the view shown, checked and capped as it is, and says what a cap cut;
- Lineage names only the pipes the viewer may see and is bounded; Definition hides when empty.

`tests/console/test_pipe_data_tab.py` drives the tab in Chromium.
"""

from tests.api_host._helpers import SIGN_IN, AS_VIEWER, run_python, extract_json


SEED = '''
import json
from datetime import datetime, timedelta, timezone
from dash._callback_context import context_value
from dash._utils import AttributeDict
from dash.exceptions import PreventUpdate
import meerschaum as mrsm
from meerschaum.api import get_api_connector
conn = get_api_connector()
START = datetime(2026, 1, 1, tzinfo=timezone.utc)

def make(mk, rows=0, ck='pdt', **params):
    """A pipe of `rows` rows 17 minutes apart, over three statuses."""
    pipe = mrsm.Pipe(ck, mk, instance=conn, parameters={'columns': {'datetime': 'ts', 'id': 'device'}, **params})
    assert pipe.register()[0]
    if rows:
        success, message = pipe.sync([
            {'ts': START + timedelta(minutes=17 * i), 'device': i % 3, 'value': float(i),
             'status': ('paid', "o'hare", 'void')[i % 3]}
            for i in range(rows)
        ])
        assert success, message
    return mrsm.Pipe(ck, mk, instance=conn)

def refused(function, *args):
    try:
        function(*args)
    except ValueError as e:
        return str(e)
    except PreventUpdate:
        return 'PreventUpdate'
    return None
'''


def test_rows_are_the_newest_and_never_pass_the_cap(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
from meerschaum.api.dash import _table_format, pipe_data, pipe_rows
from meerschaum.api.dash.pipes import get_backtrack_text
pipe = make('orders', 600)
limits, read = [], mrsm.Pipe.get_data
def spy(self, *args, **kwargs):
    limits.append(kwargs.get('limit'))
    return read(self, *args, **kwargs)
mrsm.Pipe.get_data = spy
out = {}
table = pipe_rows.read_table(pipe, {})
out['first'] = [doc['value'] for doc in table['docs'][:3]]
out['page'] = [len(table['docs']), table['more'], pipe_rows.summary_text(table, 600)]
last = pipe_rows.read_table(pipe, {'page': 12})
out['last'] = [last['docs'][-1]['value'], last['more'], pipe_rows.summary_text(last)]
### The rows are 17 minutes apart: a read of the last few minutes would hold one.
out['recent'] = len(json.loads(get_backtrack_text(pipe)))
out['recent_table'] = str(_table_format.build_recent_data_table(pipe, limit=10)).count('Tr(')

facts = pipe_data.read_facts(pipe)
view = pipe_data.first_view(pipe, facts)
out['view'] = {key: view[key] for key in ('y', 'split', 'range', 'agg', 'chart')}
chart = pipe_data.read_chart(pipe, {**view, 'width': 1200})
out['chart'] = [chart['rows'], chart['cut'], len(chart['figure']['data']), chart['to']]
day = pipe_data.read_chart(pipe, {'y': ['value'], 'range': 'day', 'width': 1200})
### The range counts back from the newest row, not from now.
out['day'] = [day['rows'], day['from'], day['to']]
totals = pipe_data.read_chart(pipe, {'y': [], 'split': 'status', 'chart': 'bar', 'range': 'all', 'width': 400})
out['bars'] = {trace['name']: sum(trace['y']) for trace in totals['figure']['data']}

pipe_data.ROW_CAP = pipe_rows.ROW_CAP = 100
limits.clear()
cut = pipe_data.read_chart(pipe, {'y': ['value'], 'range': 'all', 'width': 1200, 'limit': 10**9})
out['cut'] = [cut['rows'], cut['cut'], cut['from'], cut['to']]
by_value = pipe_rows.read_table(pipe, {'sort': 'value', 'limit': 10**9})
out['sorted'] = [by_value['docs'][0]['value'], pipe_rows.summary_text(by_value)]
far = pipe_rows.read_table(pipe, {'page': 10**6})
out['far'] = [far['page'], far['more'], pipe_rows.summary_text(far, 600)]
### The newest 100 rows from their oldest, as the chart shows them.
oldest = pipe_rows.read_table(pipe, {'range': 'newest', 'sort': 'ts'})
out['window'] = [oldest['docs'][0]['value'], oldest['docs'][-1]['value'], oldest['more'], pipe_rows.summary_text(oldest)]
### A cap that is not a multiple of the page: its last page holds the rest.
pipe_rows.ROW_CAP = 133
rest = pipe_rows.read_table(pipe, {'page': 3})
before = pipe_rows.read_table(pipe, {'page': 2})
out['rest'] = [before['more'], rest['page'], len(rest['docs']), rest['docs'][-1]['value'], rest['more'], rest['capped']]
pipe_rows.ROW_CAP = 100
out['limits'] = max(limits[:limits.index(134)])
print('JSON:' + json.dumps(out, default=str))
'''))
    assert out['first'] == [599.0, 598.0, 597.0]
    assert out['page'] == [50, True, '1–50 of 600']
    assert out['last'] == [0.0, False, '551–600 of 600']
    assert out['recent'] > 1 and out['recent_table'] >= 10
    assert out['view'] == {'y': ['value'], 'split': 'device', 'range': 'week', 'agg': 'avg', 'chart': 'line'}
    assert out['chart'][:3] == [593, False, 3] and out['chart'][3].startswith('2026-01-08 01:43')
    assert out['day'][0] == 85 and out['day'][2].startswith('2026-01-08 01:43')
    assert out['bars'] == {'paid': 200, 'o&#x27;hare': 200, 'void': 200}
    ### The newest 100 rows, and the range they really cover.
    assert out['cut'][:2] == [100, True]
    assert out['cut'][2].startswith('2026-01-06 21:') and out['cut'][3].startswith('2026-01-08 01:43')
    assert out['sorted'] == [500.0, '1–50 of the newest 100']
    assert out['far'] == [2, False, '51–100 of 600']
    assert out['window'] == [500.0, 549.0, True, '1–50 of the newest 100']
    assert out['rest'] == [True, 3, 33, 467.0, False, True]
    assert out['limits'] == 101


def test_unknown_columns_and_sql_in_values_are_refused_or_match_nothing(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
from meerschaum.api.dash import pipe_data, pipe_rows
pipe = make('filters', 30, dtypes={'value': 'float64', 'status': 'string'})
total = lambda params: pipe_rows.read_table(pipe, {'params': params})['total']
out = {
    'paid': total({'status': 'paid'}), 'not': total({'status': '_paid'}),
    'any': total({'status': ['paid', 'void']}), 'null': total({'status': None}),
    'quote': total({'status': "o'hare"}),
    'injected': [total(params) for params in (
        {'status': "x' OR '1'='1"}, {'status': "x' OR 1=1 /*"}, {'status': ["x') OR ('1'='1"]},
        {'status': "_paid' OR '1'='1"},
    )],
}
### `get_data()` ignores a column it does not know: these would show every row.
out['refused'] = {name: [refused(read, pipe, query) for read in (pipe_rows.read_table, pipe_data.read_chart)]
                  for name, query in {
    'column': {'params': {'nope': 1}},
    'quoted column': {'params': {'"status" = 1 OR 1': 1}},
    'statement': {'params': {'status': 'x; DROP TABLE pipes'}},
    'comment': {'params': {'status': 'x --'}},
    'list': {'params': ['status']},
    'empty': {'params': {'status': []}},
    'nested': {'params': {'status': [['paid']]}},
    'long': {'params': {'status': ['x'] * 501}},
    'range': {'range': 'forever'},
    'begin': {'range': 'custom', 'begin': '2026-01-01; DROP TABLE pipes'},
    'order': {'range': 'custom', 'begin': '2026-02-01', 'end': '2026-01-01'},
}.items()}
out['table'] = [refused(pipe_rows.read_table, pipe, query) for query in (
    {'columns': ['status', 'value) FROM users']}, {'sort': 'nope'}, {'sort': '-ts DESC'},
)]
out['chart'] = [refused(pipe_data.read_chart, pipe, query) for query in (
    {'y': ['status']}, {'y': ['nope']}, {'split': 'nope'}, {'split': 'value'},
)]
out['kept'] = pipe.get_rowcount()
print('JSON:' + json.dumps(out, default=str))
'''))
    assert (out['paid'], out['not'], out['any'], out['null'], out['quote']) == (10, 20, 20, 0, 10)
    ### The last one is "not the text `paid' OR '1'='1`": every row has another status.
    assert out['injected'] == [0, 0, 0, 30]
    for name, answers in out['refused'].items():
        assert all(answers), (name, answers)
    assert all(out['table']) and all(out['chart']), out
    assert out['kept'] == 30


def test_only_a_viewer_who_may_see_the_pipe_reads_its_rows(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SIGN_IN + SEED + '''
from meerschaum.api.dash import build_dash_app
build_dash_app()
from meerschaum.api.dash import pipe_detail
from meerschaum.api.dash.callbacks import pipe_data as callbacks, pipe_detail as page_callbacks
context_value.set(AttributeDict(**{'triggered_inputs': []}))
sessions = {
    'admin': sign_in('pdt-admin', user_type='admin'),
    'member': sign_in('pdt-member', teams={'pdt': 'member'}),
    'other': sign_in('pdt-other', teams={'pdt2': 'member'}),
    'no_pipes': sign_in('pdt-none', role='viewer', permissions=['jobs:read']),
    'nobody': None,
}
private = make('private', 20, access={'team': 'pdt'})
### Keys that name the private pipe's table, without its access rules.
alias = mrsm.Pipe('pdt', 'alias', instance=conn, target=private.target)
def answers(pipe, session):
    meta, out = pipe_detail.meta_of(pipe), []
    for read, query in ((callbacks.load_pipe_data_chart, {'y': ['value'], 'range': 'all'}),
                        (callbacks.load_pipe_data_table, {'range': 'all'}),
                        (callbacks.load_pipe_data_table, {'params': {'nope': 1}}),
                        (lambda *args: callbacks.download_pipe_data(1, *args), {'range': 'all'}),
                        (lambda *args: callbacks.download_pipe_data(1, *args), {'params': {'nope': 1}}),
                        (callbacks.load_pipe_run, 'no-such-run')):
        try:
            out.append(any(text in str(read(query, meta, session)) for text in ('paid', 'figure', 'not available')))
        except PreventUpdate:
            out.append(None)
    return out
def definition(session):
    try:
        return callbacks.show_definition_tab(pipe_detail.meta_of(private), False, 'overview', session)
    except PreventUpdate:
        return None
hidden = {who: page_callbacks.render_pipe_detail_tab('data', False, 0, pipe_detail.meta_of(private), session)
          for who, session in sessions.items() if who in ('member', 'other')}
### The address names a run: only one with this pipe opens on its page.
from meerschaum.api.dash import engine
meta = pipe_detail.meta_of(private)
ref = '|'.join([str(conn), 'pdt', 'private', 'None'])
def opened(*refs):
    engine.get_run_detail = lambda *args, **kwargs: {
        'summary': {'run_id': 'r1', 'status': 'succeeded'}, 'nodes': [{'pipe_ref': name} for name in refs], 'bars': []}
    return 'not available' not in str(callbacks.load_pipe_run('r1', meta, sessions['admin']))
read_run = engine.get_run_detail
runs = [opened(ref, 'x|y|z|None'), opened('x|y|z|None'), opened()]
engine.get_run_detail = read_run
print('JSON:' + json.dumps({
    'runs': runs,
    'private': {who: answers(private, session) for who, session in sessions.items()},
    'alias': {who: answers(alias, session) for who, session in sessions.items()},
    'elsewhere': refused(callbacks.load_pipe_data_table, {'range': 'all'},
        {**pipe_detail.meta_of(private), 'instance_keys': 'sql:not_allowed'}, sessions['member']),
    'definition': {who: definition(session) for who, session in sessions.items()},
    'tab': {who: [result['registered'], 'pipe-data-graph' in str(result)] for who, result in hidden.items()},
}, default=str))
'''))
    assert out['private'] == {
        'admin': [True, True, False, True, False, True], 'member': [True, True, False, True, False, True],
        'other': [None] * 6, 'no_pipes': [None] * 6, 'nobody': [None] * 6,
    }
    assert set(map(tuple, out['alias'].values())) == {(None,) * 6}
    assert out['elsewhere'] == 'PreventUpdate' and out['runs'] == [True, False, False]
    assert out['definition']['member'] == {'display': 'none'}
    assert out['definition']['other'] is None and out['definition']['nobody'] is None
    assert out['tab'] == {'member': [True, True], 'other': [False, False]}


def test_the_csv_is_every_row_of_the_view_and_says_what_a_cap_cut(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
import csv, io
from meerschaum.api.dash import pipe_data, pipe_rows
pipe = make('csv', 600)
def read(**query):
    result = pipe_rows.read_csv(pipe, query)
    rows = list(csv.reader(io.StringIO(result['content'])))
    return rows[0], rows[1:], result
out = {}
header, rows, result = read(columns=['value', 'status'], params={'status': 'paid'}, sort='value', page=3)
out['view'] = [header, len(rows), rows[0], rows[-1], result['notice'], result['filename'], result['rows']]
header, rows, result = read()
out['all'] = [header, len(rows), result['notice']]
header, rows, _ = read(range='custom', begin='2026-01-02T00:00', end='2026-01-03T00:00', columns=['ts'])
out['range'] = [len(rows), min(rows)[0][:10], max(rows)[0][:10]]
_, rows, _ = read(params={'status': "x' OR '1'='1"})
out['none'] = rows
out['refused'] = [refused(pipe_rows.read_csv, pipe, query) for query in (
    {'params': {'nope': 1}}, {'columns': ['value', 'nope']}, {'sort': '-nope'},
    {'range': 'custom', 'begin': "2026' OR 1=1"},
)]
wide = mrsm.Pipe('pdt', 'wide_csv', instance=conn)
assert wide.sync([{f'c{i:02}': i for i in range(pipe_data.MAX_COLUMNS + 5)}])[0]
names = [f'c{i:02}' for i in range(pipe_data.MAX_COLUMNS + 5)]
out['wide'] = [len(next(csv.reader(io.StringIO(pipe_rows.read_csv(wide, {'columns': names})['content'])))),
               len(pipe_rows.read_table(wide, {'columns': names})['columns']),
               len(pipe_data.first_view(wide, pipe_data.read_facts(wide), {'columns': ['*'], 'range': 'all'})['columns'])]
pipe_data.ROW_CAP = pipe_rows.ROW_CAP = 100
out['cut'] = []
for query in ({}, {'sort': 'ts'}, {'params': {'status': 'paid'}, 'sort': '-value'}):
    _, rows, result = read(columns=['value'], **query)
    out['cut'].append([len(rows), rows[0][0], result['notice']])
### Many columns leave fewer rows, and that is said as well.
pipe_rows.CELL_CAP = 80
_, rows, result = read(columns=['ts', 'value', 'status', 'device'])
out['cells'] = [len(rows), result['notice']]
print('JSON:' + json.dumps(out, default=str))
'''))
    assert out['view'] == [['value', 'status'], 200, ['0', 'paid'], ['597', 'paid'], '', 'pdt_csv.csv', 200]
    assert sorted(out['all'][0]) == ['device', 'status', 'ts', 'value'] and out['all'][1:] == [600, '']
    assert out['range'][0] in (84, 85) and out['range'][1] == '2026-01-02'
    assert out['none'] == []
    assert all(out['refused']) and 'PreventUpdate' not in out['refused'], out['refused']
    ### The table, its CSV and a reopened address have the same columns.
    assert out['wide'] == [65, 65, 65]
    assert out['cut'] == [
        [100, '599', 'The CSV has only the newest 100 of 600 rows.'],
        [100, '0', 'The CSV has only the oldest 100 of 600 rows.'],
        [100, '597', 'The CSV has only the newest 100 of 200 rows.'],
    ]
    assert out['cells'] == [20, 'The CSV has only the newest 20 of 600 rows.']


def test_a_drag_can_zoom_only_along_a_time_axis(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
from meerschaum.api.dash import pipe_data
pipe = make('zoomed', 60)
steps = mrsm.Pipe('pdt', 'steps', instance=conn, columns={'datetime': 'n'}, dtypes={'n': 'int'})
assert steps.sync([{'n': i, 'value': float(i)} for i in range(200)])[0]
out = {}
for name, chosen in {'time': pipe, 'integer': steps}.items():
    layout = pipe_data.read_chart(chosen, {'y': ['value'], 'range': 'all', 'width': 800})['figure']['layout']
    out[name] = [layout['dragmode'], bool(layout['xaxis'].get('fixedrange')), layout['yaxis'].get('fixedrange')]
part = pipe_data.read_chart(steps, {'y': ['value'], 'range': 'custom', 'begin': '20', 'end': '40', 'width': 800})
assert steps.sync([{'n': -i, 'value': 0.0} for i in range(1, 9)])[0]
out['zero'] = [pipe_data.read_chart(steps, {'y': ['value'], 'range': 'custom', 'begin': begin, 'end': '20', 'width': 800})['rows']
               for begin in (0, '0', None)]
out['rows'] = [part['rows'], part['from'], part['to']]
### A bar covers the bucket it counts.
bars = pipe_data.read_chart(pipe, {'y': [], 'chart': 'bar', 'range': 'all', 'width': 400})['figure']['data'][0]
out['bars'] = [len(bars['x']), len(bars['width']), min(bars['width']) > 0]
print('JSON:' + json.dumps(out, default=str))
'''))
    assert out['time'] == out['integer'] == ['zoom', False, True]
    assert out['rows'][0] in (20, 21) and str(out['rows'][1]) == '20'
    ### Zero is a bound.
    assert out['zero'][0] == out['zero'][1] == out['zero'][2] - 8
    assert out['bars'][0] == out['bars'][1] and out['bars'][2]


def test_cells_are_escaped_formatted_and_bounded(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
from decimal import Decimal
from meerschaum.api.dash import pipe_data, pipe_rows
pipe = mrsm.Pipe('pdt', 'cells', instance=conn, parameters={
    'columns': {'datetime': 'ts', 'id': 'id'},
    'dtypes': {'meta': 'json', 'flag': 'bool', 'amount': 'numeric', 'raw': 'bytes'},
})
assert pipe.sync([
    {'ts': START, 'id': 12345, 'meta': {'html': '<img src=x onerror=alert(1)>', 'words': ['lorem'] * 40}, 'flag': True,
     'amount': Decimal('1234.5'), 'raw': b'ab', 'text': '<script>{window.x}</script>'},
    {'ts': START, 'id': 2, 'meta': None, 'flag': False, 'amount': Decimal('0.25'), 'raw': None, 'text': 'y' * 20_000},
])[0]
table = pipe_rows.read_table(pipe, {})
html = pipe_rows.table_html(table)
### What a shared URL asks for: `?y=` draws row counts; unusable values are left out.
from urllib.parse import parse_qs
view = pipe_data.view_from_query(parse_qs('y=&range=week&params=%7Bbad&page=x&split=nope', keep_blank_values=True))
opened = pipe_data.first_view(pipe, pipe_data.read_facts(pipe), view)
print('JSON:' + json.dumps({'html': html, 'view': view, 'opened': [opened['y'], opened['split'], opened['params'], opened['page']],
    'flags': [pipe_rows.read_table(pipe, {'params': {'flag': flag}})['total'] for flag in ('true', False, '_true')]}))
'''))
    html = out['html']
    for raw in ('<img', '<script', '{window', '{x', '"html":'):
        assert raw not in html, raw
    assert '1,234.50' in html and '0.25' in html and 'NULL' in html and '>true<' in html
    ### An id is not a quantity.
    assert '>12345<' in html
    assert '(20,000 characters)' in html and 'y' * 10_001 not in html
    assert out['view'] == {'y': [], 'range': 'week', 'split': 'nope'}
    assert out['opened'] == [[], None, {}, 1]
    assert out['flags'] == [1, 1, 1]


def test_a_pipe_without_a_time_axis_shows_its_rows(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
from meerschaum.api.dash import pipe_data, pipe_rows
from meerschaum.api.dash.components import _walk_components
pipe = mrsm.Pipe('pdt', 'plain', instance=conn)
assert pipe.sync([{'name': 'a', 'v': 2}, {'name': 'b', 'v': 1}])[0]
empty = make('empty')
ids = lambda tab: {getattr(node, 'id', None) for node in _walk_components(tab) if isinstance(getattr(node, 'id', None), str)}
tab = ids(pipe_data.build_tab(pipe))
print('JSON:' + json.dumps({
    'controls': ['pipe-data-agg' in tab, 'pipe-data-range' in tab, 'pipe-data-table' in tab],
    'graphs': sum(type(node).__name__ == 'Graph' for node in _walk_components(pipe_data.build_tab(pipe))),
    'rows': [doc['name'] for doc in pipe_rows.read_table(pipe, {'sort': 'v'})['docs']],
    'chart': refused(pipe_data.read_chart, pipe, {}),
    'empty': 'pipe-data-empty' in ids(pipe_data.build_tab(empty)),
}))
'''))
    assert out['controls'] == [False, False, True] and out['graphs'] == 0
    assert out['rows'] == ['b', 'a'] and 'no datetime column' in out['chart'] and out['empty']


def test_lineage_is_bounded_and_hides_what_the_viewer_may_not_see(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
from meerschaum.api.dash import access, pipe_detail, pipe_lineage
from meerschaum.api.dash.components import _walk_components
from meerschaum.api.dash.pipe_relations import build_relations_body
source = make('source')
middle = make('middle', parents=["Pipe('pdt', 'source')"])
for i in range(6):
    make(f'leaf{i}', parents=["Pipe('pdt', 'middle')"])
make('hidden', parents=["Pipe('pdt', 'middle')"], access={'team': 'pdtx', 'visibility': 'private', 'owner': 'someone'})
lonely = make('lonely')
stray = make('stray', parents=["Pipe('pdt', 'nowhere')"])
admin, member = access.make_viewer('root', admin=True), access.make_viewer('bob', role='viewer')
names = lambda lineage: sorted(node['ref'].split('|')[2] for node in lineage['nodes'] if node['ref'])
layers = lambda lineage: {node['ref'].split('|')[2]: node['layer'] for node in lineage['nodes'] if node['ref']}
full = pipe_lineage.read_lineage(middle, viewer=admin)
seen = pipe_lineage.read_lineage(middle, viewer=member)
few = pipe_lineage.read_lineage(middle, viewer=admin, limit=4)
tabs = lambda pipe: next(node.active_tab for node in _walk_components(build_relations_body(pipe))
                         if getattr(node, 'active_tab', None) is not None)
print('JSON:' + json.dumps({
    'full': layers(full), 'seen': names(seen), 'edges': len(full['edges']),
    'hidden': [[node['kind'], node['count']] for node in seen['nodes'] if not node['ref']],
    'few': [len(names(few)), [[node['kind'], node['count']] for node in few['nodes'] if not node['ref']]],
    'html': pipe_lineage.lineage_html(middle, seen),
    'alone': str(pipe_lineage.build_lineage(lonely, viewer=admin)),
    'stray': str(pipe_detail.lineage_tab(stray, viewer=admin)),
    'tabs': [tabs(source), tabs(middle)],
}))
'''))
    leaves = {f'leaf{i}': 1 for i in range(6)}
    assert out['full'] == {'source': -1, 'middle': 0, 'hidden': 1, **leaves} and out['edges'] == 8
    assert out['seen'] == sorted(['source', 'middle', *leaves]) and out['hidden'] == [['hidden', 1]]
    assert out['few'][0] == 4 and out['few'][1] == [['more', 5]]
    assert "'hidden'" not in out['html'] and '1 hidden' in out['html'] and 'pipe-lineage-this' in out['html']
    assert 'No parents or children' in out['alone']
    assert 'nowhere' in out['stray'] and 'Not registered' in out['stray']
    ### The editor of a pipe with only children opens on them.
    assert out['tabs'] == ['children', 'parents']


def test_lineage_shows_a_newer_run_that_did_not_sync_the_pipe(sandbox):
    """A child held back by its failed parent is `Upstream failed`, as on the Pipeline's page."""
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
from meerschaum.api.dash import engine, pipe_lineage, pipe_refs
from meerschaum.api.dash.pipe_stats import get_sync_statuses
parent, child = make('up', 5), make('down', 5, parents=["Pipe('pdt', 'up')"])
P, C = pipe_refs.ref_from_pipe(parent), pipe_refs.ref_from_pipe(child)
at = lambda hour: f'2026-01-02T{hour:02}:00:00Z'
stage = lambda ref, hour, status='upstream_failed', reason=None: {
    'pipe_ref': ref, 'run_started': at(hour), 'status': status,
    'reason': reason or "not synced because its parent Pipe('pdt', 'up') failed"}
synced = lambda hour, attempt=None: {'last_success': at(hour), 'last_attempt': at(attempt or hour)}
cases = {
    'newer': ([stage(C, 5)], {C: synced(3), P: synced(2, 5)}),
    'older': ([stage(C, 5)], {C: synced(6), P: synced(2, 5)}),
    'parent_recovered': ([stage(C, 5)], {C: synced(3), P: synced(6)}),
    ### A parent on another instance is named with it; one by the same keys here is not it.
    'elsewhere': ([stage(C, 5, reason="its parent Pipe('pdt', 'up', instance='sql:x') failed")],
                  {C: synced(3), P: synced(6)}),
    'elsewhere_recovered': ([stage(C, 5, reason="its parent Pipe('pdt', 'up', instance='sql:x') failed")],
                            {C: synced(3), 'sql:x|pdt|up|None': synced(6)}),
    'never_synced': ([stage(C, 5)], {P: synced(2, 5)}),
    'newest_of_two': ([stage(C, 4, 'failed', 'old'), stage(C, 5)], {C: synced(3), P: synced(2, 5)}),
    'no_start': ([{**stage(C, 5), 'run_started': None}], {C: synced(3)}),
}
out = {name: {ref.split('|')[2]: found['status'] for ref, found in pipe_lineage._unsynced(*case).items()}
       for name, case in cases.items()}
### One read of the runs for the whole graph, of the pipes it draws only.
reads = []
def health(instance, **kwargs):
    reads.append(sorted(ref.split('|')[2] for ref in kwargs['visible_refs']))
    later = (datetime.now(timezone.utc) + timedelta(minutes=1)).isoformat()
    return {'nodes': [{**stage(C, 5), 'run_started': later}]}
engine.get_engine_health = health
html = pipe_lineage.lineage_html(child, pipe_lineage.read_lineage(child))
out['html'], out['reads'] = html, reads
def broken(*args, **kwargs):
    raise RuntimeError('no history')
engine.get_engine_health = broken
out['without'] = pipe_lineage.lineage_html(child, pipe_lineage.read_lineage(child))
print('JSON:' + json.dumps(out, default=str))
'''))
    held = {'down': 'upstream_failed'}
    assert out['newer'] == out['never_synced'] == out['newest_of_two'] == out['elsewhere'] == held
    assert out['older'] == out['parent_recovered'] == out['elsewhere_recovered'] == out['no_start'] == {}
    assert out['html'].count('Upstream failed') == 1 and out['html'].count('Synced') == 1
    assert out['reads'] == [['down', 'up']]
    assert 'Upstream failed' not in out['without'] and out['without'].count('Synced') == 2


def test_every_run_opens_the_same_way_and_the_tables_are_lists_on_a_phone(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
from meerschaum.api.dash import pipe_detail, pipeline_runs
from meerschaum.api.dash.components import _walk_components
def run(run_id, **record):
    return {'run': {'run_id': run_id, 'started': '2026-01-02T00:00:00Z', 'finished': '2026-01-02T00:00:09Z', **record},
            'status': 'succeeded', 'counts': {'succeeded': 1}, 'duration_seconds': 9}
runs = [run('saved-1', saved_pipeline='nightly'), run('plain-2')]
table = pipeline_runs.build_runs_table(runs, 'pipe-runs-table', 'sql:x', None, None, show_pipelines=True)
nodes = list(_walk_components(table))
links = [node for node in nodes if 'pipeline-run-link' in str(getattr(node, 'className', ''))]
pipe = make('phone', 3)
tables = [str(table), str(pipe_detail.overview_tab(pipe))]
print('JSON:' + json.dumps({
    'hrefs': [link.href for link in links],
    'runs': [link.to_plotly_json()['props']['data-run-id'] for link in links],
    'lists': [text.count('mrsm-table-list') for text in tables],
}))
'''))
    assert out['runs'] == ['saved-1', 'plain-2']
    assert all(f'run_id={run}' in href and 'tab=runs' in href for run, href in zip(out['runs'], out['hrefs']))
    ### The Overview's are Columns and Indices.
    assert out['lists'] == [1, 2]


def test_definition_names_the_source_and_overview_leads_with_a_failure(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, AS_VIEWER + SEED + '''
from meerschaum.api.dash import build_dash_app
build_dash_app()
from meerschaum.api.dash import pipe_detail
from meerschaum.api.dash.callbacks.pipe_data import show_definition_tab
as_viewer()
plugin = make('weather', ck='plugin:noaa', station='KGMU', tags=['x'])
query = make('query', ck='sql:shop', query='SELECT 1 AS a')
bare = make('bare')
shown = lambda pipe, edit=False, tab='overview': show_definition_tab(pipe_detail.meta_of(pipe), edit, tab, {})
message = "Failed to fetch.\\n" + "detail " * 500
failed = {'success': False, 'message': message, 'last_attempt': '2026-01-01T00:00:00Z',
          'last_failure': '2026-01-01T00:00:00Z', 'consecutive_failures': 3, 'duration_seconds': 2.5}
print('JSON:' + json.dumps({
    'shown': [shown(plugin), shown(query), shown(bare), shown(bare, edit=True), shown(bare, tab='definition')],
    'plugin': str(pipe_detail.definition_tab(plugin)),
    'query': 'sql-editor' in str(pipe_detail.definition_tab(query)),
    'failed': str(pipe_detail.last_sync(failed, True, can_sync=True)),
    'whole': message.strip() in [getattr(node, 'children', None) for node in pipe_detail.last_sync(failed, True).children],
    'readonly': str(pipe_detail.last_sync(failed, True, can_sync=False)),
    'never': str(pipe_detail.last_sync(None, False)),
}))
'''))
    assert out['shown'] == [{}, {}, {'display': 'none'}, {}, {}]
    assert '/dash/plugins/installed/noaa' in out['plugin'] and 'station: KGMU' in out['plugin']
    assert 'tags' not in out['plugin'] and 'sql-editor' not in out['plugin'] and out['query']
    assert 'Last 3 syncs failed' in out['failed'] and 'pipe-status-sync' in out['failed'] and out['whole']
    assert 'pipe-status-sync' not in out['readonly'] and 'Never synced' in out['never']


def test_a_shared_view_of_all_of_a_wide_pipes_columns_opens_with_all_of_them(sandbox):
    root, plugins = sandbox
    out = extract_json(run_python(root, plugins, SEED + '''
from meerschaum.api.dash import pipe_data
pipe = make('wide', 3)
facts = pipe_data.read_facts(pipe)
facts['columns'].update({f'extra_{i}': 'string' for i in range(30)})
view = lambda columns: len(pipe_data.first_view(pipe, facts, {'columns': columns, 'range': 'all'})['columns'])
print('JSON:' + json.dumps([len(facts['columns']), view(['*']), view([]), view(['value'])]))
'''))
    assert out[0] > 30 and out[1:] == [out[0], 20, 1]
