"""The Performance page filters trusted metadata before calling the native metrics reader."""

from tests.api_host._helpers import SIGN_IN, run_python, check


def test_performance_uses_fresh_visibility_ceilings_and_refuses_hidden_filters(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, SIGN_IN + '''
from unittest.mock import patch
import json, os
os.environ['MRSM_PATCH'] = json.dumps({'meerschaum': {'connectors': {'rc16': {
    'ops': {'teams':['Ops']}, 'sales': {'teams':['Sales']},
}}}})
from meerschaum.config.environment import apply_environment_patches
apply_environment_patches()
import meerschaum as mrsm
from tests.quick_users import User
from meerschaum.core.Pipeline._saved import save_pipeline
from meerschaum.api import get_api_connector
from meerschaum.api.dash import performance
c = get_api_connector()
admin = sign_in('perf-admin', user_type='admin')
reader = sign_in('perf-reader', role='viewer', teams={'Ops':'member'})
denied = sign_in('perf-denied', role='custom', permissions=[])
def pipe(name, owner=None, visibility='public', connector='rc16'):
    p = mrsm.Pipe(connector,name,instance=c,parameters={'access': {'owner':owner,'visibility':visibility}})
    assert p.register()[0]
    return p, str(c)+'|'+connector+'|'+name+'|None'
public, public_ref = pipe('public')
own, own_ref = pipe('own','perf-reader','private')
hidden, hidden_ref = pipe('secret','somebody-else','private')
team_blocked, blocked_ref = pipe('blocked-source',connector='rc16:sales')
assert save_pipeline('perf-public',[public_ref],c,access={'visibility':'public'})['name'] == 'perf-public'
assert save_pipeline('perf-private',[hidden_ref],c,access={'visibility':'private','owner':'somebody-else'})['name'] == 'perf-private'
calls = []
def native(**kwargs):
    calls.append(kwargs)
    return {'summary': {'syncs': 0}, 'pipes': [], 'pipelines': [], 'history': [], 'series': []}
def refused(call):
    before = len(calls)
    try: call()
    except PermissionError: pass
    else: raise AssertionError('Unauthorized metrics selection succeeded.')
    assert len(calls) == before
with patch.object(mrsm,'get_engine_metrics',native,create=True):
    result = performance.metrics(str(c),reader,'7d')
    ceiling = calls[-1]
    assert set(ceiling['visible_refs']) == {public_ref, own_ref}, ceiling
    assert ceiling['visible_pipelines'] == ['perf-public'], ceiling
    assert (ceiling['end'] - ceiling['begin']).total_seconds() == 7 * 86400
    assert ceiling['limit'] == 1000 and ceiling['buckets'] == 48
    assert hidden_ref not in str(result) and blocked_ref not in str(result) and 'perf-private' not in str(result)
    refused(lambda: performance.metrics(str(c),reader,pipe=hidden_ref))
    refused(lambda: performance.metrics(str(c),reader,pipeline='perf-private'))
    refused(lambda: performance.metrics(str(c),reader,pipe=blocked_ref))
    refused(lambda: performance.metrics(str(c),denied))
    refused(lambda: performance.metrics(str(c),{}))
    performance.metrics(str(c),admin)
    assert calls[-1]['visible_refs'] is None and calls[-1]['visible_pipelines'] is None
    with patch.object(mrsm._core, 'metrics_max_query_days', return_value=90):
        performance.metrics(str(c),admin,'all')
    assert (calls[-1]['end'] - calls[-1]['begin']).total_seconds() == 90 * 86400
    performance.metrics(str(c),admin,with_options=False)
    assert calls[-1]['summary_only'] is True and calls[-1]['buckets'] == 1
    # Object visibility and permission changes take effect on the next refresh without a cache reset.
    public.parameters = {'access': {'owner':'somebody-else','visibility':'private'}}
    assert public.edit()[0]
    performance.metrics(str(c),reader)
    assert calls[-1]['visible_refs'] == [own_ref], calls[-1]
    assert c.set_user_attributes(User('perf-reader',instance=c), {'role':'custom','scopes':[]})[0]
    refused(lambda: performance.metrics(str(c),reader))
'''))


def test_performance_chart_units_empty_and_error_states(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, '''
from unittest.mock import patch
from meerschaum.api.dash import performance
from meerschaum.api.dash.pages import performance as pages
from meerschaum.api.dash.callbacks import performance as callbacks
summary = {'syncs':3,'succeeded':2,'failed':1,'success_rate':2/3,'rows':123,
           'avg_duration_seconds':0.25,'rows_per_second':164}
data = {'summary':summary,'series':[{'ts':'2026-10-28T01:00:00Z',**summary}],
        'pipes':[{'pipe_ref':'sql:apihosttest|rc16|example|None','summary':summary}],
        'pipelines':[{'name':'daily','summary':summary}],
        'history':[{'started':'2026-10-28T01:00:00Z','pipe_ref':'sql:apihosttest|rc16|example|None',
                    'success':False,'duration_seconds':0.25,'rows':0}],
        'limit':1000,'truncated':True,'retention_days':30}
body = performance.build_body(data,'sql:apihosttest','24h')
text = str(body)
for label in ('Sampled syncs','Succeeded','66.7%','Failed','250 ms','Rows affected','Rows per second of sync',
              'Average sync duration (seconds)','Rows affected per second of sync'):
    assert label in text, label
assert 'No syncs in this window' in str(performance.build_body({'summary':{'syncs':0}},'sql:apihosttest','24h'))
# Charts keep every color a token (`mrsmTheme.figure` resolves it) and draw one sync as a bar.
figures = performance.chart_figures(data,'24h')
assert set(figures) == {'avg_duration_seconds','rows_per_second','results'}
for figure in figures.values():
    for trace in figure['data']:
        assert trace['type'] == 'bar' and trace['marker']['color'].startswith('token:') and len(trace['x']) == 1
limited = {'summary':{'syncs':0},'truncated':True}
empty = str(performance.build_body(limited,'sql:apihosttest','24h'))
assert 'No syncs in this sample' in empty
assert performance.duration(None) == 'n/a'
assert performance.timestamp('invalid') == 'n/a'
layout = str(pages.route('/dash/performance','http://localhost/dash/performance?window=7d'))
assert 'performance-window' in layout and "value='7d'" in layout and 'Loading performance' in layout
with patch.object(performance,'metrics',side_effect=RuntimeError('PRIVATE SQL PASSWORD')):
    result = callbacks.render_performance('/dash/performance',None,'24h',None,None,0,0,1,'sql:apihosttest',10,{})
    assert 'could not be loaded' in str(result) and 'PRIVATE SQL PASSWORD' not in str(result)
with patch.object(performance,'metrics',side_effect=PermissionError('private object')):
    result = callbacks.render_performance('/dash/performance',None,'24h',None,None,0,0,1,'sql:apihosttest',10,{})
    assert 'not available' in str(result) and 'private object' not in str(result)
'''))


def test_performance_polling_and_manual_refresh_pause_during_a_request(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, '''
from meerschaum.api.dash import dash_app
from meerschaum.api.dash.callbacks import performance
dash_app._setup_server()
callback = next(item for item in dash_app._callback_list
                if 'performance-body.children' in item['output'])
running = callback['running']
assert running['running']['performance-interval.disabled'] is True
assert running['running']['performance-refresh.disabled'] is True
assert running['runningOff']['performance-interval.disabled'] is False
assert running['runningOff']['performance-refresh.disabled'] is False
'''))


def test_performance_labels_full_totals_separately_from_history_and_keeps_drilldown_scope(sandbox):
    root, plugins = sandbox
    check(run_python(root, plugins, '''
from urllib.parse import urlparse,parse_qs
from meerschaum.api.dash import performance
summary={'syncs':1205,'failed':0,'rows':3615,'duration_seconds':301.25}
data={'summary':summary,'summary_complete':True,'history_truncated':True,'truncated':True,
      'history':[{} for _ in range(1000)],'_pipeline_filter':'daily',
      'pipes':[{'pipe_ref':'sql:apihosttest|review|readings|None','summary':summary}]}
body=str(performance.build_body(data,'sql:apihosttest','24h'))
assert '1,205' in body and '1–10 of the latest 1,000 syncs' in body
assert 'Sampled syncs' not in body
sampled={**data,'summary_complete':False}
assert 'Sampled syncs' in str(performance.build_body(sampled,'sql:apihosttest','24h'))
groups=performance.build_groups(data,'sql:apihosttest','24h')
choice=next(iter(groups[0].children)).data['rows'][0]
query=parse_qs(urlparse(choice['href']).query)
assert query['pipeline']==['daily'] and query['pipe']==['sql:apihosttest|review|readings|None']
assert performance.number(9007199254740993)=='9,007,199,254,740,993'
assert performance.number(float('nan'))=='n/a'
assert performance.duration(float('inf'))=='n/a'
'''))


def test_performance_counts_isolated_team_plugin_sources_and_hides_ungranted(sandbox):
    """
    Isolated team members and admins acting as an isolated team see performance metrics for
    pipes whose source is `plugin:<granted>` (or an unconfigured label), while pipes with an
    ungranted plugin stay hidden (#344).
    """
    root, plugins = sandbox
    check(run_python(root, plugins, SIGN_IN + '''
import datetime, json, os
team_db = os.path.join(os.environ['MRSM_ROOT_DIR'], 'team_perf.db')
os.environ['MRSM_PATCH'] = json.dumps({'meerschaum': {'connectors': {'sql': {
    'teamperf': {'flavor': 'sqlite', 'database': team_db, 'teams': ['Rivers']},
}}}})
from meerschaum.config.environment import apply_environment_patches
apply_environment_patches()
import meerschaum as mrsm
from meerschaum.api import get_api_connector
from meerschaum.api.dash import performance
from meerschaum.api.dash.components import console_nav_context

main = get_api_connector()
team_conn = mrsm.get_connector('sql:teamperf')

admin = sign_in('perf-team-admin', user_type='admin')
member = sign_in('perf-team-member', role='viewer')

team = mrsm.Team(
    'Rivers',
    members=['perf-team-member'],
    instance=main,
    attributes={
        'isolated': True,
        'instance': 'sql:teamperf',
        'connectors': ['sql:teamperf'],
        'plugins': ['granted_src'],
    },
)
assert team.register()[0]

now = datetime.datetime.now(datetime.timezone.utc)
granted_pipe = mrsm.Pipe(
    'plugin:granted_src', 'flow',
    instance=team_conn,
    columns={'datetime': 'ts', 'id': 'id'},
    parameters={'access': {'team': 'Rivers'}},
)
assert granted_pipe.register()[0]
assert granted_pipe.sync([{'ts': now, 'id': 1}], debug=False)[0]

denied_pipe = mrsm.Pipe(
    'plugin:ungranted_src', 'secret_flow',
    instance=team_conn,
    columns={'datetime': 'ts', 'id': 'id'},
    parameters={'access': {'team': 'Rivers'}},
)
assert denied_pipe.register()[0]
assert denied_pipe.sync([{'ts': now, 'id': 2}], debug=False)[0]

granted_ref = 'sql:teamperf|plugin:granted_src|flow|None'
denied_ref = 'sql:teamperf|plugin:ungranted_src|secret_flow|None'

# Isolated member sees granted_src and NOT ungranted_src.
member_result = performance.metrics('sql:teamperf', member, '24h')
assert granted_ref in (member_result['_visible_refs'] or []), member_result['_visible_refs']
assert denied_ref not in (member_result['_visible_refs'] or []), member_result['_visible_refs']
assert member_result['summary']['syncs'] >= 1, member_result['summary']
assert all(p['pipe_ref'] != denied_ref for p in member_result.get('pipes', [])), member_result['pipes']

# Admin acting as the isolated team via the navbar Team switcher sees the same team view.
with console_nav_context(acting_team='Rivers'):
    acting_result = performance.metrics('sql:teamperf', admin, '24h')
assert granted_ref in (acting_result['_visible_refs'] or []), acting_result['_visible_refs']
assert denied_ref not in (acting_result['_visible_refs'] or []), acting_result['_visible_refs']
assert acting_result['summary']['syncs'] >= 1, acting_result['summary']
assert all(p['pipe_ref'] != denied_ref for p in acting_result.get('pipes', [])), acting_result['pipes']
'''))


def test_the_charts_leave_out_the_empty_part_of_a_window(sandbox):
    """Syncs in a small part of the window: the three charts share a time axis fitted to them."""
    root, plugins = sandbox
    check(run_python(root, plugins, '''
from datetime import datetime, timedelta, timezone
from meerschaum.api.dash import performance
end = datetime(2026, 10, 28, 12, tzinfo=timezone.utc)
SYNCS = []
reads = []
def read(begin, end, **kwargs):
    """The series as the engine returns it: 48 buckets, those with syncs only."""
    reads.append((begin, end))
    width = (end - begin) / performance.METRICS_BUCKETS
    counts = {}
    for moment in SYNCS:
        if begin <= moment <= end:
            index = min(int((moment - begin) / width), performance.METRICS_BUCKETS - 1)
            counts[index] = counts.get(index, 0) + 1
    return {'series': [{'ts': (begin + index * width).isoformat(), 'syncs': count, 'successes': count, 'failures': 0,
                        'avg_duration_seconds': 1.0, 'rows_per_second': 1.0} for index, count in sorted(counts.items())],
            'begin': begin.isoformat(), 'end': end.isoformat(), 'buckets': performance.METRICS_BUCKETS}
def fitted(*minutes, hours=24):
    SYNCS[:] = [end - timedelta(minutes=value) for value in minutes]
    data = {**read(end - timedelta(hours=hours), end), 'summary': {'syncs': len(minutes)}}
    reads.clear()
    out = performance.fit_charts(data, read)
    assert out['summary'] == data['summary'] and len(reads) <= performance.MAX_CHART_READS
    return out, performance._utc(out['begin']), performance._utc(out['end'])

### Every sync stays inside the shorter span, for one, a few and at the end of the window.
for minutes in ((90,), (0,), (5, 10, 20), (600, 640), (1439,)):
    out, begin, last = fitted(*minutes)
    assert sum(item['syncs'] for item in out['series']) == len(minutes), (minutes, out)
    assert performance.MIN_CHART_SPAN <= last - begin < timedelta(hours=3), (minutes, begin, last)
    assert end - timedelta(hours=24) <= begin and last <= end
    axes = {str(figure['layout']['xaxis'].get('range')) for figure in performance.chart_figures(out, '24h').values()}
    assert len(axes) == 1 and 'None' not in axes, axes
### A window that is mostly full, or empty, is read once and shown whole.
for minutes in ((30, 1000), (), tuple(range(0, 1440, 60))):
    out, begin, last = fitted(*minutes)
    assert (begin, last) == (end - timedelta(hours=24), end) and not reads, minutes
assert performance.fit_charts({'summary': {}, 'series': []}, read) == {'summary': {}, 'series': []}
'''))
