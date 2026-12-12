"""Disposable upstreams for the ignored grafana_browser Rust integration test."""
from contextlib import ExitStack
import os
from pathlib import Path
import subprocess
import sys
import time
import uuid

from playwright.sync_api import sync_playwright
import requests


proxy, port, team, token_file = sys.argv[1:]
upstream = f'http://127.0.0.1:{port}'
password = os.environ.pop('TEST_GRAFANA_PASSWORD')
session = os.environ.pop('TEST_MANAGER_SESSION')
postgres = 'grafana-postgresql-datasource'


def docker(*args):
    return subprocess.check_output(['docker', *args], text=True, timeout=180).strip()


def start(stack):
    network = f'mrsm-grafana-{uuid.uuid4().hex}'
    docker('network', 'create', network)
    stack.callback(docker, 'network', 'rm', network)

    def run(*args):
        container = docker('run', '-d', '--network', network, *args)
        stack.callback(docker, 'rm', '-fv', container)
        return container

    db = run('--network-alias', 'db', '-e', 'POSTGRES_DB=demo',
             '-e', f'POSTGRES_PASSWORD={password}', 'postgres:17')
    run('-p', f'127.0.0.1:{port}:3000', '-e', f'GF_SECURITY_ADMIN_PASSWORD={password}',
        '-e', f'GF_SERVER_ROOT_URL={proxy}/grafana/', '-e', 'GF_SERVER_SERVE_FROM_SUB_PATH=true',
        '-e', 'GF_PLUGINS_PREINSTALL_DISABLED=true',
        '-e', 'GF_AUTH_PROXY_ENABLED=true', '-e', 'GF_AUTH_PROXY_HEADER_NAME=X-WEBAUTH-USER',
        '-e', 'GF_AUTH_ANONYMOUS_ENABLED=false', '-e', 'GF_ANALYTICS_REPORTING_ENABLED=false',
        'grafana/grafana:13.3.2')
    for _ in range(120):
        try:
            if requests.get(upstream + '/api/health', timeout=2).ok and docker(
                'exec', db, 'pg_isready', '-h', '127.0.0.1', '-U', 'postgres', '-d', 'demo'
            ):
                break
        except (requests.RequestException, subprocess.CalledProcessError):
            pass
        time.sleep(0.5)
    else:
        raise TimeoutError('Grafana or PostgreSQL did not start')
    docker('exec', db, 'psql', '-U', 'postgres', '-d', 'demo', '-v', 'ON_ERROR_STOP=1',
           '-c', "CREATE ROLE visitor LOGIN PASSWORD 'synthetic';"
           " CREATE VIEW sample AS SELECT generate_series(1, 3) AS reading;"
           " GRANT SELECT ON sample TO visitor;")


def api(path, body=None, org=1, method=None):
    result = requests.request(
        method or ('POST' if body else 'GET'), upstream + '/api/' + path,
        json=body, headers={'X-Grafana-Org-Id': str(org)}, auth=('admin', password),
        allow_redirects=False, timeout=10,
    )
    result.raise_for_status()
    return result.json() if result.content else None


def provision():
    for org, name, uid in [(2, 'Lab', 'samples'), (3, 'Public Lab', 'published')]:
        assert api('orgs', {'name': name})['orgId'] == org
        api('datasources', {
            'name': 'Samples', 'type': postgres, 'uid': uid, 'access': 'proxy',
            'url': 'db:5432', 'user': 'visitor', 'database': 'demo',
            'jsonData': {'database': 'demo', 'sslmode': 'disable', 'postgresVersion': 1700},
            'secureJsonData': {'password': 'synthetic'},
        }, org)
    account = api('serviceaccounts', {'name': 'visitor', 'role': 'Viewer'}, 3)
    key = api(f"serviceaccounts/{account['id']}/tokens", {'name': 'web'}, 3)
    Path(token_file).write_text(key['key'], encoding='utf-8')
    for uid in ['interactive', 'external']:
        variables = []
        value = '2'
        source = {'type': postgres, 'uid': 'samples'}
        if uid == 'interactive':
            variables = [
                {'name': 'DS', 'type': 'datasource', 'query': postgres,
                 'current': {'text': 'Samples', 'value': 'samples'}},
                {'name': 'level', 'type': 'custom', 'query': '1,2,3',
                 'current': {'text': '2', 'value': '2'}},
            ]
            source['uid'] = '${DS}'
            value = '$level'
        panel = {
            'type': 'stat', 'title': 'Value', 'id': 1, 'datasource': source,
            'gridPos': {'h': 8, 'w': 10, 'x': 0, 'y': 0},
            'targets': [{'rawSql': 'select reading from sample where reading = ' + value,
                         'format': 'table', 'refId': 'A', 'datasource': source, 'rawQuery': True}],
        }
        api('dashboards/db', {'dashboard': {
            'uid': uid, 'title': uid.capitalize(), 'schemaVersion': 39, 'panels': [panel],
            'time': {'from': 'now-6h', 'to': 'now'}, 'templating': {'list': variables},
        }}, 2)


def verify(browser):
    shares = 'dashboards/uid/external/public-dashboards'
    share = api(shares, {'isEnabled': True, 'share': 'public'}, 2)
    visitor = browser.new_page()
    visitor.goto(proxy + '/grafana/public-dashboards/' + share['accessToken'])
    visitor.get_by_text('2', exact=True).last.wait_for()
    api(shares + '/' + share['uid'], org=2, method='DELETE')
    metadata = proxy + '/grafana/api/public/dashboards/' + share['accessToken']
    assert requests.get(metadata, timeout=10).status_code == 404
    private = proxy + '/grafana/d/interactive/view'
    assert requests.get(private, allow_redirects=False, timeout=10).headers['Location'] == '/dash/login'
    manager = browser.new_context()
    manager.add_cookies([{'url': proxy, 'name': 'mrsm-session-id', 'value': session}])
    page = manager.new_page()
    page.goto(proxy + '/grafana/publish')
    page.get_by_label('Team').select_option(team)
    page.get_by_label('Dashboard UID').fill('interactive')
    page.get_by_text('Review sharing').click()
    page.get_by_text('Publish or update public copy').click()
    link = page.get_by_role('link').get_attribute('href')
    assert link.startswith(f'/grafana/published/{team}/interactive/d/')
    for value in (3, 1):
        with visitor.expect_response(lambda r: '/api/ds/query' in r.url) as pending:
            assert visitor.goto(f'{proxy}{link}&var-level={value}').ok
        result = pending.value.json()['results']['A']
        assert result['frames'][0]['data']['values'][0][0] == value
        visitor.get_by_text(str(value), exact=True).last.wait_for()
    page.goto(f'{proxy}/grafana/publish/{team}/interactive')
    page.get_by_text('Withdraw public copy').click()
    page.get_by_text('Dashboard withdrawn.').wait_for()
    assert visitor.goto(proxy + link).status == 404


with ExitStack() as resources:
    start(resources)
    provision()
    with sync_playwright() as playwright:
        verify(playwright.chromium.launch())
