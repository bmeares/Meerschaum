"""What a pull request, a release and a nightly run leave out of the Python suite, and what never may be."""

from types import SimpleNamespace

import pytest

from scripts.ci import pytest_shard
from scripts.ci.pull_request import GROUPS, included, selection


def item(nodeid, *marks, **params):
    return SimpleNamespace(
        nodeid=nodeid, callspec=SimpleNamespace(params=params),
        iter_markers=lambda name: [mark.mark for mark in marks if mark.mark.name == name],
        get_closest_marker=lambda name: next((mark.mark for mark in marks if mark.mark.name == name), None),
    )


RELEASE = pytest.mark.deferred(to='release', reason='repeats a unit test', group='reference')
NIGHTLY = pytest.mark.deferred(to='nightly', reason='another width')


@pytest.mark.parametrize('marks,scopes', [
    ((), {'pull-request', 'release', 'nightly'}),
    ((RELEASE,), {'release', 'nightly'}),
    ((NIGHTLY,), {'nightly'}),
    ((RELEASE, NIGHTLY), {'nightly'}),
    ((RELEASE, pytest.mark.smoke), {'pull-request', 'release', 'nightly'}),
])
def test_a_deferred_test_runs_from_the_scope_it_names(marks, scopes):
    test = item('tests/test_x.py::test_y', *marks)
    assert {scope for scope in pytest_shard.SCOPES if pytest_shard.deferral(test, scope) is None} == scopes


def test_a_change_brings_back_its_group_and_its_own_test_files():
    test = item('tests/test_x.py::test_y', RELEASE)
    assert pytest_shard.deferral(test, 'pull-request') == 'repeats a unit test'
    assert pytest_shard.deferral(test, 'pull-request', {'reference'}) is None
    assert pytest_shard.deferral(test, 'pull-request', {'tests/test_x.py'}) is None
    assert pytest_shard.deferral(test, 'pull-request', {'tests/test_z.py', 'console'})


def test_repeated_flavors_and_database_independent_tests_on_a_pull_request():
    def runs(flavor, *marks, included=(), nodeid='tests/test_x.py::test_y'):
        return pytest_shard.deferral(item(nodeid, *marks, flavor=flavor), 'pull-request', included) is None

    assert [flavor for flavor in ('sqlite', 'postgis', 'timescaledb', 'timescaledb_ha', 'api', 'mysql') if runs(flavor)] \
        == ['sqlite', 'postgis', 'timescaledb', 'mysql']
    assert runs('api', included={'api'}) and runs('api', pytest.mark.smoke)
    assert runs('api', nodeid='tests/test_users.py::test_users_permissions')
    independent = pytest.mark.database_independent
    assert [flavor for flavor in ('sqlite', 'postgis', 'timescaledb', 'mysql') if runs(flavor, independent)] \
        == ['sqlite', 'postgis']


@pytest.mark.parametrize('nodeid', [
    'tests/test_access.py::test_anything', 'tests/test_x.py::test_team_secrets[a]', 'tests/test_tokens.py::test_y',
    'tests/api_host/test_sandbox_sql_main.py::test_y', 'tests/console/test_webterm.py::test_requires_an_administrator',
    'tests/test_x.py::test_replace_failure_keeps_the_old_rows', 'tests/test_x.py::test_a_changed_file_is_not_overwritten',
    'tests/test_deduplicate.py::test_y',
])
def test_a_test_about_access_credentials_or_lost_data_cannot_be_left_out(nodeid):
    with pytest.raises(ValueError, match='runs in every scope'):
        pytest_shard.deferral(item(nodeid, RELEASE), 'pull-request')


def test_a_deferred_test_needs_a_reason_and_a_known_scope():
    for mark in (pytest.mark.deferred(to='release'), pytest.mark.deferred(to='never', reason='x')):
        with pytest.raises(ValueError, match='needs a reason'):
            pytest_shard.deferral(item('tests/test_x.py::test_y', mark), 'release')


def test_what_each_event_runs():
    files = ['meerschaum/api/dash/pipes.py', 'tests/test_sync.py', 'tests/data/a b.py']
    assert selection('pull_request', files, False) == {
        'scope': 'pull-request', 'include': 'console,tests/test_sync.py', 'console': True}
    assert selection('push', ['README.md'], False) == {'scope': 'pull-request', 'include': '', 'console': False}
    ### A called workflow keeps its caller's event; an unknown diff is a full run.
    for event in ('workflow_dispatch', 'pull_request'):
        assert selection(event, files, True) == {'scope': 'release', 'include': '', 'console': False}
    assert selection('schedule', [], True)['scope'] == 'nightly'
    assert set(pytest_shard.REPEATED_FLAVORS) <= GROUPS.keys()
    assert included(['./requirements/api.txt', 'crates/meerschaum-web/src/lib.rs']) == ['console', 'fresh-venv']


def test_a_change_to_a_shared_test_module_brings_back_the_files_that_import_it():
    assert included(['tests/_native_sync.py']) == ['tests/_native_sync.py'] + [
        f'tests/test_native_sync{name}.py' for name in ('', '_instances', '_sources')]
    assert included(['tests/_api_connector.py']) == [
        'tests/_api_connector.py', 'tests/test_api_connector.py', 'tests/test_api_connector_client.py']
    ### `_binary.py` reaches the upgrade tests through `_postgres_stack.py`, and the browser suite.
    assert {'console', 'tests/console/test_plugin_pages.py', 'tests/test_upgrade_postgres.py'} <= set(
        included(['tests/_binary.py']))


def test_the_summary_counts_what_was_left_out(tmp_path, monkeypatch):
    summary = tmp_path / 'summary.md'
    monkeypatch.setenv('GITHUB_STEP_SUMMARY', str(summary))
    pytest_shard.summarize('pull-request', [
        {'nodeid': 'tests/test_x.py::test_a[1]', 'deferred': 'why'}, {'nodeid': 'tests/test_x.py::test_b', 'deferred': 'why'}])
    assert summary.read_text() == '### 2 tests left out of this pull-request run\n\n- 2: why (`tests/test_x.py`)\n\n'
