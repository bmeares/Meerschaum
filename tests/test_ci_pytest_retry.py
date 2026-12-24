"""The one retry of a CI lane: what gets it, what never does, and how a flaky test is reported."""

import json
import os
from pathlib import Path
import subprocess
import sys
from xml.etree import ElementTree

import pytest

from scripts.ci import pytest_retry

REPO = Path(__file__).resolve().parents[1]
SUITE = '''
import os, pathlib, pytest
SEEN = pathlib.Path(__file__).with_name('seen')

def test_steady():
    pass

@pytest.mark.parametrize('case', ['a::b[c]'])
def test_flaky(case):
    if not SEEN.exists():
        SEEN.touch()
        assert False

def test_other():
    if os.environ.get('OTHER') == 'fails':
        assert False
    if os.environ.get('OTHER') == 'skips' and pathlib.Path(__file__).with_name('ran').exists():
        pytest.skip('later')
    pathlib.Path(__file__).with_name('ran').touch()
    assert os.environ.get('OTHER') != 'skips'

def test_token():
    assert os.environ.get('OTHER') != 'token'

def test_worker():
    if os.environ.get('OTHER') == 'crashes':
        os._exit(3)
'''


@pytest.fixture
def lane(tmp_path):
    """Run a small suite like `scripts/test.sh` does: the lane, then its retry after exit code 1."""
    (tmp_path / 'test_suite.py').write_text(SUITE)
    (tmp_path / 'pytest.ini').write_text('[pytest]\n')

    def run(scope='release', other=''):
        env = {key: value for key, value in os.environ.items() if not key.startswith('PYTEST_')}
        env |= {'PYTHONPATH': str(REPO), 'OTHER': other, 'GITHUB_STEP_SUMMARY': str(tmp_path / 'summary.md')}
        arguments = ['-p', 'no:cacheprovider', '-p', 'scripts.ci.pytest_shard', '--dist', 'loadfile',
                     f'--mrsm-scope={scope}', '--junitxml=results.xml']
        first = subprocess.run(
            [sys.executable, '-m', 'pytest', '-n', '2', '-p', 'scripts.ci.pytest_retry',
             '--mrsm-failures', 'failures.json', *arguments], cwd=tmp_path, env=env, capture_output=True, text=True)
        assert first.returncode == 1, first.stdout + first.stderr
        return subprocess.run([sys.executable, '-m', 'scripts.ci.pytest_retry', 'failures.json', '--', *arguments],
                              cwd=tmp_path, env=env, capture_output=True, text=True)
    return run


def test_a_flaky_test_passes_on_its_retry_and_is_reported(lane, tmp_path):
    result = lane()
    assert result.returncode == 0, result.stdout + result.stderr
    name = 'test_suite.py::test_flaky[a::b[c]]'
    assert f'::warning title=Flaky test::{name} passed only on its retry' in result.stdout
    assert (tmp_path / 'summary.md').read_text() == (
        f'### Flaky Python tests (passed only on their retry)\n\n- `{name}`\n\n')
    cases = {case.get('name'): case for case in ElementTree.parse(tmp_path / 'results.xml').iter('testcase')}
    assert len(cases) == 5 and cases['test_flaky[a::b[c]]'].find('flakyFailure') is not None
    assert not any(case.find('failure') is not None for case in cases.values())


@pytest.mark.parametrize('scope,other,said', [
    ('release', 'fails', 'Retrying 2 failed tests once'),
    ('release', 'skips', 'Retrying 2 failed tests once'),
    ('release', 'token', 'test_token is about access, credentials or lost data'),
    ('release', 'crashes', 'test_worker crashed its worker'),
    ('nightly', '', 'a nightly run counts flaky tests as failures'),
])
def test_a_lane_stays_red(lane, tmp_path, scope, other, said):
    result = lane(scope, other)
    assert result.returncode == 1 and said in result.stdout, result.stdout + result.stderr
    assert not (tmp_path / 'summary.md').exists() and 'Flaky test' not in result.stdout
    assert ElementTree.parse(tmp_path / 'results.xml').find('.//failure') is not None


def test_many_failures_are_not_flakes():
    record = {'scope': 'pull-request', 'broken': [], 'failed': [f'tests/test_x.py::test_{n}' for n in range(11)]}
    assert pytest_retry.refusal(record) == '11 tests failed'
    assert pytest_retry.refusal(record | {'failed': record['failed'][:10]}) is None


def test_a_run_that_died_gets_no_retry(tmp_path, capsys):
    assert pytest_retry.main(tmp_path / 'failures.json', []) == 1
    assert 'ended before' in capsys.readouterr().out
    (tmp_path / 'failures.json').write_text(json.dumps({'scope': 'release', 'broken': [], 'failed': [], 'results': None}))
    assert pytest_retry.main(tmp_path / 'failures.json', []) == 1
