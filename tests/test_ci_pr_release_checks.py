"""
The checks that used to run only in a release candidate and now also run earlier: the isolated-member
workflow gate on pull requests (`pytest.yaml` calls `isolated-gate.yaml`) and `cargo check` for macOS
after a merge (`macos-check.yaml`).
"""

import os
import re
import runpy
import subprocess

import pytest

from tests.test_workflows_packaging import REPO, WORKFLOWS, _evaluate_actions, _load, _step, _triggers


def test_pull_requests_run_the_isolated_gate_on_the_test_artifacts():
    job = _load('pytest.yaml')['jobs']['isolated-gate']
    assert job['uses'] == './.github/workflows/isolated-gate.yaml'
    assert set(job['needs']) == {'changes', 'artifacts'}, 'nothing else is built for it'
    assert job['with'] == {
        'profile': 'ci', 'artifacts_run_id': "${{ format('{0}', github.run_id) }}",
        'local_attempt': '${{ needs.artifacts.outputs.local_attempt }}',
    }
    values = {'needs.changes.outputs.isolated_gate': 'true', 'github.event_name': 'pull_request',
              'github.repository': 'project/repo', 'github.event.pull_request.head.repo.full_name': 'outside/fork'}
    assert _evaluate_actions(job['if'], values) is False, 'fork code never reaches the self-hosted runners'
    values['github.event.pull_request.head.repo.full_name'] = 'project/repo'
    assert _evaluate_actions(job['if'], values) is True
    assert _evaluate_actions(job['if'], {**values, 'needs.changes.outputs.isolated_gate': 'false'}) is False
    plan = runpy.run_path(str(REPO / 'scripts' / 'ci' / 'test_plan.py'), run_name='test_plan')
    gate = _load('isolated-gate.yaml')['jobs']['scenario']
    assert plan['ISOLATED_GATE_JOB'] == f"isolated-gate / {gate['name']}"


@pytest.mark.parametrize('profile,attempt', [('release', ''), ('ci', ''), ('ci', '1')])
def test_the_isolated_gate_takes_only_the_artifacts_its_caller_has(profile, attempt):
    workflow = _load('isolated-gate.yaml')
    inputs = _triggers(workflow)['workflow_call']['inputs']
    assert inputs['profile']['default'] == 'release' and inputs['local_attempt']['default'] == ''
    assert 'with' in _load('release.yaml')['jobs']['isolated-gate']
    assert set(_load('release.yaml')['jobs']['isolated-gate']['with']) == {'artifacts_run_id'}, 'the shipping profile'
    job = workflow['jobs']['scenario']
    values = {'inputs.profile': profile, 'inputs.local_attempt': attempt}
    for name in ('PYTEST_WHEEL_PROFILE', 'PYTEST_BINARY_PROFILE'):
        assert _evaluate_actions(job['env'][name], values) == profile
        assert _evaluate_actions(job['env'][name], {**values, 'inputs.profile': ''}) == 'release', 'a manual run'
    wheel, binary, fixture = [bool(_evaluate_actions(s['if'], values)) for s in job['steps']
                              if 'download-artifact' in str(s.get('uses', ''))]
    assert wheel == binary == (not attempt) and fixture == (profile == 'release')
    fetch = _step(job, 'Take the verified artifacts from this host')
    assert bool(_evaluate_actions(fetch['if'], values)) is bool(attempt)
    prepare = _step(job, 'Prepare the environment')['env']
    assert _evaluate_actions(prepare['MRSM_TEST_CONSOLE'], values) == ('1' if fixture else '0')
    assert prepare['MRSM_TEST_CONSOLE_CREDENTIALS'] == '1', 'the browser is prepared either way'
    scenario = (REPO / 'tests/console/test_isolated_member_workflow.py').read_text()
    assert "Server('isolated-gate', native=False" in scenario, 'the scenario needs no native fixture'
    assert job['env']['MRSM_TEST_CONSOLE'] == '1' and job['env']['MRSM_TEST_ISOLATED_GATE'] == '1'


@pytest.fixture(scope='module')
def macos():
    return _load('macos-check.yaml')


@pytest.mark.parametrize('variable,mac', [('self-hosted', True), ('hosted', False), ('', False)])
def test_the_macos_check_runs_after_a_merge_and_nothing_waits_for_it(macos, variable, mac):
    ### Never on a pull request: a busy Mac would mark it as failed, and fork code must not reach the Mac.
    assert _triggers(macos) == {'push': {'branches': ['main']}}
    for path in WORKFLOWS.glob('*.yaml'):
        assert 'workflows/macos-check.yaml' not in re.sub(r'(?m)^\s*#.*$', '', path.read_text()), path.name
    assert 'concurrency' not in macos, 'a docs-only merge must not cancel a waiting check'
    job = macos['jobs']['check']
    assert job['concurrency'] == {'group': 'macos-check', 'cancel-in-progress': True}
    expected = ['self-hosted', 'macOS', 'ARM64', 'mrsm-mac'] if mac else 'macos-latest'
    assert _evaluate_actions(job['runs-on'], {'vars.MACOS_RUNNER': variable}) == expected
    assert _evaluate_actions(job['if'], {'needs.changes.outputs.rust': 'false'}) is False
    assert _step(job, 'cargo check')['run'] == 'scripts/rust/ci.sh check'
