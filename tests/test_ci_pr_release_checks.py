"""
The checks that used to run only in a release candidate and now also run on pull requests: the
isolated-member workflow gate (`pytest.yaml` calls `isolated-gate.yaml`) and `cargo check` for macOS
(`macos-check.yaml`).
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


@pytest.mark.parametrize('repository,variable,mac', [
    ('project/repo', 'self-hosted', True), ('project/repo', 'hosted', False), ('project/repo', '', False),
    ('outside/fork', 'self-hosted', False),
])
def test_the_macos_check_never_runs_fork_code_on_the_self_hosted_mac(macos, repository, variable, mac):
    assert set(_triggers(macos)) == {'pull_request'}
    values = {'github.event.pull_request.head.repo.full_name': repository, 'github.repository': 'project/repo',
              'vars.MACOS_RUNNER': variable}
    expected = ['self-hosted', 'macOS', 'ARM64', 'mrsm-mac'] if mac else 'macos-latest'
    job = macos['jobs']['check']
    assert _evaluate_actions(job['runs-on'], values) == expected
    assert _evaluate_actions(job['if'], {'needs.changes.outputs.rust': 'false'}) is False
    assert _step(job, 'cargo check')['run'] == 'scripts/rust/ci.sh check'


def test_nothing_waits_for_the_macos_check(macos, tmp_path):
    ### A run of its own: a job queued for a Mac keeps only this run open, and `give-up` ends that.
    for path in WORKFLOWS.glob('*.yaml'):
        assert 'workflows/macos-check.yaml' not in re.sub(r'(?m)^\s*#.*$', '', path.read_text()), path.name
    jobs = macos['jobs']
    assert set(jobs) == {'changes', 'check', 'give-up'} and jobs['check']['needs'] == 'changes'
    give_up = jobs['give-up']
    assert give_up['runs-on'] == 'ubuntu-latest' and give_up['needs'] == 'changes'
    assert give_up['permissions'] == {'actions': 'write'} and macos['permissions'] == {'contents': 'read'}
    assert not any('checkout' in str(step.get('uses', '')) for step in give_up['steps'])
    script = give_up['steps'][0]['run']
    assert f"== \"{jobs['check']['name']}\"" in script and 'SECONDS + 600' in script

    def run(status):
        calls = tmp_path / f'calls-{status}'
        gh = tmp_path / 'gh'
        gh.write_text(f'#!/bin/sh\necho "$@" >> {calls}\ncase "$*" in *jobs*) echo {status};; esac\n')
        gh.chmod(0o755)
        env = {'PATH': f"{tmp_path}:{os.environ['PATH']}", 'GITHUB_REPOSITORY': 'project/repo', 'GITHUB_RUN_ID': '7'}
        subprocess.run(['bash', '-e', '-c', script.replace('+ 600', '+ 1').replace('sleep 20', 'sleep 1')],
                       env=env, check=True, capture_output=True, timeout=30)
        return 'runs/7/cancel' in calls.read_text()

    assert run('queued') is True
    assert run('in_progress') is False and run('completed') is False
