"""Only successful same-repository candidates can replace PR checks."""
from copy import deepcopy
import importlib.util
import json
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location('test_candidates', Path(__file__).resolve().parents[1] / 'scripts/ci/candidates.py')
candidates = importlib.util.module_from_spec(spec)
spec.loader.exec_module(candidates)
HEAD = 'a' * 40
REPO = 'owner/project'
RUN = {'id': 123, 'head_sha': HEAD, 'conclusion': 'success', 'event': 'workflow_dispatch',
       'path': '.github/workflows/release.yaml', 'head_repository': {'full_name': REPO}}


@pytest.mark.parametrize('field,value', [
    ('head_sha', 'b' * 40), ('conclusion', 'failure'), ('event', 'push'),
    ('path', '.github/workflows/pytest.yaml'), ('head_repository', {'full_name': 'fork/project'}),
])
def test_an_untrusted_or_wrong_source_run_cannot_supply_proof(monkeypatch, field, value):
    monkeypatch.setenv('GITHUB_REPOSITORY', REPO)
    run = deepcopy(RUN)
    run[field] = value
    monkeypatch.setattr(candidates, 'api', lambda path: run)
    with pytest.raises(ValueError, match='successful trusted run'):
        candidates.trusted_run('123', 'release.yaml', commit=HEAD)


def test_expired_payloads_are_not_available(monkeypatch):
    monkeypatch.setenv('GITHUB_REPOSITORY', REPO)
    monkeypatch.setattr(candidates, 'api', lambda path: {'artifacts': [
        {'name': 'release-candidate-manifest', 'expired': False},
        {'name': 'wheels-ubuntu-latest', 'expired': True},
    ]})
    assert candidates.available('123') == {'release-candidate-manifest'}


@pytest.mark.parametrize('damage', [None, 'expired_payload', 'wrong_run', 'wrong_repo', 'wrong_tree'])
def test_pr_reuse_falls_back_unless_all_proof_matches(monkeypatch, tmp_path, damage):
    monkeypatch.setenv('GITHUB_REPOSITORY', REPO)
    record = {'run_id': '123', 'repository': REPO, 'source': {'commit': HEAD, 'tree': 'b' * 40}}
    if damage == 'wrong_run': record['run_id'] = '999'
    if damage == 'wrong_repo': record['repository'] = 'fork/project'
    def api(path):
        return {'workflow_runs': [RUN]} if '/workflows/' in path else RUN
    monkeypatch.setattr(candidates, 'api', api)
    monkeypatch.setattr(candidates.gate, 'expected_catalog', lambda: ({'wheel': {}}, {}))
    monkeypatch.setattr(candidates, 'available', lambda run: {'release-candidate-manifest'} | (
        set() if damage == 'expired_payload' else {'wheel'}))
    def download(run, directory, *names):
        directory.mkdir(parents=True)
        (directory / 'release-candidate.json').write_text(json.dumps(record))
    monkeypatch.setattr(candidates, 'download', download)
    def equivalent(path):
        if damage == 'wrong_tree': raise ValueError('different merge tree')
        return json.loads(path.read_text())
    monkeypatch.setattr(candidates.gate, 'equivalent', equivalent)
    result = candidates.reuse(HEAD, tmp_path)
    assert (result is not None) == (damage is None)


class Actions:
    """A fake Actions API: each release run finishes at its time on a clock that `sleep` advances."""

    def __init__(self, monkeypatch, runs, *, checkout_tree='c' * 40, listed_after=0.0, listing=None):
        #: {run ID: (finish time or None, conclusion)}
        self.runs, self.listed_after, self.listing = runs, listed_after, listing
        self.now, self.sleeps, self.paths, self.failures = 0.0, [], [], 0
        monkeypatch.setenv('GITHUB_REPOSITORY', REPO)
        monkeypatch.setattr(candidates, 'api', self.api)
        monkeypatch.setattr(candidates.gate.artifacts, 'checkout', lambda: {'commit': HEAD, 'tree': checkout_tree})

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds

    def run(self, run_id):
        finish, conclusion = self.runs[run_id]
        done = finish is not None and self.now >= finish
        return {**RUN, 'id': run_id, 'status': 'completed' if done else 'in_progress',
                'conclusion': conclusion if done else None}

    def api(self, path):
        self.paths.append(path)
        if self.failures:
            self.failures -= 1
            raise candidates.subprocess.CalledProcessError(1, ['gh'])
        if '/commits/' in path:
            return {'commit': {'tree': {'sha': 'c' * 40}}}
        if '/workflows/' in path:
            assert f'head_sha={HEAD}' in path and 'event=workflow_dispatch' in path
            rows = [self.run(i) for i in self.runs] if self.now >= self.listed_after else []
            return {'workflow_runs': [*(self.listing(self, rows) if self.listing else rows),
                                      {**RUN, 'id': 99, 'head_sha': 'b' * 40, 'conclusion': None}]}
        return self.run(int(path.rsplit('/', 1)[1]))

    def wait(self, minutes, **options):
        return candidates.wait_for_candidates(HEAD, minutes, clock=lambda: self.now, sleep=self.sleep, **options)


def test_a_merge_tree_that_cannot_reuse_the_candidate_does_not_wait(monkeypatch):
    actions = Actions(monkeypatch, {7: (None, None)}, checkout_tree='d' * 40)
    assert actions.wait(75, grace=45) == [] and actions.sleeps == []


def test_waiting_stops_when_every_candidate_at_the_commit_has_a_result(monkeypatch):
    actions = Actions(monkeypatch, {7: (50, 'success'), 8: (20, 'cancelled')})
    assert actions.wait(10) == [7, 8]
    assert actions.sleeps == [30, 30]
    with pytest.raises(ValueError, match='full head SHA'):
        candidates.candidate_runs('main')


def test_waiting_is_bounded(monkeypatch):
    actions = Actions(monkeypatch, {7: (None, None)})
    assert actions.wait(1.75) == [7]
    assert sum(actions.sleeps) == 105  # Never past the deadline: then the ordinary checks run.


def test_a_finished_run_the_listing_does_not_show_as_successful_yet_is_reused(monkeypatch, tmp_path):
    """The listing lags behind the run: it loses its status first, then reports the run without a result."""
    def lagging(actions, rows):
        return [{**row, 'status': 'completed', 'conclusion': None} if actions.now >= 60 else row for row in rows]
    actions = Actions(monkeypatch, {7: (90, 'success')}, listing=lagging)
    waited = actions.wait(10)
    assert waited == [7] and actions.now == 90, 'the listing said "completed" 30 seconds too early'
    monkeypatch.setattr(candidates.gate, 'expected_catalog', lambda: ({}, {}))
    monkeypatch.setattr(candidates, 'available', lambda run: {'release-candidate-manifest'})
    record = {'run_id': '7', 'repository': REPO, 'source': {'commit': HEAD, 'tree': 'c' * 40}}
    def download(run, directory, *names):
        directory.mkdir(parents=True)
        (directory / 'release-candidate.json').write_text(json.dumps(record))
    monkeypatch.setattr(candidates, 'download', download)
    monkeypatch.setattr(candidates.gate, 'equivalent', lambda path: json.loads(path.read_text()))
    assert candidates.reuse(HEAD, tmp_path / 'listing') is None
    assert candidates.reuse(HEAD, tmp_path / 'direct', waited) == record
    assert not any('status=' in path for path in actions.paths)


def test_a_waited_run_that_failed_is_not_reused(monkeypatch, tmp_path, capsys):
    actions = Actions(monkeypatch, {7: (30, 'failure')})
    assert candidates.reuse(HEAD, tmp_path, actions.wait(10)) is None
    assert 'run 7 is not reused' in capsys.readouterr().out, 'the log says why'


def test_a_candidate_dispatched_right_after_the_push_is_found(monkeypatch):
    actions = Actions(monkeypatch, {7: (100, 'success')}, listed_after=15)
    assert actions.wait(10) == [], 'an ordinary PR does not look twice'
    assert actions.sleeps == []
    assert actions.wait(10, grace=45) == [7]
    assert actions.now >= 100


def test_looking_for_a_first_candidate_ends_with_the_grace_period(monkeypatch):
    actions = Actions(monkeypatch, {})
    assert actions.wait(10, grace=45) == []
    assert 45 <= actions.now < 60


def test_a_brief_api_outage_does_not_end_the_wait_but_a_long_one_does(monkeypatch):
    actions = Actions(monkeypatch, {7: (200, 'success')})
    sleep = actions.sleep
    def outage(seconds):
        sleep(seconds)
        if actions.now == 60:
            actions.failures = candidates.MAX_API_FAILURES - 1
    actions.sleep = outage
    assert actions.wait(10) == [7]
    def down(seconds):
        sleep(seconds)
        actions.failures = 1000
    actions.now, actions.sleep = 0.0, down
    with pytest.raises(candidates.subprocess.CalledProcessError):
        actions.wait(10)


def _main(monkeypatch, tmp_path, *args):
    output = tmp_path / 'output'
    monkeypatch.setenv('GITHUB_REPOSITORY', REPO)
    monkeypatch.delenv('GITHUB_STEP_SUMMARY', raising=False)
    monkeypatch.setattr('sys.argv', ['candidates.py', '--head-sha', HEAD, '--github-output', str(output), *args])
    candidates.main()
    return dict(line.split('=', 1) for line in output.read_text().splitlines())


@pytest.mark.parametrize('event,branch,expected', [
    ('push', 'main', True), ('pull_request', 'release/5.3.1', True), ('pull_request', 'fix/a-bug', False),
])
def test_only_commits_that_usually_get_a_candidate_look_again(monkeypatch, tmp_path, event, branch, expected):
    seen = []
    monkeypatch.setattr(candidates, 'wait_for_candidates', lambda head, minutes, *, grace: seen.append(grace) or [])
    monkeypatch.setattr(candidates, 'reuse', lambda head, directory, waited: None)
    _main(monkeypatch, tmp_path, '--wait-minutes', '120', '--event', event, '--head-ref', branch)
    assert (seen[0] > 0) is expected


def test_a_failed_wait_falls_back_to_the_ordinary_checks(monkeypatch, tmp_path):
    def broken(head, minutes, *, grace):
        raise candidates.subprocess.CalledProcessError(1, ['gh'])
    monkeypatch.setattr(candidates, 'wait_for_candidates', broken)
    monkeypatch.setattr(candidates, 'reuse', lambda *args: pytest.fail('no reuse after a failed wait'))
    outputs = _main(monkeypatch, tmp_path, '--wait-minutes', '75', '--event', 'pull_request')
    assert outputs == {'reused': 'false', 'candidate_run_id': '', 'passed_jobs': '[]'}


# ---------------------------------------------------------------------------------------------
# A push takes over the jobs a pull request run passed on the same tree
# ---------------------------------------------------------------------------------------------

TREE = 'c' * 40
PR_RUN = {'id': 50, 'status': 'completed', 'conclusion': 'success', 'event': 'pull_request',
          'path': '.github/workflows/rust.yaml@refs/pull/9/merge', 'head_repository': {'full_name': REPO}}
JOBS = [{'name': 'test', 'conclusion': 'success'}, {'name': 'frontcrate', 'conclusion': 'skipped'},
        {'name': 'duckdb (windows-11-arm)', 'conclusion': 'failure'}]


def _pr_run(monkeypatch, run, *, expired=False, name=f'checked-tree-{TREE}'):
    monkeypatch.setenv('GITHUB_REPOSITORY', REPO)
    monkeypatch.setattr(candidates.gate.artifacts, 'checkout', lambda: {'commit': HEAD, 'tree': TREE})
    def api(path):
        if '/artifacts?' in path:
            assert f'name=checked-tree-{TREE}&' in path
            return {'artifacts': [{'name': name, 'expired': expired, 'workflow_run': {'id': run['id']}}]}
        return {'jobs': JOBS} if '/jobs?' in path else run
    monkeypatch.setattr(candidates, 'api', api)


def test_a_push_takes_over_only_the_jobs_the_pull_request_run_passed(monkeypatch):
    _pr_run(monkeypatch, PR_RUN)
    assert candidates.checked_jobs('rust.yaml') == ('50', ['test'])


@pytest.mark.parametrize('field,value', [
    ('head_repository', {'full_name': 'fork/project'}), ('head_repository', None),
    ('conclusion', 'failure'), ('status', 'in_progress'), ('event', 'push'),
    ('path', '.github/workflows/pytest.yaml'),
])
def test_a_fork_or_unfinished_or_unrelated_run_supplies_no_jobs(monkeypatch, field, value):
    _pr_run(monkeypatch, {**PR_RUN, field: value})
    assert candidates.checked_jobs('rust.yaml') == ('', [])


@pytest.mark.parametrize('damage', [{'expired': True}, {'name': 'checked-tree-' + 'd' * 40}])
def test_an_expired_or_other_tree_supplies_no_jobs(monkeypatch, damage):
    _pr_run(monkeypatch, PR_RUN, **damage)
    assert candidates.checked_jobs('rust.yaml') == ('', [])


@pytest.mark.parametrize('event,expected', [('push', '["test"]'), ('pull_request', '[]')])
def test_pull_requests_never_take_over_another_runs_jobs(monkeypatch, tmp_path, event, expected):
    monkeypatch.setattr(candidates, 'reuse', lambda head, directory, waited: None)
    monkeypatch.setattr(candidates, 'checked_jobs', lambda workflow: ('50', ['test']))
    outputs = _main(monkeypatch, tmp_path, '--event', event, '--workflow', 'rust.yaml')
    assert outputs['reused'] == 'false' and outputs['passed_jobs'] == expected


def test_a_complete_candidate_is_preferred_and_an_api_error_runs_everything(monkeypatch, tmp_path):
    def broken(workflow):
        raise candidates.subprocess.CalledProcessError(1, ['gh'])
    monkeypatch.setattr(candidates, 'checked_jobs', broken)
    monkeypatch.setattr(candidates, 'reuse', lambda head, directory, waited: None)
    outputs = _main(monkeypatch, tmp_path, '--event', 'push', '--workflow', 'rust.yaml')
    assert outputs == {'reused': 'false', 'candidate_run_id': '', 'passed_jobs': '[]'}
    monkeypatch.setattr(candidates, 'checked_jobs', lambda workflow: pytest.fail('not needed'))
    monkeypatch.setattr(candidates, 'reuse',
                        lambda head, directory, waited: {'run_id': '7', 'source': {'tree': TREE}})
    (tmp_path / 'output').unlink()
    assert _main(monkeypatch, tmp_path, '--event', 'push', '--workflow', 'rust.yaml')['reused'] == 'true'


@pytest.mark.parametrize('workflow', ['rust.yaml', 'pytest.yaml'])
def test_push_and_pr_checks_wait_for_a_running_candidate_within_their_timeout(workflow):
    from meerschaum.utils.yaml import yaml
    path = Path(__file__).resolve().parents[1] / '.github/workflows' / workflow
    job = yaml.safe_load(path.read_text())['jobs']['changes']
    step = next(s for s in job['steps'] if s.get('id') == 'reuse')
    assert "github.event_name == 'push' && github.ref_type == 'branch'" in step['if']
    assert 'github.event.pull_request.head.repo.full_name == github.repository' in step['if']
    assert step['env']['HEAD_SHA'] == '${{ github.event.pull_request.head.sha || github.sha }}'
    wait = float(step['run'].split('--wait-minutes ')[1].split()[0])
    assert 107 < wait, 'the slowest candidate run so far took 107 minutes'
    assert wait + 10 <= job['timeout-minutes']
    assert f'--workflow {workflow}' in step['run'] and '--head-ref "$HEAD_REF"' in step['run']


@pytest.mark.parametrize('workflow', ['rust.yaml', 'pytest.yaml'])
def test_same_repository_pull_request_runs_name_the_tree_they_test(workflow):
    from meerschaum.utils.yaml import yaml
    path = Path(__file__).resolve().parents[1] / '.github/workflows' / workflow
    steps = yaml.safe_load(path.read_text())['jobs']['changes']['steps']
    tree = next(step for step in steps if step.get('id') == 'tree')
    assert "github.event_name == 'pull_request'" in tree['if']
    assert 'github.event.pull_request.head.repo.full_name == github.repository' in tree['if']
    assert "git rev-parse 'HEAD^{tree}'" in tree['run']
    upload = next(step for step in steps if 'upload-artifact' in step.get('uses', ''))
    assert upload['with']['name'] == 'checked-tree-${{ steps.tree.outputs.tree }}'
    assert upload['with']['retention-days'] <= 7 and upload['continue-on-error'] is True
    plan = next(step for step in steps if step.get('id') in ('changes', 'plan'))
    assert plan['env']['PASSED_JOBS'] == '${{ steps.reuse.outputs.passed_jobs }}'
    assert '--passed-jobs "$PASSED_JOBS"' in plan['run']
