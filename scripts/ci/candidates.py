#!/usr/bin/env python3
"""Fetch trusted Actions candidates and reuse full checks for an identical tree.

Push and PR checks of a commit whose full release candidate is already running wait for it
(bounded, on a hosted runner) instead of competing with it for the self-hosted runners, then
reuse it only with the complete proof below.

A push with no such candidate takes over the jobs that a pull request run of this repository
already passed on the identical tree (`checked_jobs`). Anything else runs the ordinary checks.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import time

spec = importlib.util.spec_from_file_location('candidate_release_gate', Path(__file__).with_name('release_gate.py'))
gate = importlib.util.module_from_spec(spec)
spec.loader.exec_module(gate)


#: Consecutive failed API calls that end a wait: a long wait outlives a brief outage.
MAX_API_FAILURES = 5
#: Seconds to keep looking for the candidate of a commit that usually gets one.
DISPATCH_GRACE = 45.0


def api(path: str):
    return json.loads(subprocess.check_output(['gh', 'api', path], text=True))


def repository() -> str:
    name = os.environ['GITHUB_REPOSITORY']
    if not re.fullmatch(r'[\w.-]+/[\w.-]+', name):
        raise ValueError('Invalid Actions repository.')
    return name


def trusted_run(run_id: str, workflow: str, *, commit: str | None = None) -> dict:
    if not str(run_id).isdigit():
        raise ValueError('Use a numeric Actions run ID.')
    repo = repository()
    run = api(f'repos/{repo}/actions/runs/{run_id}')
    if (run['conclusion'] != 'success' or run['event'] != 'workflow_dispatch'
            or run['path'].split('@')[0] != f'.github/workflows/{workflow}'
            or run.get('head_repository', {}).get('full_name') != repo
            or (commit is not None and run['head_sha'] != commit)):
        raise ValueError('The candidate must be a successful trusted run at the requested source '
                         f'(status {run.get("status")}, conclusion {run["conclusion"]}).')
    return run


def available(run_id: str) -> set[str]:
    names = set()
    page = 1
    while True:
        rows = api(f'repos/{repository()}/actions/runs/{run_id}/artifacts?per_page=100&page={page}')['artifacts']
        names.update(row['name'] for row in rows if not row['expired'])
        if len(rows) < 100:
            return names
        page += 1


def download(run_id: str, output: Path, *names: str) -> None:
    output.mkdir(parents=True, exist_ok=True)
    command = ['gh', 'run', 'download', str(run_id), '--repo', repository(), '--dir', str(output)]
    for name in names:
        command.extend(['--name', name])
    subprocess.run(command, check=True)


def candidate_runs(head: str) -> list[dict]:
    """Every dispatched release run at this exact commit, finished or not, newest first.

    Not filtered by status in the request: that listing can miss a run that has just finished.
    """
    if not re.fullmatch('[0-9a-f]{40}', head):
        raise ValueError('Use the full head SHA.')
    runs = api(f'repos/{repository()}/actions/workflows/release.yaml/runs?head_sha={head}'
               '&event=workflow_dispatch&per_page=100')['workflow_runs']
    return sorted((run for run in runs if run.get('head_sha') == head), key=lambda run: -run['id'])


def concluded(run_id: int) -> bool:
    """Whether the run itself (not a listing) reports its final result."""
    run = api(f'repos/{repository()}/actions/runs/{run_id}')
    return run.get('status') == 'completed' and bool(run.get('conclusion'))


def wait_for_candidates(head: str, minutes: float, *, grace: float = 0.0, poll: float = 30.0,
                        clock=time.monotonic, sleep=time.sleep) -> list[int]:
    """Wait at most `minutes` for candidates running at `head` and return their run IDs.

    Never starts one. `grace` is how many seconds to keep looking for a first candidate: a run
    dispatched right after a push is not listed at once. A PR merge tree that differs from the
    head commit's tree can never reuse that candidate, so it runs its ordinary checks at once.
    """
    head_tree = api(f'repos/{repository()}/commits/{head}')['commit']['tree']['sha']
    if gate.artifacts.checkout()['tree'] != head_tree:
        return []
    started = clock()
    deadline = started + minutes * 60
    known: set[int] = set()
    failures = 0
    while True:
        try:
            listed = candidate_runs(head)
            known.update(run['id'] for run in listed if not run.get('conclusion'))
            pending = [run_id for run_id in sorted(known) if not concluded(run_id)]
            failures = 0
        except subprocess.CalledProcessError:
            failures += 1
            if failures == MAX_API_FAILURES:
                raise
            listed, pending = [], sorted(known)
        if pending:
            print(f'Waiting for release candidate run(s) {pending} at {head}.', flush=True)
            pause = poll
        elif not failures and (known or listed or clock() - started >= grace):
            break
        else:
            pause = min(poll, 10.0)
        remaining = deadline - clock()
        if remaining <= 0:
            break
        sleep(min(pause, remaining))
    return sorted(known)


def reuse(head: str, output: Path, waited: list[int] = ()) -> dict | None:
    """The first successful candidate at `head` with the complete proof for this checkout.

    `waited` runs are read directly, whatever the listing says about them.
    """
    listed = [run['id'] for run in candidate_runs(head) if run.get('conclusion') == 'success']
    for run_id in dict.fromkeys([*sorted(waited, reverse=True), *listed]):
        try:
            trusted_run(str(run_id), 'release.yaml', commit=head)
            names = available(str(run_id))
            required, _ = gate.expected_catalog()
            if missing := (required.keys() | {'release-candidate-manifest'}) - names:
                raise ValueError(f'Missing or expired artifacts: {sorted(missing)}')
            directory = output / str(run_id)
            download(str(run_id), directory, 'release-candidate-manifest')
            manifest = directory / 'release-candidate.json'
            record = gate.equivalent(manifest)
            if (record.get('run_id') != str(run_id) or record.get('repository') != repository()
                    or record['source']['commit'] != head):
                raise ValueError('The manifest names another run, repository or commit.')
            return record
        except (ValueError, OSError, KeyError, TypeError, subprocess.SubprocessError) as error:
            print(f'Release candidate run {run_id} is not reused: {error}', flush=True)
    return None


def checked_jobs(workflow: str) -> tuple[str, list[str]]:
    """The newest successful pull request run of `workflow` on this exact tree, and the jobs it passed.

    A pull request run names the tree it tested (its merge commit's, which no API field reports)
    in an artifact, `checked-tree-<tree>`. The name alone proves nothing: the run that holds it must
    be a finished, successful run of the same workflow for a branch of this repository, never of
    a fork. Skipped jobs are not in the result, so the caller still runs them if it needs them.
    """
    repo = repository()
    tree = gate.artifacts.checkout()['tree']
    rows = api(f'repos/{repo}/actions/artifacts?name=checked-tree-{tree}&per_page=100')['artifacts']
    runs = {row['workflow_run']['id'] for row in rows
            if row['name'] == f'checked-tree-{tree}' and not row['expired']}
    for run_id in sorted(runs, reverse=True):
        run = api(f'repos/{repo}/actions/runs/{run_id}')
        if (run['status'] != 'completed' or run['conclusion'] != 'success' or run['event'] != 'pull_request'
                or run['path'].split('@')[0] != f'.github/workflows/{workflow}'
                or (run.get('head_repository') or {}).get('full_name') != repo):
            continue
        jobs = api(f'repos/{repo}/actions/runs/{run_id}/jobs?filter=latest&per_page=100')['jobs']
        return str(run_id), sorted(job['name'] for job in jobs if job['conclusion'] == 'success')
    return '', []


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--head-sha', required=True)
    parser.add_argument('--github-output', type=Path, required=True)
    parser.add_argument('--wait-minutes', type=float, default=0.0,
                        help='Wait this long for a candidate already running at this commit.')
    parser.add_argument('--event', default=os.environ.get('GITHUB_EVENT_NAME', ''))
    parser.add_argument('--head-ref', default='', help='The branch pushed, or the PR\'s head branch.')
    parser.add_argument('--workflow', default='',
                        help='On a push, take over the jobs a PR run of this workflow file passed on this tree.')
    args = parser.parse_args()
    # A release is dispatched right after its push to `main` or to its `release/*` branch.
    grace = DISPATCH_GRACE if args.event == 'push' or args.head_ref.startswith('release/') else 0.0
    # An unavailable candidate falls back to the ordinary checks, never to a skip.
    try:
        waited = []
        if args.wait_minutes > 0:
            waited = wait_for_candidates(args.head_sha, args.wait_minutes, grace=grace)
        with tempfile.TemporaryDirectory(prefix='mrsm-candidate-') as temp:
            record = reuse(args.head_sha, Path(temp), waited)
    except (ValueError, OSError, KeyError, subprocess.SubprocessError) as error:
        print(f'Cannot look for a release candidate: {error}', flush=True)
        record = None
    checked_run, passed = '', []
    if record is None and args.event == 'push' and args.workflow:
        try:
            checked_run, passed = checked_jobs(args.workflow)
        except (ValueError, OSError, KeyError, TypeError, subprocess.SubprocessError) as error:
            print(f'Cannot look for a pull request run of this tree: {error}', flush=True)
    with args.github_output.open('a') as stream:
        stream.write(f'reused={str(record is not None).lower()}\n')
        stream.write(f'candidate_run_id={record["run_id"] if record else ""}\n')
        stream.write(f'passed_jobs={json.dumps(passed)}\n')
    runs = f'https://github.com/{repository()}/actions/runs'
    if record:
        message = f'Full release checks reused for identical tree {record["source"]["tree"]}: {runs}/{record["run_id"]}'
    elif passed:
        message = f'Pull request run {runs}/{checked_run} passed these jobs on the identical tree: {", ".join(passed)}'
    else:
        message = 'No complete, current candidate matches this tree; ordinary checks run.'
    print(message)
    if summary := os.environ.get('GITHUB_STEP_SUMMARY'):
        with Path(summary).open('a') as stream:
            stream.write(message + '\n')


if __name__ == '__main__':
    main()
