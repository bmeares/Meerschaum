#!/usr/bin/env python3
"""The isolated-member workflow gate's expected steps, its recorder and its verdict.

`tests/console/test_isolated_member_workflow.py` runs one isolated team member's whole workflow
(console, team terminal, local CLI and the negative checks of spec #328) and records a named
result for each step in a JSON file. `verify` compares that file with `EXPECTED_STEPS`, this
module's explicit manifest: the gate fails when any expected step is missing, skipped or failed,
when a step it does not expect was recorded, or when the run did not use the candidate's
artifacts (`--binary-manifest`, `--wheel-manifest`). A scenario that never ran (skipped,
collected nowhere, crashed before writing) leaves no passing steps, so it cannot pass.

    python scripts/ci/isolated_gate.py verify --results RESULTS.json \
        [--binary-manifest binary/provenance.json] [--wheel-manifest wheel/provenance.json]
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import sys
import time
import traceback
import zipfile

#: Every step of the gate, in the order the scenario runs them (spec #328, "Isolated-member
#: workflow gate"). The console's pipe steps follow the terminal's `install required`, which puts
#: the published plugin's dependency in the team's venv (an unpack install runs no code).
EXPECTED_STEPS = (
    'setup.require_sockets_sandbox',
    'console.publish_plugin_with_dependency',
    'console.publisher_on_own_and_shared_cards',
    'console.install_granted_plugin',
    'console.reinstall_granted_plugin',
    'console.uninstall_granted_plugin',
    'console.delete_owned_plugin',
    'negative.console_no_delete_on_another_owners_plugin',
    'negative.console_forged_delete_refused',
    'terminal.install_granted_plugin',
    'terminal.install_required',
    'console.register_pipe',
    'console.sync_from_detail_page',
    'console.job_completes_in_team_sandbox',
    'console.team_secret_reaches_job',
    'terminal.sync_pipe',
    'terminal.publish_from_team_directory',
    'terminal.delete_published_plugin',
    'negative.terminal_delete_another_owners_plugin_refused',
    'cli.publish_plugin',
    'cli.delete_plugin',
    'negative.cli_delete_another_owners_plugin_refused',
    'cli.sync_pipe',
    'negative.ungranted_plugin_cannot_run_or_write',
)
SCHEMA = 1
#: The extension inside the wheel, which the API host and workers load.
EXTENSION = 'meerschaum/_core/_native.abi3.so'


class GateError(ValueError):
    """The recorded results do not prove every expected step passed."""


def sha256(path: Path) -> str:
    with open(path, 'rb') as stream:
        return hashlib.file_digest(stream, 'sha256').hexdigest()


class Recorder:
    """
    Records each step's named result to `path` as it happens (rewritten after every step, so a
    crash leaves the steps reached so far). A step is a context manager:

        with recorder.step('console.register_pipe') as step:
            ...
            step.note(rows=1)

    A step that raises (an assertion, `pytest.fail`, or `pytest.skip`) is recorded as `failed`
    or `skipped` with its message, and the exception propagates. Steps must be expected, run
    once each, and run in `EXPECTED_STEPS` order.
    """

    def __init__(self, path: Path, *, artifacts: dict | None = None):
        self.path = Path(path)
        self.record = {
            'schema': SCHEMA, 'expected': list(EXPECTED_STEPS), 'artifacts': artifacts or {},
            'started': time.time(), 'steps': [],
        }
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._write()

    def _write(self) -> None:
        temporary = self.path.with_name(self.path.name + '.tmp')
        temporary.write_text(json.dumps(self.record, indent=2, sort_keys=True) + '\n')
        os.replace(temporary, self.path)

    def step(self, name: str) -> '_Step':
        if name not in EXPECTED_STEPS:
            raise GateError(f'Unexpected gate step {name!r}: add it to EXPECTED_STEPS first.')
        done = [entry['name'] for entry in self.record['steps']]
        if name in done:
            raise GateError(f'Gate step {name!r} ran twice.')
        position = EXPECTED_STEPS.index(name)
        if done and EXPECTED_STEPS.index(done[-1]) > position:
            raise GateError(f'Gate step {name!r} ran out of order (after {done[-1]!r}).')
        return _Step(self, name)

    def missing(self) -> list[str]:
        passed = {entry['name'] for entry in self.record['steps'] if entry['outcome'] == 'passed'}
        return [name for name in EXPECTED_STEPS if name not in passed]


class _Step:
    def __init__(self, recorder: Recorder, name: str):
        self.recorder = recorder
        self.name = name
        self.details: dict = {}

    def note(self, **details) -> None:
        self.details.update(details)

    def __enter__(self) -> '_Step':
        self.started = time.time()
        return self

    def __exit__(self, kind, error, trace) -> bool:
        outcome = 'passed'
        message = ''
        if kind is not None:
            skipped = kind.__name__ == 'Skipped'
            outcome = 'skipped' if skipped else 'failed'
            message = (str(error) or kind.__name__)[:4000]
            if not skipped:
                message += '\n' + ''.join(traceback.format_tb(trace))[-4000:]
        self.recorder.record['steps'].append({
            'name': self.name, 'outcome': outcome, 'seconds': round(time.time() - self.started, 3),
            'details': self.details, **({'message': message} if message else {}),
        })
        self.recorder._write()
        return False


def _manifest_files(path: Path) -> dict:
    manifest = json.loads(path.read_text())
    files = manifest.get('files')
    if not isinstance(files, dict) or not files:
        raise GateError(f'{path}: the provenance manifest lists no files.')
    return files


def verify(results: Path, *, binary_manifest: Path | None = None,
           wheel_manifest: Path | None = None) -> list[str]:
    """Raise `GateError` unless every expected step passed on the given artifacts."""
    try:
        record = json.loads(Path(results).read_text())
    except (OSError, ValueError) as error:
        raise GateError(f'No gate results at {results}: the scenario did not run ({error}).') from None
    if record.get('schema') != SCHEMA:
        raise GateError('Unknown gate results schema.')
    steps = record.get('steps')
    if not isinstance(steps, list):
        raise GateError('The gate results have no steps.')
    names = [entry.get('name') for entry in steps]
    problems = []
    if unexpected := sorted(set(names) - set(EXPECTED_STEPS)):
        problems.append(f'unexpected steps: {unexpected}')
    if duplicated := sorted({name for name in names if names.count(name) > 1}):
        problems.append(f'steps recorded more than once: {duplicated}')
    by_name = {entry.get('name'): entry for entry in steps}
    for name in EXPECTED_STEPS:
        entry = by_name.get(name)
        if entry is None:
            problems.append(f'{name}: missing')
        elif entry.get('outcome') != 'passed':
            first_line = (entry.get('message') or '').strip().splitlines()[:1]
            problems.append(f"{name}: {entry.get('outcome')} {first_line[0] if first_line else ''}".rstrip())
    artifacts = record.get('artifacts') or {}
    if binary_manifest is not None:
        files = _manifest_files(binary_manifest)
        digests = {entry['sha256'] for name, entry in files.items()
                   if name.startswith('mrsm') and not name.endswith('.sha256')}
        if artifacts.get('binary_sha256') not in digests:
            problems.append('the scenario did not run the candidate `mrsm` binary')
    if wheel_manifest is not None:
        files = _manifest_files(wheel_manifest)
        wheels = [name for name in files if name.endswith('.whl')]
        if len(wheels) != 1:
            raise GateError(f'{wheel_manifest}: expected exactly one wheel.')
        wheel = Path(wheel_manifest).parent / wheels[0]
        if sha256(wheel) != files[wheels[0]]['sha256']:
            raise GateError(f'{wheel}: the wheel differs from its manifest.')
        with zipfile.ZipFile(wheel) as archive:
            expected = hashlib.sha256(archive.read(EXTENSION)).hexdigest()
        if artifacts.get('extension_sha256') != expected:
            problems.append("the scenario's API host did not load the candidate wheel's extension")
    if problems:
        raise GateError('The isolated-member workflow gate failed:\n  ' + '\n  '.join(problems))
    return [f"{entry['name']}: passed ({entry.get('seconds')} s)" for entry in steps]


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest='command', required=True)
    check = sub.add_parser('verify')
    check.add_argument('--results', type=Path, required=True)
    check.add_argument('--binary-manifest', type=Path)
    check.add_argument('--wheel-manifest', type=Path)
    sub.add_parser('steps')
    args = parser.parse_args(argv)
    if args.command == 'steps':
        print('\n'.join(EXPECTED_STEPS))
        return 0
    try:
        lines = verify(args.results, binary_manifest=args.binary_manifest, wheel_manifest=args.wheel_manifest)
    except GateError as error:
        print(error, file=sys.stderr)
        return 1
    print('\n'.join(lines))
    print(f'All {len(EXPECTED_STEPS)} isolated-member workflow steps passed.')
    return 0


if __name__ == '__main__':
    sys.exit(main())
