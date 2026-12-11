"""The isolated-member workflow gate's verdict: only every expected step, passed, on the candidate."""

import hashlib
import json
from pathlib import Path
import zipfile

import pytest

from scripts.ci import isolated_gate as gate


def _record(tmp_path, *, skip=(), fail=(), drop=(), extra=(), artifacts=None):
    recorder = gate.Recorder(tmp_path / 'results.json', artifacts=artifacts or {})
    for name in gate.EXPECTED_STEPS:
        if name in drop:
            continue
        try:
            with recorder.step(name):
                if name in skip:
                    pytest.skip('a prerequisite is missing')
                if name in fail:
                    raise AssertionError('the server refused')
        except (AssertionError, pytest.skip.Exception):
            pass
    record = json.loads(recorder.path.read_text())
    record['steps'] += [{'name': name, 'outcome': 'passed'} for name in extra]
    recorder.path.write_text(json.dumps(record))
    return recorder.path


def test_every_expected_step_passing_passes(tmp_path):
    lines = gate.verify(_record(tmp_path))
    assert len(lines) == len(gate.EXPECTED_STEPS)


@pytest.mark.parametrize('kind', ['skip', 'fail', 'drop'])
def test_a_skipped_failed_or_missing_step_fails(tmp_path, kind):
    step = gate.EXPECTED_STEPS[5]
    path = _record(tmp_path, **{kind: (step,)})
    with pytest.raises(gate.GateError, match=step):
        gate.verify(path)


def test_a_scenario_that_never_ran_fails(tmp_path):
    with pytest.raises(gate.GateError, match='did not run'):
        gate.verify(tmp_path / 'results.json')
    # Started, then skipped before its first step.
    gate.Recorder(tmp_path / 'started.json')
    with pytest.raises(gate.GateError, match=f'{gate.EXPECTED_STEPS[0]}: missing'):
        gate.verify(tmp_path / 'started.json')


def test_unexpected_or_repeated_steps_fail(tmp_path):
    with pytest.raises(gate.GateError, match='unexpected steps'):
        gate.verify(_record(tmp_path, extra=('console.something_else',)))
    with pytest.raises(gate.GateError, match='more than once'):
        gate.verify(_record(tmp_path, extra=(gate.EXPECTED_STEPS[0],)))


def test_the_recorder_refuses_unknown_repeated_and_out_of_order_steps(tmp_path):
    recorder = gate.Recorder(tmp_path / 'results.json')
    with pytest.raises(gate.GateError, match='Unexpected'):
        recorder.step('console.not_in_the_manifest')
    with recorder.step(gate.EXPECTED_STEPS[1]):
        pass
    with pytest.raises(gate.GateError, match='twice'):
        recorder.step(gate.EXPECTED_STEPS[1])
    with pytest.raises(gate.GateError, match='out of order'):
        recorder.step(gate.EXPECTED_STEPS[0])


def _manifests(tmp_path, binary: bytes, extension: bytes):
    (tmp_path / 'binary').mkdir()
    (tmp_path / 'binary' / 'mrsm-5.2.6-x86_64').write_bytes(binary)
    (tmp_path / 'binary' / 'provenance.json').write_text(json.dumps({'files': {
        'mrsm-5.2.6-x86_64': {'sha256': hashlib.sha256(binary).hexdigest(), 'bytes': len(binary)},
    }}))
    (tmp_path / 'wheel').mkdir()
    wheel = tmp_path / 'wheel' / 'meerschaum-5.2.6-cp311-abi3-linux_x86_64.whl'
    with zipfile.ZipFile(wheel, 'w') as archive:
        archive.writestr(gate.EXTENSION, extension)
    (tmp_path / 'wheel' / 'provenance.json').write_text(json.dumps({'files': {
        wheel.name: {'sha256': gate.sha256(wheel), 'bytes': wheel.stat().st_size},
    }}))
    return tmp_path / 'binary' / 'provenance.json', tmp_path / 'wheel' / 'provenance.json'


def test_the_scenario_must_run_the_candidate_artifacts(tmp_path):
    binary, wheel = _manifests(tmp_path, b'candidate cli', b'candidate extension')
    ran = {'binary_sha256': hashlib.sha256(b'candidate cli').hexdigest(),
           'extension_sha256': hashlib.sha256(b'candidate extension').hexdigest()}
    results = tmp_path / 'ok'
    results.mkdir()
    gate.verify(_record(results, artifacts=ran), binary_manifest=binary, wheel_manifest=wheel)
    for key, words in (('binary_sha256', 'candidate `mrsm`'), ('extension_sha256', 'extension')):
        other = tmp_path / key
        other.mkdir()
        path = _record(other, artifacts={**ran, key: hashlib.sha256(b'a local build').hexdigest()})
        with pytest.raises(gate.GateError, match=words):
            gate.verify(path, binary_manifest=binary, wheel_manifest=wheel)


def test_the_cli_exits_nonzero_on_failure(tmp_path, capsys):
    assert gate.main(['verify', '--results', str(_record(tmp_path))]) == 0
    assert gate.main(['verify', '--results', str(tmp_path / 'absent.json')]) == 1
    assert 'did not run' in capsys.readouterr().err


def test_every_step_runs_in_the_scenario():
    source = (Path(gate.__file__).parents[2] / 'tests' / 'console'
              / 'test_isolated_member_workflow.py').read_text()
    assert [name for name in gate.EXPECTED_STEPS if f"record.step('{name}')" not in source] == []
