"""A cold console consumer must use the exact CLI producer's verified native fixture."""

import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys

import pytest
from meerschaum.utils.yaml import yaml

from scripts.ci import console_fixture as fixture
from scripts.ci.services import clean_environment
from tests.test_ci_artifacts import producer, binary_manifest, git  # noqa: F401
from tests.test_workflows_packaging import _evaluate_actions

# pytest.yaml skips GitHub artifacts when the self-hosted runners share them on the host.
LOCAL_HANDOFF_OFF = (
    "!(vars.CI_LOCAL_ARTIFACTS == 'true' && !inputs.artifacts_run_id && inputs.profile != 'release')"
)

REPO = Path(__file__).resolve().parents[1]


def test_collection_and_workflow_parsing_do_not_require_pyyaml(tmp_path):
    env = {key: value for key, value in os.environ.items()
           if not key.startswith('MRSM_') and key not in ('TMUX', 'TMUX_PANE')}
    for name in ('root', 'plugins'):
        (tmp_path / name).mkdir()
    env.update(MRSM_ROOT_DIR=str(tmp_path / 'root'), MRSM_PLUGINS_DIR=str(tmp_path / 'plugins'),
               PYTHONPATH=str(REPO), MRSM_NO_AUTO_INSTALL='1')
    code = '''
import importlib.abc, sys
class BlockPyYaml(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, *args):
        if fullname == 'yaml' or fullname.startswith('yaml.'):
            raise ModuleNotFoundError('PyYAML intentionally unavailable')
sys.modules.pop('yaml', None)
sys.meta_path.insert(0, BlockPyYaml())
from tests import test_ci_console_fixture as checks
workflow = checks.yaml.safe_load('on:\\n  workflow_call: {}\\n')
assert 'workflow_call' in workflow.get('on', workflow.get(True))
checks.test_workflows_produce_separate_fixtures_and_only_console_core_downloads_them()
assert 'yaml' not in sys.modules
'''
    result = subprocess.run([sys.executable, '-c', code], cwd=REPO, env=env,
                            capture_output=True, text=True, timeout=30)
    assert result.returncode == 0, result.stdout + result.stderr


def test_manylinux_returns_container_outputs_to_the_host_owner(tmp_path):
    workflow = yaml.safe_load((REPO / '.github/workflows/wheels.yaml').read_text())
    run = next(step['run'] for step in workflow['jobs']['binaries']['steps']
               if step.get('name') == 'Build mrsm (manylinux_2_28 container)')
    run = re.sub(r'\$\{\{[^}]+\}\}',
                 lambda match: 'x86_64' if 'container_arch' in match.group() else '1', run)
    programs = tmp_path / 'programs'
    programs.mkdir()
    capture = tmp_path / 'docker-arguments.json'
    ownership = tmp_path / 'ownership-arguments.jsonl'
    docker_shim = programs / 'docker'
    docker_shim.write_text(f'#!{sys.executable}\nimport json, pathlib, sys\n'
                           f'pathlib.Path({str(capture)!r}).write_text(json.dumps(sys.argv[1:]))\n')
    docker_shim.chmod(0o755)
    chown_shim = programs / 'chown'
    chown_shim.write_text(
        f'#!{sys.executable}\nimport json, pathlib, sys\n'
        f'with pathlib.Path({str(ownership)!r}).open("a") as fh:\n'
        f'    fh.write(json.dumps(sys.argv[1:]) + "\\n")\n'
    )
    chown_shim.chmod(0o755)
    env = {key: value for key, value in os.environ.items() if key not in ('TMUX', 'TMUX_PANE')}
    env.update(PATH=str(programs) + os.pathsep + env.get('PATH', ''),
               GITHUB_WORKSPACE=str(tmp_path))
    subprocess.run(['/bin/bash', '-euc', run], env=env, cwd=tmp_path, check=True)
    arguments = json.loads(capture.read_text())
    assert f'{tmp_path}:{tmp_path}' in arguments
    assert arguments[arguments.index('-w') + 1] == str(tmp_path)
    passed = dict(arguments[index + 1].split('=', 1)
                  for index, argument in enumerate(arguments) if argument == '-e')
    assert passed['HOST_UID'] == str(os.getuid())
    assert passed['HOST_GID'] == str(os.getgid())
    # Run the container's EXIT trap directly on a failing shell to prove ownership returns
    # to the host user even when the build fails, without touching tracked source files.
    trap_match = re.search(r"trap\s+'([^']+)'\s+EXIT", arguments[-1])
    assert trap_match, arguments[-1]
    (tmp_path / 'target').mkdir()
    (tmp_path / 'console-native-fixture').mkdir()
    (tmp_path / 'binary-toolchain.txt').write_text('rustc 1.101.0\n')
    (tmp_path / 'cli-build.jsonl').write_text('{}\n')
    (tmp_path / 'tracked-source.rs').write_text('fn main() {}\n')
    env.update(passed)
    trap_script = f"trap '{trap_match.group(1)}' EXIT; exit 1"
    result = subprocess.run(['/bin/bash', '-euc', trap_script], env=env, cwd=tmp_path)
    assert result.returncode == 1
    calls = [json.loads(line) for line in ownership.read_text().splitlines() if line]
    expected_uid_gid = f'{os.getuid()}:{os.getgid()}'
    assert [
        ['-R', '--no-dereference', '--', expected_uid_gid, path]
        for path in ('target', 'binary-toolchain.txt', 'cli-build.jsonl', 'console-native-fixture')
    ] == calls
    assert all('tracked-source.rs' not in call for call in calls)


def fixture_manifest(producer, profile='release'):
    repo, compiler, binary_dir = producer
    program, cli_manifest = binary_manifest(producer, profile)
    output = binary_dir.parent / 'console-fixture'
    plugin = output / fixture.PLUGIN
    plugin.mkdir(parents=True)
    (plugin / 'plugin.toml').write_text('name="w7_native_fig"\nversion="1.0.0"\n')
    (plugin / 'libw7_native_fig.so').write_bytes(b'\x7fELFsynthetic-console-fixture')
    (output / 'build-info.json').write_text(json.dumps({
        'plugin': fixture.PLUGIN, 'profile': profile,
        'cli_sha256': fixture.artifacts.sha256(program), 'sdk_sha256': 'a' * 64,
    }))
    fixture.record(output, profile, compiler, repo)
    return program, cli_manifest, output / 'provenance.json'


def test_cold_consumer_verifies_and_copies_without_any_sdk_or_rustc(producer, tmp_path):
    repo = producer[0]
    for relative in ('scripts/ci/console_fixture.py', 'scripts/ci/artifacts.py',
                     'tests/console/build_native.sh'):
        target = repo / relative
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(REPO / relative, target)
    git(repo, 'add', '.')
    git(repo, 'commit', '-qm', 'Add consumer scripts')
    _, cli_manifest, manifest = fixture_manifest(producer, 'debug')
    env = {key: value for key, value in os.environ.items()
           if not key.startswith('MRSM_') and key not in ('TMUX', 'TMUX_PANE')}
    programs = tmp_path / 'consumer-programs'
    programs.mkdir()
    for name in ('dirname', 'git'):
        (programs / name).symlink_to(shutil.which(name))
    env.update(CI='true', PATH=str(programs), PYTHON_BIN=sys.executable,
               PYTHONPATH=str(repo), MRSM_TEST_CONSOLE_NATIVE_FIXTURE=str(manifest.parent),
               MRSM_TEST_CONSOLE_NATIVE_MANIFEST=str(manifest),
               MRSM_TEST_CONSOLE_NATIVE_PROFILE='debug',
               MRSM_TEST_ARTIFACT_MANIFEST=str(cli_manifest))
    plugins = tmp_path / 'plugins'
    assert shutil.which('rustc', path=env['PATH']) is None
    result = subprocess.run(['/bin/bash', str(repo / 'tests/console/build_native.sh'), str(plugins)],
                            env=env, cwd=tmp_path, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert not (repo / 'target').exists()
    assert (plugins / fixture.PLUGIN / 'libw7_native_fig.so').read_bytes().startswith(b'\x7fELF')


@pytest.mark.parametrize('problem', ['missing', 'changed-bytes', 'extra-payload', 'wrong-profile',
                                   'different-cli', 'other-commit'])
def test_missing_stale_or_substituted_fixtures_are_rejected(producer, tmp_path, problem):
    program, cli_manifest, manifest = fixture_manifest(producer)
    profile = 'release'
    if problem == 'missing':
        manifest.unlink()
    elif problem == 'changed-bytes':
        (manifest.parent / fixture.PLUGIN / 'libw7_native_fig.so').write_bytes(b'different')
    elif problem == 'extra-payload':
        (manifest.parent / 'unverified.so').write_bytes(b'extra')
    elif problem == 'wrong-profile':
        profile = 'debug'
    elif problem == 'different-cli':
        program.write_bytes(b'\x7fELFother-cli-at-the-same-commit')
        repo, compiler, binary_dir = producer
        fixture.artifacts.create_manifest(binary_dir, cli_manifest, kind='binary', profile='release',
                                           target=fixture.TARGET, toolchain_file=compiler, repo=repo)
    else:
        git(producer[0], 'commit', '--allow-empty', '-qm', 'Another tested revision')
    with pytest.raises(fixture.artifacts.ArtifactError):
        fixture.install(manifest, cli_manifest, profile, tmp_path / 'plugins', producer[0])


def test_ci_cannot_fall_back_to_an_untracked_local_sdk(tmp_path):
    env = {key: value for key, value in os.environ.items()
           if not key.startswith('MRSM_') and key not in ('TMUX', 'TMUX_PANE')}
    env['CI'] = 'true'
    result = subprocess.run(['bash', str(REPO / 'tests/console/build_native.sh'), str(tmp_path)],
                            env=env, capture_output=True, text=True)
    assert result.returncode != 0
    assert 'local SDK fallback is disabled' in result.stderr
    assert not (tmp_path / fixture.PLUGIN).exists()


@pytest.mark.parametrize('ci_flag', ['CI', 'GITHUB_ACTIONS', None])
def test_late_native_install_failure_is_fatal_only_in_ci(tmp_path, monkeypatch, ci_flag):
    from tests.console import conftest as console
    monkeypatch.delenv('CI', raising=False)
    monkeypatch.delenv('GITHUB_ACTIONS', raising=False)
    if ci_flag:
        monkeypatch.setenv(ci_flag, 'true')
    monkeypatch.setattr(console, 'COPIED_PLUGINS', ())
    failed = subprocess.CompletedProcess([], 1, 'x' * 5000, 'fixture install failed')
    monkeypatch.setattr(console.subprocess, 'run', lambda *args, **kwargs: failed)
    monkeypatch.setattr(console, 'run_python', lambda *args: subprocess.CompletedProcess([], 0, '', ''))
    server = object.__new__(console.Server)
    server.root = tmp_path
    server.plugins = tmp_path / 'plugins'
    server.env = {}
    server.native = True
    if ci_flag:
        with pytest.raises(pytest.fail.Exception) as error:
            server.prepare()
        assert 'fixture install failed' in str(error.value)
        assert len(str(error.value)) < 1700
    else:
        server.prepare()
        assert server.native_built is False
    assert (tmp_path / 'native_build.log').read_text().endswith('fixture install failed')


def cargo_events(repo, sdk, binary):
    return [
        {'reason': 'compiler-artifact', 'target': {'name': 'meerschaum_plugin', 'kind': ['lib'],
         'src_path': str(repo / 'crates/meerschaum-plugin/src/lib.rs')}, 'filenames': [str(sdk)]},
        {'reason': 'compiler-artifact', 'target': {'name': 'mrsm', 'kind': ['bin']},
         'executable': str(binary)},
        {'reason': 'build-finished', 'success': True},
    ]


@pytest.mark.parametrize('problem', [None, 'failed-build', 'missing-cli', 'registry-sdk', 'two-sdks',
                                   'wrong-profile'])
@pytest.mark.parametrize('layout', ['deps', 'build'])
def test_sdk_comes_from_matching_cargo_events_not_newest_cached_rlib(tmp_path, problem, layout):
    repo = tmp_path / 'repo'
    profile_dir = repo / 'target/debug'
    deps = profile_dir / ('deps' if layout == 'deps' else 'build/meerschaum-plugin/hash')
    deps.mkdir(parents=True)
    sdk = deps / 'libmeerschaum_plugin-current.rlib'
    sdk.write_bytes(b'current')
    stale = deps / 'libmeerschaum_plugin-newer-stale.rlib'
    stale.write_bytes(b'other-features')
    os.utime(stale, (2_000_000_000, 2_000_000_000))
    binary = repo / 'target/debug/mrsm'
    binary.write_bytes(b'\x7fELFcli')
    events = cargo_events(repo, sdk, binary)
    dependency_dir = deps if layout == 'deps' else profile_dir / 'build/serde/hash'
    dependency_dir.mkdir(parents=True, exist_ok=True)
    dependency = dependency_dir / 'libserde.rlib'
    dependency.touch()
    events.insert(2, {'reason': 'compiler-artifact', 'filenames': [str(dependency)]})
    if problem == 'failed-build':
        events[-1]['success'] = False
    elif problem == 'missing-cli':
        events.pop(1)
    elif problem == 'registry-sdk':
        events[0]['target']['src_path'] = '/registry/meerschaum-plugin/src/lib.rs'
    elif problem == 'two-sdks':
        events[0]['filenames'].append(str(stale))
    messages = tmp_path / 'cargo.jsonl'
    messages.write_text('\n'.join(json.dumps(event) for event in events))
    if problem is None:
        assert fixture.select_sdk(messages, binary, 'debug', repo) == (
            sdk, sorted({deps, dependency_dir}),
        )
    else:
        with pytest.raises(fixture.artifacts.ArtifactError):
            fixture.select_sdk(messages, binary, 'release' if problem == 'wrong-profile' else 'debug', repo)


def test_owned_service_environment_keeps_verified_fixture_inputs():
    values = {name: f'value-{name}' for name in (
        'MRSM_TEST_CONSOLE_NATIVE_FIXTURE', 'MRSM_TEST_CONSOLE_NATIVE_MANIFEST',
        'MRSM_TEST_CONSOLE_NATIVE_PROFILE', 'MRSM_TEST_ARTIFACT_MANIFEST')}
    assert clean_environment(values) == values


def test_workflows_produce_separate_fixtures_and_only_console_core_downloads_them():
    wheels = yaml.safe_load((REPO / '.github/workflows/wheels.yaml').read_text())
    pytest_workflow = yaml.safe_load((REPO / '.github/workflows/pytest.yaml').read_text())
    release = [step for step in wheels['jobs']['binaries']['steps']
               if step.get('with', {}).get('name') == 'console-native-fixture-release']
    assert len(release) == 1 and 'x86_64-unknown-linux-gnu' in release[0]['if']
    debug = [step for step in pytest_workflow['jobs']['artifacts']['steps']
             if step.get('with', {}).get('name') == 'console-native-fixture-debug']
    assert len(debug) == 1 and debug[0]['with']['if-no-files-found'] == 'error'
    # Uploaded only for a console run, and not when the runners hand artifacts over on the host.
    assert debug[0]['if'] == "${{ env.MRSM_TEST_CONSOLE == '1' && " + LOCAL_HANDOFF_OFF + ' }}'
    downloads = [step for step in pytest_workflow['jobs']['tests']['steps']
                 if step.get('uses', '').startswith('actions/download-artifact')
                 and 'console-native-fixture' in step.get('with', {}).get('path', '')]
    assert len(downloads) == 1
    assert "matrix.shard == 'core'" in downloads[0]['if']
    assert 'MRSM_TEST_CONSOLE' in downloads[0]['if']
    assert 'inputs.artifacts_run_id || github.run_id' in downloads[0]['with']['run-id']
    # Fixtures cannot enter a shipping binary's complete-payload provenance.
    shipping = [step for step in wheels['jobs']['binaries']['steps']
                if step.get('with', {}).get('name', '').startswith('mrsm-')]
    assert len(shipping) == 1 and shipping[0]['with']['path'] == 'out/*'


@pytest.mark.parametrize('shard', ['core', 'postgres', 'mysql', 'mssql-valkey', 'oracle'])
@pytest.mark.parametrize('required', ['0', '1'])
def test_only_required_console_core_fetches_the_fixture(shard, required):
    workflow = yaml.safe_load((REPO / '.github/workflows/pytest.yaml').read_text())
    step = next(step for step in workflow['jobs']['tests']['steps']
                if step.get('uses', '').startswith('actions/download-artifact')
                and 'console-native-fixture' in step.get('with', {}).get('path', ''))
    assert LOCAL_HANDOFF_OFF in step['if']
    for local, reused_run, profile in (
        ('', '', 'ci'), ('true', '', 'ci'), ('true', '123', 'ci'), ('true', '', 'release'),
    ):
        # The host-local handoff replaces the download only for a run's own non-release artifacts.
        downloads = not (local == 'true' and not reused_run and profile != 'release')
        assert bool(_evaluate_actions(step['if'], {
            'matrix.shard': shard, 'env.MRSM_TEST_CONSOLE': required,
            'vars.CI_LOCAL_ARTIFACTS': local, 'inputs.artifacts_run_id': reused_run,
            'inputs.profile': profile,
        })) is (shard == 'core' and required == '1' and downloads)


@pytest.mark.parametrize('event,requested,selected,expected', [
    ('pull_request', False, 'false', False), ('push', False, '', False),
    ('pull_request', False, 'true', True),
    ('schedule', False, 'false', True), ('workflow_dispatch', True, 'false', True),
])
def test_debug_producer_has_no_fixture_cost_without_console(event, requested, selected, expected):
    workflow = yaml.safe_load((REPO / '.github/workflows/pytest.yaml').read_text())
    flag = _evaluate_actions(workflow['jobs']['artifacts']['env']['MRSM_TEST_CONSOLE'], {
        'inputs.run_console': requested, 'github.event_name': event,
        'needs.changes.outputs.console': selected,
    })
    assert flag == ('1' if expected else '0')
    script = (REPO / 'scripts/ci/build_pytest.sh').read_text()
    guard = script.index('if [ "${MRSM_TEST_CONSOLE:-0}" = 1 ]; then')
    assert guard < script.index('console_fixture.py build') < script.index('console_fixture.py record')
