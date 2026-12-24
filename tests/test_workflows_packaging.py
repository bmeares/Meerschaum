"""
Packaging boundaries, test coverage, and the wheel tag guard.

`.github/workflows/wheels.yaml` builds the musllinux and macOS x86_64 wheels and `docker-build.yaml`
builds on self-hosted runners; nothing here runs a workflow. The tests parse the YAML
(with the extension's native loader, no PyYAML needed) and run the wheel tag/size guard script that
`wheel-platform.yaml` embeds against fabricated wheels, so a regex mistake shows up before a CI run.
"""

import ast
import json
import os
import re
import runpy
import subprocess
import sys
import zipfile
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
WORKFLOWS = REPO / '.github' / 'workflows'
RELEASE_MATRIX = REPO / 'scripts' / 'ci' / 'release_matrix.py'
release_matrices = runpy.run_path(str(RELEASE_MATRIX))['release_matrices']


def _matrix(workflow, job, name, version='5.0.0'):
    """Resolve the workflow's matrix output through the same version policy CI executes."""
    assert workflow['jobs'][job]['strategy']['matrix'] == (
        '${{ fromJSON(needs.metadata.outputs.' + name + ') }}'
    )
    metadata = workflow['jobs']['metadata']
    assert metadata['outputs'][name] == '${{ steps.matrix.outputs.' + name + ' }}'
    step = next(s for s in metadata['steps'] if s.get('id') == 'matrix')
    assert 'scripts/ci/release_matrix.py --github-output "$GITHUB_OUTPUT"' in step['run']
    return release_matrices(version)[name]['include']


def _load(name):
    from meerschaum.utils.yaml import yaml

    return yaml.safe_load((WORKFLOWS / name).read_text(encoding='utf-8'))


@pytest.fixture(scope='module')
def wheels():
    return _load('wheels.yaml')


@pytest.fixture(scope='module')
def wheel_platform(wheels):
    called = wheels['jobs']['build']['uses']
    assert called.startswith('./.github/workflows/'), 'platform jobs must test the caller revision'
    return _load(Path(called).name)


@pytest.fixture(scope='module')
def docker_build():
    return _load('docker-build.yaml')


def _step(job, name_prefix):
    return next(s for s in job['steps'] if str(s.get('name', '')).startswith(name_prefix))


def _artifact(entry):
    """The upload name the workflow's expression gives a matrix entry."""
    if entry.get('artifact'):
        return entry['artifact']
    return 'wheels-' + entry['os'] + ('-cp314t' if entry.get('freethreaded') else '')


def test_the_wheel_matrix_covers_musllinux(wheels):
    include = _matrix(wheels, 'build', 'wheels')
    musl = {e['wheel_arch']: e for e in include if e.get('musl')}
    assert set(musl) == {'x86_64', 'aarch64'}
    for arch, entry in musl.items():
        assert entry['manylinux'] == 'musllinux_1_2'
        assert entry['target'] == f'{arch}-unknown-linux-musl'
        assert entry['os'] == 'ubuntu-latest', 'cross-built in the rust-musl-cross container'
        assert entry['artifact'] == f'wheels-musllinux-{arch}'
    assert any(e['os'] == 'ubuntu-24.04-arm' and not e.get('musl') for e in include)
    names = [_artifact(e) for e in include]
    assert len(names) == len(set(names)), f'two matrix entries upload the same artifact: {names}'
    # The default entries keep the names the smoke jobs download.
    assert {'wheels-ubuntu-latest', 'wheels-ubuntu-24.04-arm', 'wheels-macos-latest',
            'wheels-windows-latest'} <= set(names)


def test_every_wheel_is_smoke_tested_where_it_runs(wheels):
    standard = _matrix(wheels, 'build', 'wheels')
    native = [entry for entry in standard if not entry.get('musl')]
    assert {entry.get('smoke_os', entry['os']) for entry in native} == {
        'ubuntu-latest', 'ubuntu-24.04-arm', 'macos-latest', 'windows-latest',
    }
    runs = {(entry['smoke_os'], entry['wheel_arch']) for entry in standard if entry.get('musl')}
    assert runs == {('ubuntu-latest', 'x86_64'), ('ubuntu-24.04-arm', 'aarch64')}, (
        'each musllinux wheel must first run on a runner of its own architecture'
    )
    ### POSIX syntax check with the host's `sh` (dash / bash in sh mode; the container runs busybox ash).
    subprocess.run(['sh', '-n', str(REPO / 'scripts' / 'docker' / 'smoke_wheel_alpine.sh')], check=True)


def test_the_binaries_cover_every_final_platform(wheels):
    include = _matrix(wheels, 'binaries', 'binaries')
    targets = {e['target']: e['os'] for e in include}
    assert set(targets) == {
        'x86_64-unknown-linux-gnu', 'aarch64-unknown-linux-gnu', 'aarch64-apple-darwin',
        'x86_64-pc-windows-msvc',
    }


def _job_text(job):
    return '\n'.join(str(step.get('run', '')) + str(step.get('uses', '')) + json.dumps(step.get('with', {}))
                     for step in job['steps'])


@pytest.mark.parametrize('runner,arch,expected', [
    ('', 'amd64', 'ubuntu-24.04'),
    ('', 'arm64', 'ubuntu-24.04-arm'),
    ('hosted', 'arm64', 'ubuntu-24.04-arm'),
    ('self-hosted', 'amd64', ['self-hosted', 'Linux', 'X64']),
    ('self-hosted', 'arm64', ['self-hosted', 'Linux', 'X64']),
])
def test_docker_images_build_natively_on_hosted_runners_by_default(docker_build, runner, arch, expected):
    job = docker_build['jobs']['buildx']
    include = _matrix(docker_build, 'buildx', 'docker')
    assert {(e['arch'], e['platform']) for e in include} == {
        ('amd64', 'linux/amd64'), ('arm64', 'linux/arm64'),
    }
    values = {'vars.DOCKER_RUNNER': runner, 'matrix.arch': arch}
    assert _evaluate_actions(job['runs-on'], values) == expected
    self_hosted = runner == 'self-hosted'
    assert _evaluate_actions(job['env']['SELF_HOSTED'], values) is self_hosted
    ### Published images run as 1000:1000, never as the hosted runner's own uid.
    assert job['env']['MRSM_IMAGE_UID'] == '1000' and job['env']['MRSM_IMAGE_GID'] == '1000'


def test_only_checked_candidates_are_promoted_and_published(docker_build):
    jobs = docker_build['jobs']
    assert jobs['buildx']['if'] == '${{ !inputs.publish && !inputs.rehearse }}', 'a publication never builds'
    assert docker_build['concurrency']['cancel-in-progress'] is False, 'never cut a publication short'
    promote = jobs['promote']
    assert promote['runs-on'] == 'ubuntu-latest' and 'inputs.publish' in promote['if']
    text = _job_text(promote)
    assert text.index('docker_candidate.py check') < text.index('docker_candidate.py promote')
    assert 'buildx.sh' not in text and 'docker push' not in text
    publish = jobs['publish']
    assert set(publish['needs']) == {'metadata', 'promote'}
    assert publish['runs-on'] == 'ubuntu-latest' and 'inputs.publish' in publish['if']


def test_the_self_hosted_host_uploads_no_image_layers(docker_build):
    """Self-hosted jobs only pull; every push and registry copy runs on a hosted runner."""
    for name, job in docker_build['jobs'].items():
        labels = _runner_labels(job)
        if 'self-hosted' not in labels:
            continue
        text = _job_text(job)
        assert name == 'executors', name
        for forbidden in ('docker push', '--push', 'buildx build', 'imagetools create', 'buildx.sh', 'secrets.'):
            assert forbidden not in text, (name, forbidden)
    ### The opt-in self-hosted build is the only exception, and it is off by default.
    assert _evaluate_actions(docker_build['jobs']['buildx']['runs-on'],
                             {'vars.DOCKER_RUNNER': '', 'matrix.arch': 'amd64'}) == 'ubuntu-24.04'


def test_docker_jobs_get_only_the_package_permissions_they_need(docker_build):
    assert docker_build['permissions'] == {'contents': 'read', 'actions': 'read'}
    expected = {'buildx': 'write', 'executors': 'read', 'promote': 'read'}
    for name, job in docker_build['jobs'].items():
        permissions = job.get('permissions', docker_build['permissions'])
        assert permissions.get('packages') == expected.get(name), name
        assert set(permissions) - {'packages'} == {'contents', 'actions'}, name
        assert all(value == 'read' for key, value in permissions.items() if key != 'packages'), name
        ### GHCR is reached with the job's own token; Docker Hub credentials only where a publication runs.
        for step in job['steps']:
            if 'login-action' not in str(step.get('uses', '')):
                continue
            if step['with'].get('registry') == 'ghcr.io':
                assert step['with']['password'] == '${{ github.token }}', name
            else:
                assert 'secrets.DOCKER_PASSWORD' in step['with']['password'], name
                assert 'inputs.publish' in str(step.get('if', '')) + str(job.get('if', '')), name


@pytest.mark.parametrize('version', ['5.0.0-rc.4', '5.0.0-alpha.1', '5.0.0-beta.1', '5.0.0-dev.1'])
def test_prereleases_only_build_linux_x86_64(version, wheels, docker_build):
    matrices = release_matrices(version)
    assert matrices['prerelease'] is True
    assert matrices['docker_platforms'] == 'linux/amd64'
    assert _matrix(docker_build, 'buildx', 'docker', version) == [
        {'arch': 'amd64', 'platform': 'linux/amd64'},
    ]
    builds = _matrix(wheels, 'build', 'wheels', version)
    assert len(builds) == 2  # Required glibc and musl abi3 wheels.
    assert all(e['os'] == 'ubuntu-latest' for e in builds)
    assert {e.get('target', 'x86_64-unknown-linux-gnu') for e in builds} == {
        'x86_64-unknown-linux-gnu', 'x86_64-unknown-linux-musl',
    }
    assert [e['target'] for e in _matrix(wheels, 'binaries', 'binaries', version)] == [
        'x86_64-unknown-linux-gnu',
    ]
    experimental = _matrix(wheels, 'experimental', 'experimental_wheels', version)
    assert len(experimental) == 1 and experimental[0]['freethreaded'] is True
    assert experimental[0]['os'] == 'ubuntu-latest'
    assert not any(entry.get('freethreaded') for entry in builds)
    assert wheels['jobs']['sdist']['needs'] == 'metadata'


@pytest.mark.parametrize('version', ['5.0.0-rc.4', '5.0.0', '5.0.0+build-1'])
def test_every_selected_smoke_job_has_a_built_artifact(version):
    matrix = release_matrices(version)
    builds = {_artifact(entry) for entry in matrix['wheels']['include']}
    downloads = {'wheels-' + entry['os'] for entry in matrix['smoke']['include']}
    downloads |= {'wheels-musllinux-' + entry['arch'] for entry in matrix['smoke_musl']['include']}
    assert builds == downloads
    assert {_artifact(entry) for entry in matrix['experimental_wheels']['include']} == {
        'wheels-ubuntu-latest-cp314t',
    }
    assert matrix['prerelease'] == ('-rc.' in version)


def test_release_matrix_cli_emits_actions_outputs(tmp_path):
    output = tmp_path / 'outputs'
    result = subprocess.run(
        [sys.executable, '-I', str(RELEASE_MATRIX), '--version', '5.0.0-rc.4',
         '--github-output', str(output)], capture_output=True, text=True, check=True,
    )
    matrix = json.loads(result.stdout)
    outputs = dict(line.split('=', 1) for line in output.read_text().splitlines())
    assert outputs['prerelease'] == 'true'
    assert outputs['docker_platforms'] == 'linux/amd64'
    for key in ('wheels', 'experimental_wheels', 'binaries', 'smoke', 'smoke_musl', 'docker'):
        assert json.loads(outputs[key]) == matrix[key]


@pytest.mark.parametrize('version', ['5.1.0-rc.1', '5.1.0'])
def test_release_matrix_scopes_partition_all_targets_without_empty_actions_matrices(version, tmp_path):
    full = release_matrices(version)
    linux = release_matrices(version, scope='linux_x86_64')
    rest = release_matrices(version, scope='rest')

    assert [e['target'] for e in linux['wheels']['include']] == ['x86_64-unknown-linux-gnu']
    assert [e['target'] for e in linux['binaries']['include']] == ['x86_64-unknown-linux-gnu']
    assert linux['experimental_wheels']['include'] == []
    assert linux['has_wheels'] is True
    assert linux['has_binaries'] is True
    assert linux['has_experimental_wheels'] is False

    for key in ('wheels', 'binaries', 'experimental_wheels'):
        combined = linux[key]['include'] + rest[key]['include']
        assert len(combined) == len(full[key]['include'])
        assert sorted(combined, key=lambda d: json.dumps(d, sort_keys=True)) == sorted(
            full[key]['include'], key=lambda d: json.dumps(d, sort_keys=True)
        )

    for scope in ('linux_x86_64', 'rest'):
        output = tmp_path / f'outputs-{version}-{scope}'
        subprocess.run(
            [sys.executable, '-I', str(RELEASE_MATRIX), '--version', version,
             '--scope', scope, '--github-output', str(output)],
            capture_output=True, text=True, check=True,
        )
        outputs = dict(line.split('=', 1) for line in output.read_text().splitlines())
        for key in ('wheels', 'binaries', 'experimental_wheels'):
            assert json.loads(outputs[key])['include'], (
                f'Actions rejects empty matrices even on skipped jobs ({version}, {scope}, {key})'
            )


def test_release_workflow_unblocks_pytest_on_linux_wheels_and_seals_both_scopes(wheels):
    release = _load('release.yaml')
    jobs = release['jobs']
    assert jobs['wheels-linux']['with']['scope'] == 'linux_x86_64'
    assert jobs['wheels']['with']['scope'] == 'rest'
    assert jobs['python']['needs'] == 'wheels-linux'
    assert set(jobs['gate']['needs']) == {'wheels-linux', 'wheels', 'rust', 'python', 'docs', 'isolated-gate', 'crates'}
    assert 'inputs.scope' in wheels['concurrency']['group'], (
        'parallel wheels-linux and wheels calls must not cancel each other'
    )


def test_nothing_publishes_without_the_input(docker_build):
    for name, job in docker_build['jobs'].items():
        for step in job['steps']:
            text = str(step.get('run', ''))
            docker_hub = 'login-action' in str(step.get('uses', '')) and 'secrets.' in json.dumps(step.get('with', {}))
            if ('--push' in text or '--merge' in text or 'promote' in text or 'imagetools create' in text
                    or docker_hub):
                assert 'inputs.publish' in str(step.get('if', '')) or 'inputs.publish' in str(
                    job.get('if', '')
                ), (name, step.get('name'))
    ### YAML 1.1 reads the key `on` as the boolean True.
    triggers = docker_build.get('on', docker_build.get(True))
    assert triggers['workflow_dispatch']['inputs']['publish']['default'] is False
    assert set(triggers) == {'workflow_dispatch'}, 'a push or pull request must not build and publish'


# ---------------------------------------------------------------------------------------------
# The wheel tag guard used by the actual platform build
# ---------------------------------------------------------------------------------------------

def _guard_script(wheels):
    build = wheels['jobs']['build']
    if 'uses' in build:
        build = _load(Path(build['uses']).name)['jobs']['build']
    run = _step(build, 'Check the wheel tag and size')['run']
    start = run.index("<<'PY'\n") + len("<<'PY'\n")
    return run[start:run.index('\nPY')]


def _guard(wheels, tmp_path, tag, *, os_name, runner_arch, wheel_arch='', musl=False, size=None):
    dist = tmp_path / 'dist'
    dist.mkdir()
    wheel = dist / f'meerschaum-5.0.0rc2-cp311-abi3-{tag}.whl'
    with zipfile.ZipFile(wheel, 'w') as zf:
        zf.writestr(
            'meerschaum-5.0.0rc2.dist-info/WHEEL',
            f'Wheel-Version: 1.0\nTag: cp311-abi3-{tag}\n',
        )
        if size:
            zf.writestr('padding', b'0' * size)
    env = {
        **{k: v for k, v in os.environ.items()
           if not k.startswith('MRSM_') and k not in ('TMUX', 'TMUX_PANE')},
        'RUNNER_OS_NAME': os_name, 'RUNNER_ARCH_NAME': runner_arch,
        'WHEEL_ARCH': wheel_arch, 'EXPECT_MUSL': '1' if musl else '',
        'MAX_WHEEL_BYTES': '99614720',
    }
    result = subprocess.run(
        [sys.executable, '-I', '-c', _guard_script(wheels)],
        cwd=tmp_path, env=env, capture_output=True, text=True, timeout=60,
    )
    return result


@pytest.mark.parametrize('tag,kwargs,ok', [
    ('manylinux_2_28_x86_64', dict(os_name='Linux', runner_arch='X64'), True),
    ('manylinux_2_28_aarch64', dict(os_name='Linux', runner_arch='ARM64'), True),
    ('manylinux_2_34_x86_64', dict(os_name='Linux', runner_arch='X64'), False),
    ('manylinux_2_28_aarch64', dict(os_name='Linux', runner_arch='X64'), False),
    ('linux_x86_64', dict(os_name='Linux', runner_arch='X64'), False),
    ('musllinux_1_2_x86_64', dict(os_name='Linux', runner_arch='X64', wheel_arch='x86_64', musl=True), True),
    # Cross-built on an x86_64 runner: the matrix says the wheel is aarch64.
    ('musllinux_1_2_aarch64', dict(os_name='Linux', runner_arch='X64', wheel_arch='aarch64', musl=True), True),
    ('musllinux_1_2_x86_64', dict(os_name='Linux', runner_arch='X64', wheel_arch='aarch64', musl=True), False),
    ('musllinux_1_3_x86_64', dict(os_name='Linux', runner_arch='X64', wheel_arch='x86_64', musl=True), False),
    ('manylinux_2_28_x86_64', dict(os_name='Linux', runner_arch='X64', wheel_arch='x86_64', musl=True), False),
    ('macosx_11_0_arm64', dict(os_name='macOS', runner_arch='ARM64'), True),
    ('macosx_10_12_x86_64', dict(os_name='macOS', runner_arch='X64'), True),
    ('win_amd64', dict(os_name='Windows', runner_arch='X64'), True),
])
def test_the_wheel_tag_guard(wheels, tmp_path, tag, kwargs, ok):
    result = _guard(wheels, tmp_path, tag, **kwargs)
    assert (result.returncode == 0) == ok, (tag, kwargs, result.stdout, result.stderr)


def test_the_wheel_size_guard_still_fails_over_95_mib(wheels, tmp_path):
    result = _guard(
        wheels, tmp_path, 'musllinux_1_2_x86_64', os_name='Linux', runner_arch='X64',
        wheel_arch='x86_64', musl=True, size=100 * 1024 * 1024,
    )
    assert result.returncode != 0 and '95 MiB' in (result.stdout + result.stderr)


# ---------------------------------------------------------------------------------------------
# CI structure: reusable validation and explicit release artifact builds
# (docs/design/v5-build.md "CI: what runs when")
# ---------------------------------------------------------------------------------------------

def _triggers(workflow):
    ### YAML 1.1 reads the key `on` as the boolean True.
    return workflow.get('on', workflow.get(True))


@pytest.fixture(scope='module')
def rust():
    return _load('rust.yaml')


@pytest.fixture(scope='module')
def pytest_workflow():
    return _load('pytest.yaml')


def test_release_artifacts_are_built_explicitly_and_tags_do_not_rebuild(wheels, docker_build):
    triggers = _triggers(wheels)
    assert set(triggers) == {'workflow_dispatch', 'workflow_call'}
    for trigger in triggers.values():
        assert trigger['inputs']['experimental']['default'] is False
    assert set(_triggers(docker_build)) == {'workflow_dispatch'}


def _workflow_texts():
    return {path.name: path.read_text(encoding='utf-8') for path in sorted(WORKFLOWS.glob('*.yaml'))}


def test_the_ci_profile_never_ships():
    script = (REPO / 'scripts' / 'rust' / 'build_py.sh').read_text(encoding='utf-8')
    assert 'profile="release"' in script.split('while [', 1)[0], 'build_py.sh must default to release'
    for name in ('wheels.yaml', 'wheel-platform.yaml', 'docker-build.yaml'):
        assert 'profile ci' not in (WORKFLOWS / name).read_text(encoding='utf-8'), name
    for path in [REPO / 'Dockerfile', REPO / 'pyproject.toml', REPO / 'crates' / 'meerschaum-py' / 'pyproject.toml',
                 *(REPO / 'scripts' / 'docker').glob('*')]:
        if path.is_file():
            text = path.read_text(encoding='utf-8', errors='ignore')
            assert 'profile ci' not in text and '--profile=ci' not in text, path


def test_pytest_builds_once_and_consumes_verified_complete_artifacts(pytest_workflow):
    jobs = pytest_workflow['jobs']
    build, tests = jobs['artifacts'], jobs['tests']
    assert 'artifacts' in tests['needs']
    assert not any('build_py.sh' in step.get('run', '') or 'cargo build' in step.get('run', '')
                   for step in tests['steps']), 'each shard consumes the shared artifact instead of rebuilding'
    assert "inputs.profile != 'release'" in build['if'], 'release tests reuse shipping artifacts'
    downloads = [step['with'] for step in tests['steps']
                 if str(step.get('uses', '')).startswith('actions/download-artifact')]
    assert downloads and all('inputs.artifacts_run_id || github.run_id' in step['run-id'] for step in downloads)
    consumer = (REPO / 'scripts/ci/prepare_pytest.sh').read_text()
    assert consumer.index('artifacts.py verify') < consumer.index('-m pip install')


@pytest.mark.parametrize('cancelled', [False, True])
def test_every_workflow_job_is_covered_by_a_summary(rust, pytest_workflow, cancelled):
    for workflow in (rust, pytest_workflow, _load('docs.yaml')):
        jobs = workflow['jobs']
        summary = jobs['summary']
        assert _evaluate_actions(summary['if'], {'cancelled()': cancelled}) is (not cancelled)
        assert summary['runs-on'] == 'ubuntu-latest'
        assert set(summary['needs']) == set(jobs) - {'summary'}, 'a job missing from the summary is ignored'


@pytest.mark.parametrize('status,ok', [('success', True), ('skipped', True), ('failure', False), ('cancelled', False)])
def test_required_summaries_reject_failed_or_cancelled_work(rust, pytest_workflow, status, ok, tmp_path):
    for workflow in (rust, pytest_workflow, _load('docs.yaml')):
        summary = workflow['jobs']['summary']
        run = next(step['run'] for step in summary['steps'] if "<<'PY'" in step.get('run', ''))
        script = run.split("<<'PY'\n", 1)[1].rsplit('\nPY', 1)[0]
        results = {name: {'result': 'success'} for name in summary['needs']}
        results[next(name for name in results if name != 'changes')]['result'] = status
        env = {key: value for key, value in os.environ.items()
               if not key.startswith('MRSM_') and key not in ('TMUX', 'TMUX_PANE')}
        env.update(NEEDS=json.dumps(results), MRSM_ROOT_DIR=str(tmp_path / 'root'),
                   MRSM_PLUGINS_DIR=str(tmp_path / 'plugins'))
        result = subprocess.run([sys.executable, '-I', '-c', script], cwd=tmp_path, env=env,
                                capture_output=True, text=True, timeout=30)
        assert (result.returncode == 0) is ok, result.stdout + result.stderr


def _evaluate_actions(expression, values):
    """Evaluate the small boolean/JSON subset used by these guards, with no unknown names."""
    expression = expression.removeprefix('${{').removesuffix('}}').strip()

    def literal(match):
        token = match.group()
        if token.startswith(("'", '"')) or token == 'fromJSON':
            return token
        if token in values:
            return repr(values[token])
        if token in {'true', 'false', 'always()', 'cancelled()'}:
            return repr(token in {'true', 'always()'})
        if re.fullmatch(r'needs\.[\w-]+\.outputs\.[\w-]+', token):
            return repr('true')
        if re.fullmatch(r'needs\.[\w-]+\.result', token):
            return repr('success')
        raise AssertionError(f'Unspecified Actions context: {token}')

    expression = re.sub(r"'(?:[^']|'')*'|\"(?:\\.|[^\"])*\"|[A-Za-z_][A-Za-z0-9_.-]*(?:\(\))?", literal, expression)
    expression = expression.replace('&&', ' and ').replace('||', ' or ')
    expression = re.sub(r'!(?!=)', ' not ', expression).strip()
    tree = ast.parse(expression, mode='eval')
    assert all(isinstance(node, (
        ast.Expression, ast.BoolOp, ast.UnaryOp, ast.And, ast.Or, ast.Not, ast.Compare,
        ast.Eq, ast.NotEq, ast.Constant, ast.Call, ast.Name, ast.Load,
    )) for node in ast.walk(tree))
    assert all(node.id == 'fromJSON' for node in ast.walk(tree) if isinstance(node, ast.Name))
    return eval(compile(tree, '<workflow guard>', 'eval'), {'__builtins__': {}, 'fromJSON': json.loads})


@pytest.mark.parametrize('shard', ['core', 'postgres'])
@pytest.mark.parametrize('event,requested,selected,enabled', [
    ('pull_request', False, 'false', False),
    ('pull_request', False, 'true', True),
    ('workflow_dispatch', True, 'false', True),
    ('workflow_dispatch', False, '', False),
    ('schedule', False, 'false', True),
])
def test_console_runs_for_releases_nightly_and_the_pull_requests_that_touch_it(
    pytest_workflow, shard, event, requested, selected, enabled,
):
    release_python = _load('release.yaml')['jobs']['python']
    assert release_python['with']['profile'] == 'release'
    assert release_python['with']['full'] is True
    assert release_python['with']['run_console'] is True
    expression = pytest_workflow['jobs']['tests']['env']['MRSM_TEST_CONSOLE']
    actual = _evaluate_actions(expression, {
        'matrix.shard': shard, 'github.event_name': event, 'inputs.run_console': requested,
        'needs.changes.outputs.console': selected,
    })
    assert actual == ('1' if enabled and shard == 'core' else '0')


def _runner_labels(job):
    runners = job.get('runs-on', [])
    return [runners] if isinstance(runners, str) else runners


def test_linux_self_hosted_jobs_never_land_on_another_self_hosted_platform(rust, pytest_workflow):
    """A bare `self-hosted` also matches the self-hosted Mac: Linux jobs name Linux and X64."""
    for workflow in (rust, pytest_workflow):
        linux = {name: _runner_labels(job) for name, job in workflow['jobs'].items()
                 if 'self-hosted' in _runner_labels(job)}
        assert linux and all({'Linux', 'X64'} <= set(labels) for labels in linux.values()), linux


def test_fork_prs_cannot_run_any_self_hosted_job(rust, pytest_workflow):
    for workflow in (rust, pytest_workflow):
        assert 'pull_request_target' not in _triggers(workflow)
        guarded = 0
        for name, job in workflow['jobs'].items():
            runners = job.get('runs-on', [])
            runners = [runners] if isinstance(runners, str) else runners
            if 'self-hosted' not in runners:
                continue
            guarded += 1
            values = {
                'github.event_name': 'pull_request',
                'github.event.pull_request.head.repo.full_name': 'outside/fork',
                'github.repository': 'project/repo',
                'inputs.full': True, 'inputs.profile': 'ci', 'inputs.parity': True,
                'vars.MRSM_SKIP_PARITY': 'false',
            }
            assert _evaluate_actions(job['if'], values) is False, name
            values['github.event.pull_request.head.repo.full_name'] = 'project/repo'
            assert _evaluate_actions(job['if'], values) is True, name
        assert guarded


def test_hosted_rust_checks_are_linux_on_prs_and_cross_platform_when_full(rust):
    check = rust['jobs']['check']
    expression = check['strategy']['matrix']['os']
    assert _evaluate_actions(expression, {'needs.changes.outputs.full': 'false'}) == ['ubuntu-latest']
    assert set(_evaluate_actions(expression, {'needs.changes.outputs.full': 'true'})) == {
        'ubuntu-latest', 'windows-latest', 'macos-latest',
    }
    assert not check.get('continue-on-error', False), 'the selected hosted checks must pass'


def test_pull_requests_skip_the_macos_duckdb_check(rust):
    assert rust['jobs']['duckdb-platforms']['strategy']['matrix']['os'] == (
        '${{ fromJSON(needs.changes.outputs.duckdb_os) }}')
    platforms = runpy.run_path(str(REPO / 'scripts' / 'ci' / 'changes.py'), run_name='changes')['duckdb_platforms']
    linux_and_windows = {'ubuntu-24.04-arm', 'windows-latest', 'windows-11-arm'}
    assert set(platforms('pull_request')) == linux_and_windows
    for event in ('push', 'workflow_call', 'workflow_dispatch', 'schedule'):
        assert set(platforms(event)) == {*linux_and_windows, 'macos-latest'}


def test_reusable_validation_never_substitutes_branch_head_for_tested_sha(rust, pytest_workflow):
    for workflow in (rust, pytest_workflow):
        assert 'workflow_call' in _triggers(workflow)
        for name, job in workflow['jobs'].items():
            for step in job.get('steps', []):
                if str(step.get('uses', '')).startswith('actions/checkout'):
                    assert step['with']['ref'] == '${{ github.sha }}', name


def test_the_changes_job_decides_and_nothing_is_built_twice(rust):
    triggers = _triggers(rust)
    assert 'paths' not in triggers['push'] and 'paths' not in (triggers['pull_request'] or {}), (
        'the `changes` job decides, so a skipped job never leaves a required check pending'
    )
    assert 'tags' not in triggers['push'], 'tag promotion must not duplicate release validation builds'
    jobs = rust['jobs']
    assert not any('scripts/rust/ci.sh build' in step.get('run', '')
                   for job in jobs.values() for step in job.get('steps', [])), (
        'wheels.yaml owns shipping binaries; Rust validation must not duplicate their build'
    )
    outputs = jobs['changes']['outputs']
    for name in set(jobs) - {'changes', 'guardrails', 'summary'}:
        flags = re.findall(r'needs\.changes\.outputs\.(\w+)', jobs[name]['if'])
        assert flags and set(flags) <= outputs.keys(), f'{name}: an unknown flag skips the job without a word'
    ### The workspace's target/ is the build cache of a self-hosted runner: nothing wipes it.
    for name, job in jobs.items():
        if 'self-hosted' in _runner_labels(job):
            cleans = [step['run'] for step in job['steps'] if 'git clean' in step.get('run', '')]
            assert all(re.search(r'-e /target(\s|$)', run) for run in cleans), name
            assert any(step.get('with', {}).get('clean') is False for step in job['steps']
                       if 'checkout' in str(step.get('uses'))), name


def test_a_dispatch_or_push_does_not_cancel_the_other(rust, pytest_workflow):
    for workflow in (rust, pytest_workflow):
        group = workflow['concurrency']['group']
        ### A push and a pull request of one branch share a group (the same commit runs once);
        ### a dispatch keeps its own group, so it is never cancelled by either.
        assert "&& 'auto' || github.event_name" in group, group
        assert 'github.head_ref || github.ref_name' in group, group
        assert 'workflow_dispatch' not in workflow['concurrency']['cancel-in-progress'], 'a dispatch is the release gate'


def test_shared_rust_state_is_locked_and_pytest_shards_are_isolated(rust, pytest_workflow):
    ### Every waiting run keeps its place: by default GitHub cancels all but the newest.
    assert rust['jobs']['test']['concurrency'] == {'group': 'mrsm-rust-test', 'queue': 'max'}
    ### Parity runs on a hosted runner with its own Valkey: there is nothing to take turns for.
    assert 'concurrency' not in rust['jobs']['parity'] and rust['jobs']['parity']['runs-on'] == 'ubuntu-latest'
    tests = pytest_workflow['jobs']['tests']
    assert 'concurrency' not in tests, 'isolated service projects can run concurrently'


def test_one_lane_proves_that_the_collection_is_partitioned(pytest_workflow):
    proofs = [step for step in pytest_workflow['jobs']['tests']['steps']
              if 'scripts/ci/services.py validate' in step.get('run', '')]
    assert len(proofs) == 1
    assert [_evaluate_actions(proofs[0]['if'], {'matrix.shard': shard}) for shard in ('core', 'mysql')] == [True, False]


def test_doc_tests_still_run_beside_nextest():
    script = (REPO / 'scripts' / 'rust' / 'ci.sh').read_text(encoding='utf-8')
    assert 'cargo test --workspace --doc' in script, 'nextest does not run doc tests'


def test_rust_cache_is_pinned_by_commit_everywhere():
    found = 0
    for name, text in _workflow_texts().items():
        for match in re.finditer(r'uses:\s*Swatinem/rust-cache@(\S+)', text):
            found += 1
            assert re.fullmatch(r'[0-9a-f]{40}', match.group(1)), f'{name}: pin rust-cache by full SHA'
    assert found


def test_the_ci_tools_are_pinned_by_checksum():
    script = (REPO / 'scripts' / 'rust' / 'ci_tools.sh').read_text(encoding='utf-8')
    shas = re.findall(r'^[A-Z]+_SHA_(?:X86_64|AARCH64)="([0-9a-f]+)"$', script, re.M)
    assert shas and all(len(s) == 64 for s in shas)
    assert re.search(r'^SCCACHE_VERSION="\d+\.\d+\.\d+"$', script, re.M)
    assert 'sha256sum' in script and 'checksum mismatch' in script
    subprocess.run(['bash', '-n', str(REPO / 'scripts' / 'rust' / 'ci_tools.sh')], check=True)
    subprocess.run(['bash', '-n', str(REPO / 'scripts' / 'rust' / 'ci.sh')], check=True)


# ---------------------------------------------------------------------------------------------
# Host-local pytest artifacts, shared caches, guardrails and collection partition
# ---------------------------------------------------------------------------------------------

_LOCAL = "vars.CI_LOCAL_ARTIFACTS == 'true' && !inputs.artifacts_run_id && inputs.profile != 'release'"


@pytest.mark.parametrize('variable,artifacts_run,profile,local', [
    ('', None, None, False),
    ('false', None, None, False),
    ('true', None, None, True),
    ('true', None, 'ci', True),
    ('true', '123', 'ci', False),
    ('true', '123', 'release', False),
    ('true', None, 'release', False),
])
def test_pytest_artifacts_stay_on_the_host_only_when_enabled(pytest_workflow, variable, artifacts_run, profile, local):
    jobs = pytest_workflow['jobs']
    values = {'vars.CI_LOCAL_ARTIFACTS': variable, 'inputs.artifacts_run_id': artifacts_run,
              'inputs.profile': profile, 'env.MRSM_TEST_CONSOLE': '1', 'matrix.shard': 'core'}
    build = jobs['artifacts']
    publish = _step(build, "Hand the verified artifacts to this host's test jobs")
    assert 'local_artifacts.py publish' in publish['run'] and publish['id'] == 'local'
    assert build['outputs']['local_attempt'] == '${{ steps.local.outputs.attempt }}'
    assert _evaluate_actions(publish['if'], values) is local
    uploads = [s for s in build['steps'] if str(s.get('uses', '')).startswith('actions/upload-artifact')]
    assert uploads
    ### The default (variable unset) uploads and downloads exactly as before.
    assert all(_evaluate_actions(s['if'], values) is (not local) for s in uploads)
    tests = jobs['tests']
    fetch = _step(tests, 'Take the verified artifacts from this host')
    assert 'local_artifacts.py fetch' in fetch['run'] and '--output "$PYTEST_ARTIFACT_DIR"' in fetch['run']
    assert fetch['env']['LOCAL_ATTEMPT'] == '${{ needs.artifacts.outputs.local_attempt }}'
    assert _evaluate_actions(fetch['if'], values) is local
    downloads = [s for s in tests['steps'] if str(s.get('uses', '')).startswith('actions/download-artifact')]
    assert all(_evaluate_actions(s['if'], values) is (not local) for s in downloads)


def _local_artifacts():
    return runpy.run_path(str(REPO / 'scripts' / 'ci' / 'local_artifacts.py'), run_name='local_artifacts')


def _fake_artifacts(root, run_id):
    for kind in ('wheel', 'binary'):
        (root / kind).mkdir(parents=True)
        (root / kind / 'payload').write_bytes(kind.encode())
        (root / kind / 'provenance.json').write_text(json.dumps({'actions': {'run_id': run_id}}))


def test_local_artifacts_are_published_atomically_verified_and_pruned(tmp_path, monkeypatch):
    module = _local_artifacts()
    publish, fetch = module['publish'], module['fetch']
    verified = []
    monkeypatch.setattr(module['artifacts'], 'verify_manifest',
                        lambda path, **kw: verified.append((path.parent.name, kw['kind'], kw['profile'])))
    monkeypatch.delenv('GITHUB_REPOSITORY', raising=False)
    source, store = tmp_path / 'source', tmp_path / 'store'
    _fake_artifacts(source, '42')
    stale = store / '7-1'
    stale.mkdir(parents=True)
    os.utime(stale, (1, 1))
    fresh = store / '41-1'
    fresh.mkdir()
    path = publish(source, store, '42', '2', profile='ci')
    assert path == store / '42-2' and (path / 'binary' / 'payload').read_bytes() == b'binary'
    assert sorted(verified) == [('binary', 'binary', 'ci'), ('wheel', 'wheel', 'ci')]
    assert not stale.exists() and fresh.exists(), 'only run directories older than two days are removed'
    assert not list(store.glob('*.tmp-*'))
    with pytest.raises(ValueError, match='already exists'):
        publish(source, store, '42', '2', profile='ci')
    output = tmp_path / 'workspace' / '.ci-artifacts'
    fetch(store, '42', '2', output)
    assert (output / 'wheel' / 'payload').read_bytes() == b'wheel'
    with pytest.raises(ValueError, match='not empty'):
        fetch(store, '42', '2', output)
    with pytest.raises(ValueError, match='No local test artifacts'):
        fetch(store, '43', '1', tmp_path / 'other')


def test_local_artifacts_of_another_run_are_refused(tmp_path, monkeypatch):
    module = _local_artifacts()
    monkeypatch.setattr(module['artifacts'], 'verify_manifest', lambda path, **kw: None)
    monkeypatch.delenv('GITHUB_REPOSITORY', raising=False)
    source = tmp_path / 'source'
    _fake_artifacts(source, '41')
    with pytest.raises(ValueError, match='another workflow run'):
        module['publish'](source, tmp_path / 'store', '42', '1', profile='ci')
    store = tmp_path / 'store'
    (store / '42-1').mkdir(parents=True)
    _fake_artifacts(store / '42-1', '41')
    with pytest.raises(ValueError, match='another workflow run'):
        module['fetch'](store, '42', '1', tmp_path / 'out')


def test_the_ci_test_cli_counts_as_a_development_build():
    """An optimized CI `mrsm` outside a Cargo target would pick the host's systemd for unpinned jobs."""
    script = (REPO / 'scripts' / 'ci' / 'prepare_pytest.sh').read_text()
    tag = script[script.index('Signature: 8a477f597d28d172789f06886806bc55'):]
    tag = tag[:tag.index('\n  > ')]
    assert 'created by cargo' in tag, 'meerschaum_jobs::job::in_cargo_target looks for this text'
    rust = (REPO / 'crates' / 'meerschaum-jobs' / 'src' / 'job.rs').read_text()
    assert 'tag.contains("created by cargo")' in rust


def test_guardrails_run_on_every_change(rust):
    job = rust['jobs']['guardrails']
    assert 'needs' not in job and 'if' not in job, 'never skipped by the changes job'


def test_the_hygiene_list_holds_changed_existing_files_or_every_tracked_file(tmp_path):
    changes = runpy.run_path(str(REPO / 'scripts' / 'ci' / 'changes.py'), run_name='changes')
    listed = tmp_path / 'files.txt'
    source = tmp_path / 'changed.txt'
    source.write_text('scripts/ci/changes.py\nno/such/deleted.file\n')
    assert changes['main'](['--event', 'push', '--files', str(source), '--list-files', str(listed)]) == 0
    assert listed.read_text() == 'scripts/ci/changes.py\n'
    assert changes['main'](['--event', 'workflow_dispatch', '--list-files', str(listed)]) == 0
    everything = listed.read_text().splitlines()
    assert 'Cargo.toml' in everything and len(everything) > 100


def test_each_lane_is_collected_on_its_own_in_parallel(tmp_path, monkeypatch):
    services = runpy.run_path(str(REPO / 'scripts' / 'ci' / 'services.py'), run_name='services')
    validate = services['validate']
    lanes = list(services['SHARDS'])
    baseline = [{'nodeid': f'tests/test_{lane}.py::t', 'shard': lane} for lane in lanes]
    baseline.append({'nodeid': 'tests/test_flavors.py::t[postgresql]', 'shard': lanes[0]})
    calls = []

    def collection(python, root, report, shard=None, pytest_args=()):
        calls.append(shard)
        if shard is None:
            return baseline
        records = [item for item in baseline if item['shard'] == shard]
        if shard == lanes[0]:
            ### This lane's flavors do not parametrize the item the unsharded catalog has.
            records = [item for item in records if 'postgresql' not in item['nodeid']]
        return records

    validate.__globals__['collection'] = collection
    args = type('Args', (), {'root': tmp_path / 'collection', 'python': 'python3'})()
    with pytest.raises(ValueError, match='partition mismatch'):
        validate(args)
    assert sorted(calls, key=str) == sorted([None, *lanes], key=str)


def test_pytest_keeps_its_default_norecursedirs():
    import tomllib
    options = tomllib.loads((REPO / 'pyproject.toml').read_text())['tool']['pytest']['ini_options']
    defaults = {'*.egg', '.*', '_darcs', 'build', 'CVS', 'dist', 'node_modules', 'venv', '{arch}'}
    assert defaults <= set(options['norecursedirs'])
