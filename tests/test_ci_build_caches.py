"""Workflow invariants for CI toolchain pinning, caches, container mounts, and sdist smoke."""

from __future__ import annotations

import ast
import json
from pathlib import Path
import re
import subprocess
import sys
import tomllib

import pytest

REPO = Path(__file__).resolve().parents[1]
WORKFLOWS = REPO / '.github' / 'workflows'


def _load(name: str) -> dict:
    from meerschaum.utils.yaml import yaml
    return yaml.safe_load((WORKFLOWS / name).read_text(encoding='utf-8'))


def _step(job: dict, name_prefix: str) -> dict:
    return next(s for s in job['steps'] if str(s.get('name', '')).startswith(name_prefix))


def _evaluate_actions(expression: str, values: dict):
    expression = expression.removeprefix('${{').removesuffix('}}').strip()

    def literal(match):
        token = match.group()
        if token.startswith(("'", '"')) or token == 'fromJSON':
            return token
        if token in values:
            return repr(values[token])
        if token in {'true', 'false', 'always()', 'cancelled()'}:
            return repr(token in {'true', 'always()'})
        raise AssertionError(f'Unspecified Actions context: {token}')

    expression = re.sub(
        r"'(?:[^']|'')*'|\"(?:\\.|[^\"])*\"|[A-Za-z_][A-Za-z0-9_.-]*(?:\(\))?",
        literal,
        expression,
    )
    expression = expression.replace('&&', ' and ').replace('||', ' or ')
    expression = re.sub(r'!(?!=)', ' not ', expression).strip()
    tree = ast.parse(expression, mode='eval')
    assert all(isinstance(node, (
        ast.Expression, ast.BoolOp, ast.UnaryOp, ast.And, ast.Or, ast.Not, ast.Compare,
        ast.Eq, ast.NotEq, ast.Constant, ast.Call, ast.Name, ast.Load,
    )) for node in ast.walk(tree))
    return eval(compile(tree, '<workflow guard>', 'eval'), {'__builtins__': {}, 'fromJSON': json.loads})


@pytest.fixture(scope='module')
def rust():
    return _load('rust.yaml')


@pytest.fixture(scope='module')
def wheels():
    return _load('wheels.yaml')


@pytest.fixture(scope='module')
def wheel_platform():
    return _load('wheel-platform.yaml')


def test_rust_toolchain_is_pinned_and_resolved_before_rust_cache(rust, wheels, wheel_platform):
    toolchain = tomllib.loads((REPO / 'rust-toolchain.toml').read_text(encoding='utf-8'))['toolchain']
    assert re.fullmatch(r'\d+\.\d+\.\d+', toolchain['channel']), (
        f"rust-toolchain.toml must pin an exact release, not {toolchain['channel']!r}"
    )
    checked = 0
    for workflow_name, workflow in (
        ('rust.yaml', rust),
        ('wheels.yaml', wheels),
        ('wheel-platform.yaml', wheel_platform),
    ):
        for job_name, job in workflow['jobs'].items():
            steps = job.get('steps', [])
            cache_indices = [
                i for i, step in enumerate(steps)
                if str(step.get('uses', '')).startswith('Swatinem/rust-cache@')
            ]
            if not cache_indices:
                continue
            checked += len(cache_indices)
            setup_indices = [
                i for i, step in enumerate(steps)
                if 'scripts/rust/ci.sh setup' in str(step.get('run', ''))
            ]
            assert setup_indices, f'{workflow_name}:{job_name} must run ci.sh setup before rust-cache'
            assert setup_indices[0] < cache_indices[0], (
                f'{workflow_name}:{job_name} must resolve rust-toolchain.toml before Swatinem/rust-cache'
            )
    assert checked >= 4


def test_self_hosted_mac_jobs_preserve_target_without_changing_hosted_clean(rust, wheels, wheel_platform):
    mac_jobs = [
        ('rust.yaml', 'check', rust['jobs']['check']),
        ('rust.yaml', 'duckdb-platforms', rust['jobs']['duckdb-platforms']),
        ('wheels.yaml', 'binaries', wheels['jobs']['binaries']),
        ('wheel-platform.yaml', 'build', wheel_platform['jobs']['build']),
    ]
    for workflow_name, job_name, job in mac_jobs:
        steps = job['steps']
        checkout = next(s for s in steps if str(s.get('uses', '')).startswith('actions/checkout@'))
        assert checkout['with']['ref'] == '${{ github.sha }}', (workflow_name, job_name)
        clean_expr = checkout['with']['clean']
        assert _evaluate_actions(clean_expr, {'runner.environment': 'github-hosted'}) is True
        assert _evaluate_actions(clean_expr, {'runner.environment': 'self-hosted'}) is False
        clean_step = _step(job, 'Clean the workspace')
        assert _evaluate_actions(clean_step['if'], {'runner.environment': 'self-hosted'}) is True
        assert _evaluate_actions(clean_step['if'], {'runner.environment': 'github-hosted'}) is False
        assert clean_step['run'].strip() == 'git clean -ffdx -e /target'


def test_linux_binary_container_mounts_workspace_and_restores_ownership(wheels):
    step = _step(wheels['jobs']['binaries'], 'Build mrsm (manylinux_2_28 container)')
    run = step['run']
    assert '-v "$GITHUB_WORKSPACE:$GITHUB_WORKSPACE" -w "$GITHUB_WORKSPACE"' in run
    assert ':/io' not in run and '-w /io' not in run
    assert '--default-toolchain none' in run
    assert '--default-toolchain stable' not in run
    assert 'rustup toolchain install' in run
    assert 'trap ' in run and ' EXIT' in run
    assert 'chown -R --no-dereference -- "$HOST_UID:$HOST_GID"' in run
    for path in ('target', '/root/.cargo/registry', '/root/.cargo/git', 'console-native-fixture'):
        assert path in run


def test_maturin_action_mounts_cargo_registry_and_restores_ownership_on_hosted_linux(wheel_platform):
    build = wheel_platform['jobs']['build']
    steps = build['steps']
    mount_idx = next(i for i, s in enumerate(steps) if s.get('id') == 'cargo-mount')
    maturin_idx = next(i for i, s in enumerate(steps) if str(s.get('uses', '')).startswith('PyO3/maturin-action@'))
    chown_idx = next(i for i, s in enumerate(steps) if str(s.get('name', '')).startswith('Restore ownership'))
    assert mount_idx < maturin_idx < chown_idx
    assert steps[maturin_idx]['with']['docker-options'] == '${{ steps.cargo-mount.outputs.options }}'
    assert '/.cargo/registry:/root/.cargo/registry' in steps[mount_idx]['run']
    assert 'always()' in steps[chown_idx]['if']
    assert 'chown -R --no-dereference' in steps[chown_idx]['run']


def test_sdist_smoke_lowers_per_package_release_optimization_without_touching_tarball(wheels, tmp_path):
    sdist = wheels['jobs']['sdist']
    steps = sdist['steps']
    build_idx = next(i for i, s in enumerate(steps) if str(s.get('uses', '')).startswith('PyO3/maturin-action@'))
    smoke_idx = next(i for i, s in enumerate(steps) if str(s.get('name', '')).startswith('Build and install'))
    setup_idx = next(i for i, s in enumerate(steps) if 'scripts/rust/ci.sh setup' in str(s.get('run', '')))
    assert setup_idx < build_idx < smoke_idx
    run = steps[smoke_idx]['run']
    assert 'trap ' in run and 'EXIT' in run
    script = run.split("<<'PY'\n", 1)[1].split('\nPY', 1)[0]
    out_cfg = tmp_path / 'config.toml'
    subprocess.run([sys.executable, '-I', '-c', script, str(out_cfg)], cwd=REPO, check=True)
    manifest = tomllib.loads((REPO / 'Cargo.toml').read_text(encoding='utf-8'))
    generated = tomllib.loads(out_cfg.read_text(encoding='utf-8'))
    assert generated['profile']['release']['opt-level'] == 0
    assert generated['profile']['release']['lto'] is False
    assert generated['profile']['release']['codegen-units'] == 256
    for pkg in manifest['profile']['release']['package']:
        assert generated['profile']['release']['package'][pkg]['opt-level'] == 0, pkg
