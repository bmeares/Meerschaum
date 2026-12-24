"""Unit tests for `scripts/ci/prune_target.py` on synthetic Cargo target trees."""

from __future__ import annotations

import os
from pathlib import Path
import runpy
import subprocess
import sys
import time

import pytest

REPO = Path(__file__).resolve().parents[1]
SCRIPT = REPO / 'scripts' / 'ci' / 'prune_target.py'
MODULE = runpy.run_path(str(SCRIPT), run_name='prune_target')

DAY = 86400.0
NOW = 1_800_000_000.0


def _write_sized(path: Path, age_days: float, size: int = 16) -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b'x' * size)
    ts = NOW - age_days * DAY
    os.utime(path, (ts, ts))
    return path


def _make_dir_entry(path: Path, age_days: float, filename: str = 'invoked.timestamp') -> Path:
    path.mkdir(parents=True, exist_ok=True)
    _write_sized(path / filename, age_days)
    ts = NOW - age_days * DAY
    os.utime(path, (ts, ts))
    return path


def _make_synthetic_repo(root: Path) -> tuple[Path, Path]:
    repo = root / 'repo'
    repo.mkdir()
    (repo / 'Cargo.toml').write_text(
        '[workspace]\nmembers = ["crates/alpha-core", "crates/alpha-py"]\n',
        encoding='utf-8',
    )

    core = repo / 'crates' / 'alpha-core'
    (core / 'src').mkdir(parents=True)
    (core / 'src' / 'lib.rs').write_text('', encoding='utf-8')
    (core / 'src' / 'main.rs').write_text('', encoding='utf-8')
    (core / 'tests').mkdir()
    (core / 'tests' / 'integration.rs').write_text('', encoding='utf-8')
    (core / 'examples').mkdir()
    (core / 'examples' / 'demo_plugin.rs').write_text('', encoding='utf-8')
    (core / 'Cargo.toml').write_text(
        '[package]\nname = "alpha-core"\nversion = "0.1.0"\n',
        encoding='utf-8',
    )

    py = repo / 'crates' / 'alpha-py'
    (py / 'src').mkdir(parents=True)
    (py / 'src' / 'lib.rs').write_text('', encoding='utf-8')
    (py / 'Cargo.toml').write_text(
        '[package]\nname = "alpha-py"\nversion = "0.1.0"\n[lib]\nname = "_native"\n',
        encoding='utf-8',
    )

    target = repo / 'target'
    target.mkdir()
    return repo, target


def _hex(n: int) -> str:
    return f'{n:016x}'


def test_keeps_newest_three_and_recent_while_pruning_old_superseded_workspace_artifacts(tmp_path):
    repo, target = _make_synthetic_repo(tmp_path)
    profile = target / 'debug'
    deps = profile / 'deps'
    fp = profile / '.fingerprint'
    build = profile / 'build'

    # 5 hashes of workspace lib `alpha_core`, all older than 3 days (ages 4..8d):
    # newest 3 (ages 4, 5, 6d) must survive; oldest 2 (ages 7, 8d) must be pruned
    # along with their matching `.fingerprint/alpha-core-<hash>` and `build/alpha-core-<hash>`.
    ages = [4, 5, 6, 7, 8]
    for i, age in enumerate(ages, start=1):
        h = _hex(i)
        _write_sized(deps / f'libalpha_core-{h}.rlib', age, size=100)
        _write_sized(deps / f'libalpha_core-{h}.rmeta', age, size=50)
        _write_sized(deps / f'libalpha_core-{h}.d', age, size=10)
        _make_dir_entry(fp / f'alpha-core-{h}', age)
        _make_dir_entry(build / f'alpha-core-{h}', age)

    # 5 hashes of workspace integration test `integration`, all recent (ages 0.1..2.5d):
    # ALL 5 must survive because none is older than 3 days.
    for i, age in enumerate([0.1, 0.5, 1.0, 2.0, 2.5], start=100):
        h = _hex(i)
        _write_sized(deps / f'integration-{h}', age, size=200)
        _write_sized(deps / f'integration-{h}.d', age, size=10)
        _make_dir_entry(fp / f'alpha-core-{h}', age)

    # Custom `[lib] name = "_native"` in `alpha-py`: 4 old hashes -> keep 3, drop 1.
    for i, age in enumerate([4, 5, 6, 10], start=200):
        h = _hex(i)
        _write_sized(deps / f'lib_native-{h}.so', age, size=300)
        _make_dir_entry(fp / f'alpha-py-{h}', age)

    # Workspace example `demo_plugin`: 4 old hashes -> keep 3, drop 1.
    for i, age in enumerate([4, 5, 6, 12], start=300):
        h = _hex(i)
        _write_sized(profile / 'examples' / f'libdemo_plugin-{h}.so', age, size=120)
        _make_dir_entry(fp / f'alpha-core-{h}', age)

    # Third-party crate `polars_core` (and a third-party lib sharing the test name `integration`):
    # 6 very old hashes (ages 10..60d) -> EVERY SINGLE ONE must survive untouched!
    for i, age in enumerate([10, 20, 30, 40, 50, 60], start=400):
        h = _hex(i)
        _write_sized(deps / f'libpolars_core-{h}.rlib', age, size=500)
        _make_dir_entry(fp / f'polars-core-{h}', age)
        _make_dir_entry(build / f'polars-core-{h}', age)
        _write_sized(deps / f'libintegration-{h}.rlib', age, size=500)
        _make_dir_entry(fp / f'integration-{h}', age)

    # Top-level unhashed binary must never be touched.
    top_bin = _write_sized(profile / 'alpha-core', 30, size=400)

    report = MODULE['prune_target'](
        repo, target, keep=3, max_age_days=3, temp_max_age_days=2, now=NOW,
        process_checker=lambda *_: None,
    )
    assert not report.skipped_busy
    assert report.profiles_scanned == 1
    assert report.reclaimed_bytes > 0

    # Workspace lib: newest 3 survive, oldest 2 + matching fingerprint/build are gone.
    for i in (1, 2, 3):
        h = _hex(i)
        assert (deps / f'libalpha_core-{h}.rlib').exists()
        assert (fp / f'alpha-core-{h}').exists()
        assert (build / f'alpha-core-{h}').exists()
    for i in (4, 5):
        h = _hex(i)
        assert not (deps / f'libalpha_core-{h}.rlib').exists()
        assert not (deps / f'libalpha_core-{h}.rmeta').exists()
        assert not (deps / f'libalpha_core-{h}.d').exists()
        assert not (fp / f'alpha-core-{h}').exists()
        assert not (build / f'alpha-core-{h}').exists()

    # Recent workspace test artifacts (< 3d) all survive even though there are 5 hashes.
    for i in range(100, 105):
        h = _hex(i)
        assert (deps / f'integration-{h}').exists()
        assert (fp / f'alpha-core-{h}').exists()

    # `_native` lib and `demo_plugin` example: newest 3 survive, oldest dropped.
    for i in (200, 201, 202):
        assert (deps / f'lib_native-{_hex(i)}.so').exists()
    assert not (deps / f'lib_native-{_hex(203)}.so').exists()
    assert not (fp / f'alpha-py-{_hex(203)}').exists()

    for i in (300, 301, 302):
        assert (profile / 'examples' / f'libdemo_plugin-{_hex(i)}.so').exists()
    assert not (profile / 'examples' / f'libdemo_plugin-{_hex(303)}.so').exists()
    assert not (fp / f'alpha-core-{_hex(303)}').exists()

    # Every single third-party artifact survived regardless of age or count.
    for i in range(400, 406):
        h = _hex(i)
        assert (deps / f'libpolars_core-{h}.rlib').exists()
        assert (fp / f'polars-core-{h}').exists()
        assert (build / f'polars-core-{h}').exists()
        assert (deps / f'libintegration-{h}.rlib').exists()
        assert (fp / f'integration-{h}').exists()

    assert top_bin.exists()


def test_prunes_profiles_independently_including_target_triples(tmp_path):
    repo, target = _make_synthetic_repo(tmp_path)
    profiles = [
        target / 'debug',
        target / 'ci',
        target / 'aarch64-apple-darwin' / 'release',
    ]
    for p_idx, profile in enumerate(profiles):
        for i, age in enumerate([4, 5, 6, 9], start=10 * (p_idx + 1)):
            h = _hex(i)
            _write_sized(profile / 'deps' / f'libalpha_core-{h}.rlib', age, size=64)

    report = MODULE['prune_target'](
        repo, target, keep=3, max_age_days=3, now=NOW, process_checker=lambda *_: None,
    )
    assert report.profiles_scanned == 3
    for p_idx, profile in enumerate(profiles):
        base = 10 * (p_idx + 1)
        for i in (base, base + 1, base + 2):
            assert (profile / 'deps' / f'libalpha_core-{_hex(i)}.rlib').exists()
        assert not (profile / 'deps' / f'libalpha_core-{_hex(base + 3)}.rlib').exists()


def test_removes_leaked_temp_dirs_older_than_two_days_only(tmp_path):
    repo, target = _make_synthetic_repo(tmp_path)
    old_parity = _make_dir_entry(target / 'parity-logs.old123', 3.0, filename='gen.log')
    new_parity = _make_dir_entry(target / 'parity-logs.new456', 0.5, filename='gen.log')
    old_wheel = _make_dir_entry(target / 'build_py_wheel.old789', 5.0, filename='pkg.whl')
    new_wheel = _make_dir_entry(target / 'build_py_wheel.new012', 1.5, filename='pkg.whl')
    unrelated = _make_dir_entry(target / 'package', 30.0, filename='keep.crate')

    MODULE['prune_target'](
        repo, target, keep=3, max_age_days=3, temp_max_age_days=2, now=NOW,
        process_checker=lambda *_: None,
    )
    assert not old_parity.exists()
    assert new_parity.exists()
    assert not old_wheel.exists()
    assert new_wheel.exists()
    assert unrelated.exists()


@pytest.mark.skipif(os.name == 'nt', reason='POSIX flock check')
def test_skips_when_cargo_lock_is_held_by_another_process(tmp_path):
    repo, target = _make_synthetic_repo(tmp_path)
    old_parity = _make_dir_entry(target / 'parity-logs.locked', 10.0)
    deps = target / 'debug' / 'deps'
    for i, age in enumerate([4, 5, 6, 10], start=1):
        _write_sized(deps / f'libalpha_core-{_hex(i)}.rlib', age, size=64)

    lock_file = target / '.cargo-lock'
    holder = subprocess.Popen(
        [
            sys.executable, '-c',
            'import fcntl, sys, time\n'
            'fd = open(sys.argv[1], "a+")\n'
            'fcntl.flock(fd, fcntl.LOCK_EX)\n'
            'print("LOCKED", flush=True)\n'
            'sys.stdin.readline()\n',
            str(lock_file),
        ],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert holder.stdout is not None and holder.stdout.readline().strip() == 'LOCKED'
        report = MODULE['prune_target'](
            repo, target, keep=3, max_age_days=3, temp_max_age_days=2, now=NOW,
            process_checker=lambda *_: None,
        )
        assert report.skipped_busy
        assert '.cargo-lock' in report.busy_reason
        assert old_parity.exists()
        assert (deps / f'libalpha_core-{_hex(4)}.rlib').exists()
    finally:
        if holder.stdin:
            holder.stdin.close()
        holder.wait(timeout=10)


def test_skips_when_active_compiler_process_uses_target(tmp_path):
    repo, target = _make_synthetic_repo(tmp_path)
    old_parity = _make_dir_entry(target / 'parity-logs.active', 10.0)

    report = MODULE['prune_target'](
        repo, target, keep=3, max_age_days=3, temp_max_age_days=2, now=NOW,
        process_checker=lambda *_: 'rustc (pid 99999) open fd',
    )
    assert report.skipped_busy
    assert 'rustc' in report.busy_reason
    assert old_parity.exists()


def test_discovers_real_workspace_crates_and_tests():
    workspace = MODULE['discover_workspace'](REPO)
    assert {'meerschaum', 'meerschaum-core', 'meerschaum-cli', 'meerschaum-py'} <= workspace.package_names
    assert {'meerschaum_cli', 'meerschaum_core', '_native'} <= workspace.lib_stems
    assert {'mrsm', 'mrsm_cli', 'team_sessions', 'integration'} <= workspace.nonlib_stems
    assert 'native_demo' in workspace.example_stems
    assert 'polars_core' not in workspace.lib_stems
    assert 'polars-core' not in workspace.package_names


def test_dry_run_reports_without_deleting(tmp_path):
    repo, target = _make_synthetic_repo(tmp_path)
    old_parity = _make_dir_entry(target / 'parity-logs.dryrun', 5.0)
    report = MODULE['prune_target'](
        repo, target, keep=3, max_age_days=3, temp_max_age_days=2, now=NOW,
        dry_run=True, process_checker=lambda *_: None,
    )
    assert old_parity in report.removed_paths
    assert old_parity.exists()


def test_ci_scripts_wire_pruner_and_sccache_settings():
    ci_sh = (REPO / 'scripts' / 'rust' / 'ci.sh').read_text(encoding='utf-8')
    assert 'MRSM_CI_SCCACHE_SIZE:-80G' in ci_sh
    guard = ci_sh[ci_sh.index('step_disk_guard()'):ci_sh.index('step_fmt()')]
    assert 'scripts/ci/prune_target.py' in guard
    build_pytest = (REPO / 'scripts' / 'ci' / 'build_pytest.sh').read_text(encoding='utf-8')
    assert '--show-stats' in build_pytest
    subprocess.run(['bash', '-n', str(REPO / 'scripts' / 'ci' / 'build_pytest.sh')], check=True)
    subprocess.run(['bash', '-n', str(REPO / 'scripts' / 'rust' / 'ci.sh')], check=True)
