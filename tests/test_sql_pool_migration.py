#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
A root that still holds the earlier SQL pool defaults is backed up into the root's config backups
and switched to the current ones on its first Python config read; a read-only file is left alone
without a notice.
"""

import json
import os
import pathlib
import subprocess
import sys

import pytest

REPO = pathlib.Path(__file__).resolve().parents[1]
OLD = {'connectors': {'sql': {'create_engine': {
    'method': 'multi', 'pool_size': 8, 'max_overflow': 12, 'pool_recycle': 3600,
}}}}
PROBE = "import meerschaum as mrsm; mrsm.get_config('system', 'connectors', 'sql')"


def _run(root: pathlib.Path, config_dir: pathlib.Path) -> subprocess.CompletedProcess:
    env = {key: val for key, val in os.environ.items() if not key.startswith('MRSM_')}
    env.update({
        'PYTHONPATH': str(REPO),
        'MRSM_ROOT_DIR': str(root),
        'MRSM_CONFIG_DIR': str(config_dir),
        'MRSM_PLUGINS_DIR': str(root / 'plugins'),
        'MRSM_NO_AUTO_INSTALL': '1',
        'MRSM_NO_UPDATE_CHECK': '1',
    })
    return subprocess.run(
        [sys.executable, '-c', PROBE], env=env, cwd=str(root),
        capture_output=True, text=True, timeout=300,
    )


def _layout(tmp_path: pathlib.Path) -> tuple[pathlib.Path, pathlib.Path, pathlib.Path]:
    root, config_dir = tmp_path / 'root', tmp_path / 'settings'
    (root / 'plugins').mkdir(parents=True)
    config_dir.mkdir()
    system = config_dir / 'system.json'
    system.write_text(json.dumps(OLD), encoding='utf-8')
    return root, config_dir, system


def test_old_pool_defaults_are_backed_up_into_the_roots_backups(tmp_path):
    root, config_dir, system = _layout(tmp_path)
    first = _run(root, config_dir)
    assert first.returncode == 0, first.stderr
    assert 'Replaced the earlier SQL pool defaults' in first.stderr
    engine = json.loads(system.read_text(encoding='utf-8'))['connectors']['sql']['create_engine']
    assert (engine['pool_size'], engine['max_overflow'], engine['pool_recycle']) == (2, 18, 900)
    backups = list((root / '.internal' / 'config_backups' / 'system').iterdir())
    assert len(backups) == 1
    assert json.loads(backups[0].read_text(encoding='utf-8')) == OLD

    second = _run(root, config_dir)
    assert second.returncode == 0, second.stderr
    assert 'SQL pool defaults' not in second.stderr


@pytest.mark.skipif(not hasattr(os, 'geteuid') or os.geteuid() == 0, reason='root writes anyway')
def test_a_read_only_system_file_is_left_alone_quietly(tmp_path):
    root, config_dir, system = _layout(tmp_path)
    system.chmod(0o444)
    try:
        for _ in range(2):
            proc = _run(root, config_dir)
            assert proc.returncode == 0, proc.stderr
            assert 'SQL pool defaults' not in proc.stderr
        assert json.loads(system.read_text(encoding='utf-8')) == OLD
    finally:
        system.chmod(0o644)
