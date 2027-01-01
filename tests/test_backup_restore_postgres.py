"""PostgreSQL stack backups, retention, restore checks and recovery after interruption."""

from __future__ import annotations

import hashlib
import json
import os
import pathlib
import shutil
import socket
import subprocess
import sys
import time

import pytest

from tests._postgres_stack import (
    LABEL, POPULATE, SNAPSHOT, ScratchStack, _db_status, _docker, _require_images,
    docker_test,
)


def _container_starts(project: str) -> list:
    """Every container of the project: name, ID, start time and state."""
    ids = _docker(
        'ps', '-aq', '--filter', f"label=com.docker.compose.project={project}",
    ).stdout.split()
    return sorted(
        _docker(
            'inspect', '--format', '{{.Name}} {{.Id}} {{.State.StartedAt}} {{.State.Status}}', i,
        ).stdout.strip()
        for i in ids
    )


def _manifest(path: pathlib.Path) -> dict:
    return json.loads((path / 'manifest.json').read_text())


def _data_volume(stack: ScratchStack) -> str:
    mounts = json.loads(_docker(
        'inspect', '--format', '{{json .Mounts}}', stack.db_container,
    ).stdout)
    (volume,) = [m['Name'] for m in mounts if m.get('Type') == 'volume']
    return volume


@docker_test
def test_backup_restore_rollback_and_retention_on_a_running_stack():
    """
    `backup postgres` on a running pg18 stack (the default layout) stops nothing and writes a
    private, checksummed backup; after the data changes, `restore postgres` brings back exactly the
    backup's state in a new volume and `restore postgres rollback` the changed state; a damaged
    backup is refused before anything changes; `system:backups:postgres:keep` prunes only the
    oldest complete backups.
    """
    _require_images('timescale/timescaledb-ha:pg18')
    stack = ScratchStack(
        'timescale/timescaledb-ha:pg18', '/home/postgres/pgdata', legacy_mount=False, holder=True,
    )
    try:
        stack.check_isolation()
        stack.up('db')
        stack.check_sql_main()
        populated = stack.python(POPULATE)
        assert all(r[0] for r in populated['results']), populated['results']
        stack.up('holder')
        before = stack.python(SNAPSHOT)
        old_volume = f"{stack.project}_meerschaum_db_data"
        backups = stack.root / 'backups' / 'postgres'

        # An online backup: nothing is stopped or restarted (the holder keeps its connection).
        starts = _container_starts(stack.project)
        assert any('holder' in s and s.endswith('running') for s in starts), starts
        result = stack.mrsm('backup', 'postgres', '--noask')
        assert result.returncode == 0, result.stdout + result.stderr
        assert 'Backed up 2 databases of PostgreSQL 18' in result.stdout, result.stdout
        assert _container_starts(stack.project) == starts
        (first,) = [d for d in backups.iterdir() if d.is_dir()]
        manifest = _manifest(first)
        assert (manifest['kind'], manifest['state']) == ('backup', 'complete')
        assert manifest['server']['major'] == 18
        assert manifest['server']['image'] == 'timescale/timescaledb-ha:pg18'
        dumps = manifest['dumps']
        for entry in [dumps['globals'], *dumps['databases']]:
            path = first / entry['file']
            assert hashlib.sha256(path.read_bytes()).hexdigest() == entry['sha256']
            assert path.stat().st_size == entry['bytes']
        main = next(d for d in dumps['databases'] if d['name'] == 'meerschaum')
        assert main['timescaledb'] and main['row_estimate'] is not None
        assert main['extensions'] and main['entries'] > 0
        if os.name != 'nt':
            for path in (stack.root / 'backups', backups, first):
                assert path.stat().st_mode & 0o777 == 0o700, path
            for path in first.iterdir():
                assert path.stat().st_mode & 0o777 == 0o600, path
        assert not list(backups.glob('*.partial'))

        # The data changes after the backup.
        stack.psql('meerschaum', """
            DELETE FROM sql_main_upg_metrics WHERE id = 3;
            DELETE FROM sql_main_source WHERE id = 1;
            UPDATE sql_main_upg_geo SET geom = NULL WHERE id < 5;
        """)
        changed = stack.python(SNAPSHOT)
        assert changed != before

        # Restore: exactly the backup's state, in a new volume; the previous one is kept.
        result = stack.mrsm('restore', 'postgres', '--yes')
        assert result.returncode == 0, result.stdout + result.stderr
        assert stack.python(SNAPSHOT) == before
        restored_volume = _data_volume(stack)
        assert restored_volume != old_volume and restored_volume.startswith(stack.project)
        assert _docker('volume', 'inspect', old_volume, check=False).returncode == 0
        running = _docker(
            'compose', '--project-name', stack.project, 'ps', '--services', '--status', 'running',
            cwd=str(stack.root / 'stack'),
        ).stdout.split()
        assert 'holder' in running, running

        # Rollback: the changed state, on the previous volume.
        result = stack.mrsm('restore', 'postgres', 'rollback', '--yes')
        assert result.returncode == 0, result.stdout + result.stderr
        assert stack.python(SNAPSHOT) == changed
        assert _data_volume(stack) == old_volume

        # A damaged backup is refused before anything changes.
        damaged = backups / '20000101T000000Z'
        shutil.copytree(first, damaged)
        dump = damaged / main['file']
        data = bytearray(dump.read_bytes())
        data[len(data) // 2] ^= 0xFF
        dump.write_bytes(bytes(data))
        volumes = stack.volumes()
        result = stack.mrsm('restore', 'postgres', '20000101T000000Z', '--yes')
        out = result.stdout + result.stderr
        assert result.returncode != 0 and 'damaged' in out and main['file'] in out, out
        assert stack.volumes() == volumes
        assert _data_volume(stack) == old_volume
        shutil.rmtree(damaged)

        # Retention: the newest two complete backups stay; the restore's directory is never pruned.
        system = stack.root / 'config' / 'system.json'
        config = json.loads(system.read_text()) if system.exists() else {}
        config['backups'] = {'postgres': {'keep': 2}}
        system.write_text(json.dumps(config))
        for _ in range(2):
            result = stack.mrsm('backup', 'postgres')
            assert result.returncode == 0, result.stdout + result.stderr
        assert 'Removed 1 older backup' in result.stdout, result.stdout
        kinds = {
            d.name: _manifest(d)['kind']
            for d in backups.iterdir() if d.is_dir() and (d / 'manifest.json').exists()
        }
        assert sorted(kinds.values()) == ['backup', 'backup', 'restore'], kinds
        assert first.name not in kinds
    finally:
        stack.cleanup()


@docker_test
@pytest.mark.skipif(sys.platform == 'win32', reason='Unix SIGKILL recovery')
def test_a_restore_that_began_with_db_stopped_leaves_it_stopped():
    """A killed restore, and one whose switch fails, never start a `db` that was down before."""
    _require_images('timescale/timescaledb-ha:pg17')
    stack = ScratchStack('timescale/timescaledb-ha:pg17', '/home/postgres/pgdata', False, False)
    process = None
    taken = None
    try:
        stack.check_isolation()
        stack.up('db')
        stack.check_sql_main()
        stack.psql('meerschaum', 'CREATE TABLE down_sentinel (v int); INSERT INTO down_sentinel VALUES (3);')
        assert stack.mrsm('backup', 'postgres').returncode == 0
        original = (stack.root / 'config' / 'stack.yaml').read_bytes()
        compose_file = stack.root / 'stack' / 'docker-compose.yaml'
        _docker(
            'compose', '--project-name', stack.project, '-f', str(compose_file), 'stop', 'db',
            cwd=str(stack.root / 'stack'), env={**os.environ, 'POSTGRES_PASSWORD': stack.password},
        )
        assert _db_status(stack) == 'exited'
        # 1. kill -9 while the copy is being restored, then recover.
        log_path = stack.scratch / 'down.log'
        with log_path.open('w') as log:
            process = subprocess.Popen(
                [stack.binary, 'restore', 'postgres', '--yes'],
                env=stack.env(MRSM_TEST_DOCKER='1', MRSM_TEST_UPGRADE_POSTGRES_FAIL='after_restore:meerschaum:SELECT pg_sleep(60)'),
                cwd=str(stack.scratch), stdout=log, stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL, start_new_session=True,
            )
            deadline = time.time() + 180
            while time.time() < deadline:
                assert process.poll() is None, log_path.read_text()[-6000:]
                temporary = _docker('ps', '--format', '{{.Names}}', '--filter', f'label={LABEL}', check=False).stdout.split()
                if any(name.startswith(f'{stack.project}-pgrestore-') for name in temporary):
                    time.sleep(8)
                    break
                time.sleep(0.2)
            else:
                raise AssertionError(log_path.read_text()[-6000:])
            process.kill()
            process.wait(timeout=60)
        recovery = stack.mrsm('restore', 'postgres', '--noask')
        assert 'stays stopped' in recovery.stdout, recovery.stdout + recovery.stderr
        assert _db_status(stack) == 'exited'
        assert (stack.root / 'config' / 'stack.yaml').read_bytes() == original
        assert len(stack.volumes()) == 1
        # 2. the switch fails (the published port is taken): the db stays down, its container is
        #    the stack's own again, and the new volume is gone.
        taken = socket.socket()
        taken.bind(('127.0.0.1', stack.db_port))
        taken.listen(1)
        failed = stack.mrsm('restore', 'postgres', '--yes')
        taken.close()
        taken = None
        assert failed.returncode != 0
        assert 'Putting the stack back' in failed.stdout + failed.stderr
        assert _db_status(stack) in ('created', 'exited', 'absent')
        assert (stack.root / 'config' / 'stack.yaml').read_bytes() == original
        assert len(stack.volumes()) == 1
        manifests = [json.loads(m.read_text()) for m in sorted((stack.root / 'backups' / 'postgres').glob('*/manifest.json'))]
        assert [m['state'] for m in manifests if m['kind'] == 'restore'] == ['failed', 'failed']
        # 3. the plain restore still works and leaves the restored database running.
        restored = stack.mrsm('restore', 'postgres', '--yes')
        assert restored.returncode == 0, restored.stdout + restored.stderr
        stack.wait_db()
        assert stack.psql('meerschaum', 'TABLE down_sentinel;') == '3'
    finally:
        if taken is not None:
            taken.close()
        if process is not None and process.poll() is None:
            process.kill()
            process.wait(timeout=30)
        stack.cleanup()
