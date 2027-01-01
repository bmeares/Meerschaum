"""PostgreSQL stack upgrades, image layouts, extension settings and rollback."""

from __future__ import annotations

import json
import os
import signal
import shutil
import subprocess
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

import pytest

from tests._postgres_stack import (
    LABEL, POPULATE, SNAPSHOT, ScratchStack, _db_status, _docker, _plain_output,
    _require_images, docker_test,
)


def test_the_facade_reaches_the_stack_database_actions():
    """`meerschaum.actions.actions` has `upgrade postgres`, `backup postgres` and `restore postgres`."""
    from meerschaum import _core
    if _core.load() is None:
        pytest.skip("The `_core` extension is not built (scripts/rust/build_py.sh).")
    from meerschaum.actions import actions, get_subactions

    for action, function in (
        ('upgrade', '_upgrade_postgres'),
        ('backup', '_backup_postgres'),
        ('restore', '_restore_postgres'),
    ):
        assert action in actions, action
        subactions = get_subactions(action)
        assert 'postgres' in subactions, (action, list(subactions))
        assert subactions['postgres'].__name__ == function
        assert 'PostgreSQL' in (subactions['postgres'].__doc__ or '')
    # A call reaches the native subaction (it refuses an extra word before touching Docker).
    success, message = actions['backup'](['postgres', 'extra'])
    assert not success and 'takes no word' in message, message
    success, message = actions['restore'](['postgres', 'a', 'b'])
    assert not success and 'takes one word' in message, message


def _login(port: int, form: dict) -> int:
    request = urllib.request.Request(
        f"http://127.0.0.1:{port}/login", data=urllib.parse.urlencode(form).encode(),
    )
    try:
        return urllib.request.urlopen(request, timeout=30).status
    except urllib.error.HTTPError as e:
        return e.code


def _check_logins(stack: ScratchStack, credentials: dict) -> None:
    """A host-side API on the upgraded instance accepts the token and the user's password."""
    api = subprocess.Popen(
        [stack.binary, 'start', 'api', '-p', str(stack.api_port), '--no-dash', '--no-webterm',
         '-i', 'sql:main'],
        env=stack.env(), cwd=str(stack.scratch), stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL, stdin=subprocess.DEVNULL,
    )
    try:
        deadline = time.time() + 120
        while time.time() < deadline:
            try:
                urllib.request.urlopen(
                    f"http://127.0.0.1:{stack.api_port}/healthcheck", timeout=5
                )
                break
            except Exception:
                time.sleep(1)
        assert _login(stack.api_port, {
            'grant_type': 'client_credentials',
            'client_id': credentials['client_id'],
            'client_secret': credentials['secret'],
        }) == 200
        assert _login(stack.api_port, {
            'grant_type': 'client_credentials',
            'client_id': credentials['client_id'],
            'client_secret': 'not-the-secret',
        }) == 401
        assert _login(stack.api_port, {'username': 'upguser', 'password': 'upg-password-1'}) == 200
    finally:
        api.terminate()
        try:
            api.wait(timeout=30)
        except subprocess.TimeoutExpired:
            api.kill()
            api.wait(timeout=30)


@docker_test
def test_upgrade_rollback_and_failure_on_a_v4_era_stack():
    """
    timescale/timescaledb-ha:pg17 with the v4-era layout (`stack.yaml` pins the image and the
    setup directory mounted over the image's) -> pg18: the data, the TimescaleDB catalog, the
    PostGIS column, the engine state, the users and tokens survive; `rollback` brings back the
    old volume unchanged; a copy that does not verify is never switched to.
    """
    _require_images('timescale/timescaledb-ha:pg17', 'timescale/timescaledb-ha:pg18')
    stack = ScratchStack(
        'timescale/timescaledb-ha:pg17', '/home/postgres/pgdata', legacy_mount=True, holder=True,
    )
    try:
        stack.check_isolation()
        stack.up('db')
        stack.check_sql_main()

        # A second database on an older TimescaleDB than the new image's default: the dump
        # carries 2.29.2 and the restore must create exactly that version first.
        stack.psql('postgres', 'CREATE DATABASE second;')
        stack.psql('second', "CREATE EXTENSION timescaledb VERSION '2.29.2';")
        stack.psql('second', """
            CREATE TABLE readings (ts timestamptz NOT NULL, sensor int NOT NULL, v double precision);
            SELECT create_hypertable('readings', 'ts', chunk_time_interval => interval '1 day');
            INSERT INTO readings SELECT '2026-09-01'::timestamptz + g * interval '5 minutes', g % 4, g
              FROM generate_series(1, 4000) g;
            ALTER TABLE readings SET (timescaledb.compress, timescaledb.compress_segmentby = 'sensor');
            SELECT count(compress_chunk(c)) FROM show_chunks('readings', older_than => '2026-09-10'::timestamptz) c;
            CREATE SEQUENCE second_seq; SELECT setval('second_seq', 42);
        """)
        populated = stack.python(POPULATE)
        assert all(r[0] for r in populated['results']), populated['results']
        stack.up('holder')
        before = stack.python(SNAPSHOT)
        assert before['server_version_num'] // 10000 == 17
        stack_yaml = (stack.root / 'config' / 'stack.yaml').read_bytes()
        old_volume = f"{stack.project}_meerschaum_db_data"
        new_volume = f"{stack.project}_meerschaum_db_data_pg18"
        second = "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'; " \
            "SELECT count(*) FROM readings; " \
            "SELECT count(*) FILTER (WHERE is_compressed) FROM timescaledb_information.chunks; " \
            "SELECT last_value FROM second_seq;"
        assert stack.psql('second', second).split() == ['2.29.2', '4000', '9', '42']

        # The upgrade.
        result = stack.mrsm('upgrade', 'postgres', '18', '--yes')
        assert result.returncode == 0, result.stdout + result.stderr
        assert 'now runs PostgreSQL 18' in result.stdout
        after = stack.python(SNAPSHOT)
        assert after['server_version_num'] // 10000 == 18
        for key in ('pipes', 'hypertables', 'compressed_chunks', 'geometry', 'users'):
            assert after[key] == before[key], key
        assert stack.psql('second', second).split() == ['2.30.2', '4000', '9', '42']
        running = _docker(
            'compose', '--project-name', stack.project, 'ps', '--services', '--status', 'running',
            cwd=str(stack.root / 'stack'),
        ).stdout.split()
        assert 'holder' in running, running
        assert {old_volume, new_volume} <= {
            v for v in _docker('volume', 'ls', '--format', '{{.Name}}').stdout.split()
        }
        _check_logins(stack, populated)
        stack.psql(
            'meerschaum',
            "INSERT INTO upg_source SELECT '2026-09-01'::timestamptz + g * interval '1 hour', "
            "g % 3, g FROM generate_series(501, 600) g;",
        )
        synced = stack.mrsm(
            'sync', 'pipes', '-c', 'sql:main', '-m', 'derived', '--parents', '-i', 'sql:main',
        )
        assert synced.returncode == 0, synced.stderr
        assert stack.psql('meerschaum', 'SELECT count(*) FROM sql_main_derived;') == '600'

        # Rollback: the old volume, untouched by the upgrade, and the stack config byte for byte.
        result = stack.mrsm('upgrade', 'postgres', 'rollback', '--yes')
        assert result.returncode == 0, result.stdout + result.stderr
        rolled = stack.python(SNAPSHOT)
        assert rolled == before
        assert (stack.root / 'config' / 'stack.yaml').read_bytes() == stack_yaml
        assert stack.psql('second', second).split() == ['2.29.2', '4000', '9', '42']

        # A kept volume is never reused or suggested for deletion: choose a run-specific name.
        result = stack.mrsm('upgrade', 'postgres', '18', '--yes')
        assert result.returncode == 0, result.stdout + result.stderr
        assert stack.psql('meerschaum', 'SHOW server_version_num;').startswith('18')
        assert _docker('volume', 'inspect', new_volume, check=False).returncode == 0
        result = stack.mrsm('upgrade', 'postgres', 'rollback', '--yes')
        assert result.returncode == 0, result.stdout + result.stderr
        assert stack.python(SNAPSHOT) == before
        _docker('volume', 'rm', new_volume)

        # A copy that does not match is never switched to: the old stack stays as it was.
        result = stack.mrsm(
            'upgrade', 'postgres', '18', '--yes',
            MRSM_TEST_DOCKER='1',
            MRSM_TEST_UPGRADE_POSTGRES_FAIL=(
                'after_restore:meerschaum:DELETE FROM sql_main_upg_metrics '
                'WHERE ts = (SELECT max(ts) FROM sql_main_upg_metrics)'
            ),
        )
        assert result.returncode != 0
        out = result.stdout + result.stderr
        assert 'does not match' in out and 'sql_main_upg_metrics' in out, out
        assert 'Nothing was switched' in out
        assert (stack.root / 'config' / 'stack.yaml').read_bytes() == stack_yaml
        assert stack.python(SNAPSHOT) == before
        assert _docker('volume', 'inspect', new_volume, check=False).returncode != 0
        assert not [name for name in _docker(
            'ps', '-a', '--format', '{{.Names}}', '--filter', f"label={LABEL}",
        ).stdout.split() if name.startswith(stack.project)]
    finally:
        stack.cleanup()


@docker_test
def test_upgrade_moves_the_data_directory_of_the_official_image_layout():
    """
    timescale/timescaledb:latest-pg17 keeps its data in the volume at /var/lib/postgresql/data;
    PostgreSQL 18's official images use /var/lib/postgresql/18/docker under a /var/lib/postgresql
    volume: the new volume is mounted there.
    """
    _require_images('timescale/timescaledb:latest-pg17', 'timescale/timescaledb:latest-pg18')
    stack = ScratchStack(
        'timescale/timescaledb:latest-pg17', '/var/lib/postgresql/data',
        legacy_mount=False, holder=False,
    )
    try:
        stack.check_isolation()
        stack.up('db')
        stack.check_sql_main()
        stack.psql('meerschaum', """
            CREATE EXTENSION IF NOT EXISTS timescaledb;
            CREATE TABLE t (ts timestamptz NOT NULL, v int);
            SELECT create_hypertable('t', 'ts');
            INSERT INTO t SELECT now() - g * interval '1 hour', g FROM generate_series(1, 1000) g;
        """)
        result = stack.mrsm('upgrade', 'postgres', '--yes')
        assert result.returncode == 0, result.stdout + result.stderr
        assert stack.psql('meerschaum', 'SHOW server_version_num;').startswith('18')
        assert stack.psql('meerschaum', 'SELECT count(*), sum(v) FROM t;') == '1000|500500'
        mounts = json.loads(_docker(
            'inspect', '--format', '{{json .Mounts}}', stack.db_container,
        ).stdout)
        data = [m for m in mounts if m.get('Name') == f"{stack.project}_meerschaum_db_data_pg18"]
        assert data and data[0]['Destination'] == '/var/lib/postgresql', mounts
        config = (stack.root / 'config' / 'stack.yaml').read_text()
        assert 'meerschaum_db_data_pg18:/var/lib/postgresql' in config
        assert 'timescale/timescaledb:latest-pg18' in config
    finally:
        stack.cleanup()


@docker_test
def test_post_dump_updates_are_refused_even_without_rowcount_changes():
    """An UPDATE after the snapshot must never be accepted as an unchanged source."""
    _require_images('timescale/timescaledb-ha:pg17', 'timescale/timescaledb-ha:pg18')
    stack = ScratchStack('timescale/timescaledb-ha:pg17', '/home/postgres/pgdata', False, False)
    try:
        stack.check_isolation()
        stack.up('db')
        stack.check_sql_main()
        stack.psql('meerschaum', 'CREATE TABLE write_guard (id int PRIMARY KEY, v int); INSERT INTO write_guard VALUES (1, 1);')
        original = (stack.root / 'config' / 'stack.yaml').read_bytes()
        result = stack.mrsm(
            'upgrade', 'postgres', '18', '--yes', MRSM_TEST_DOCKER='1',
            MRSM_TEST_UPGRADE_POSTGRES_FAIL='after_dump:meerschaum:UPDATE write_guard SET v = 2 WHERE id = 1',
        )
        assert result.returncode != 0, result.stdout + result.stderr
        assert 'old database changed after its dump' in result.stdout + result.stderr
        assert stack.psql('meerschaum', 'TABLE write_guard;') == '1|2'
        assert stack.psql('meerschaum', 'SHOW server_version_num;').startswith('17')
        assert (stack.root / 'config' / 'stack.yaml').read_bytes() == original
    finally:
        stack.cleanup()


@docker_test
def test_live_volume_collision_stack_guard_root_ownership_and_manifest_paths():
    """The live volume may already end in pg18; another root and a tampered path cannot move it."""
    _require_images('timescale/timescaledb-ha:pg17', 'timescale/timescaledb-ha:pg18')
    stack = ScratchStack('timescale/timescaledb-ha:pg17', '/home/postgres/pgdata', False, False)
    try:
        config_path = stack.root / 'config' / 'stack.yaml'
        config = json.loads(config_path.read_text())
        live_volume = f'{stack.project}_meerschaum_db_data_pg18'
        config['docker-compose.yaml']['volumes']['meerschaum_db_data'] = {'name': live_volume}
        config_path.write_text(json.dumps(config, indent=2) + '\n')
        stack.check_isolation()
        stack.up('db')
        stack.check_sql_main()
        stack.psql('meerschaum', 'CREATE TABLE sentinel (v int); INSERT INTO sentinel VALUES (42);')
        original = config_path.read_bytes()

        # A stopped old cluster must not be opened by a new-major image after config changes.
        assert stack.mrsm('stack', 'stop', 'db').returncode == 0
        config['docker-compose.yaml']['services']['db']['image'] = 'timescale/timescaledb-ha:pg18'
        config_path.write_text(json.dumps(config, indent=2) + '\n')
        guarded = stack.mrsm('stack', 'up', '-d', 'db')
        assert guarded.returncode != 0
        assert 'PG_VERSION' in guarded.stdout + guarded.stderr
        assert 'upgrade postgres 18' in _plain_output(guarded)
        config_path.write_bytes(original)
        stack.up('db')

        # The same Compose project in a different root belongs to the original root.
        foreign_root = stack.scratch / 'other-root'
        shutil.copytree(stack.root / 'config', foreign_root / 'config')
        for action in ('upgrade', 'backup', 'restore'):
            words = (action, 'postgres', 'rollback', '--yes') if action == 'restore' else (action, 'postgres', '--yes')
            refused = stack.mrsm(*words, MRSM_ROOT_DIR=str(foreign_root))
            assert refused.returncode != 0
            assert 'not created from this root' in _plain_output(refused)
        assert stack.psql('meerschaum', 'TABLE sentinel;') == '42'

        # An upgrade chooses another unused volume, never suggests deleting the live one.
        upgraded = stack.mrsm('upgrade', 'postgres', '18', '--yes')
        assert upgraded.returncode == 0, upgraded.stdout + upgraded.stderr
        assert stack.psql('meerschaum', 'TABLE sentinel;') == '42'
        manifests = sorted((stack.root / 'backups' / 'postgres').glob('*/manifest.json'))
        manifest_path = manifests[-1]
        manifest_text = manifest_path.read_text()
        manifest = json.loads(manifest_text)
        assert manifest['new']['volume'] != live_volume
        sentinel = stack.scratch / 'do-not-overwrite'
        sentinel.write_text('preserve this')
        manifest['config']['path'] = str(sentinel)
        manifest_path.write_text(json.dumps(manifest))
        refused = stack.mrsm('upgrade', 'postgres', 'rollback', '--yes')
        assert refused.returncode != 0
        assert "not this root's stack config" in _plain_output(refused)
        assert sentinel.read_text() == 'preserve this'
        assert stack.psql('meerschaum', 'SHOW server_version_num;').startswith('18')
        manifest_path.write_text(manifest_text)
        rolled = stack.mrsm('upgrade', 'postgres', 'rollback', '--yes')
        assert rolled.returncode == 0, rolled.stdout + rolled.stderr
        assert config_path.read_bytes() == original
        assert stack.psql('meerschaum', 'TABLE sentinel;') == '42'
    finally:
        stack.cleanup()


@docker_test
def test_existing_database_locale_and_nonpublic_timescaledb_schema_are_preserved():
    """Image-created databases must be recreated when their locale differs from the dump."""
    from meerschaum.utils.yaml import yaml

    _require_images('timescale/timescaledb-ha:pg17', 'timescale/timescaledb-ha:pg18')
    stack = ScratchStack('timescale/timescaledb-ha:pg17', '/home/postgres/pgdata', False, False)
    try:
        config_path = stack.root / 'config' / 'stack.yaml'
        # Exercise the minimal text edit with comments (the other tests use flow-style JSON).
        config = json.loads(config_path.read_text())
        text = yaml.dump(config, default_flow_style=False, sort_keys=False)
        text = '# keep this stack comment\n' + text.replace('image: timescale/timescaledb-ha:pg17', 'image: timescale/timescaledb-ha:pg17 # keep image comment', 1)
        config_path.write_text(text)
        stack.check_isolation()
        stack.up('db')
        stack.check_sql_main()
        stack.psql('meerschaum', "DROP DATABASE postgres WITH (FORCE); CREATE DATABASE postgres TEMPLATE template0 LC_COLLATE 'C' LC_CTYPE 'C'; CREATE DATABASE schema_test TEMPLATE template0;")
        stack.psql('schema_test', "CREATE SCHEMA analytics; CREATE EXTENSION timescaledb WITH SCHEMA analytics; CREATE TABLE measurements (ts timestamptz NOT NULL, v int); SELECT analytics.create_hypertable('measurements', 'ts'); INSERT INTO measurements VALUES (now(), 42);")
        locale_sql = "SELECT pg_encoding_to_char(encoding), datcollate, datctype FROM pg_database WHERE datname = 'postgres';"
        before = stack.psql('meerschaum', locale_sql)
        result = stack.mrsm('upgrade', 'postgres', '18', '--yes')
        assert result.returncode == 0, result.stdout + result.stderr
        assert stack.psql('meerschaum', locale_sql) == before
        assert stack.psql('schema_test', "SELECT n.nspname FROM pg_extension e JOIN pg_namespace n ON n.oid = e.extnamespace WHERE e.extname = 'timescaledb';") == 'analytics'
        assert stack.psql('schema_test', 'SELECT v FROM measurements;') == '42'
        assert '# keep this stack comment' in config_path.read_text()
        assert '# keep image comment' in config_path.read_text()
        result = stack.mrsm('upgrade', 'postgres', 'rollback', '--yes')
        assert result.returncode == 0, result.stdout + result.stderr
        assert config_path.read_text() == text
    finally:
        stack.cleanup()


@docker_test
@pytest.mark.skipif(sys.platform == 'win32', reason='Unix signal recovery')
@pytest.mark.parametrize('stop_signal', ('SIGHUP', 'double_SIGINT', 'SIGKILL'))
@pytest.mark.parametrize('phase', ('after_isolate', 'after_restore'))
def test_interrupted_restore_phase_puts_back_the_old_stack(stop_signal, phase):
    """Signals and a later recovery after kill -9 retain the original data and restart dependents."""
    _require_images('timescale/timescaledb-ha:pg17', 'timescale/timescaledb-ha:pg18')
    stack = ScratchStack('timescale/timescaledb-ha:pg17', '/home/postgres/pgdata', False, True)
    process = None
    try:
        stack.check_isolation()
        stack.up('db')
        stack.check_sql_main()
        stack.psql('meerschaum', 'CREATE TABLE signal_sentinel (v int); INSERT INTO signal_sentinel VALUES (42);')
        stack.up('holder')
        original = (stack.root / 'config' / 'stack.yaml').read_bytes()
        log_path = stack.scratch / 'interruption.log'
        with log_path.open('w') as log:
            process = subprocess.Popen(
                [stack.binary, 'upgrade', 'postgres', '18', '--yes'],
                env=stack.env(MRSM_TEST_DOCKER='1', MRSM_TEST_UPGRADE_POSTGRES_FAIL=f'{phase}:meerschaum:SELECT pg_sleep(90)'),
                cwd=str(stack.scratch), stdout=log, stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL, start_new_session=True,
            )
            deadline = time.time() + 180
            manifest_path = None
            while time.time() < deadline:
                assert process.poll() is None, log_path.read_text()[-6000:]
                manifests = sorted((stack.root / 'backups' / 'postgres').glob('*/manifest.json'))
                if manifests:
                    candidate = manifests[-1]
                    manifest = json.loads(candidate.read_text())
                    # The old db stopped and the restore is deliberately waiting in its SQL hook.
                    if (phase == 'after_restore' and manifest.get('old_db_stopped')) or (phase == 'after_isolate' and manifest.get('state') == 'isolated'):
                        temporary = f"{stack.project}-pgupgrade-{manifest['run_id'].lower()}" if phase == 'after_restore' else stack.db_container
                        active = _docker(
                            'exec', temporary, 'psql', '-X', '-At', '-U', 'mrsm', '-d', 'template1',
                            '-c', "SELECT count(*) FROM pg_stat_activity WHERE query LIKE 'SELECT pg_sleep(90)%' AND state = 'active';",
                            check=False,
                        )
                        if active.returncode == 0 and active.stdout.strip() == '1':
                            manifest_path = candidate
                            break
                time.sleep(0.2)
            assert manifest_path is not None, log_path.read_text()[-6000:]
            if stop_signal == 'double_SIGINT':
                process.send_signal(signal.SIGINT)
                time.sleep(0.2)
                process.send_signal(signal.SIGINT)
            else:
                process.send_signal(getattr(signal, stop_signal))
            process.wait(timeout=180)
        assert process.returncode != 0, log_path.read_text()[-6000:]
        if stop_signal == 'SIGKILL':
            recovery = stack.mrsm('upgrade', 'postgres', 'rollback', '--yes')
            assert recovery.returncode == 0, recovery.stdout + recovery.stderr
            assert 'interrupted' in recovery.stdout.lower()
        stack.wait_db()
        assert stack.psql('meerschaum', 'SHOW server_version_num;').startswith('17')
        assert stack.psql('meerschaum', 'TABLE signal_sentinel;') == '42'
        assert (stack.root / 'config' / 'stack.yaml').read_bytes() == original
        assert json.loads(manifest_path.read_text())['state'] == 'failed'
        running = _docker('compose', '--project-name', stack.project, 'ps', '--services', '--status', 'running', cwd=str(stack.root / 'stack')).stdout.split()
        assert 'holder' in running
        leftovers = _docker('ps', '-a', '--format', '{{.Names}}', '--filter', f'label={LABEL}').stdout.split()
        assert not [name for name in leftovers if name.startswith(stack.project)]
    finally:
        if process is not None and process.poll() is None:
            process.kill()
            process.wait(timeout=30)
        stack.cleanup()


@docker_test
def test_network_fence_blocks_a_late_writer_after_the_last_check():
    """An external SQL connection after verification cannot write before old-server stop."""
    _require_images('timescale/timescaledb-ha:pg17', 'timescale/timescaledb-ha:pg18')
    stack = ScratchStack('timescale/timescaledb-ha:pg17', '/home/postgres/pgdata', False, False)
    process = None
    writer = f'{stack.project}-late-writer'
    try:
        stack.check_isolation()
        stack.up('db')
        stack.check_sql_main()
        stack.psql('meerschaum', 'CREATE TABLE late_write (v int); INSERT INTO late_write VALUES (1);')
        with (stack.scratch / 'late-write.log').open('w') as log:
            process = subprocess.Popen(
                [stack.binary, 'upgrade', 'postgres', '18', '--yes'],
                env=stack.env(MRSM_TEST_DOCKER='1', MRSM_TEST_UPGRADE_POSTGRES_FAIL='after_check:meerschaum:SELECT pg_sleep(15)'),
                cwd=str(stack.scratch), stdout=log, stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL, start_new_session=True,
            )
            deadline = time.time() + 180
            while time.time() < deadline:
                assert process.poll() is None, (stack.scratch / 'late-write.log').read_text()[-6000:]
                manifests = sorted((stack.root / 'backups' / 'postgres').glob('*/manifest.json'))
                if manifests and json.loads(manifests[-1].read_text()).get('state') == 'checked':
                    break
                time.sleep(.2)
            else:
                raise AssertionError('Upgrade did not reach its final old-server check')
            env = {k: v for k, v in os.environ.items() if k not in ('TMUX', 'TMUX_PANE')}
            env['PGPASSWORD'] = stack.password
            attempted = _docker(
                'run', '--rm', '--pull', 'never', '--name', writer, '--network', 'host',
                '-e', 'PGPASSWORD', '-e', 'PGCONNECT_TIMEOUT=2', '--entrypoint', 'psql',
                'timescale/timescaledb-ha:pg17', '-h', '127.0.0.1', '-p', str(stack.db_port),
                '-U', 'mrsm', '-d', 'meerschaum', '-X', '-v', 'ON_ERROR_STOP=1',
                '-c', 'UPDATE late_write SET v = 2', check=False, env=env, timeout=20,
            )
            assert attempted.returncode != 0, attempted.stdout + attempted.stderr
            process.wait(timeout=300)
        assert process.returncode == 0, (stack.scratch / 'late-write.log').read_text()[-6000:]
        assert stack.psql('meerschaum', 'TABLE late_write;') == '1'
        assert stack.psql('meerschaum', 'SHOW server_version_num;').startswith('18')
    finally:
        if process is not None and process.poll() is None:
            process.kill()
            process.wait(timeout=30)
        _docker('rm', '-f', '-v', writer, check=False)
        stack.cleanup()


@docker_test
@pytest.mark.skipif(sys.platform == 'win32', reason='Unix SIGKILL recovery')
def test_killed_rollback_after_config_edit_completes_without_deleting_either_volume():
    _require_images('timescale/timescaledb-ha:pg17', 'timescale/timescaledb-ha:pg18')
    stack = ScratchStack('timescale/timescaledb-ha:pg17', '/home/postgres/pgdata', False, False)
    process = None
    try:
        stack.check_isolation()
        stack.up('db')
        stack.check_sql_main()
        stack.psql('meerschaum', 'CREATE TABLE rollback_sentinel (v int); INSERT INTO rollback_sentinel VALUES (1);')
        original = (stack.root / 'config' / 'stack.yaml').read_bytes()
        result = stack.mrsm('upgrade', 'postgres', '18', '--yes')
        assert result.returncode == 0, result.stdout + result.stderr
        stack.psql('meerschaum', 'UPDATE rollback_sentinel SET v = 2;')
        manifests = sorted((stack.root / 'backups' / 'postgres').glob('*/manifest.json'))
        manifest_path = manifests[-1]
        before = json.loads(manifest_path.read_text())
        with (stack.scratch / 'rollback-kill.log').open('w') as log:
            process = subprocess.Popen(
                [stack.binary, 'upgrade', 'postgres', 'rollback', '--yes'],
                env=stack.env(MRSM_TEST_DOCKER='1', MRSM_TEST_UPGRADE_POSTGRES_FAIL='rollback_after_config'),
                cwd=str(stack.scratch), stdout=log, stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL, start_new_session=True,
            )
            deadline = time.time() + 120
            while time.time() < deadline:
                assert process.poll() is None, (stack.scratch / 'rollback-kill.log').read_text()[-6000:]
                if json.loads(manifest_path.read_text()).get('state') == 'rollback_config_restored':
                    break
                time.sleep(.2)
            else:
                raise AssertionError('Rollback did not reach its config edit')
            process.kill()
            process.wait(timeout=30)
        recovered = stack.mrsm('upgrade', 'postgres', 'rollback', '--yes')
        assert recovered.returncode == 0, recovered.stdout + recovered.stderr
        assert stack.psql('meerschaum', 'SHOW server_version_num;').startswith('17')
        assert stack.psql('meerschaum', 'TABLE rollback_sentinel;') == '1'
        assert (stack.root / 'config' / 'stack.yaml').read_bytes() == original
        assert json.loads(manifest_path.read_text())['state'] == 'rolled_back'
        for side in ('old', 'new'):
            assert _docker('volume', 'inspect', before[side]['volume'], check=False).returncode == 0
    finally:
        if process is not None and process.poll() is None:
            process.kill()
            process.wait(timeout=30)
        stack.cleanup()


@docker_test
def test_extension_tuning_requires_a_live_owned_stack_endpoint():
    """Exercise real PostgreSQL address formatting and the live-session ownership proof."""
    _require_images('timescale/timescaledb-ha:pg18')
    first = ScratchStack('timescale/timescaledb-ha:pg18', '/home/postgres/pgdata', False, False)
    second = ScratchStack('timescale/timescaledb-ha:pg18', '/home/postgres/pgdata', False, False)

    def telemetry(stack, expected):
        deadline = time.time() + 5
        while time.time() < deadline:
            if stack.psql('meerschaum', 'SHOW timescaledb.telemetry_level;') == expected:
                return
            time.sleep(.1)
        raise AssertionError(f'Telemetry did not become {expected}')

    def upgrade(stack, **env):
        result = stack.mrsm('upgrade', 'extensions', '-i', 'sql:main', '--yes', **env)
        assert result.returncode == 0, result.stdout + result.stderr
        return result

    try:
        defaults = {}
        for stack in (first, second):
            stack.check_isolation()
            stack.up('db')
            stack.check_sql_main()
            defaults[stack.project] = stack.psql(
                'meerschaum', "SELECT default_version FROM pg_available_extensions WHERE name = 'timescaledb';",
            )
            stack.psql('meerschaum', 'DROP EXTENSION timescaledb CASCADE;')
            stack.psql('meerschaum', "CREATE EXTENSION timescaledb VERSION '2.29.2';")
            stack.psql('meerschaum', "ALTER SYSTEM SET timescaledb.telemetry_level = 'basic'; SELECT pg_reload_conf();")
            telemetry(stack, 'basic')

        foreign_root = first.scratch / 'foreign-root'
        shutil.copytree(first.root / 'config', foreign_root / 'config')
        resolved = first.mrsm('stack', 'config', '--format', 'json', MRSM_ROOT_DIR=str(foreign_root))
        assert resolved.returncode == 0, resolved.stdout + resolved.stderr
        upgrade(first, MRSM_ROOT_DIR=str(foreign_root))
        telemetry(first, 'basic')
        assert first.psql('meerschaum', "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb';") == defaults[first.project]

        first.psql('meerschaum', 'CREATE DATABASE other_db TEMPLATE template0;')
        first.psql('other_db', "CREATE EXTENSION timescaledb VERSION '2.29.2';")
        upgrade(first, MRSM_SQL_MAIN=f'postgresql://mrsm:{first.password}@127.0.0.1:{first.db_port}/other_db')
        telemetry(first, 'basic')
        assert first.psql('other_db', "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb';") == defaults[first.project]

        upgrade(first, MRSM_SQL_MAIN=f'postgresql://mrsm:{second.password}@127.0.0.1:{second.db_port}/meerschaum')
        telemetry(second, 'basic')
        assert second.psql('meerschaum', "SELECT extversion FROM pg_extension WHERE extname = 'timescaledb';") == defaults[second.project]

        # A real local endpoint includes /32 or /128 under inet::text. The command must still
        # recognize its owned stack and prove the live nonce, then apply intended tuning.
        result = upgrade(first)
        assert 'telemetry' in _plain_output(result).lower()
        telemetry(first, 'off')
        telemetry(second, 'basic')
    finally:
        first.cleanup()
        second.cleanup()


@docker_test
@pytest.mark.skipif(sys.platform == 'win32', reason='Unix process handling')
def test_stack_up_start_and_restart_wait_while_the_database_is_moved():
    """The guard covers every way to start the stopped old `db`, and only while a move runs."""
    _require_images('timescale/timescaledb-ha:pg17', 'timescale/timescaledb-ha:pg18')
    stack = ScratchStack('timescale/timescaledb-ha:pg17', '/home/postgres/pgdata', False, True)
    process = None
    try:
        stack.check_isolation()
        stack.up('db')
        stack.check_sql_main()
        stack.psql('meerschaum', 'CREATE TABLE guard_sentinel (v int); INSERT INTO guard_sentinel VALUES (7);')
        stack.up('holder')
        log_path = stack.scratch / 'guard.log'
        with log_path.open('w') as log:
            process = subprocess.Popen(
                [stack.binary, 'upgrade', 'postgres', '18', '--yes'],
                env=stack.env(MRSM_TEST_DOCKER='1', MRSM_TEST_UPGRADE_POSTGRES_FAIL='after_restore:meerschaum:SELECT pg_sleep(40)'),
                cwd=str(stack.scratch), stdout=log, stderr=subprocess.STDOUT,
                stdin=subprocess.DEVNULL, start_new_session=True,
            )
            deadline = time.time() + 180
            while time.time() < deadline:
                assert process.poll() is None, log_path.read_text()[-6000:]
                manifests = sorted((stack.root / 'backups' / 'postgres').glob('*/manifest.json'))
                if manifests and json.loads(manifests[-1].read_text()).get('old_db_stopped'):
                    break
                time.sleep(0.2)
            else:
                raise AssertionError(log_path.read_text()[-6000:])
            # The old `db` is stopped for the restore: no way of starting it gets through.
            for command in (('up', '-d', 'db', 'holder'), ('start', 'db'), ('restart', 'db'), ('start', 'holder')):
                refused = stack.mrsm('stack', *command, timeout=300)
                assert refused.returncode != 0, command
                assert 'moving the database' in ' '.join(_plain_output(refused).split()), command
            assert _db_status(stack) == 'exited'
            process.wait(timeout=300)
        assert process.returncode == 0, log_path.read_text()[-6000:]
        # Nothing is held back once it ended.
        restarted = stack.mrsm('stack', 'restart', 'holder', timeout=300)
        assert restarted.returncode == 0, restarted.stdout + restarted.stderr
        assert stack.psql('meerschaum', 'TABLE guard_sentinel;') == '7'
    finally:
        if process is not None and process.poll() is None:
            process.kill()
            process.wait(timeout=30)
        stack.cleanup()
