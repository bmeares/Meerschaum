#!/usr/bin/env python3
"""Run native account and copy regressions on owned databases after the Rust suite."""

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import signal
import subprocess
import sys
import threading
import time
from typing import NamedTuple, Optional

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO))
from scripts.ci.services import TARGET_PORTS, clean_environment, compose_command, mapped_port

SERVICES = ('postgresql', 'mysql', 'mariadb', 'valkey')


class NativeTest(NamedTuple):
    """One regression: a test target of a crate and the libtest filter that selects it.

    A suite target (`tests/<target>/main.rs`) bundles many modules, so its filter names one module
    (`<module>::`) or one test (`<module>::<test>`): every test function runs exactly once.
    """
    crate: str
    target: str
    filter: Optional[str] = None


TESTS = {
    'instance_first_user': NativeTest('meerschaum-connector-sql', 'instance_first_user'),
    'instance_user_tokens': NativeTest('meerschaum-connector-sql', 'instance_user_tokens'),
    'instance_users': NativeTest('meerschaum-connector-sql', 'instance_users'),
    'instance_unique_keys': NativeTest('meerschaum-connector-sql', 'instance_unique_keys'),
    'instance_has_rows': NativeTest('meerschaum-connector-sql', 'instance_has_rows'),
    'instance_pipe_data': NativeTest('meerschaum-connector-sql', 'instance_pipe_data',
                                     'test_selected_columns_do_not_reintroduce_omitted_columns'),
    'registered_pg_source': NativeTest('meerschaum-cli', 'registered_pg_source',
                                       'registered_same_store_table_fetch_and_paging'),
    'immutable_sync': NativeTest('meerschaum-engine', 'execution_state_suite',
                                 'immutable_sync::postgres_watermarks_and_sparse_cpi'),
    'engine_store': NativeTest('meerschaum-server', 'engine_events_suite',
                               'engine_store::direct_admin_engine_writes_on_postgres'),
    'graph_window_sql_http': NativeTest(
        'meerschaum-server', 'engine_events_suite',
        'graph_window_sql_http::self_api_restricted_graph_commits_innodb_append'),
    'team_execution': NativeTest(
        'meerschaum-cli', 'host_api_team_suite',
        'team_execution::a_code_running_teams_commands_run_only_inside_its_sandbox'),
    'team_terminal_install': NativeTest(
        'meerschaum-cli', 'host_api_team_suite',
        'team_terminal_install::a_member_installs_a_granted_plugin_from_their_team_terminal'),
    'tx_pipe_writes_postgres': NativeTest(
        'meerschaum-cli', 'native_plugins_suite',
        'tx_pipe_writes::device_queue_tx_pipe_writes_serialize_across_two_secure_api_workers_on_postgres'),
    'postgres_member_writes': NativeTest(
        'meerschaum-server', 'routes_access_suite',
        'postgres_member_writes::'),
    'valkey_first_user': NativeTest('meerschaum-connector-valkey', 'integration', 'valkey_first_user::'),
    'valkey_misc': NativeTest('meerschaum-connector-valkey', 'integration', 'valkey_misc::'),
    'pipeline_metadata_move': NativeTest('meerschaum-connector-valkey', 'integration',
                                         'pipeline_metadata_move::'),
    'fail_closed_user_reads': NativeTest('meerschaum-connector-valkey', 'integration',
                                         'fail_closed_user_reads::'),
    'valkey_registration': NativeTest('meerschaum-connector-valkey', 'integration',
                                      'valkey_registration::'),
    'connect_fail_fast': NativeTest('meerschaum-connector-valkey', 'integration', 'connect_fail_fast::'),
    'valkey_replay': NativeTest('meerschaum-connector-valkey', 'integration', 'valkey_replay::'),
    'valkey_registered_pipes': NativeTest('meerschaum-connector-valkey', 'integration',
                                          'registered_pipes::'),
    'valkey_read_only_actions': NativeTest('meerschaum-cli', 'shell_cli_suite',
                                           'native_actions::valkey::'),
}
# These tests are `#[ignore]`d in ordinary runs: their filter is the test's full path.
EXACT_IGNORED = ('registered_pg_source', 'graph_window_sql_http')
# The Rust suite has already run these cases (`ci.sh test`): only the server flavors are left.
ALREADY_RUN = {'meerschaum-connector-sql': ('sqlite', 'duckdb', 'never_stalls_the_runtime'),
               'meerschaum-connector-valkey': ('in_memory',)}
WORKERS = 6
SOURCE_PG_URI = 'MEERSCHAUM_TEST_REGISTERED_SOURCE_PG_URI'
SOURCE_PG_DATABASE = 'mrsm_registered_source_ci'
SOURCE_PG_OWNER = 'mrsm_registered_source_owner'
SOURCE_PG_PASSWORD = 'synthetic-registered-source-ci'
APPEND_USER = 'mrsm_innodb_append_owner'
APPEND_PASSWORD = 'synthetic-innodb-append-ci'
APPEND_DATABASES = {
    'mysql': 'mrsm_innodb_append_mysql',
    'mariadb': 'mrsm_innodb_append_mariadb',
}
APPEND_URIS = {service: f'MEERSCHAUM_TEST_{service.upper()}_APPEND_URI'
               for service in APPEND_DATABASES}


def save_report(path, report):
    temporary = path.with_suffix('.tmp')
    temporary.write_text(json.dumps(report, indent=2) + '\n')
    temporary.replace(path)


def cleanup(root):
    root = root.expanduser().resolve()
    receipt = root / 'native-backends.json'
    if not receipt.exists():
        return
    report = json.loads(receipt.read_text())
    nonce = report.get('nonce', '')
    project = report.get('project', '')
    if (report.get('root') != str(root) or not re.fullmatch('[a-f0-9]{16}', nonce)
            or project != 'mrsm-native-' + nonce):
        raise ValueError('Refusing an unowned native backend project')
    if report.get('owned_project') and not report.get('cleaned_up'):
        command = compose_command(project) + ['--file', str(root / 'native-services.json'),
                                            'down', '--volumes', '--remove-orphans']
        run_child(command, native_environment(root, {}), root / 'services-down.log')
        report['cleaned_up'] = True
        save_report(receipt, report)


def target_sources(test, repo=REPO):
    """The two places Cargo finds an integration test target's root file."""
    tests = repo / 'crates' / test.crate / 'tests'
    return (tests / (test.target + '.rs'), tests / test.target / 'main.rs')


def select_tests(lines, repo=REPO):
    """Map each regression of `TESTS` to the compiled executable of its test target."""
    wanted = {(test.crate, test.target): test for test in TESTS.values()}
    binaries = {}
    for line in lines:
        try:
            row = json.loads(line)
        except ValueError:
            continue
        if row.get('reason') != 'compiler-artifact' or not row.get('executable'):
            continue
        target = row['target']
        if target['kind'] != ['test']:
            continue
        source = Path(target['src_path']).resolve()
        # Other crates have test targets of the same name: only the intended source is selected.
        key = next((key for key, test in wanted.items() if target['name'] == test.target
                    and source in {path.resolve() for path in target_sources(test, repo)}), None)
        if key is None:
            continue
        binary = Path(row['executable']).resolve()
        if not binary.is_relative_to((repo / 'target').resolve()):
            raise ValueError(f'Unexpected native test artifact: {key[0]} {key[1]}')
        if key in binaries and binaries[key] != binary:
            raise ValueError(f'Ambiguous native test artifact: {key[0]} {key[1]}')
        binaries[key] = binary
    missing = sorted(name for name, test in TESTS.items() if (test.crate, test.target) not in binaries)
    if missing:
        raise ValueError(f'Missing native tests: {missing}')
    return {name: binaries[(test.crate, test.target)] for name, test in TESTS.items()}


def native_environment(root, ports, source=None):
    raw = os.environ if source is None else source
    env = clean_environment(raw)
    env.pop('CARGO_TARGET_DIR', None)
    env.pop(SOURCE_PG_URI, None)
    for key in APPEND_URIS.values():
        env.pop(key, None)
    for key in list(env):
        if key.startswith(('PG', 'REDIS', 'VALKEY')):
            env.pop(key)
    env.update(MRSM_ROOT_DIR=str(root / 'runtime'), MRSM_PLUGINS_DIR=str(root / 'plugins'),
               MRSM_NO_AUTO_INSTALL='1', MRSM_NO_UPDATE_CHECK='1', MRSM_TEST_ISOLATED='1',
               MRSM_TEST_HASH_ROUNDS='1000')
    python = raw.get('MRSM_PYTHON') or raw.get('PYTHON_BIN')
    if python:
        env['MRSM_PYTHON'] = python
        env['PYTHONPATH'] = str(REPO)
    for service, target in TARGET_PORTS.items():
        env[f'MRSM_TEST_{service.upper()}_PUBLISH'] = f'127.0.0.1::{target}'
    if ports:
        checked = {name: mapped_port('127.0.0.1:' + str(ports[name])) for name in SERVICES}
        env.update({
            'MRSM_TEST_PG_URI': f"postgresql://test:test1234@127.0.0.1:{checked['postgresql']}/testdb",
            'MRSM_TEST_MYSQL_URI': f"mysql://test:test1234@127.0.0.1:{checked['mysql']}/testdb",
            'MRSM_TEST_MARIADB_URI': f"mariadb://test:test1234@127.0.0.1:{checked['mariadb']}/testdb",
            'MRSM_VALKEY_TEST_URL': f"redis://127.0.0.1:{checked['valkey']}/12",
            'MRSM_VALKEY_FIRST_USER_TEST_URL': f"redis://127.0.0.1:{checked['valkey']}/13",
            'MRSM_TEST_VALKEY_URI': f"redis://127.0.0.1:{checked['valkey']}/14",
        })
    return env


def lanes_of_tests():
    """The regressions that may run at once. The live Valkey tests share databases (one of them
    flushes its own), so they take turns in one lane; every other test owns its database or names."""
    valkey = [name for name, test in TESTS.items() if 'valkey' in f'{test.crate} {test.filter}']
    return [valkey, *([name] for name in TESTS if name not in valkey)]


def command_of(name, binary):
    test = TESTS[name]
    command = [str(binary), '--test-threads=1', '--nocapture']
    if test.filter:
        command.append(test.filter)
    if name in EXACT_IGNORED:
        command.extend(('--ignored', '--exact'))
    for case in ALREADY_RUN.get(test.crate, ()):
        command.extend(('--skip', case))
    return command


def run_lanes(lanes, run_one, stop):
    """Run every lane and report all failures together; an interrupt stops the running tests."""
    def run_lane(lane):
        failures = []
        for name in lane:
            if stop.is_set():
                break
            try:
                run_one(name)
            except Exception as error:
                failures.append(f'{name}: {error}')
        return failures

    with ThreadPoolExecutor(WORKERS) as pool:
        try:
            lanes = [pool.submit(run_lane, lane) for lane in lanes]
            failures = [failure for lane in as_completed(lanes) for failure in lane.result()]
        except BaseException:
            stop.set()
            pool.shutdown(wait=False, cancel_futures=True)
            raise
    if failures:
        raise RuntimeError('Native backend regressions failed:\n' + '\n'.join(failures))


def run_child(command, env, log, timeout=900, stop=None):
    with log.open('w') as stream:
        child = subprocess.Popen(command, cwd=REPO, env=env, stdout=stream,
                                 stderr=subprocess.STDOUT, start_new_session=True)
        try:
            deadline = time.monotonic() + timeout
            while True:
                try:
                    code = child.wait(timeout=1 if stop else timeout)
                    break
                except subprocess.TimeoutExpired:
                    if time.monotonic() >= deadline or stop is None:
                        raise
                    if stop.is_set():
                        raise RuntimeError(f'Interrupted; see {log}') from None
        finally:
            if child.poll() is None:
                os.killpg(child.pid, signal.SIGTERM)
                try:
                    child.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    os.killpg(child.pid, signal.SIGKILL)
                    child.wait()
    if code:
        raise RuntimeError(f'Native backend command failed ({code}); see {log}')


def check_test_output(name, output):
    result = re.search(r'test result: ok\. (\d+) passed;', output)
    if result is None or int(result[1]) == 0:
        raise ValueError(f'No passing native tests were recorded: {name}')
    test = TESTS.get(name)
    if test is not None and 'valkey' in f'{test.crate} {test.filter}' and 'SKIPPED' in output:
        raise ValueError(f'A required live Valkey check returned without running: {name}')
    if name.startswith('instance_') and re.search(r'Skipping (postgresql|mysql|mariadb):', output):
        raise ValueError(f'A required live SQL check returned without running: {name}')
    if name in ('team_execution', 'team_terminal_install') and 'SKIP team_execution:' in output:
        raise ValueError(f'A required live team check returned without running: {name}')
    if name == 'tx_pipe_writes_postgres' and 'skipping postgres tx_pipe_writes test:' in output:
        raise ValueError(f'A required live SQL check returned without running: {name}')
    if name == 'postgres_member_writes' and 'Skipping postgres_member_writes:' in output:
        raise ValueError(f'A required live SQL check returned without running: {name}')


def run(root, profile='test', focused_build=False):
    if subprocess.check_output(['git', 'status', '--porcelain', '--untracked-files=no'],
                               cwd=REPO, text=True).strip():
        raise ValueError('Freeze the source before qualifying native backend regressions')
    root = root.expanduser().resolve()
    if root == Path.home() or root == REPO or root in REPO.parents or root == Path('/'):
        raise ValueError(f'Unsafe native backend root: {root}')
    root.mkdir(parents=True, exist_ok=True)
    if any(root.iterdir()):
        raise ValueError(f'The native backend root must be empty: {root}')
    for name in ('runtime', 'plugins'):
        (root / name).mkdir()
    nonce = secrets.token_hex(8)
    project = 'mrsm-native-' + nonce
    receipt = root / 'native-backends.json'
    report = {'root': str(root), 'nonce': nonce, 'owned_project': False,
              'source_sha': subprocess.check_output(['git', 'rev-parse', 'HEAD'],
              cwd=REPO, text=True).strip(), 'project': project, 'ports': {},
              'build_mode': 'focused' if focused_build else 'workspace',
              'source_tree': subprocess.check_output(['git', 'rev-parse', 'HEAD^{tree}'],
              cwd=REPO, text=True).strip(), 'profile': profile,
              'services': list(SERVICES), 'tests': [], 'passed': False, 'cleaned_up': False}
    save_report(receipt, report)
    override = root / 'native-services.json'
    settings = {name: {'cpus': 2, 'mem_limit': '2g', 'labels': {'mrsm.native-run': nonce}}
                for name in SERVICES}
    settings['postgresql']['command'] = 'postgres -c max_connections=100 -c shared_buffers=128MB'
    settings['valkey']['mem_limit'] = '512m'
    override.write_text(json.dumps({'services': settings}) + '\n')
    def compose(*args):
        return compose_command(project) + ['--file', str(override), *args]
    env = native_environment(root, {})
    owned = False
    previous_handlers = {}

    def interrupted(signum, _frame):
        raise KeyboardInterrupt(f'received signal {signum}')

    for sig in (signal.SIGINT, signal.SIGTERM):
        previous_handlers[sig] = signal.signal(sig, interrupted)
    try:
        # Same workspace/features as ci.sh test: Cargo reuses the already built executables.
        build = root / 'native-test-artifacts.log'
        if focused_build:
            # Local iteration need not relink the whole workspace for these selected targets.
            logs = []
            for crate in sorted({test.crate for test in TESTS.values()}):
                command = ['cargo', 'test', '-p', crate, '--locked', '--no-run', '--message-format=json']
                for target in sorted({test.target for test in TESTS.values() if test.crate == crate}):
                    command.extend(['--test', target])
                if profile != 'test':
                    command.extend(['--profile', profile])
                log = root / (crate + '-artifacts.log')
                run_child(command, env, log, timeout=1800)
                logs.append(log.read_text())
            build.write_text('\n'.join(logs))
        else:
            command = ['cargo', 'test', '--workspace', '--locked', '--no-run', '--message-format=json']
            if profile != 'test':
                command.extend(['--profile', profile])
            run_child(command, env, build, timeout=1800)
        binaries = select_tests(build.read_text().splitlines())
        containers = subprocess.check_output(compose('ps', '--all', '--quiet'),
                                             cwd=REPO, env=env, text=True).strip()
        volumes = subprocess.check_output(['docker', 'volume', 'ls', '--quiet', '--filter',
            'label=com.docker.compose.project=' + project], env=env, text=True).strip()
        if containers or volumes:
            raise ValueError(f'Refusing an existing Compose project: {project}')
        owned = True
        report['owned_project'] = True
        save_report(receipt, report)
        run_child(compose('up', '--detach', '--quiet-pull', *SERVICES),
                  env, root / 'services-up.log')
        ports = {}
        for service in SERVICES:
            output = subprocess.check_output(compose('port', service,
                str(TARGET_PORTS[service])), cwd=REPO, env=env, text=True)
            ports[service] = mapped_port(output)
        report['ports'] = ports
        commands = {
            'postgresql': ['pg_isready', '-h', '127.0.0.1', '-U', 'test', '-d', 'testdb'],
            # cytopia/mysql-5.7 initializes only root; MYSQL_USER / MYSQL_DATABASE are ignored.
            'mysql': ['mysql', '-h', '127.0.0.1', '-u', 'root', '-pmy-secret-pw', '-e', 'SELECT 1'],
            'mariadb': ['mariadb', '-h', '127.0.0.1', '-u', 'test', '-ptest1234', '-e', 'SELECT 1'],
            'valkey': ['valkey-cli', 'ping'],
        }
        for service, command in commands.items():
            deadline = time.monotonic() + 180
            while subprocess.run(compose('exec', '-T', service, *command),
                    cwd=REPO, env=env, stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL, timeout=10).returncode:
                if time.monotonic() >= deadline:
                    raise RuntimeError(f'The owned {service} did not become ready')
                time.sleep(.5)
        # Only these disposable fixtures grant database creation / lock inspection privileges.
        for service, client in (('mysql', 'mysql'), ('mariadb', 'mariadb')):
            run_child(compose('exec', '-T', service, client, '-u', 'root',
                '-pmy-secret-pw', '-e', "CREATE DATABASE IF NOT EXISTS testdb; "
                "CREATE USER IF NOT EXISTS 'test'@'%' IDENTIFIED BY 'test1234'; "
                "GRANT ALL PRIVILEGES ON *.* TO 'test'@'%';"),
                env, root / (service + '-test-grants.log'))
        # The canonical source test exercises one application caller through a
        # separate non-superuser database owner on this project's local PostgreSQL.
        run_child(compose('exec', '-T', 'postgresql', 'psql', '-U', 'test', '-d', 'testdb',
            '-v', 'ON_ERROR_STOP=1',
            '-c', f"CREATE ROLE {SOURCE_PG_OWNER} LOGIN PASSWORD '{SOURCE_PG_PASSWORD}'",
            '-c', f'CREATE DATABASE {SOURCE_PG_DATABASE} OWNER {SOURCE_PG_OWNER}'),
            env, root / 'registered-postgres-database.log')
        for service, database in APPEND_DATABASES.items():
            escaped = database.replace('_', r'\_')
            run_child(compose('exec', '-T', service, service, '-u', 'root',
                '-pmy-secret-pw', '-e',
                f'CREATE DATABASE `{database}`; '
                f"CREATE USER '{APPEND_USER}'@'%' IDENTIFIED BY '{APPEND_PASSWORD}'; "
                f"GRANT ALL PRIVILEGES ON `{escaped}`.* TO '{APPEND_USER}'@'%';"),
                env, root / (service + '-registered-append.log'))
        env = native_environment(root, ports, env)
        reporting = threading.Lock()
        stop = threading.Event()

        def run_one(name):
            binary = binaries[name]
            test_env = env
            if name == 'registered_pg_source':
                # Only this test sees the distinct owned database selector.
                port = mapped_port(f"127.0.0.1:{ports['postgresql']}")
                test_env = {**env, SOURCE_PG_URI: (
                    f'postgresql://{SOURCE_PG_OWNER}:{SOURCE_PG_PASSWORD}@127.0.0.1:{port}'
                    f'/{SOURCE_PG_DATABASE}')}
            if name == 'graph_window_sql_http':
                test_env = {**env, **{
                    APPEND_URIS[service]: (
                        f'{service}://{APPEND_USER}:{APPEND_PASSWORD}@127.0.0.1:'
                        f"{mapped_port('127.0.0.1:' + str(ports[service]))}/{database}")
                    for service, database in APPEND_DATABASES.items()
                }}
            started = time.monotonic()
            log = root / (name + '.log')
            run_child(command_of(name, binary), test_env, log, stop=stop)
            check_test_output(name, log.read_text())
            seconds = round(time.monotonic() - started, 1)
            with reporting:
                print(f'Native backend regression passed: {name} ({seconds} s)', flush=True)
                report['tests'].append({'name': name, 'target': TESTS[name].target,
                                        'filter': TESTS[name].filter, 'seconds': seconds,
                                        'sha256': hashlib.sha256(binary.read_bytes()).hexdigest(),
                                        'passed': True})
                save_report(receipt, report)

        run_lanes(lanes_of_tests(), run_one, stop)
        report['passed'] = True
    finally:
        try:
            if owned:
                if not report['passed']:
                    # These logs belong only to this receipt's disposable project.
                    with (root / 'services-failure.log').open('w') as output:
                        try:
                            subprocess.run(compose('logs', '--no-color', '--tail', '100', *SERVICES),
                                cwd=REPO, env=env, stdout=output, stderr=subprocess.STDOUT, timeout=15)
                        except subprocess.TimeoutExpired:
                            output.write('\nTimed out collecting fixture diagnostics.\n')
                save_report(receipt, report)
                cleanup(root)
                report['cleaned_up'] = json.loads(receipt.read_text())['cleaned_up']
        finally:
            save_report(receipt, report)
            for sig, handler in previous_handlers.items():
                signal.signal(sig, handler)
    print('Native PostgreSQL, MySQL, MariaDB and Valkey account regressions passed.', flush=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--root', type=Path, required=True)
    parser.add_argument('--cleanup', action='store_true')
    parser.add_argument('--profile', choices=('test', 'ci', 'release'), default='test')
    parser.add_argument('--focused-build', action='store_true',
                        help='Build only the selected integration targets for local iteration.')
    args = parser.parse_args()
    if args.cleanup:
        cleanup(args.root)
    else:
        run(args.root, args.profile, args.focused_build)
