"""
`mrsm upgrade postgres`, `mrsm backup postgres` and `mrsm restore postgres` end to end,
against real containers, and the façade's view of them.

The Docker tests are opt-in (`MRSM_TEST_DOCKER=1`): they need Docker with Compose, the images
`timescale/timescaledb-ha:pg17` and `timescale/timescaledb-ha:pg18` (and
`timescale/timescaledb:latest-pg17` / `latest-pg18` for the official-layout scenario) already
pulled, a standalone `mrsm` (`cargo build -p meerschaum --bin mrsm`, or `MRSM_TEST_BIN`) and the
built extension (the façade populates the database the way Meerschaum users do).

Every resource is scratch and is removed afterwards by its exact name: a temporary root whose
`stack.yaml` names a random Compose project `<prefix><random>` (`MRSM_TEST_DOCKER_PREFIX`,
default `mrsmpgupgrade`), published ports bound to 127.0.0.1 on random free ports, and a random
password. The default project `mrsm` is refused. Before anything is started, the resolved compose
project is checked (its name and every published port), and once the database runs, `sql:main` is
checked to be the scratch container (the same `system_identifier` through `docker exec` and
through the connector).
"""

from __future__ import annotations

import json
import os
import pathlib
import re
import secrets
import shutil
import socket
import subprocess
import sys
import tempfile
import time

import pytest

REPO = pathlib.Path(__file__).resolve().parent.parent
LABEL = 'io.meerschaum.upgrade-postgres'


docker_test = pytest.mark.skipif(
    os.environ.get('MRSM_TEST_DOCKER') != '1',
    reason='Set MRSM_TEST_DOCKER=1 to run the Docker end-to-end tests.',
)


def _free_ports(count: int) -> list:
    sockets = []
    try:
        for _ in range(count):
            s = socket.socket()
            s.bind(('127.0.0.1', 0))
            sockets.append(s)
        return [s.getsockname()[1] for s in sockets]
    finally:
        for s in sockets:
            s.close()


def _docker(*args, check=True, timeout=600, **kw) -> subprocess.CompletedProcess:
    kw['env'] = {k: v for k, v in kw.get('env', os.environ).items() if k not in ('TMUX', 'TMUX_PANE')}
    result = subprocess.run(
        ['docker', *args], capture_output=True, text=True, timeout=timeout, **kw
    )
    if check and result.returncode != 0:
        raise AssertionError(f"docker {' '.join(args)} failed:\n{result.stderr}")
    return result


def _plain_output(result: subprocess.CompletedProcess) -> str:
    """Compare semantic guidance independently of ANSI styling and terminal wrapping."""
    text = re.sub(r'\x1b\[[0-?]*[ -/]*[@-~]', '', result.stdout + result.stderr)
    return ' '.join(text.split())


def _require_images(*images: str) -> None:
    for image in images:
        if _docker('image', 'inspect', '--format', '{{.Id}}', image, check=False).returncode != 0:
            pytest.skip(f"The image '{image}' is not pulled (the test never pulls).")


class ScratchStack:
    """A Meerschaum stack in a temporary root, with its own Compose project, ports and password."""

    def __init__(self, image: str, data_target: str, legacy_mount: bool, holder: bool):
        from tests._binary import binary_or_skip

        self.binary = binary_or_skip()
        prefix = os.environ.get('MRSM_TEST_DOCKER_PREFIX', 'mrsmpgupgrade')
        self.project = f"{prefix}{secrets.token_hex(3)}"
        assert self.project != 'mrsm' and self.project.startswith(prefix)
        parent = pathlib.Path(
            os.environ.get('MRSM_TEST_DOCKER_DIR', str(pathlib.Path.home() / '.cache' / 'mrsm-pgupgrade-tests'))
        )
        parent.mkdir(parents=True, exist_ok=True)
        self.scratch = pathlib.Path(tempfile.mkdtemp(prefix='mrsm-pgupgrade-', dir=parent))
        self.root = self.scratch / 'root'
        self.plugins = self.scratch / 'plugins'
        self.root.mkdir()
        self.plugins.mkdir()
        self.password = secrets.token_hex(12)
        self.db_port, self.api_port, self.valkey_port, self.grafana_port = _free_ports(4)
        self.image = image
        self.data_target = data_target
        self.legacy_mount = legacy_mount
        self.holder = holder
        self.write_config()

    # --- configuration --------------------------------------------------------------------

    def write_config(self) -> None:
        defaults = json.loads(
            (REPO / 'crates' / 'meerschaum-core' / 'src' / 'config' / 'default_config.json')
            .read_text()
        )
        stack = json.loads(
            json.dumps(defaults['stack']).replace('{__MRSM_ROOT_DIR__}', self.root.as_posix())
        )
        stack['project_name'] = self.project
        compose = stack['docker-compose.yaml']
        services = compose['services']
        db = services['db']
        db['image'] = self.image
        db['ports'] = ['127.0.0.1:MRSM{meerschaum:connectors:sql:main:port}:5432']
        setup = [v for v in db['volumes'] if 'initdb' in v]
        if self.legacy_mount:
            # The layout a v4-era `stack.yaml` pins: the setup directory mounted over the image's.
            setup = [f"{self.root.as_posix()}/db/initdb:/docker-entrypoint-initdb.d:z,ro"]
            initdb = self.root / 'db' / 'initdb'
            initdb.mkdir(parents=True)
            (initdb / 'create-extensions.sql').write_text(
                'CREATE EXTENSION IF NOT EXISTS timescaledb;\n'
                'CREATE EXTENSION IF NOT EXISTS postgis;\n'
                'CREATE EXTENSION IF NOT EXISTS timescaledb_toolkit;\n'
                'CREATE EXTENSION IF NOT EXISTS pg_stat_statements;\n'
            )
        db['volumes'] = [f"meerschaum_db_data:{self.data_target}", *setup]
        services['api']['ports'] = [
            '127.0.0.1:MRSM{meerschaum:connectors:api:main:port}:'
            'MRSM{meerschaum:connectors:api:main:port}'
        ]
        services['valkey']['ports'] = ['127.0.0.1:MRSM{meerschaum:connectors:valkey:main:port}:6379']
        services['grafana']['ports'] = [f"127.0.0.1:{self.grafana_port}:3000"]
        if self.holder:
            # A client of the database (like the API): it holds a connection open, so the
            # upgrade must stop it before the dump and start it again afterwards.
            services['holder'] = {
                'image': self.image,
                'command': ['psql', '-X', '-c', 'SELECT pg_sleep(86400)'],
                'environment': {
                    'PGHOST': 'db',
                    'PGUSER': '<DOLLAR>POSTGRES_USER',
                    'PGPASSWORD': '<DOLLAR>POSTGRES_PASSWORD',
                    'PGDATABASE': '<DOLLAR>POSTGRES_DB',
                },
                'networks': ['backend'],
                'depends_on': {'db': {'condition': 'service_healthy'}},
                'restart': 'no',
            }
        config = self.root / 'config'
        config.mkdir(exist_ok=True)
        (config / 'stack.yaml').write_text(json.dumps(stack, indent=2) + '\n')
        (config / 'meerschaum.yaml').write_text(json.dumps({
            'instance': 'sql:main',
            'connectors': {
                'sql': {'main': {
                    'flavor': 'timescaledb', 'host': '127.0.0.1', 'port': self.db_port,
                    'username': 'mrsm', 'password': self.password, 'database': 'meerschaum',
                }},
                'api': {'main': {
                    'host': '127.0.0.1', 'port': self.api_port, 'protocol': 'http',
                    'username': 'mrsm', 'password': self.password,
                }},
                'valkey': {'main': {
                    'host': '127.0.0.1', 'port': self.valkey_port, 'password': self.password,
                }},
            },
        }, indent=2) + '\n')

    def env(self, **extra) -> dict:
        env = {
            k: v for k, v in os.environ.items()
            if not k.startswith('MRSM_') and k not in ('TMUX', 'TMUX_PANE')
        }
        env.update({
            'MRSM_ROOT_DIR': str(self.root),
            'MRSM_PLUGINS_DIR': str(self.plugins),
            'MRSM_NO_AUTO_INSTALL': '1',
            'PYTHONPATH': str(REPO),
            'MRSM_PYTHON': sys.executable,
        })
        if os.environ.get('MRSM_DUCKDB_LIB'):
            env['MRSM_DUCKDB_LIB'] = os.environ['MRSM_DUCKDB_LIB']
        env.update(extra)
        return env

    # --- running things ---------------------------------------------------------------------

    def mrsm(self, *args, timeout=1800, **extra_env) -> subprocess.CompletedProcess:
        started = time.time()
        result = subprocess.run(
            [self.binary, *args], capture_output=True, text=True, timeout=timeout,
            env=self.env(**extra_env), cwd=str(self.scratch), stdin=subprocess.DEVNULL,
        )
        result.seconds = time.time() - started
        print(f"\n$ mrsm {' '.join(args)}  ({result.seconds:.1f}s, exit {result.returncode})")
        print(result.stdout[-6000:])
        print(result.stderr[-3000:])
        return result

    def python(self, code: str, *args):
        """Run `code` with the façade in this root; the last stdout line is JSON."""
        result = subprocess.run(
            [sys.executable, '-c', code, *args], capture_output=True, text=True, timeout=900,
            env=self.env(), cwd=str(self.scratch),
        )
        assert result.returncode == 0, result.stderr[-4000:]
        return json.loads(result.stdout.strip().splitlines()[-1])

    @property
    def db_container(self) -> str:
        return f"{self.project}-db-1"

    def psql(self, database: str, sql: str) -> str:
        result = _docker(
            'exec', '-i', self.db_container, 'sh', '-c',
            'exec psql -X -q -At -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$1"', 'sh', database,
            input=sql,
        )
        return result.stdout.strip()

    def resolved(self) -> dict:
        """`mrsm stack config --format json`: read-only, it starts nothing."""
        result = self.mrsm('stack', 'config', '--format', 'json', timeout=120)
        assert result.returncode == 0, result.stderr
        text = result.stdout
        return json.loads(text[text.index('{'):text.rindex('}') + 1])

    def check_isolation(self) -> None:
        """The resolved project is the scratch one and publishes only scratch loopback ports."""
        resolved = self.resolved()
        assert resolved['name'] == self.project, resolved['name']
        scratch_ports = {self.db_port, self.api_port, self.valkey_port, self.grafana_port}
        for name, service in resolved['services'].items():
            for port in service.get('ports', []):
                assert port.get('host_ip') == '127.0.0.1', (name, port)
                assert int(port['published']) in scratch_ports, (name, port)
        assert resolved['services']['db']['image'] == self.image

    def up(self, *services: str) -> None:
        result = self.mrsm('stack', 'up', '-d', *services, timeout=600)
        assert result.returncode == 0, result.stderr
        if 'db' in services:
            self.wait_db()

    def wait_db(self, timeout: int = 300) -> None:
        deadline = time.time() + timeout
        while time.time() < deadline:
            health = _docker(
                'inspect', '--format', '{{.State.Health.Status}}', self.db_container, check=False,
            ).stdout.strip()
            ready = _docker(
                'exec', '-i', self.db_container, 'sh', '-c',
                'psql -X -At -U "$POSTGRES_USER" -d template1', check=False,
                input="SELECT current_setting('listen_addresses') <> '';",
            ).stdout.strip()
            if health == 'healthy' and ready == 't':
                return
            time.sleep(1)
        raise AssertionError(f"{self.db_container} did not become healthy")

    def check_sql_main(self) -> None:
        """`sql:main` is this scratch container, not any other database on the host."""
        inside = self.psql('meerschaum', 'SELECT system_identifier FROM pg_control_system();')
        through = self.python(
            "import json, meerschaum as mrsm\n"
            "conn = mrsm.get_connector('sql:main')\n"
            "print(json.dumps(str(conn.value('SELECT system_identifier FROM pg_control_system()'))))"
        )
        assert inside == through, (inside, through)

    def volumes(self) -> set:
        listed = _docker(
            'volume', 'ls', '--format', '{{.Name}}',
            '--filter', f"label=com.docker.compose.project={self.project}",
        ).stdout.split()
        return {v for v in listed if v.startswith(self.project)}

    # --- cleanup ----------------------------------------------------------------------------

    def cleanup(self) -> None:
        compose_file = self.root / 'stack' / 'docker-compose.yaml'
        if compose_file.exists():
            _docker(
                'compose', '--project-name', self.project, '-f', str(compose_file),
                'down', '--volumes', '--remove-orphans', '--timeout', '10',
                check=False, env={**os.environ, 'POSTGRES_PASSWORD': self.password},
            )
        names = _docker(
            'ps', '-a', '--format', '{{.Names}}', '--filter', f"label={LABEL}", check=False,
        ).stdout.split()
        names += _docker(
            'ps', '-a', '--format', '{{.Names}}',
            '--filter', f"label=com.docker.compose.project={self.project}", check=False,
        ).stdout.split()
        for name in sorted(set(names)):
            if name.startswith(self.project):
                _docker('rm', '-f', '-v', name, check=False)
        for volume in sorted(self.volumes() | {
            f"{self.project}_meerschaum_db_data",
            f"{self.project}_meerschaum_db_data_pg18",
        }):
            assert volume.startswith(self.project)
            if _docker('volume', 'inspect', volume, check=False).returncode == 0:
                _docker('volume', 'rm', volume, check=False)
        networks = _docker(
            'network', 'ls', '--format', '{{.Name}}',
            '--filter', f"label=com.docker.compose.project={self.project}", check=False,
        ).stdout.split()
        for network in networks:
            if network.startswith(self.project):
                _docker('network', 'rm', network, check=False)
        shutil.rmtree(self.scratch, ignore_errors=True)


SNAPSHOT = r'''
import json, sys
import pandas as pd
import meerschaum as mrsm

conn = mrsm.get_connector('sql:main')
snap = {'server_version_num': int(conn.value('SHOW server_version_num'))}
pipes = {}
for pipe in mrsm.get_pipes(instance='sql:main', as_list=True):
    df = pipe.get_data()
    sort = [c for c in (pipe.columns.get('datetime'), pipe.columns.get('id')) if c]
    if df is not None and len(df) and sort:
        df = df.sort_values(sort).reset_index(drop=True)
    sample = df.head(25) if df is not None else None
    if sample is not None and 'geom' in sample.columns:
        wkt = [g.wkt if g is not None else None for g in sample['geom']]
        sample = pd.DataFrame(sample.drop(columns=['geom'])).assign(geom=wkt)
    pipes[str(pipe)] = {
        'rowcount': pipe.get_rowcount(),
        'sample': json.loads(sample.to_json(orient='records', date_format='iso', default_handler=str)) if sample is not None else None,
        'dtypes': pipe.dtypes,
    }
snap['pipes'] = pipes
snap['hypertables'] = conn.read(
    "SELECT hypertable_schema, hypertable_name, num_dimensions, compression_enabled "
    "FROM timescaledb_information.hypertables ORDER BY 1, 2"
).to_dict(orient='records')
snap['compressed_chunks'] = int(conn.value(
    "SELECT count(*) FROM timescaledb_information.chunks WHERE is_compressed"
))
snap['geometry'] = conn.read(
    'SELECT id, ST_AsText(geom) AS wkt FROM "sql_main_upg_geo" ORDER BY id'
).to_dict(orient='records')
snap['users'] = sorted(conn.get_users())
print(json.dumps(snap, sort_keys=True, default=str))
'''


POPULATE = r'''
import json, uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal
import pandas as pd
import geopandas as gpd
from shapely.geometry import Point
import meerschaum as mrsm
from meerschaum.core import User, Token

conn = mrsm.get_connector('sql:main')
now = datetime(2026, 10, 1, tzinfo=timezone.utc)
results = []

metrics = mrsm.Pipe('sql:main', 'upg_metrics', instance='sql:main',
    columns={'datetime': 'ts', 'id': 'id'},
    dtypes={'payload': 'json', 'uid': 'uuid', 'amount': 'numeric', 'blob': 'bytes'},
    upsert=True)
rows = [{
    'ts': now - timedelta(minutes=10 * i), 'id': i % 7, 'value': i * 0.5,
    'payload': {'i': i, 'tags': ['a', 'b']}, 'uid': uuid.UUID(int=i + 1),
    'amount': Decimal(i) / Decimal(3), 'blob': f'b{i}'.encode(),
} for i in range(3000)]
results.append(metrics.sync(rows))
results.append(metrics.sync([{**rows[0], 'value': -1.0}, {**rows[1], 'payload': {'updated': True}}]))

compressed = mrsm.Pipe('sql:main', 'upg_compressed', instance='sql:main',
    columns={'datetime': 'ts', 'id': 'id'})
results.append(compressed.sync(pd.DataFrame({
    'ts': [now - timedelta(minutes=30 * i) for i in range(6000)],
    'id': [i % 5 for i in range(6000)],
    'v': [float(i) for i in range(6000)],
})))
results.append(compressed.compress())

geo = mrsm.Pipe('sql:main', 'upg_geo', instance='sql:main',
    columns={'id': 'id'}, dtypes={'geom': 'geometry[Point, 4326]'})
results.append(geo.sync(gpd.GeoDataFrame(
    {'id': list(range(50)), 'geom': [Point(-82.4 + i / 100, 34.8 + i / 100) for i in range(50)]},
    geometry='geom', crs=4326,
)))

conn.exec("CREATE TABLE upg_source (ts TIMESTAMPTZ NOT NULL, id INT NOT NULL, value DOUBLE PRECISION)")
conn.exec("INSERT INTO upg_source SELECT '2026-09-01'::timestamptz + g * interval '1 hour', g % 3, g FROM generate_series(1, 500) g")
source = mrsm.Pipe('sql:main', 'source', instance='sql:main', columns={'datetime': 'ts', 'id': 'id'},
    parameters={'fetch': {'definition': 'SELECT ts, id, value FROM upg_source'}})
results.append(source.register())
derived = mrsm.Pipe('sql:main', 'derived', instance='sql:main', columns={'datetime': 'ts', 'id': 'id'},
    parameters={'fetch': {'definition': "SELECT ts, id, value * 2 AS doubled FROM {{ Pipe('sql:main', 'source', instance='sql:main') }}"}})
results.append(derived.register())
run = derived.sync(parents=True)
results.append((run.success, run.message))

user = User('upguser', 'upg-password-1', instance='sql:main')
results.append(conn.register_user(user))
token = Token(label='upgtoken', user=user, instance='sql:main')
results.append(token.register())
print(json.dumps({'results': [list(r) for r in results], 'client_id': str(token.id), 'secret': token.secret}))
'''


def _db_status(stack: ScratchStack) -> str:
    done = _docker('inspect', '--format', '{{.State.Status}}', stack.db_container, check=False)
    return done.stdout.strip() or 'absent'
