#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
The default configuration values to write to config.yaml.
"""

import multiprocessing
from typing import Dict, Any

from meerschaum._internal.static import STATIC_CONFIG

CONNECTOR_ATTRIBUTES: Dict[str, Dict[str, Any]] = {
    'api': {
        'required': [
            'host',
        ],
        'optional': [
            'port',
            'username',
            'password',
            'client_id',
            'client_secret',
            'api_key',
        ],
        'default': {
            'protocol': 'http',
        },
    },
    'sql': {
        'flavors': STATIC_CONFIG['sql']['create_engine_flavors'],
    },
}
default_meerschaum_config = {
    'instance': 'sql:main',
    'api_instance': 'MRSM{meerschaum:instance}',
    'repository': 'api:mrsm',
    ### The DataFrame library Meerschaum returns frames in (`polars` or `pandas`).
    ### A root created before 5.0.0rc15 is given `pandas` the first time it is opened.
    'dataframe': 'polars',
    'connectors': {
        'sql': {
            'default': {},
            'main': {
                'username': 'mrsm',
                'password': 'mrsm',
                'flavor': 'timescaledb-ha',
                'host': 'localhost',
                'database': 'meerschaum',
                'port': 5432,
            },
            'local': {
                'flavor': 'sqlite',
                'database': "{SQLITE_DB_PATH}",
            },
            'memory': {
                'flavor': 'sqlite',
                'database': ':memory:',
            },
        },
        'api': {
            'default': CONNECTOR_ATTRIBUTES['api']['default'],
            'main': {
                'host': 'localhost',
                'port': 8000,
            },
            'local': {
                'host': 'localhost',
                'port': 8000,
            },
            'mrsm': {
                'host': 'api.mrsm.io',
                'port': 443,
                'protocol': 'https',
            },
        },
        'valkey': {
            'main': {
                'host': 'localhost',
                'username': 'default',
                'password': 'mrsm',
                'port': 6379,
            },
        },
    },
}
default_system_config = {
    'connectors': {
        'all': {
            'pandas': 'pandas',
        },
        'sql': {
            'bulk_insert': {
                'postgresql': True,
                'postgis': True,
                'citus': True,
                'timescaledb': True,
                'timescaledb-ha': True,
                'mssql': True,
            },
            'instance': {
                'create_metadata_cache_minutes': 14400,
                'stale_temporary_tables_minutes': 1440,
                'temporary_target': {
                    'prefix': '_',
                    'transaction_id_length': 4,
                    'separator': '_',
                },
                ### Safety cap for native range partitioning: the most child partitions a single
                ### sync may create for one dataframe. A guard against a pathological config (tiny
                ### width over a huge range), not a per-table limit. Raise it for very wide
                ### backfills with a small partition width.
                'max_partitions_per_sync': 10_000,
            },
            'chunksize': 100_000,
            'poolclass': 'sqlalchemy.pool.QueuePool',
            ### SQLAlchemy keeps up to `pool_size` connections open while idle (no idle timeout).
            'create_engine': {
                'method': 'multi',
                'pool_size': 2,
                'max_overflow': 18,
                'pool_recycle': 900,
                'connect_args': {},
            },
        },
        'api': {
        },
    },
    'cli': {
        'max_daemons': (multiprocessing.cpu_count() * 3),
        'refresh_seconds': 0.1,
        'allowed_prefixes': ['*'],
        'disallowed_prefixes': [
            'edit',
            'start daemon',
            'start job',
            'stop job',
            'delete job',
            'stop daemon',
            'show daemon',
            'restart daemon',
            'install',
            'upgrade',
            'reload',
            'start worker',
            'show log',
            'python',
            'login',
            'executor',
            'os ',
            'sh ',
            'start api',
            'start webterm',
            'stack',
            'instance',
            'debug',
            'bootstrap',
            'daemon',
            'sql',
            'register plugin',
            'copy ',
        ],
    },
    'experimental': {
        'fetch': False,
        'cache': True,
        'space': False,
        'join_fetch': False,
        'inplace_sync': True,
        'uv_pip': True,
        'systemd_healthcheck': False,
        'valkey_session_cache': True,
        'cli_daemon': False,
    },
}

default_api_config = {
    'uvicorn': {
        'app': 'meerschaum.api:app',
        'port': 8000,
        'host': '0.0.0.0',
        'workers': max(int(multiprocessing.cpu_count() / 2), 1),
        'proxy_headers': True,
        'forwarded_allow_ips': '*',
    },
    'cache': {
        'connector': 'valkey:main',
        'session_expires_minutes': 43200,
        'pipes': False,
    },
    'data': {
        'max_response_row_limit': 100_000,
        'chunks': {
            'ttl_seconds': 1800,
        },
    },
    'endpoints': {
        'docs_in_production': True,
    },
    ### Meerschaum's own MCP server, served at `/mcp`.
    'mcp': {
        'enabled': True,
        ### If `True`, only expose tools which never modify data, regardless of
        ### the caller's token scopes.
        'read_only': False,
        'actions': {
            ### Actions which `execute_action` refuses to run, because each one
            ### executes arbitrary code or SQL on the API host: `sh`, `os`, and
            ### `python` directly, `stack` through Docker Compose, `sql` through
            ### a connector, and `install` by fetching a plugin and importing it.
            ### Also refused as another action's subaction (e.g. `start job`).
            'denylist': ['sh', 'os', 'python', 'stack', 'sql', 'install'],
            ### If non-empty, the only actions `execute_action` may run.
            'allowlist': [],
        },
    },
    ### Plotly Dash's own MCP server, which exposes the web console's layout and
    ### callbacks so an agent can understand the app it is looking at.
    ### Separate from `api:mcp` above, and off by default: it has no
    ### authentication of its own, because it is served from inside the Dash WSGI
    ### app where the API's token auth does not apply.
    'dash': {
        ### Console callbacks answer only signed-in visitors unless public.
        'callbacks_require_session': True,
        'mcp': {
            'enabled': False,
        },
    },
    'tokens': {
        'valid_refresh_minutes': 60,
        'default_expiration_days': 366,
    },
    'permissions':       {
        ### Self-registration is off: the first account (while there are no users) is an
        ### administrator, who adds the others.
        'registration': {
            'users': False,
            'pipes': True,
            'plugins': True,
        },
        ### `default_role` (not set here): the permissions of users without their own
        ### (`viewer`, `editor` (the default) or `operator`). When it is not set, Meerschaum 4's
        ### `actions: {non_admin: true}` in your config means `operator`.
        'chaining': {
            'insecure_parent_instance': False,
            'child_apis': False,
        },
        'instances': {
            'allow_multiple_instances': True,
            'allowed_instance_keys': ['*']
        },
        ### Which groups of core routes the API registers (fnmatch patterns).
        ### The default `['*']` serves everything; restrict the surface with e.g.
        ### `['version']` to serve only `/version` alongside plugin-added routes.
        ### `/login` is always served so that issued tokens keep working.
        ### The `dash` group gates the web console's own pages; plugin pages
        ### (`@web_page`) and the console login page are always served.
        'routes': {
            'allowlist': ['*'],
        },
    },
    'protocol': default_meerschaum_config['connectors']['api']['default']['protocol'],
    'webterm': {
        'tmux': {
            'enabled': True,
            'session_suffix': '_mrsm',
        },
        'host': '127.0.0.1',
        'port': 8765,
    },
    ### v5: how long a stopping API server lets the requests in progress finish
    ### (an upper bound: an idle server stops at once; 0 stops at once).
    'shutdown': {
        'grace_seconds': 8,
    },
    ### v5: the API host (plugins, web console) releases unused memory after this long
    ### without requests.
    'host': {
        'idle_trim_seconds': 180,
    },
}

default_pipes_config = {
    'parameters': {
        'columns': {
            'datetime': None,
        },
        'fetch': {
            'backtrack_minutes': 1440,
        },
        'verify': {
            'bound_days': 366,
            'chunk_minutes': 43200,
        },
    },
    'attributes': {
        'local_cache_timeout_seconds': 600.0,
    },
    'sync': {
        'filter_params_index_limit': 250,
        'exists_cache_seconds': 60.0,
    },
    'verify': {
        'max_chunks_syncs': 3,
    },
    'autotime': {
        'column_name_if_datetime_missing': 'ts',
    },
    'dtypes': {
        'min_ratio_columns_changed_for_full_astype': 0.5,
        'columns_types_cache_seconds': 60.0,
    },
    'static': {
        'static_schema_cache_seconds': 3600.0,
    },
    'cache': {
        'enabled': True,
    },
}
default_plugins_config = {}

### build default config dictionary
default_config = {}
default_config['meerschaum'] = default_meerschaum_config
default_config['system'] = default_system_config
default_config['api'] = default_api_config
from meerschaum.config._formatting import default_formatting_config
default_config['formatting'] = default_formatting_config
from meerschaum.config._shell import default_shell_config
default_config['shell'] = default_shell_config
default_config['pipes'] = default_pipes_config
default_config['plugins'] = default_plugins_config
from meerschaum.config._jobs import default_jobs_config
default_config['jobs'] = default_jobs_config
### add configs from other packages
from meerschaum.config.stack import default_stack_config
default_config['stack'] = default_stack_config
from meerschaum.config._dash import default_dash_config
default_config['dash'] = default_dash_config

