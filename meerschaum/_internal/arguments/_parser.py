#! /usr/bin/env python
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
This module creates the argparse Parser.
"""

from __future__ import annotations
import sys
import argparse
import json
import re
import pathlib
from datetime import datetime, timedelta, timezone
from meerschaum.utils.typing import Union, Dict, List, Any, Tuple, Callable
from meerschaum.utils.misc import string_to_dict
from meerschaum.utils.warnings import error

class InvalidArgumentException(Exception):
    """
    Raised when argparse failes to parse arguments.
    """

_original_argparse_error = argparse.ArgumentParser.error
_original_argparse_parse_known_args = argparse.ArgumentParser.parse_known_args
def _new_argparse_error(message: str):
    ### ponytail: raise directly instead of `warnings.error()`.
    ### The pretty-printing path (rich fill_ansi + traceback extraction) costs ~6 ms
    ### and is pure waste here: the traceback is never displayed and the message is
    ### only ever stringified into a `SuccessTuple`. The shell completer parses every
    ### keystroke, so partial flags (e.g. `-c`) hit this on each character.
    raise InvalidArgumentException(message)

class ArgumentParser(argparse.ArgumentParser):
    """Override the built-in `argparse` error handling."""

    def parse_known_args(self, *args, exit_on_error: bool = False, **kw):
        _error_bkp = self.error
        if not exit_on_error:
            self.error = _new_argparse_error
        result = _original_argparse_parse_known_args(self, *args, **kw)
        self.error = _error_bkp
        return result


def parse_datetime(dt_str: str) -> Union[datetime, int, str]:
    """Parse a string into a datetime."""
    from meerschaum.utils.dtypes import round_time
    from meerschaum.utils.misc import is_int
    if is_int(dt_str):
        return int(dt_str)

    if dt_str in ('None', '[None]'):
        return 'None'

    from meerschaum.utils.packages import attempt_import
    dateutil_parser, dateutil_relativedelta = attempt_import(
        'dateutil.parser', 'dateutil.relativedelta'
    )
    relativedelta = dateutil_relativedelta.relativedelta

    ago_pattern = r'(\d+)\s+(days?|minutes?|seconds?|hours?|weeks?|months?|years?)\s+ago'
    round_pattern = r'(\d+)\s+(days?|minutes?|seconds?|hours?|weeks?|years?)'
    now = datetime.now(timezone.utc).replace(tzinfo=None)
    ago_matches = re.findall(ago_pattern, dt_str.lower())

    try:
        if dt_str.lower() == 'now':
            dt = now
        elif ago_matches:
            val_str, unit_str = ago_matches[0]
            if not unit_str.endswith('s'):
                unit_str += 's'
            val = int(val_str) if is_int(val_str) else float(val_str)
            ago_delta = relativedelta(**{unit_str: val})
            round_part = dt_str.lower().split('ago ')[-1]
            round_delta = None
            if round_part:
                round_matches = re.findall(round_pattern, round_part)
                if round_matches:
                    round_val_str, round_unit_str = round_matches[0]
                    if not round_unit_str.endswith('s'):
                        round_unit_str += 's'
                    round_val = (
                        int(round_val_str)
                        if is_int(round_val_str)
                        else float(round_val_str)
                    )
                    round_delta = timedelta(**{round_unit_str: round_val})

            dt = now - ago_delta
            if round_delta is not None:
                dt = round_time(dt, round_delta)
        else:
            dt = dateutil_parser.parse(dt_str)
    except Exception:
        dt = None
    if dt is None:
        from meerschaum.utils.warnings import error
        error(f"'{dt_str}' is not a valid datetime format.", stack=False)

    if isinstance(dt, datetime):
        from meerschaum.utils.dtypes import coerce_timezone
        dt = coerce_timezone(dt)

    return dt


def parse_executor_keys(executor_keys_str: str) -> Union[str, None]:
    """
    Ensure that only API keys are provided for executor_keys.
    """
    if executor_keys_str in ('local', 'systemd'):
        return executor_keys_str

    if executor_keys_str.lower() == 'none':
        return 'local'

    if not executor_keys_str.startswith('api:'):
        from meerschaum.utils.warnings import error
        error(f"Invalid exectutor keys '{executor_keys_str}'.", stack=False)

    return executor_keys_str


def parse_name(name_str: str) -> Union[str, None]:
    """
    Ensure that `--name` is not an empty string.
    """
    if not name_str:
        return None
    return name_str

def get_arguments_triggers() -> Dict[str, Tuple[str]]:
    """ """
    triggers = {}
    _actions = parser._actions
    for _a in _actions:
        triggers[_a.dest] = tuple(_a.option_strings)
    return triggers


parser = ArgumentParser(
    prog = 'mrsm',
    description = "Create and Build Pipes with Meerschaum.",
    usage = "mrsm [actions] {options}",
    add_help = False,
)
_seen_plugin_args = {}

groups = {}
groups['actions'] = parser.add_argument_group(title='Actions options')
groups['jobs'] = parser.add_argument_group(title='Jobs options')
groups['pipes'] = parser.add_argument_group(title='Pipes options')
groups['sync'] = parser.add_argument_group(title='Sync options')
groups['api'] = parser.add_argument_group(title='API options')
groups['plugins'] = parser.add_argument_group(title='Plugins options')
groups['tokens'] = parser.add_argument_group(title='Tokens options')
groups['packages'] = parser.add_argument_group(title='Packages options')
groups['compose'] = parser.add_argument_group(title='Compose options')
groups['debug'] = parser.add_argument_group(title='Debugging options')
groups['misc'] = parser.add_argument_group(title='Miscellaneous options')


### Actions options
groups['actions'].add_argument(
    'action', nargs='*', help="Actions list to execute. E.g. `start api`"
)
groups['actions'].add_argument(
    '-h', '--help', action='store_true', help="Print a help message for an action."
)
groups['actions'].add_argument(
    '--loop',
    action="store_true",
    help="Repeat the action until it is stopped, waiting `--min-seconds` between laps.",
)
groups['actions'].add_argument(
    '-y', '--yes', action="store_true", help="Agree to the default choices for prompts"
)
groups['actions'].add_argument(
    '-f', '--force', action="store_true", help="Override safety checks"
)
groups['actions'].add_argument(
    '--noask', '--no-ask', action='store_true',
    help="Automatically choose the default answers to questions. Does not result in data loss.",
)
groups['actions'].add_argument(
    '-A', '--sub-args', nargs=argparse.REMAINDER,
    help = (
        "Provide a list of arguments for subprocesses. " +
        "You can also type sub-arguments in [] instead." +
        " E.g. `stack -A='--version'`, `ls [-lh]`, `echo -A these are sub-arguments`"
    )
)

### Jobs options
groups['jobs'].add_argument(
    '-d', '--daemon', action='store_true',
    help = "Run an action as a background daemon to create a job."
)
groups['jobs'].add_argument(
    '--name', '--job-name', type=parse_name, help=(
        "Assign a name to a job. If no name is provided, a random name will be assigned."
    ),
)
groups['jobs'].add_argument(
    '-s', '--schedule', '--cron', type=str,
    help = (
        "Run the action on a schedule, e.g. 'every 10 minutes', 'daily starting 00:00' or a "
        + "cron expression ('0 * * * *'). Often used with `-d`; check a schedule with "
        + "`mrsm show schedule '<schedule>'`. Syntax: "
        + "https://meerschaum.io/reference/background-jobs/#schedules"
    )
)
groups['jobs'].add_argument(
    '--restart', action='store_true',
    help=("Restart a job if not stopped manually."),
)
groups['jobs'].add_argument(
    '-e', '--executor-keys', type=parse_executor_keys,
    help=(
        "Execute jobs locally or remotely. "
        "Supported values are 'local', 'systemd', and 'api:{label}'."
    ),
)
groups['jobs'].add_argument(
    '--rm', action='store_true', help="Delete a job once it has finished executing."
)
### Pipes options
groups['pipes'].add_argument(
    '-c', '-C', '--connector-keys', nargs='+',
    help="List of connector keys to search for. e.g. -c sql:main api:main"
)
groups['pipes'].add_argument(
    '-m', '-M', '--metric-keys', nargs='+', help="List of metric keys to include in the search"
)
groups['pipes'].add_argument(
    '-l', '-L', '--location-keys', nargs='+', help="List of location keys to include in the search"
)
groups['pipes'].add_argument(
    '-i', '-I', '--mrsm-instance', '--instance', help=(
        "The instance (connector keys `type:label`) where pipes are registered, e.g. " +
        "`sql:local` or `api:main`. A bare type uses its `main` label. Defaults to the " +
        "configured instance (`sql:main` unless changed with `mrsm edit config`)."
    )
)
groups['pipes'].add_argument(
    '-t', '--tags', nargs='+', help="Only include pipes with these tags.",
)
groups['pipes'].add_argument(
    '--targets', '--target',
    nargs='+',
    help=(
        "Filter pipes by targets. May be negated with `_`."
    )
)
groups['pipes'].add_argument(
    '--datetime-dtypes', '--datetime-dtype', '--dtype', '--dtypes',
    nargs='+',
    choices=['datetime', 'int', 'None', '_datetime', '_int', '_None'],
    help=(
        "Only select pipes with the corresponding datetime dtypes (`datetime`, `int`, or `None`)."
        "\nMay be negated with `_`."
    )
)
groups['pipes'].add_argument(
    '--no-policy', '--nopolicy', action='store_true',
    help=(
        "Leave the compression (columnstore) policy untouched. With `compress pipes`, compress "
        "existing chunks now without installing a policy; with `decompress pipes`, decompress "
        "existing chunks now without removing the policy (they will be recompressed on schedule). "
        "TimescaleDB only."
    )
)
groups['pipes'].add_argument(
    '--full', action='store_true',
    help=(
        "When running `vacuum pipes`, run `VACUUM FULL` to return freed space to the OS. "
        "Takes an exclusive lock. PostgreSQL family only."
    )
)


### Sync options
groups['sync'].add_argument(
    '--min-seconds', '--cooldown', type=float, help=(
        "The minimum number of seconds between laps of `--loop`. Defaults to 1."
    )
)
groups['sync'].add_argument(
    '--timeout-seconds', '--timeout', type=float,
    help=(
        "How many seconds to wait before giving up: on a job to stop (`stop jobs`, "
        "`pause jobs`), or on each step of an action chain (`... : --timeout 60`)."
    ),
)
groups['sync'].add_argument(
    '--listen', action="store_true", help=(
        "Keep the process alive after the initial sync pass so subscription-style "
        "connectors (e.g. MQTT) continue syncing via callbacks. Stops on `stop jobs` or CTRL-C."
    )
)
groups['sync'].add_argument(
    '--unblock', action="store_true", help="Run the action asynchronously, if possible.",
)
groups['sync'].add_argument(
    '--async', action="store_true",
    help="Run the action asynchronously, if possible. Alias for --unblock",
)
groups['sync'].add_argument(
    '--begin', type=parse_datetime, help="The begin datetime when syncing, fetching data."
)
groups['sync'].add_argument(
    '--end', type=parse_datetime, help="The end datetime (exclusive) when syncing, fetching data."
)
groups['sync'].add_argument(
    '--chunksize', type=int, help="How many rows per chunk. Defaults to 100,000."
)
groups['sync'].add_argument(
    '--batchsize', type=int, help=(
        "How many chunks to process in parallel. Defaults to number of CPUs."
    ),
)
groups['sync'].add_argument(
    '--chunk-minutes', type=int, help=(
        "Specify the chunk interval in minutes for verification syncs (and `partition pipes`). "
        "Defaults to 43200 (30 days)."
    ),
)
groups['sync'].add_argument(
    '--chunk-hours', type=int, help=(
        "Specify the chunk interval in hours for verification syncs. See `--chunk-minutes`."
    ),
)
groups['sync'].add_argument(
    '--chunk-days', type=int, help=(
        "Specify the chunk interval in days for verification syncs. See `--chunk-minutes`."
    ),
)
groups['sync'].add_argument(
    '--verify', action="store_true", help="Completely resync a pipe's entire interval.",
)
groups['sync'].add_argument(
    '--deduplicate', '--dedup', action="store_true",
    help="Remove duplicate rows from a pipe's table.",
)
groups['sync'].add_argument(
    '--bounded', '--bound', action="store_true",
    help=(
        "When verifying, do not sync outside "
        "the existing oldest and newest datetime bounds."
    )
)
groups['sync'].add_argument(
    '--skip-check-existing', '--allow-duplicates', action='store_true',
    help=(
        "Skip checking for duplicate rows when syncing. "
        "This improves performance when all rows to be synced are unique. "
    )
)
groups['sync'].add_argument(
    '--skip-enforce-dtypes', action='store_true',
    help=(
        "Skip enforcing incoming data to a pipe's dtypes. "
        "This improves performance when all rows are expected to already be of the correct type."
    ),
)
groups['sync'].add_argument(
    '--skip-chunks-with-greater-rowcounts', action='store_true',
    help="When verifying, skip chunks with rowcounts greater than the remote's."
)
groups['sync'].add_argument(
    '--check-rowcounts-only', action='store_true', help=(
        "Only compare row-counts when verifying pipes."
    ),
)
groups['sync'].add_argument(
    '--skip-hooks', action='store_true', help=(
        "Skip calling the sync hooks."
    )
)
groups['sync'].add_argument(
    '--sync-data', choices=['nothing', 'backtrack', 'incremental', 'all', 'filter'],
    help=(
        "When copying pipes, specify what data to sync into destination pipes. "
        "'backtrack' uses the source pipe's sync time; 'incremental' uses the "
        "destination pipe's sync time (both apply the backtrack interval). "
        "'filter' uses --begin, --end, and --params to restrict the range. "
        "Defaults to 'nothing' (copy pipe definitions only)."
    ),
)
groups['sync'].add_argument(
    '--cache', action='store_true',
    help=(
        "No effect; accepted so that older commands keep working."
    )
)
groups['sync'].add_argument(
    '--replace', action='store_true',
    help=(
        "Replace the rows between --begin and --end with the fetched rows in one transaction."
    ),
)

### API options
groups['api'].add_argument(
    '-p', '--port', type=int, help="The port on which to run the Web API server"
)
groups['api'].add_argument(
    '--host', type=str,
    help="The host address to bind to for the API server. Defaults to '0.0.0.0'."
)
groups['api'].add_argument(
    '--webterm-port', type=int,
    help=(
        "No effect: the API serves the web terminal on its own port "
        "(`start webterm -p` for a standalone one). Accepted so that older commands keep working."
    ),
)
groups['api'].add_argument(
    '-w', '--workers', type=int,
    help = "How many workers to run a concurrent action (e.g. running the API or syncing pipes)"
)
groups['api'].add_argument(
    '--no-dash', '--nodash', action='store_true',
    help = 'When starting the API, do not serve the web console.',
)
groups['api'].add_argument(
    '--no-webterm', '--nowebterm', action='store_true',
    help="When starting the API, do not start the Webterm.",
)
groups['api'].add_argument(
    '--private', '--private-mode', action='store_true',
    help = 'Require authentication for all endpoints.',
)
groups['api'].add_argument(
    '--secure', action='store_true',
    help = "Start the API in secure mode, only allowing `admin` users to execute actions.",
)
groups['api'].add_argument(
    '--no-auth', '--noauth', '--insecure', action='store_true',
    help = 'When starting the API, do not require authentication. WARNING: This is dangerous!',
)
groups['api'].add_argument(
    '--production', '--gunicorn', action='store_true',
    help = (
        "Start the API in production mode: the interactive API docs (`/docs`, `/redoc`) "
        "are not served unless `api:endpoints:docs_in_production` is set."
    ),
)
groups['api'].add_argument(
    '--keyfile', type=str,
    help = (
        "Serve the API over HTTPS with this private key (PEM; requires --certfile). "
        "Defaults to `api:server:ssl_keyfile`."
    ),
)
groups['api'].add_argument(
    '--certfile', type=str,
    help = (
        "Serve the API over HTTPS with this certificate chain (PEM, the server's certificate "
        "first; requires --keyfile). Defaults to `api:server:ssl_certfile`."
    ),
)
groups['api'].add_argument(
    '--public', action='store_true',
    help="Serve only public routes: login, health, version and plugin routes and pages.",
)

### Plugins options
groups['plugins'].add_argument(
    '-r', '--repository', '--repo', type=str,
    help="Meerschaum plugins repository to connect to. Specify an API label (default: 'mrsm')"
)

### Tokens options
groups['tokens'].add_argument(
    '--ttl-days', type=int,
    help="For how many days should a token be valid.",
)
groups['tokens'].add_argument(
    '--scopes', '--scope', nargs='+',
    help="Which scope permissions to grant to a token.",
)

### Packages options
groups['packages'].add_argument(
    '--venv', type=str,
    help="Choose which virtual environment to target when installing or removing packages.",
)

### Compose options
groups['compose'].add_argument(
    '--file', '--compose-file', type=pathlib.Path,
    help="Specify an alternate compose file (default: mrsm-compose.yaml).",
)
groups['compose'].add_argument(
    '--env-file', type=pathlib.Path,
    help="Specify an alternate environment file (default: .env).",
)
groups['compose'].add_argument(
    '--dry', action='store_true',
    help="Update project pipes without syncing.",
)
groups['compose'].add_argument(
    '--drop', '-v', '--volumes', action='store_true',
    help="Drop named pipes when running `mrsm compose down`.",
)
groups['compose'].add_argument(
    '--presync', action='store_true',
    help="Run syncs before bringing up jobs.",
)
groups['compose'].add_argument(
    '--no-jobs', action='store_true',
    help="Exit before starting background jobs.",
)
groups['compose'].add_argument(
    '--isolated', action='store_true',
    help="Execute Compose commands in subprocesses.",
)

### The legacy compose plugin registers the same flags during import. Point its
### argument group at the built-in group and mark these exact options as loaded
### so installed copies remain quiet throughout the deprecation window.
groups['plugin_compose'] = groups['compose']
_seen_plugin_args['plugin_compose'] = {
    str(options)
    for options in (
        ('--file', '--compose-file'),
        ('--env-file',),
        ('--dry',),
        ('--drop', '-v', '--volumes'),
        ('--presync',),
        ('--no-jobs',),
        ('--isolated',),
    )
}
### Debugging Arguments
groups['debug'].add_argument(
    '--debug', action="store_true", help="Print debug statements (max verbosity)"
)
groups['debug'].add_argument(
    '--trace', action="store_true",
    help="No effect; accepted so that older commands keep working. Use `--debug` instead."
)

### Miscellaneous arguments
groups['misc'].add_argument(
    '-V', '--version', action="store_true",
    help="Print the Meerschaum version and exit. Has no effect from within the shell."
)
groups['misc'].add_argument(
    '--patch', action="store_true", help="Patch parameters instead of overwriting."
)
groups['misc'].add_argument(
    '--nopretty', action="store_true", help="Print elements without 'pretty' formatting"
)
groups['misc'].add_argument(
    '--rollback', '--restore', action="store_true",
    help="When editing config, restore a key from its most recent backup instead of editing.",
)
groups['misc'].add_argument(
    '--skip-deps', action="store_true", help="Skip dependencies when installing plugins.",
)
groups['misc'].add_argument(
    '--dry-run', action="store_true", help=(
        "Show what the action would change without changing anything "
        "(e.g. `install packages`, `verify schema`)."
    ),
)
groups['misc'].add_argument(
    '-P', '--params', type=string_to_dict, help=(
        "Parameters dictionary in JSON format or simple format. " +
        "Simple format is for one-depth dictionaries and does not need braces or quotes." +
        "\nJSON Example:\n" +
        "--params '{\"columns\": {\"datetime\": \"timestamp\", \"id\": \"station\"}}'" +
        "\n\nSimple example:\n" +
        "--params key1:value1,key2:value2"
    )
)
groups['misc'].add_argument(
    '--temporary', '--temp',
    action = 'store_true',
    help = (
        "Skip creating or modifying instance tables when working with pipes "
        + "(plugins and users still trigger table creation)."
    ),
)
groups['misc'].add_argument(
    '--gui', action='store_true',
    help="No effect; accepted so that older commands keep working. See `mrsm start gui`."
)
groups['misc'].add_argument(
    '--shell', action='store_true',
    help="Open the Meerschaum shell and execute the provided action."
)
groups['misc'].add_argument(
    '--use-bash', action='store_true',
    help=(
        "No effect (commands that are not actions always run with `bash -c`); "
        "accepted so that older commands keep working."
    ),
)
groups['misc'].add_argument(
    '--allow-shell-job', action='store_true',
    help=(
        "No effect (a job may run any command, e.g. `mrsm echo hi -d`); "
        "accepted so that older commands keep working."
    ),
)
groups['misc'].add_argument(
    '--no-daemon', action='store_true',
    help=(
        "No effect (actions always run in this process); "
        "accepted so that older commands keep working."
    ),
)
### Added since 4.1 (`crates/meerschaum-cli/src/spec.rs::V5_ONLY_DESTS`), declared last so the
### older arguments keep their order.
groups['actions'].add_argument(
    '--allow-protected', action='store_true',
    help="Allow writes to connectors marked `protected: true`.",
)
groups['plugins'].add_argument(
    '--plugin-manifest', action='store_true',
    help="Return bounded plugin metadata from this confined execution context (show plugins).",
)
groups['sync'].add_argument(
    '--skip-flush', action='store_true',
    help="Accept changed pipe definitions without flushing, advancing their stored definition hash.",
)
groups['sync'].add_argument(
    '--fail-on-flush', '--fail-on-rebuild', dest='fail_on_flush', action='store_true',
    help=(
        "Exit non-zero from `compose explain`, `plan pipes`, or `plan pipelines` "
        "if any pipe has a planned clearing flush or is `flush_pending`."
    ),
)
groups['pipes'].add_argument(
    '--to-connector', type=str,
    help="Destination connector keys when renaming a pipe (`mrsm rename pipe`).",
)
groups['pipes'].add_argument(
    '--to-metric', type=str,
    help="Destination metric key when renaming a pipe (`mrsm rename pipe`).",
)
groups['pipes'].add_argument(
    '--to-location', type=str,
    help="Destination location key when renaming a pipe (`None` or `\"\"` clears the location to `None`).",
)
groups['pipes'].add_argument(
    '--rewrite', action='store_true',
    help="When running `partition pipes` on TimescaleDB, also rewrite existing chunks at the new width.",
)
