"""Prepare native connector context and sync chunk generators."""

from __future__ import annotations

import time

import meerschaum as mrsm
from meerschaum._internal._connector_attributes import _plain_value
from meerschaum.utils.typing import Any, Callable, Dict, List, Optional, Tuple
from meerschaum.utils.warnings import warn
from ._sync_result import SyncResult


def _connector_attributes(connector: Any) -> Dict[str, Any]:
    """The attributes used to rebuild the connector in another process."""
    meta = dict(getattr(connector, 'meta', None) or {})
    meta.pop('type', None)
    meta.pop('label', None)
    return {key: value for key, value in meta.items() if _plain_value(value)}


def _is_dask(df: Any) -> bool:
    return type(df).__module__.split('.', maxsplit=1)[0] == 'dask'


def _no_rust_driver(role: str, error: Any = None) -> str:
    """The reason for a SQL connector with no Rust driver (`SQLConnector._core_connector`)."""
    return str(error).rstrip('.') if error else f"{role} has no usable Rust driver"


def _missing_plugin_reason(self) -> Optional[str]:
    """
    Why a `plugin:` source cannot fetch because its plugin is not installed (the CLI's wording),
    or `None` when the source is not a plugin or the plugin is installed.
    """
    connector_keys = str(self.connector_keys)
    if not connector_keys.startswith('plugin:'):
        return None
    label = connector_keys.split(':', maxsplit=1)[1]
    from meerschaum.core import Plugin
    from meerschaum.plugins import _FIRST_PARTY_PLUGIN_MODULES
    from meerschaum.connectors.plugin.PluginConnector import _is_native_plugin
    try:
        if (
            label in _FIRST_PARTY_PLUGIN_MODULES
            or Plugin(label).is_installed()
            or _is_native_plugin(label)
        ):
            return None
    except Exception:
        return None
    return (
        f"Connector '{connector_keys}' is unavailable: plugin '{label}' is not installed.\n"
        f"    Install it with `mrsm install plugin {label}`."
    )


def _native_context(self, debug: bool = False) -> Tuple[Optional[Dict[str, Any]], str]:
    """
    Return `(context, '')` with the connectors `_core.sync_pipe` needs, or `(None, reason)` when
    the pipe's instance cannot run natively. The reason is logged under `debug`.

    The context holds the instance's `meerschaum._core.SqlConnector` (`connector`, `None` for a
    non-SQL instance), the other Rust SQL connectors of the call (`connectors`, a SQL source the
    Python process holds) and the attributes of the connectors this process defined ad hoc
    (`attributes`), which the Rust side rebuilds and the Python workers learn about.
    """
    ### As in v4, an instance that cannot be parsed or built raises here
    ### (`Unable to parse connector keys '...'`).
    instance_connector = self.instance_connector
    if isinstance(instance_connector, str) or instance_connector is None:
        from meerschaum.utils.warnings import error
        error(f"Unable to parse connector keys '{self.instance_keys}'", stack=False)

    context: Dict[str, Any] = {'connector': None, 'connectors': {}, 'attributes': {}}
    instance_type = getattr(instance_connector, 'type', None)
    if instance_type == 'sql':
        try:
            context['connector'] = instance_connector._core_connector()
        except RuntimeError as e:
            return None, _no_rust_driver('the instance', e)
    ### Any other instance (`api:`, `valkey:`, a `@make_connector` type) is built by the native
    ### flow from its keys: the Rust clients for `api:` and `valkey:`, the worker for the rest.
    ### The native flow finds an `api:` / `valkey:` connector's client by its attributes: make the
    ### connector (re)build it for the current ones first (changed credentials, a forked child).
    if instance_type in ('api', 'valkey') and hasattr(instance_connector, '_rust_client'):
        try:
            instance_connector._rust_client()
        except Exception:
            pass
    ### A native plugin's connector type is resolved by the core's native registry from the
    ### config, never by a Python worker: it is not passed on.
    if not getattr(instance_connector, 'IS_NATIVE', False):
        context['attributes'][str(instance_connector)] = _connector_attributes(instance_connector)

    ### The source: connectors this process already holds are shared with the native flow
    ### (a SQL source keeps its pool); every other source is built by keys, from the
    ### config registry or a worker.
    connector_keys = str(self.connector_keys)
    if ':' in connector_keys and connector_keys != str(instance_connector):
        source_type, source_label = connector_keys.split(':', maxsplit=1)
        held = mrsm.connectors.connectors.get(source_type, {}).get(source_label, None)
        if (
            held is not None
            and source_type != 'plugin'
            and not getattr(held, 'IS_NATIVE', False)
        ):
            if source_type == 'sql':
                try:
                    context['connectors'][connector_keys] = held._core_connector()
                except RuntimeError as e:
                    return None, _no_rust_driver('the source', e)
            context['attributes'][connector_keys] = _connector_attributes(held)
    return context, ''


def _concat_chunks(chunks: List[Any]) -> Any:
    """
    One input from the chunks of a generator (for `replace=True`, which writes its window in one
    transaction): lists of documents are joined, pandas and Polars frames concatenated.
    """
    if not chunks:
        return []
    if all(isinstance(chunk, list) for chunk in chunks):
        return [doc for chunk in chunks for doc in chunk]
    module = type(chunks[0]).__module__.split('.', maxsplit=1)[0]
    if module in ('pandas', 'geopandas'):
        pd = mrsm.attempt_import('pandas')
        return pd.concat(chunks, ignore_index=True)
    if module == 'polars':
        pl = mrsm.attempt_import('polars')
        return pl.concat(chunks, how='diagonal_relaxed')
    if len(chunks) == 1:
        return chunks[0]
    raise TypeError(
        "Cannot replace a window with chunks of "
        f"'{type(chunks[0]).__module__}.{type(chunks[0]).__qualname__}': "
        "pass lists of documents, pandas or Polars DataFrames, or one chunk."
    )


def _sync_generator_native(
    self,
    df: Any,
    call: Callable[..., SyncResult],
    workers: Optional[int] = None,
    debug: bool = False,
) -> SyncResult:
    """
    The chunk-generator branch of v4's `_sync`: the first chunk is synced alone, the others get
    three attempts each, and the messages are sorted and combined. Every chunk is one native sync.
    """
    from meerschaum.utils.dataframe import df_is_chunk_generator
    from meerschaum.utils.debug import dprint

    dt_col = self.columns.get('datetime', None)
    num_workers = max(int(workers or 1), 1)
    if debug:
        dprint(f"Received {type(df)}. Attempting to sync first chunk...")

    df = iter(df)
    try:
        chunk = next(df)
    except StopIteration:
        return SyncResult(True, "Received an empty generator; nothing to do.")

    first = call(chunk)
    chunk_success, chunk_msg = first.success, first.message
    chunk_msg = '\n' + self._get_chunk_label(chunk, dt_col) + '\n' + chunk_msg
    if not chunk_success:
        return SyncResult(
            chunk_success,
            f"Unable to sync initial chunk for {self}:\n{chunk_msg}",
        )
    if debug:
        dprint("Successfully synced the first chunk, attemping the rest...")

    totals = [first]

    def _process_chunk(_chunk):
        _chunk_attempts = 0
        _max_chunk_attempts = 3
        _result = None
        while _chunk_attempts < _max_chunk_attempts:
            try:
                _result = call(_chunk)
                _chunk_success, _chunk_msg = _result.success, _result.message
            except Exception as e:
                _result = None
                _chunk_success, _chunk_msg = False, str(e)
            if _chunk_success:
                break
            _chunk_attempts += 1
            _sleep_seconds = _chunk_attempts ** 2
            warn(
                (
                    f"Failed to sync chunk to {self} "
                    + f"(attempt {_chunk_attempts} / {_max_chunk_attempts}).\n"
                    + f"Sleeping for {_sleep_seconds} second"
                    + ('s' if _sleep_seconds != 1 else '')
                    + f":\n{_chunk_msg}"
                ),
                stack=False,
            )
            time.sleep(_sleep_seconds)

        num_rows_str = (
            f"{num_rows:,} rows"
            if (num_rows := len(_chunk)) != 1
            else f"{num_rows} row"
        )
        _chunk_msg = (
            (
                "Synced"
                if _chunk_success
                else "Failed to sync"
            ) + f" a chunk ({num_rows_str}) to {self}:\n"
            + self._get_chunk_label(_chunk, dt_col)
            + '\n'
            + _chunk_msg
        )
        mrsm.pprint((_chunk_success, _chunk_msg), calm=True)
        if _result is not None:
            totals.append(_result)
        return _chunk_success, _chunk_msg

    if not df_is_chunk_generator(chunk) and num_workers != 1:
        from multiprocessing.pool import ThreadPool
        with ThreadPool(num_workers) as pool:
            rest = list(pool.imap(_process_chunk, df))
    else:
        rest = list(_process_chunk(_child_chunks) for _child_chunks in df)

    results = sorted([(chunk_success, chunk_msg)] + rest)
    chunk_messages = [chunk_msg for _, chunk_msg in results]
    success_bools = [chunk_success for chunk_success, _ in results]
    num_successes = len([chunk_success for chunk_success, _ in results if chunk_success])
    num_failures = len([chunk_success for chunk_success, _ in results if not chunk_success])
    success = all(success_bools)
    msg = (
        'Synced '
        + f'{len(chunk_messages):,} chunk'
        + ('s' if len(chunk_messages) != 1 else '')
        + f' to {self}\n({num_successes} succeeded, {num_failures} failed):\n\n'
        + '\n\n'.join(chunk_messages).lstrip().rstrip()
    ).lstrip().rstrip()

    def _sum(name: str) -> Optional[int]:
        values = [getattr(r, name) for r in totals if getattr(r, name) is not None]
        return sum(values) if values else None

    return SyncResult(
        success,
        msg,
        inserted=_sum('inserted'),
        updated=_sum('updated'),
        upserted=_sum('upserted'),
        deleted=_sum('deleted'),
        changed_intervals=_union_intervals(totals),
        begin=first.begin,
        end=totals[-1].end,
    )


def _union_intervals(results: List[SyncResult]) -> List[Tuple[Any, Any]]:
    """
    The distinct changed intervals of several sync results, in order of first appearance.
    """
    seen = []
    for result in results:
        for interval in (result.changed_intervals or []):
            if interval not in seen:
                seen.append(interval)
    return seen
