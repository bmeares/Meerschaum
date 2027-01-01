"""Translate native sync outcomes into SyncResult and update the pipe's cached state."""

from __future__ import annotations

from meerschaum.utils.typing import Any, Dict
from meerschaum.utils.warnings import warn


class SyncResult(tuple):
    """
    The result of `Pipe.sync()`: a `SuccessTuple` (`(success, message)`, so
    `success, msg = pipe.sync()` unpacks as ever) with the structured fields of the sync.

    The fields are `None` when the sync did not report them (a plugin's own `sync()`,
    the Python implementation, a failure before the data was written).

    Attributes
    ----------
    success: bool
        Whether the sync succeeded.

    message: str
        The message.

    inserted: Optional[int]
        Rows inserted.

    updated: Optional[int]
        Rows updated.

    upserted: Optional[int]
        Rows upserted.

    deleted: Optional[int]
        Rows deleted.

    changed_intervals: Optional[List[Tuple[Any, Any]]]
        The `(begin, end)` intervals of the datetime axis that changed: the epoch-aligned grid
        cells (one chunk interval wide) that hold the rows the sync handed to the instance,
        merged into runs. This is a superset of the rows that actually changed (rows that
        turned out to be unchanged duplicates are inside it too). An open end is `None`.

    duration: Optional[float]
        Seconds the sync took.

    begin: Union[datetime, int, None]
        The lower bound of the sync, if one was given.

    end: Union[datetime, int, None]
        The upper bound of the sync, if one was given.
    """

    _FIELDS = (
        'inserted', 'updated', 'upserted', 'deleted',
        'changed_intervals', 'duration', 'begin', 'end',
    )

    success: bool
    message: str

    def __new__(cls, success: bool, message: str = 'Success', **fields: Any):
        self = super().__new__(cls, (success, message))
        self.success = success
        self.message = message
        for name in cls._FIELDS:
            setattr(self, name, fields.pop(name, None))
        if fields:
            raise TypeError(f"Unexpected sync result fields: {', '.join(sorted(fields))}.")
        return self

    @classmethod
    def from_tuple(cls, result: Any) -> Any:
        """
        Return `result` as a `SyncResult` if it is a plain `(bool, str)` tuple,
        otherwise return it as it is (e.g. a `RunResult` or a plugin's own tuple).
        """
        if type(result) is not tuple or len(result) != 2:
            return result
        return cls(result[0], result[1])

    def to_dict(self) -> Dict[str, Any]:
        """
        Return the result's fields as a dictionary.
        """
        return {
            'success': self.success,
            'message': self.message,
            **{name: getattr(self, name) for name in self._FIELDS},
        }

    def __reduce__(self):
        return _rebuild_sync_result, (self.to_dict(),)


def _rebuild_sync_result(fields: Dict[str, Any]) -> SyncResult:
    return SyncResult(fields.pop('success'), fields.pop('message'), **fields)


### Caches of the table's layout the Python pipe drops after a sync (as `SQLConnector.sync_pipe`).
_NATIVE_SYNC_CACHE_KEYS = (
    '_exists',
    '_columns_types',
    '_columns_types_timestamp',
    '_columns_indices',
    '_columns_indices_timestamp',
)


def _adopt_synced_columns_types(self, debug: bool = False) -> None:
    """
    Keep the table layout the native sync ended with as the pipe's cached `get_columns_types()`
    (in memory only, as if it had just been read) instead of reflecting the table again on the
    next read. The sync reflects the layout before it writes and again after any DDL of its own;
    the instance hands it out once, and nothing when the sync created the table. Any failure
    leaves the cache empty (the next read reflects the table).
    """
    instance = self.instance_connector
    if getattr(instance, 'type', None) != 'sql':
        return
    try:
        columns_types = instance._rust_method('take_synced_columns_types')(self)
    except Exception:
        return
    if not columns_types:
        return
    from meerschaum.utils.dtypes import get_current_timestamp
    self._cache_value('_columns_types', dict(columns_types), memory_only=True, debug=debug)
    self._cache_value(
        '_columns_types_timestamp',
        get_current_timestamp('ms', as_int=True) / 1000,
        memory_only=True,
        debug=debug,
    )


def _native_pipe_result(
    self,
    out: Dict[str, Any],
    debug: bool = False,
) -> SyncResult:
    """
    Turn the dictionary `_core.sync_pipe` returned into the `SyncResult` of `Pipe.sync()`
    (and apply what the sync changed to this pipe).
    """
    for cache_key in _NATIVE_SYNC_CACHE_KEYS:
        self._clear_cache_key(cache_key, debug=debug)
    self._invalidate_cache(debug=debug)

    if out.get('success') is False and out['message'].startswith('Expecting columns for table'):
        ### PARITY: v4 raises (`utils/sql.py:2329`) when documents with no column at all
        ### (`[{}, {}]`) would create the table.
        raise ValueError(out['message'])

    if out.get('success') is False and out['message'].startswith('You are trying to merge on '):
        ### PARITY (H9): pandas' `merge` refuses a timezone-naive key column against a
        ### timezone-aware one in `filter_existing()` and v4 lets the `ValueError` escape.
        raise ValueError(out['message'])

    if 'invalid' in out:
        ### `Pipe.enforce_dtypes()` warns when the data cannot become a DataFrame
        ### and the instance then refuses the `None`.
        warn(f"Unable to cast incoming data as a DataFrame...:\n{out['invalid']}", stack=False)
        return SyncResult(False, f"DataFrame is None. Cannot sync {self}.")

    ### The sync changed some of the registered parameters (`autoincrement`, numeric and
    ### newly detected special `dtypes`): the engine persisted them, so patch the object.
    if out['parameters']:
        self.update_parameters(out['parameters'], persist=False, debug=debug)

    if out['success']:
        _adopt_synced_columns_types(self, debug=debug)

    message = out['message']
    if (
        debug
        and out['success']
        and message.endswith('.')
        and message.startswith(('Inserted ', 'Upserted '))
        and getattr(self.instance_connector, 'type', None) == 'sql'
    ):
        ### `SQLConnector.sync_pipe` names the table and the time under `debug`.
        from meerschaum.utils.sql import sql_item_name
        instance_connector = self.instance_connector
        table_name = sql_item_name(
            self.target,
            instance_connector.flavor,
            instance_connector.get_pipe_schema(self),
        )
        message = (
            message[:-1]
            + f"\non table {table_name}\n"
            + f"in {round(out['duration'] or 0.0, 2)} seconds."
        )

    return SyncResult(
        out['success'],
        message,
        inserted=out['inserted'],
        updated=out['updated'],
        upserted=out['upserted'],
        deleted=out['deleted'],
        changed_intervals=out['changed_intervals'],
        duration=out['duration'],
        begin=out['begin'],
        end=out['end'],
    )
