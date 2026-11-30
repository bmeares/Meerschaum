#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Atomically rename a Pipe's keys (and optionally its physical target table) on the same Instance.
"""

from __future__ import annotations

from meerschaum.utils.typing import Any, Dict, Optional, SuccessTuple, Union


def _format_rename_message(report: Dict[str, Any]) -> str:
    """Format a concise human-readable summary including preview details and remaining references."""
    parts = []
    base = str(report.get('message') or '').strip()
    if base:
        parts.append(base)
    if report.get('dry_run') and report.get('success'):
        old_ref = report.get('old_ref') or ''
        new_ref = report.get('new_ref') or ''
        old_target = report.get('old_target') or ''
        new_target = report.get('new_target') or ''
        if old_ref and new_ref:
            parts.append(f"Preview: {old_ref} -> {new_ref}")
        if old_target and new_target and old_target != new_target:
            parts.append(f"Target: {old_target} -> {new_target}")
        ddl = report.get('ddl') or []
        if ddl:
            parts.append("DDL: " + "; ".join(str(stmt) for stmt in ddl))
    refs = report.get('references') or []
    if refs:
        formatted = ", ".join(
            f"[{r.get('kind', 'ref')}] {r.get('reference', '')}"
            for r in refs
        )
        parts.append(f"Remaining references: {formatted}")
    return "\n".join(parts)


def _refusal_report(
    pipe: Any,
    message: str,
    dry_run: bool,
    new_ck: str,
    new_mk: str,
    new_lk: Optional[str],
    target: Optional[str],
) -> Dict[str, Any]:
    old_target = getattr(pipe, 'target', '') or ''
    return {
        'success': False,
        'message': message,
        'dry_run': bool(dry_run),
        'pipe_id': None,
        'old_ref': f"{pipe.instance_keys}|{pipe.connector_keys}|{pipe.metric_key}|{pipe.location_key}",
        'new_ref': f"{pipe.instance_keys}|{new_ck}|{new_mk}|{new_lk}",
        'old_target': old_target,
        'new_target': target if target is not None else old_target,
        'ddl': [],
        'state_tables': [],
        'references': [],
    }


def rename(
    self,
    connector_keys: Optional[str] = None,
    metric_key: Optional[str] = None,
    location_key: Optional[str] = None,
    target: Optional[str] = None,
    instance_keys: Optional[Union[str, Any]] = None,
    dry_run: bool = False,
    return_report: bool = False,
    clear_location: bool = False,
    debug: bool = False,
) -> Union[SuccessTuple, Dict[str, Any]]:
    """
    Atomically rename this Pipe's keys and optionally its physical target table
    on the same Instance, preserving `pipe_id`, stored rows, and operational
    Syncing Engine state.

    Parameters
    ----------
    connector_keys: Optional[str], default None
        Replacement connector keys (`None` keeps the current value).

    metric_key: Optional[str], default None
        Replacement metric key (`None` keeps the current value).

    location_key: Optional[str], default None
        Replacement location key. `None` keeps the current location key
        (unless `clear_location=True`); `""` or `"None"` clears the location key
        to `None`.

    target: Optional[str], default None
        Replacement physical target table name. When `None`, the current target
        table is kept (and pinned in `parameters['target']` if previously unset).

    instance_keys: Optional[Union[str, Any]], default None
        Must be `None` or equal to `self.instance_keys`; cross-instance migration
        is refused.

    dry_run: bool, default False
        If `True`, validate preconditions and preview DDL, state-table row counts,
        and remaining references without writing anything.

    return_report: bool, default False
        If `True`, return the structured `RenamePipeReport` dictionary instead of
        a `SuccessTuple`.

    clear_location: bool, default False
        If `True`, clear `location_key` to `None` explicitly.

    debug: bool, default False
        Verbosity toggle.

    Returns
    -------
    A `SuccessTuple` by default, or the structured report `dict` when `return_report=True`.
    """
    from meerschaum import _core
    from meerschaum.connectors import get_connector_plugin
    from meerschaum.utils.debug import dprint
    from meerschaum.utils.venv import Venv
    from ._live_parameters import Attrs, new_raw_root

    new_ck = str(connector_keys) if connector_keys is not None else self.connector_keys
    new_mk = str(metric_key) if metric_key is not None else self.metric_key

    effective_clear_location = bool(clear_location)
    if effective_clear_location:
        if location_key is not None and str(location_key) not in ('', 'None', '[None]', 'null'):
            msg = "Cannot pass both a non-empty `location_key` and `clear_location=True`."
            if return_report:
                return _refusal_report(self, msg, dry_run, new_ck, new_mk, None, target)
            return False, msg
        new_lk: Optional[str] = None
    elif location_key is None:
        new_lk = self.location_key
    elif str(location_key) in ('', 'None', '[None]', 'null'):
        effective_clear_location = True
        new_lk = None
    else:
        new_lk = str(location_key)

    if instance_keys is not None and str(instance_keys) != str(self.instance_keys):
        msg = (
            f"Cannot rename {self} across instances "
            f"('{self.instance_keys}' -> '{instance_keys}'): "
            "pipe rename is supported within the same instance only."
        )
        if return_report:
            return _refusal_report(self, msg, dry_run, new_ck, new_mk, new_lk, target)
        return False, msg

    conn = self.instance_connector
    if conn is None or not hasattr(conn, 'rename_pipe'):
        msg = (
            f"Instance connector '{self.instance_keys}' does not support atomic pipe rename."
        )
        if return_report:
            return _refusal_report(self, msg, dry_run, new_ck, new_mk, new_lk, target)
        return False, msg

    try:
        with Venv(get_connector_plugin(conn)):
            report = conn.rename_pipe(
                self,
                connector_keys=connector_keys,
                metric_key=metric_key,
                location_key=None if effective_clear_location else location_key,
                clear_location=effective_clear_location,
                target=target,
                dry_run=dry_run,
                debug=debug,
            )
    except (NotImplementedError, AttributeError) as exc:
        msg = str(exc) or f"Instance connector '{self.instance_keys}' does not support atomic pipe rename."
        if return_report:
            return _refusal_report(self, msg, dry_run, new_ck, new_mk, new_lk, target)
        return False, msg

    if not isinstance(report, dict):
        msg = f"Received an unexpected rename result from '{conn}': {report}"
        if return_report:
            return _refusal_report(self, msg, dry_run, new_ck, new_mk, new_lk, target)
        return False, msg

    if report.get('success') and not dry_run:
        # Invalidate caches under the OLD keys before mutating `self` in place.
        self._invalidate_cache(hard=True, debug=debug)
        self._clear_cache_key('_id', debug=debug)

        self._connector_keys = new_ck
        self._connector_key = new_ck
        self._metric_key = new_mk
        self._location_key = new_lk

        self._core_pipe = _core.Pipe(
            new_ck,
            new_mk,
            new_lk,
            self._instance_keys,
            None,
        )
        self._raw_root = new_raw_root(self._core_pipe)
        self._attributes = Attrs(
            self,
            {
                'connector_keys': new_ck,
                'metric_key': new_mk,
                'location_key': new_lk,
                'parameters': {},
            },
            self._raw_root,
        )

        for stale_key in (
            '_connector',
            '_target',
            '_id',
            '_attributes_sync_time',
            '_attributes_instance_registration',
            '_resolved_parameters_raw',
            '_resolved_parameters',
            '_resolved_parameters_symlinks',
            '_resolved_parameters_ts',
            '_cross_pipe_template',
        ):
            self.__dict__.pop(stale_key, None)

        # Pull fresh attributes/parameters from the instance so pinned/updated target is live.
        try:
            with Venv(get_connector_plugin(conn)):
                fresh_attrs = conn.get_pipe_attributes(self)
            if isinstance(fresh_attrs, dict):
                fresh_params = fresh_attrs.get('parameters')
                if isinstance(fresh_params, dict):
                    self._attributes['parameters'] = fresh_params
                if fresh_attrs.get('pipe_id') is not None:
                    self._attributes['pipe_id'] = fresh_attrs['pipe_id']
        except (RuntimeError, OSError, ValueError, KeyError, AttributeError) as exc:
            if debug:
                dprint(f"Failed to refresh attributes after rename for {self}: {exc}")

        self._invalidate_cache(hard=True, debug=debug)

    if return_report:
        return report

    return bool(report.get('success')), _format_rename_message(report)
