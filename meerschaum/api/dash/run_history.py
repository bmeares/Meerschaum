"""Prepare engine history for display, preserving registry provenance and reconciling stopped jobs."""

from __future__ import annotations

from datetime import timezone

import meerschaum as mrsm
from meerschaum.api.dash import instances, timestamps
from meerschaum.utils.typing import Any, Dict


class _HistoryRun(dict):
    """A request-local result whose provenance is never part of its JSON representation."""


def _public_history_value(value: Any) -> Any:
    """Remove storage-only snapshot proofs after access decisions, retaining original refs."""
    if isinstance(value, dict):
        out = _HistoryRun() if isinstance(value, _HistoryRun) else {}
        for key, item in value.items():
            if key == 'selection' and isinstance(item, str) and 'registration_registry' in item:
                import json
                try:
                    item = json.dumps(_public_history_value(json.loads(item)))
                except ValueError:
                    pass
            elif key == 'pipeline_definitions' and isinstance(item, list):
                item = [
                    {name: field for name, field in snapshot.items() if name != 'registration_registry'}
                    if isinstance(snapshot, dict) else snapshot
                    for snapshot in item
                ]
            out[key] = _public_history_value(item)
        if isinstance(out, _HistoryRun):
            out._snapshot_registries = getattr(value, '_snapshot_registries', frozenset())
        return out
    if isinstance(value, list):
        return [_public_history_value(item) for item in value]
    return value


def _public_history_run(run: Dict[str, Any]) -> Dict[str, Any]:
    """Keep already-validated registry provenance only for immediate host-side attribution."""
    import json
    selection = (run.get('run') or {}).get('selection')
    if isinstance(selection, str):
        try:
            selection = json.loads(selection)
        except ValueError:
            selection = None
    registries = set()
    if isinstance(selection, dict):
        snapshots = selection.get('pipeline_definitions')
        for snapshot in snapshots if isinstance(snapshots, list) else []:
            if not isinstance(snapshot, dict):
                continue
            values = tuple(snapshot.get(key) for key in ('name', 'id', 'registration_registry'))
            if all(isinstance(value, str) and value for value in values):
                registries.add(values)
    public = _public_history_value(run)
    if not registries:
        return dict(public)
    out = _HistoryRun(public)
    out._snapshot_registries = frozenset(registries)
    return out


def _api_pipeline_registry(instance: Any) -> Dict[str, Dict[str, Any]]:
    """One fresh canonical metadata snapshot, before the API client's public rebinding."""
    import json
    conn = mrsm.get_connector(instance) if isinstance(instance, str) else instance
    query = {'as_dict': True}
    if conn.instance_keys:
        query['instance_keys'] = conn.instance_keys
    response = conn.get('/pipelines/keys', params=query)
    body = response.json()
    if not response.ok or not isinstance(body, dict) or body.get('success') is not True:
        return {}
    records = body.get('keys')
    records = records.values() if isinstance(records, dict) else records
    if not isinstance(records, (list, tuple)):
        records = list(records) if records is not None else []
    out = {}
    for record in records:
        if not isinstance(record, (list, tuple)) or len(record) < 4 or list(record[:2]) != ['mrsm', 'pipeline']:
            continue
        parameters = record[3]
        if isinstance(parameters, str):
            try:
                parameters = json.loads(parameters)
            except ValueError:
                continue
        if (record[2] and isinstance(parameters, dict)
            and isinstance(parameters.get('pipeline'), dict)):
            out[str(record[2])] = parameters
    return out


def stopped_execution_times(instance):
    """Correlate unfinished engine records with stopped local execution workers.

    A killed worker cannot persist run_finished. Its retained Job identity provides the
    actual stop time, including after a page reload. Never infer completion from a missing Job.
    """
    from meerschaum.jobs import get_jobs
    ended = {}
    for job in get_jobs(executor_keys='local', include_hidden=True, combine_local_and_systemd=False).values():
        try:
            metadata = job.daemon.properties.get('mrsm_execution') or {}
            run_id = metadata.get('run_id')
            args = job.sysargs
            registry = args[args.index('-i') + 1] if '-i' in args else str(instances.get_instance())
            if run_id and registry == str(instance) and job.status == 'stopped' and job.ended:
                finished = job.ended
                ended[run_id] = finished.replace(tzinfo=finished.tzinfo or timezone.utc).isoformat()
        except Exception:
            continue
    return ended


def reconcile_stopped_run(summary, ended):
    """Use a known worker termination time without changing successful or failed runs."""
    if summary.get('status') != 'running' or not ended:
        return False
    summary['status'] = 'stopped'
    summary['run']['finished'] = ended
    start, finish = timestamps.parse_timestamp(summary['run'].get('started')), timestamps.parse_timestamp(ended)
    if start and finish:
        start = start.replace(tzinfo=start.tzinfo or timezone.utc)
        finish = finish.replace(tzinfo=finish.tzinfo or timezone.utc)
        summary['duration_seconds'] = max(0, (finish-start).total_seconds())
    return True
