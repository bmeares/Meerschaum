"""Pipeline methods for saving, managing, analyzing and scheduling a registered selection."""

from __future__ import annotations

import meerschaum as mrsm
from meerschaum.utils.typing import Any, Dict, List, Optional, SuccessTuple, Union
from ._engine import get_depth
from ._selection import _registry_of


def _members_to_save(self) -> List[Any]:
    """The members a saved definition stores: the members, or the pipes the filters match."""
    if self._targets:
        return list(self._targets)
    if not self._filters:
        return []
    return [
        pipe
        for pipe in mrsm.get_pipes(
            connector_keys=self._filters.get('connector_keys', None),
            metric_keys=self._filters.get('metric_keys', None),
            location_keys=self._filters.get('location_keys', None),
            tags=self._filters.get('tags', None),
            instance=self.instance,
            as_list=True,
        )
        if str(pipe.connector_keys) != 'mrsm'
    ]


def _settings_to_carry(self, with_defaults: bool = True) -> Dict[str, Any]:
    """The description, defaults and layout a new saved definition starts from."""
    definition = self.definition
    if definition is not None:
        return {
            'description': definition.get('description', None),
            'defaults': definition.get('defaults', None) if with_defaults else None,
            'layout': definition.get('layout', None),
        }
    if self._definitions and with_defaults:
        try:
            return {'defaults': self._execution_defaults({})}
        except ValueError as e:
            raise ValueError(f"{e} (pass `defaults={{...}}` to `save()`)") from None
    return {}


def save(
    self,
    name: Optional[str] = None,
    overwrite: bool = False,
    description: Optional[str] = None,
    defaults: Optional[Dict[str, Any]] = None,
) -> SuccessTuple:
    """
    Save this selection's members, traversal and execution mode under `name`
    (default: `self.name`). Saving never changes the members' tags or registrations.

    Parameters
    ----------
    name: Optional[str], default None
        The name to save under (letters, numbers, dots, underscores and hyphens).

    overwrite: bool, default False
        A different Pipeline already saved under `name` is only replaced with
        `overwrite=True` (its description, defaults and layout are kept unless passed).
        A Pipeline loaded from `name` saves its changes without it, unless someone else
        saved a newer revision since it was loaded (load it again). Saving the same
        members, traversal and execution mode again is a no-op success.

    description: Optional[str], default None
        Set the saved description.

    defaults: Optional[Dict[str, Any]], default None
        Set the saved execution defaults (`begin`, `end`, `workers`, `retries`,
        `min_seconds`, `chunksize`, `check_existing`, `enforce_dtypes`, `force`, `params`,
        `yes`), used by every run of the saved Pipeline unless a run passes its own.

    Returns
    -------
    A `SuccessTuple`. On success, `self.name` and `self.definition` are the saved ones.
    """
    from meerschaum.core.Pipeline._saved import (
        _read, _refs, registration, save_pipeline, validate_name,
    )
    name = name or self.name
    if not name:
        return False, "Name the Pipeline to save it, e.g. `pipeline.save('daily')`."
    try:
        validate_name(name)
    except ValueError as e:
        return False, f"Cannot save Pipeline {name!r}: {e}"

    registry = self.instance
    try:
        members = self._members_to_save()
        graph = True if self._graph is None and not self._definitions else self.graph
        registration_pipe = registration(name, registry)
        registry_keys = registration_pipe.instance_keys
        exists = registration_pipe.get_id() is not None
        source = self.definition
        editing = (
            exists
            and source is not None
            and source.get('name', None) == name
            and str(source.get('registry', None)) == str(registry_keys)
        )
        expected_revision = None
        if exists and not overwrite:
            ### Saving what is already saved is a no-op (no new revision for other editors
            ### to trip over). Otherwise a Pipeline loaded from `name` saves its changes
            ### against the revision it loaded, and replacing a different one needs
            ### `overwrite`.
            current = _read(name, registry)
            same_selection = (
                sorted(current.get('targets', None) or []) == _refs(members, registry_keys)
                and get_depth(current.get('parents', None)) == self.parents
                and get_depth(current.get('children', None)) == self.children
                and current.get('graph', True) == graph
            )
            unchanged = (
                (description is None or description == current.get('description', ''))
                and (defaults is None or defaults == current.get('defaults', {}))
            )
            if same_selection and unchanged:
                self._bind([current])
                self.name = name
                return True, (
                    f"Pipeline '{name}' is already saved on '{registry_keys}' "
                    "with these members."
                )
            if not editing and not same_selection:
                return False, (
                    f"A different Pipeline '{name}' is already saved on '{registry_keys}'. "
                    f"Load it with `mrsm.Pipeline({name!r})` to change it, or pass "
                    "`overwrite=True` to replace it."
                )
            expected_revision = source['revision'] if editing else current['revision']

        if exists:
            definition = save_pipeline(
                name, members, registry, self.parents, self.children,
                expected_revision=expected_revision,
                description=description,
                defaults=defaults,
                graph=graph,
            )
        else:
            carried = self._settings_to_carry(with_defaults=(defaults is None))
            definition = save_pipeline(
                name, members, registry, self.parents, self.children,
                description=(description if description is not None else carried.get('description', None)),
                defaults=(defaults if defaults is not None else carried.get('defaults', None)),
                layout=carried.get('layout', None),
                create=True,
                graph=graph,
            )
    except Exception as e:
        return False, f"Failed to save Pipeline '{name}' on '{registry}': {e}"

    self._bind([definition])
    self.name = name
    num_members = len(definition.get('targets', None) or [])
    try:
        num_unregistered = len(self._unregistered())
    except Exception:
        num_unregistered = 0
    note = (
        f" {num_unregistered} of them {'is' if num_unregistered == 1 else 'are'} not "
        "registered yet: `sync()` registers them."
        if num_unregistered
        else ''
    )
    return True, (
        f"Saved Pipeline '{name}' on '{definition['registry']}' "
        f"({num_members} member{'s' if num_members != 1 else ''}, "
        f"revision {definition['revision']}).{note}"
    )


def exists(self) -> bool:
    """Whether a Pipeline is saved under this Pipeline's `name` on its instance."""
    if not self.name:
        return False
    from meerschaum.core.Pipeline._saved import registration
    try:
        return registration(self.name, self.instance).get_id() is not None
    except ValueError:
        return False


def delete(self) -> SuccessTuple:
    """
    Delete the saved Pipeline (its definition and the membership tags it owns).
    The member pipes and their data are kept, and this object stays usable as an unsaved
    selection. Scheduled jobs that sync the Pipeline must be removed first.
    """
    from meerschaum.core.Pipeline._saved import delete_pipeline
    if not self.name:
        return False, "This Pipeline has no name, so it is not saved."
    try:
        success, message = delete_pipeline(self.name, self.instance)
    except Exception as e:
        return False, f"Failed to delete Pipeline '{self.name}': {e}"
    if not success:
        return success, message
    self._bind([])
    return True, (
        f"Deleted Pipeline '{self.name}' from '{self.instance}' "
        "(its member pipes and their data are kept)."
    )


def rename(self, new_name: str) -> SuccessTuple:
    """
    Rename the saved Pipeline (its identity and run history are kept).
    Scheduled jobs that sync the Pipeline must be removed first.
    """
    from meerschaum.core.Pipeline._saved import rename_pipeline
    if not self.exists():
        return False, f"Pipeline '{self.name}' is not saved on '{self.instance}'."
    definition = self.definition
    expected_revision = (
        definition['revision']
        if definition is not None and definition.get('name', None) == self.name
        else None
    )
    old_name = self.name
    try:
        renamed = rename_pipeline(
            old_name, new_name, self.instance, expected_revision=expected_revision,
        )
    except Exception as e:
        return False, f"Failed to rename Pipeline '{old_name}': {e}"
    self._bind([renamed])
    self.name = new_name
    if old_name == new_name:
        return True, f"Pipeline '{old_name}' already has that name."
    return True, f"Renamed Pipeline '{old_name}' to '{new_name}' on '{self.instance}'."


def copy(self, new_name: str, instance: Union[str, Any, None] = None) -> SuccessTuple:
    """
    Save a copy of this Pipeline as `new_name`, on `instance` (default: this Pipeline's
    instance). The copy has the same members (which keep their own instances), traversal,
    description and defaults, and a new identity; this object is unchanged.
    """
    from meerschaum.core.Pipeline._saved import save_pipeline, validate_name
    try:
        validate_name(new_name)
    except ValueError as e:
        return False, f"Cannot copy to {new_name!r}: {e}"
    registry = _registry_of(instance) if instance is not None else self.instance
    try:
        carried = self._settings_to_carry()
        definition = save_pipeline(
            new_name, self._members_to_save(), registry, self.parents, self.children,
            description=carried.get('description', None),
            defaults=carried.get('defaults', None),
            layout=carried.get('layout', None),
            create=True,
        )
    except Exception as e:
        return False, f"Failed to copy to Pipeline '{new_name}' on '{registry}': {e}"
    source = f"Pipeline '{self.name}'" if self.name else 'this selection'
    return True, f"Copied {source} to Pipeline '{new_name}' on '{definition['registry']}'."


def analyze(self) -> Dict[str, Any]:
    """
    Resolve the saved Pipeline's members and traversal and preview the membership tags
    (`pipeline-NAME`) it would add or remove, without changing anything (like
    `mrsm analyze pipelines NAME`). Apply the proposal with `apply_analysis()`.

    Returns
    -------
    The proposal: `resolved` (each pipe and why it is included), `changes` (tag edits),
    `shared` (pipes other Pipelines also use), `errors` and a `fingerprint`.
    """
    from meerschaum.core.Pipeline._saved import analyze_pipeline
    if not self.name:
        raise ValueError("Save the Pipeline before analyzing it, e.g. `pipeline.save('daily')`.")
    return analyze_pipeline(self.name, self.instance)


def apply_analysis(self, proposal: Optional[Dict[str, Any]] = None) -> SuccessTuple:
    """
    Apply the membership tag changes of a proposal from `analyze()` (without one, analyze
    now and apply that, like `mrsm analyze pipelines NAME --yes`). A proposal whose inputs
    changed since it was made is refused: analyze again and review the new one.
    """
    from meerschaum.core.Pipeline._saved import _read, apply_pipeline_analysis
    if not self.name:
        return False, "This Pipeline has no name, so it is not saved."
    try:
        proposal = proposal if proposal is not None else self.analyze()
        result = apply_pipeline_analysis(proposal, self.instance)
    except Exception as e:
        return False, f"Failed to apply the analysis of Pipeline '{self.name}': {e}"
    message = result.get('message', '')
    failures = [row for row in result.get('results', None) or [] if not row.get('success', True)]
    if failures:
        message += ''.join(f"\n{row['pipe_ref']}: {row['message']}" for row in failures)
    try:
        self._bind([_read(self.name, self.instance)])
    except Exception:
        pass
    return bool(result.get('success', False)), message


def schedule(
    self,
    schedule: str,
    name: Optional[str] = None,
    workers: Optional[int] = None,
    retries: int = 0,
    force: bool = False,
    executor_keys: Optional[str] = None,
    start: bool = True,
) -> 'mrsm.Job':
    """
    Create (and start) a background job that syncs the saved Pipeline on a schedule,
    like Manage → Schedule on the console's Pipelines page.

    Parameters
    ----------
    schedule: str
        When to run, e.g. `'every 10 minutes'` or `'daily starting 00:30'`.

    name: Optional[str], default None
        The job's name (default `pipeline-NAME`).

    workers: Optional[int], default None
        Run up to this many pipes at once (`--workers`).

    retries: int, default 0
        Retry a failed pipe this many times (`--retries`).

    force: bool, default False
        Confirm opted-in flushes without asking (`--force`).

    executor_keys: Optional[str], default None
        Where the job runs (`'local'`, `'systemd'` or an `api:` instance; default: as `Job`).

    start: bool, default True
        Start the job now (a job that is already running is left running).

    Returns
    -------
    The `mrsm.Job`. Raises `ValueError` for a Pipeline that is not saved, an invalid
    schedule, or a job of that name that runs a different command, and `RuntimeError` if
    the job does not start.
    """
    from meerschaum.utils.schedule import parse_schedule
    from meerschaum.core.Pipeline._saved import job_arguments
    if not self.exists():
        raise ValueError(
            "Save the Pipeline before scheduling it, e.g. `pipeline.save('daily')`."
        )
    sysargs = job_arguments(
        self.name, self.instance, schedule, workers=workers, retries=retries, force=force,
    )
    parse_schedule(str(schedule))
    job_name = name or f'pipeline-{self.name}'
    job = mrsm.Job(job_name, executor_keys=executor_keys)
    if job.exists():
        if list(job.sysargs) != sysargs:
            raise ValueError(
                f"A job named '{job_name}' already exists with a different command "
                f"({' '.join(job.sysargs)}). Pass `name=` for a new job, or delete that "
                "one first."
            )
    else:
        job = mrsm.Job(job_name, sysargs, executor_keys=executor_keys)
    if start and not job.is_running():
        success, message = job.start()
        if not success:
            raise RuntimeError(f"Job '{job_name}' did not start: {message}")
    return job
