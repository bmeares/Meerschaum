"""Resolve Pipeline names, member references, instances and shared selection settings."""

from __future__ import annotations

import meerschaum as mrsm
from meerschaum.connectors.parse import parse_instance_keys
from meerschaum.utils.typing import Any, Dict, List, Optional, Tuple


def _pipe_from_ref(pipe_ref: str) -> mrsm.Pipe:
    """The `Pipe` a `pipe_ref` (`instance|connector|metric|location`) names."""
    instance_keys, connector_keys, metric_key, location_key = pipe_ref.split('|', 3)
    return mrsm.Pipe(
        connector_keys,
        metric_key,
        None if location_key == 'None' else location_key,
        instance=instance_keys,
    )


def _check_ref(pipe_ref: str) -> str:
    """Return `pipe_ref` if it has the four `|`-separated keys, else raise `ValueError`."""
    parts = pipe_ref.split('|', 3)
    if len(parts) != 4 or not all(parts[:3]):
        raise ValueError(
            f"Invalid pipe reference {pipe_ref!r}: expected "
            "'instance|connector_keys|metric_key|location_key' "
            "(e.g. 'sql:main|sql:main|weather|None')."
        )
    return pipe_ref


def _pipe_ref(pipe: mrsm.Pipe) -> str:
    return '|'.join((
        str(pipe.instance_keys),
        str(pipe.connector_keys),
        str(pipe.metric_key),
        str(pipe.location_key),
    ))


def _instance_of(pipes: List[mrsm.Pipe], instance: Optional[Any]) -> Any:
    if instance is not None:
        return parse_instance_keys(instance) if isinstance(instance, str) else instance
    if pipes:
        instances = {pipe.instance_keys for pipe in pipes}
        if len(instances) > 1:
            raise ValueError(
                "A Pipeline's member pipes must share one instance (the engine's home instance); "
                f"got {sorted(instances)}. Pass `instance=` to choose one."
            )
        return pipes[0].instance_connector
    return parse_instance_keys(None)


def _registry_of(instance: Optional[Any]) -> Any:
    """The instance connector that keeps saved Pipelines (default: the configured instance)."""
    if instance is None or isinstance(instance, str):
        return parse_instance_keys(instance)
    return instance


def _split_selection(pipes: Any) -> Tuple[List[str], List[Any]]:
    """
    Split the `pipes` argument of `Pipeline()` into saved Pipeline names and member pipes.

    A `str` without `|` is the name of a saved Pipeline and a `str` with `|` is a `pipe_ref`
    (`instance|connector|metric|location`); a `Pipe` or a `(connector_keys, metric_key[,
    location_key[, instance_keys]])` tuple is a member pipe; a list may mix them all; the nested
    dictionary `mrsm.get_pipes()` returns is its pipes.
    """
    if pipes is None:
        return [], []
    if isinstance(pipes, mrsm.Pipe):
        return [], [pipes]
    if isinstance(pipes, str):
        pipes = [pipes]
    elif (
        isinstance(pipes, tuple)
        and 2 <= len(pipes) <= 4
        and isinstance(pipes[0], str)
        and not any(isinstance(key, str) and '|' in key for key in pipes)
    ):
        ### A tuple of two to four keys is one pipe: `('sql:main', 'weather')`.
        return [], [pipes]
    elif isinstance(pipes, dict):
        from meerschaum.utils.pipes import flatten_pipes_dict
        pipes = flatten_pipes_dict(pipes)
    names, targets = [], []
    for item in pipes:
        if isinstance(item, mrsm.Pipe):
            targets.append(item)
        elif isinstance(item, str):
            if '|' in item:
                targets.append(_pipe_from_ref(_check_ref(item)))
            else:
                names.append(item)
        elif isinstance(item, (tuple, list)) and 2 <= len(item) <= 4:
            targets.append(tuple(item))
        else:
            raise TypeError(
                f"Invalid Pipeline member {item!r}: pass a Pipe, a "
                "(connector_keys, metric_key[, location_key]) tuple, a pipe reference "
                "('instance|connector|metric|location') or the name of a saved Pipeline."
            )
    return names, targets


def _read_definition(name: str, registry: Any) -> Dict[str, Any]:
    """Read the saved definition `name` from `registry`, or raise a `ValueError` that helps."""
    from meerschaum.core.Pipeline._saved import validate_name, _read, list_pipelines
    try:
        validate_name(name)
    except ValueError:
        raise ValueError(
            f"{name!r} is not the name of a saved Pipeline (names use letters, numbers, dots, "
            "underscores and hyphens). Pass member pipes as Pipe objects, "
            "(connector_keys, metric_key[, location_key]) tuples or "
            "'instance|connector|metric|location' references, "
            "or select them with tags= / connector_keys= / metric_keys= / location_keys=."
        ) from None
    try:
        return _read(name, registry)
    except ValueError:
        try:
            available = sorted(list_pipelines(registry))
        except Exception:
            available = []
        hint = (
            ' Saved Pipelines: ' + ', '.join(repr(other) for other in available[:20])
            + (', ...' if len(available) > 20 else '') + '.'
            if available
            else ' No Pipelines are saved there yet; save one with `Pipeline(...).save(name)`.'
        )
        raise ValueError(f"Pipeline {name!r} does not exist on '{registry}'.{hint}") from None


def _common(values: List[Any], what: str, names: List[str]) -> Any:
    """The one value every saved Pipeline of a combined selection shares, else raise."""
    distinct = []
    for value in values:
        if value not in distinct:
            distinct.append(value)
    if len(distinct) > 1:
        raise ValueError(
            f"The saved Pipelines {', '.join(repr(name) for name in names)} have different "
            f"`{what}` settings; pass `{what}=` to choose one for the combined selection."
        )
    return distinct[0] if distinct else None
