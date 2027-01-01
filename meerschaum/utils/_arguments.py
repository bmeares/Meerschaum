"""Adapt callables, filter arguments by signature and parse argument strings."""

from __future__ import annotations

from meerschaum.utils.typing import Any, Callable, Dict, List, Optional, Tuple


def add_method_to_class(
    func: Callable[[Any], Any],
    class_def: type,
    method_name: Optional[str] = None,
    keep_self: Optional[bool] = None,
) -> Callable[[Any], Any]:
    """
    Add function `func` to class `class_def`.

    Parameters
    ----------
    func: Callable[[Any], Any]
        Function to be added as a method of the class

    class_def: Class
        Class to be modified.

    method_name: Optional[str], default None
        New name of the method. None will use func.__name__ (default).

    Returns
    -------
    The modified function object.

    """
    from functools import wraps

    is_class = isinstance(class_def, type)

    @wraps(func)
    def wrapper(self, *args, **kw):
        return func(*args, **kw)

    if method_name is None:
        method_name = func.__name__

    setattr(class_def, method_name, (
            wrapper if ((is_class and keep_self is None) or keep_self is False) else func
        )
    )

    return func


def filter_arguments(
    func: Callable[[Any], Any],
    *args: Any,
    **kwargs: Any
) -> Tuple[Tuple[Any], Dict[str, Any]]:
    """
    Filter out unsupported positional and keyword arguments.

    Parameters
    ----------
    func: Callable[[Any], Any]
        The function to inspect.

    *args: Any
        Positional arguments to filter and pass to `func`.

    **kwargs
        Keyword arguments to filter and pass to `func`.

    Returns
    -------
    The `args` and `kwargs` accepted by `func`.
    """
    args = filter_positionals(func, *args)
    kwargs = filter_keywords(func, **kwargs)
    return args, kwargs


def filter_keywords(
    func: Callable[[Any], Any],
    **kw: Any
) -> Dict[str, Any]:
    """
    Filter out unsupported keyword arguments.

    Parameters
    ----------
    func: Callable[[Any], Any]
        The function to inspect.

    **kw: Any
        The arguments to be filtered and passed into `func`.

    Returns
    -------
    A dictionary of keyword arguments accepted by `func`.

    Examples
    --------
    ```python
    >>> def foo(a=1, b=2):
    ...     return a * b
    >>> filter_keywords(foo, a=2, b=4, c=6)
    {'a': 2, 'b': 4}
    >>> foo(**filter_keywords(foo, **{'a': 2, 'b': 4, 'c': 6}))
    8
    ```

    """
    import inspect
    func_params = inspect.signature(func).parameters
    ### If the function has a **kw method, skip filtering.
    for param, _type in func_params.items():
        if '**' in str(_type):
            return kw
    return {k: v for k, v in kw.items() if k in func_params}


def filter_positionals(
    func: Callable[[Any], Any],
    *args: Any
) -> Tuple[Any]:
    """
    Filter out unsupported positional arguments.

    Parameters
    ----------
    func: Callable[[Any], Any]
        The function to inspect.

    *args: Any
        The arguments to be filtered and passed into `func`.
        NOTE: If the function signature expects more arguments than provided,
        the missing slots will be filled with `None`.

    Returns
    -------
    A tuple of positional arguments accepted by `func`.

    Examples
    --------
    ```python
    >>> def foo(a, b):
    ...     return a * b
    >>> filter_positionals(foo, 2, 4, 6)
    (2, 4)
    >>> foo(*filter_positionals(foo, 2, 4, 6))
    8
    ```

    """
    import inspect
    from meerschaum.utils.warnings import warn
    func_params = inspect.signature(func).parameters
    acceptable_args: List[Any] = []

    def _warn_invalids(_num_invalid):
        if _num_invalid > 0:
            warn(
                "Too few arguments were provided. "
                + f"{_num_invalid} argument"
                + ('s have ' if _num_invalid != 1 else " has ")
                + " been filled with `None`.",
            )

    num_invalid: int = 0
    for i, (param, val) in enumerate(func_params.items()):
        if '=' in str(val) or '*' in str(val):
            _warn_invalids(num_invalid)
            return tuple(acceptable_args)

        try:
            acceptable_args.append(args[i])
        except IndexError:
            acceptable_args.append(None)
            num_invalid += 1

    _warn_invalids(num_invalid)
    return tuple(acceptable_args)


def async_wrap(func):
    """
    Run a synchronous function as async.
    https://dev.to/0xbf/turn-sync-function-to-async-python-tips-58nn
    """
    import asyncio
    from functools import wraps, partial

    @wraps(func)
    async def run(*args, loop=None, executor=None, **kwargs):
        if loop is None:
            loop = asyncio.get_event_loop()
        pfunc = partial(func, *args, **kwargs)
        return await loop.run_in_executor(executor, pfunc)
    return run


def parse_arguments_str(args_str: str) -> Tuple[Tuple[Any], Dict[str, Any]]:
    """
    Parse a string containing the text to be passed into a function
    and return a tuple of args, kwargs.

    Parameters
    ----------
    args_str: str
        The contents of the function parameter (as a string).

    Returns
    -------
    A tuple of args (tuple) and kwargs (dict[str, Any]).

    Examples
    --------
    >>> parse_arguments_str('123, 456, foo=789, bar="baz"')
    (123, 456), {'foo': 789, 'bar': 'baz'}
    """
    import ast
    args = []
    kwargs = {}

    for part in args_str.split(','):
        if '=' in part:
            key, val = part.split('=', 1)
            kwargs[key.strip()] = ast.literal_eval(val)
        else:
            args.append(ast.literal_eval(part.strip()))

    return tuple(args), kwargs


def parametrized(dec):
    """
    A meta-decorator for allowing other decorator functions to have parameters.

    https://stackoverflow.com/a/26151604/9699829
    """
    def layer(*args, **kwargs):
        def repl(f):
            return dec(f, *args, **kwargs)
        return repl
    return layer
