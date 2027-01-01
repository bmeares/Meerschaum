#! /usr/bin/env python3
# -*- coding: utf-8 -*-
# vim:fenc=utf-8

"""
Utility functions for working with SQL data types.
"""

from __future__ import annotations
from meerschaum.utils.typing import Dict, Union, Tuple, Optional
from meerschaum._internal.static import STATIC_CONFIG as _STATIC_CONFIG
from meerschaum import _core
from meerschaum.utils.dtypes import MRSM_PRECISION_UNITS_ABBREVIATIONS as _MRSM_PRECISION_UNITS_ABBREVIATIONS
from . import _db_types, _sqlalchemy_types

NUMERIC_PRECISION_FLAVORS: Dict[str, Tuple[int, int]] = _db_types.NUMERIC_PRECISION_FLAVORS
TIMEZONE_NAIVE_FLAVORS = {'oracle', 'mysql', 'mariadb'}

### MySQL doesn't allow for casting as BIGINT, so this is a workaround.
DB_FLAVORS_CAST_DTYPES = {
    'mariadb': {
        'BIGINT': 'DECIMAL',
        'TINYINT': 'SIGNED INT',
        'TEXT': 'CHAR(10000) CHARACTER SET utf8',
        'BOOL': 'SIGNED INT',
        'BOOLEAN': 'SIGNED INT',
        'DOUBLE PRECISION': 'DECIMAL',
        'DOUBLE': 'DECIMAL',
        'FLOAT': 'DECIMAL',
    },
    'mysql': {
        'BIGINT': 'DECIMAL',
        'TINYINT': 'SIGNED INT',
        'TEXT': 'CHAR(10000) CHARACTER SET utf8',
        'INT': 'SIGNED INT',
        'INTEGER': 'SIGNED INT',
        'BOOL': 'SIGNED INT',
        'BOOLEAN': 'SIGNED INT',
        'DOUBLE PRECISION': 'DECIMAL',
        'DOUBLE': 'DECIMAL',
        'FLOAT': 'DECIMAL',
    },
    'sqlite': {
        'BOOLEAN': 'INTEGER',
        'REAL': 'FLOAT',
    },
    'geopackage': {
        'BOOLEAN': 'INTEGER',
        'REAL': 'FLOAT',
    },
    'oracle': {
        'NVARCHAR(2000)': 'NVARCHAR2(2000)',
        'NVARCHAR': 'NVARCHAR2(2000)',
        'NVARCHAR2': 'NVARCHAR2(2000)',
        'CHAR': 'CHAR(36)',  # UUID columns
    },
    'mssql': {
        'NVARCHAR COLLATE "SQL Latin1 General CP1 CI AS"': 'NVARCHAR(MAX)',
        'NVARCHAR COLLATE "SQL_Latin1_General_CP1_CI_AS"': 'NVARCHAR(MAX)',
        'VARCHAR COLLATE "SQL Latin1 General CP1 CI AS"': 'NVARCHAR(MAX)',
        'VARCHAR COLLATE "SQL_Latin1_General_CP1_CI_AS"': 'NVARCHAR(MAX)',
        'NVARCHAR': 'NVARCHAR(MAX)',
    },
}
for _flavor, (_precision, _scale) in NUMERIC_PRECISION_FLAVORS.items():
    if _flavor not in DB_FLAVORS_CAST_DTYPES:
        DB_FLAVORS_CAST_DTYPES[_flavor] = {}
    DB_FLAVORS_CAST_DTYPES[_flavor].update({
        'NUMERIC': f"NUMERIC({_precision}, {_scale})",
        'DECIMAL': f"DECIMAL({_precision}, {_scale})",
    })

_default_precision_unit = _STATIC_CONFIG['dtypes']['datetime']['default_precision_unit']
_default_precision_abbreviation = _MRSM_PRECISION_UNITS_ABBREVIATIONS[_default_precision_unit]

DB_TO_PD_DTYPES: Dict[str, Union[str, Dict[str, str]]] = {
    'FLOAT': 'float64[pyarrow]',
    'REAL': 'float64[pyarrow]',
    'DOUBLE_PRECISION': 'float64[pyarrow]',
    'DOUBLE': 'float64[pyarrow]',
    'DECIMAL': 'numeric',
    'BIGINT': 'int64[pyarrow]',
    'INT': 'int32[pyarrow]',
    'INTEGER': 'int32[pyarrow]',
    'NUMBER': 'numeric',
    'NUMERIC': 'numeric',
    'GEOMETRY': 'geometry',
    'GEOMETRY(GEOMETRY)': 'geometry',
    'TIMESTAMP': f'datetime64[{_default_precision_abbreviation}]',
    'TIMESTAMP WITHOUT TIMEZONE': f'datetime64[{_default_precision_abbreviation}]',
    'TIMESTAMP WITH TIMEZONE': f'datetime64[{_default_precision_abbreviation}, UTC]',
    'TIMESTAMP WITH TIME ZONE': f'datetime64[{_default_precision_abbreviation}, UTC]',
    'TIMESTAMPTZ': f'datetime64[{_default_precision_abbreviation}, UTC]',
    'DATE': 'date',
    'DATETIME': f'datetime64[{_default_precision_abbreviation}]',
    'DATETIME2': 'datetime64[us]',
    'DATETIME2(6)': 'datetime64[us]',
    'DATETIME2(3)': 'datetime64[ms]',
    'DATETIME2(0)': 'datetime64[s]',
    'DATETIMEOFFSET': 'datetime64[us, UTC]',
    'DATETIMEOFFSET(6)': 'datetime64[us, UTC]',
    'DATETIMEOFFSET(3)': 'datetime64[ms, UTC]',
    'DATETIMEOFFSET(0)': 'datetime64[s, UTC]',
    'TEXT': 'string[pyarrow]',
    'VARCHAR': 'string[pyarrow]',
    'CLOB': 'string[pyarrow]',
    'BOOL': 'bool[pyarrow]',
    'BOOLEAN': 'bool[pyarrow]',
    'BOOLEAN()': 'bool[pyarrow]',
    'TINYINT': 'bool[pyarrow]',
    'TINYINT(1)': 'bool[pyarrow]',
    'BIT': 'bool[pyarrow]',
    'BIT(1)': 'bool[pyarrow]',
    'JSON': 'json',
    'JSONB': 'json',
    'UUID': 'uuid',
    'UNIQUEIDENTIFIER': 'uuid',
    'BYTEA': 'bytes',
    'BLOB': 'bytes',
    'VARBINARY': 'bytes',
    'VARBINARY(MAX)': 'bytes',
    'substrings': {
        'CHAR': 'string[pyarrow]',
        'TIMESTAMP': f'datetime64[{_default_precision_abbreviation}]',
        'TIME': f'datetime64[{_default_precision_abbreviation}]',
        'DATE': 'date',
        'DOUBLE': 'double[pyarrow]',
        'DECIMAL': 'numeric',
        'NUMERIC': 'numeric',
        'NUMBER': 'numeric',
        'INT': 'int64[pyarrow]',
        'BOOL': 'bool[pyarrow]',
        'JSON': 'json',
        'BYTE': 'bytes',
        'LOB': 'bytes',
        'BINARY': 'bytes',
        'GEOMETRY': 'geometry',
        'GEOGRAPHY': 'geography',
    },
    'default': 'object',
}


PD_TO_DB_DTYPES_FLAVORS: Dict[str, Dict[str, str]] = _db_types.PD_TO_DB_DTYPES_FLAVORS
PD_TO_SQLALCHEMY_DTYPES_FLAVORS: Dict[str, Dict[str, str]] = (
    _sqlalchemy_types.PD_TO_SQLALCHEMY_DTYPES_FLAVORS
)
del _db_types, _sqlalchemy_types

AUTO_INCREMENT_COLUMN_FLAVORS: Dict[str, str] = {
    'timescaledb': 'GENERATED BY DEFAULT AS IDENTITY',
    'timescaledb-ha': 'GENERATED BY DEFAULT AS IDENTITY',
    'postgresql': 'GENERATED BY DEFAULT AS IDENTITY',
    'postgis': 'GENERATED BY DEFAULT AS IDENTITY',
    'mariadb': 'AUTO_INCREMENT',
    'mysql': 'AUTO_INCREMENT',
    'mssql': 'IDENTITY(1,1)',
    'oracle': 'GENERATED BY DEFAULT ON NULL AS IDENTITY',
    'sqlite': 'AUTOINCREMENT',
    'geopackage': 'AUTOINCREMENT',
    'duckdb': 'GENERATED BY DEFAULT',
    'citus': 'GENERATED BY DEFAULT',
    'cockroachdb': 'GENERATED BY DEFAULT AS IDENTITY',
    'default': 'GENERATED BY DEFAULT AS IDENTITY',
}


def get_pd_type_from_db_type(db_type: str, allow_custom_dtypes: bool = True) -> str:
    """
    Parse a database type to a pandas data type.

    Parameters
    ----------
    db_type: str
        The database type, e.g. `DATETIME`, `BIGINT`, etc.

    allow_custom_dtypes: bool, default False
        If `True`, allow for custom data types like `json` and `str`.

    Returns
    -------
    The equivalent datatype for a pandas DataFrame.
    """
    _rust = _core.get_pd_type_from_db_type
    return _rust(db_type, allow_custom_dtypes=allow_custom_dtypes)


def get_db_type_from_pd_type(
    pd_type: str,
    flavor: str = 'default',
    as_sqlalchemy: bool = False,
) -> Union[str, 'sqlalchemy.sql.visitors.TraversibleType']:
    """
    Parse a Pandas data type into a flavor's database type.

    Parameters
    ----------
    pd_type: str
        The Pandas datatype. This must be a string, not the actual dtype object.

    flavor: str, default 'default'
        The flavor of the database to be mapped to.

    as_sqlalchemy: bool, default False
        If `True`, return a type from `sqlalchemy.types`.

    Returns
    -------
    The database data type for the incoming Pandas data type.
    If nothing can be found, a warning will be thrown and 'TEXT' will be returned.
    """
    from meerschaum.utils.warnings import warn
    from meerschaum.utils.packages import attempt_import
    from meerschaum.utils.dtypes import are_dtypes_equal, MRSM_ALIAS_DTYPES, get_geometry_type_srid
    from meerschaum.utils.misc import parse_arguments_str
    sqlalchemy_types = attempt_import('sqlalchemy.types', lazy=False)

    types_registry = (
        PD_TO_DB_DTYPES_FLAVORS
        if not as_sqlalchemy
        else PD_TO_SQLALCHEMY_DTYPES_FLAVORS
    )

    precision, scale = None, None
    geometry_type, geometry_srid = None, None
    og_pd_type = pd_type
    if pd_type in MRSM_ALIAS_DTYPES:
        pd_type = MRSM_ALIAS_DTYPES[pd_type]

    ### Check whether we are able to match this type (e.g. pyarrow support).
    found_db_type = False
    if (
        pd_type not in types_registry
        and not any(
            pd_type.startswith(f'{typ}[')
            for typ in ('numeric', 'geometry', 'geography')
        )
    ):
        for mapped_pd_type in types_registry:
            if are_dtypes_equal(mapped_pd_type, pd_type):
                pd_type = mapped_pd_type
                found_db_type = True
                break
    elif (pd_type.startswith('geometry[') or pd_type.startswith('geography[')):
        og_pd_type = pd_type
        pd_type = 'geometry' if 'geometry' in pd_type else 'geography'
        geometry_type, geometry_srid = get_geometry_type_srid(og_pd_type)
        geometry_srid = int(str(geometry_srid).split(':', maxsplit=1)[-1])
        geometry_type = geometry_type if geometry_type.replace(' ', '').isidentifier() else 'geometry'
        found_db_type = True
    elif pd_type.startswith('numeric['):
        og_pd_type = pd_type
        pd_type = 'numeric'
        precision, scale = get_numeric_precision_scale(flavor, og_pd_type)
        found_db_type = True
    else:
        found_db_type = True

    if not found_db_type:
        warn(f"Unknown Pandas data type '{pd_type}'. Falling back to 'TEXT'.", stacklevel=3)
        return (
            'TEXT'
            if not as_sqlalchemy
            else sqlalchemy_types.UnicodeText
        )
    flavor_types = types_registry.get(
        pd_type,
        {
            'default': (
                'TEXT'
                if not as_sqlalchemy
                else 'UnicodeText'
            ),
        },
    )
    default_flavor_type = flavor_types.get(
        'default',
        (
            'TEXT'
            if not as_sqlalchemy
            else 'UnicodeText'
        ),
    )
    if flavor not in flavor_types:
        warn(f"Unknown flavor '{flavor}'. Falling back to '{default_flavor_type}' (default).")
    db_type = flavor_types.get(flavor, default_flavor_type)
    if not as_sqlalchemy:
        if precision is not None and scale is not None:
            db_type_bare = db_type.split('(', maxsplit=1)[0]
            return f"{db_type_bare}({precision},{scale})"
        if geometry_type is not None and geometry_srid is not None:
            if 'geometry' not in db_type.lower() and 'geography' not in db_type.lower():
                return db_type
            db_type_bare = db_type.split('(', maxsplit=1)[0]
            if isinstance(geometry_srid, str):
                geometry_srid = int(geometry_srid.split(':')[-1])
            return f"{db_type_bare}({geometry_type.upper()}, {geometry_srid})"
        return db_type

    if db_type.startswith('sqlalchemy.dialects'):
        dialect, typ_class_name = db_type.replace('sqlalchemy.dialects.', '').split('.', maxsplit=2)
        cls_args, cls_kwargs = None, None
        if '(' in typ_class_name:
            typ_class_name, args_str = typ_class_name.split('(', maxsplit=1)
            args_str = args_str.rstrip(')')
            cls_args, cls_kwargs = parse_arguments_str(args_str)
        sqlalchemy_dialects_flavor_module = attempt_import(f'sqlalchemy.dialects.{dialect}')
        cls = getattr(sqlalchemy_dialects_flavor_module, typ_class_name)
        if cls_args is None:
            return cls
        return cls(*cls_args, **cls_kwargs)

    if 'geometry' in db_type.lower() or 'geography' in db_type.lower():
        geoalchemy2 = attempt_import('geoalchemy2', lazy=False)
        geometry_class = (
            geoalchemy2.Geometry
            if 'geometry' in db_type.lower()
            else geoalchemy2.Geography
        )
        if geometry_type is None or geometry_srid is None:
            return geometry_class
        return geometry_class(geometry_type=geometry_type, srid=geometry_srid)

    if 'numeric' in db_type.lower():
        if precision is None or scale is None:
            return sqlalchemy_types.Numeric
        return sqlalchemy_types.Numeric(precision, scale)

    cls_args, cls_kwargs = None, None
    typ_class_name = db_type
    if '(' in db_type:
        typ_class_name, args_str = db_type.split('(', maxsplit=1)
        args_str = args_str.rstrip(')')
        cls_args, cls_kwargs = parse_arguments_str(args_str)

    cls = getattr(sqlalchemy_types, typ_class_name)
    if cls_args is None:
        return cls
    return cls(*cls_args, **cls_kwargs)


def get_numeric_precision_scale(
    flavor: str,
    dtype: Optional[str] = None,
) -> Union[Tuple[int, int], Tuple[None, None]]:
    """
    Return the precision and scale to use for a numeric column for a given database flavor.

    Parameters
    ----------
    flavor: str
        The database flavor for which to return the precision and scale.
    
    dtype: Optional[str], default None
        If provided, return the precision and scale provided in the dtype (if applicable).
        If all caps, treat this as a DB type.

    Returns
    -------
    A tuple of ints or a tuple of Nones.
    """
    if not dtype:
        return None, None

    lbracket = '[' if '[' in dtype else '('
    rbracket = ']' if lbracket == '[' else ')'
    if lbracket in dtype and dtype.count(',') == 1 and dtype.endswith(rbracket):
        try:
            parts = dtype.split(lbracket, maxsplit=1)[-1].rstrip(rbracket).split(',', maxsplit=1)
            return int(parts[0].strip()), int(parts[1].strip())
        except Exception:
            pass

    return NUMERIC_PRECISION_FLAVORS.get(flavor, (None, None))


NUMERIC_AS_TEXT_FLAVORS = {'sqlite', 'duckdb', 'geopackage'}
