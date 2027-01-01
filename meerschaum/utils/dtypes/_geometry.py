"""Geometry dtype parsing, conversion, serialization and projection."""

import json
import struct
import traceback

import meerschaum as mrsm
from meerschaum import _core
from meerschaum.utils.typing import Any, Dict, Optional, Tuple, Union
from ._nulls import value_is_null


def attempt_cast_to_geometry(value: Any) -> Any:
    """
    Given a value, attempt to coerce it into a `shapely` (`geometry`) object.
    """
    typ = str(type(value))
    if 'pandas' in typ and 'Series' in typ:
        if 'GeoSeries' in typ:
            return value

        gpd = mrsm.attempt_import('geopandas', lazy=False)
        if len(value) == 0:
            return gpd.GeoSeries([])

        ix = value.first_valid_index()
        if ix is None:
            try:
                return gpd.GeoSeries(value)
            except Exception:
                traceback.print_exc()
                return gpd.GeoSeries(attempt_cast_to_geometry(val) for val in value)

        sample_val = value[ix]
        sample_typ = str(type(sample_val))
        if 'shapely' in sample_typ:
            try:
                return gpd.GeoSeries(value)
            except Exception:
                traceback.print_exc()
                return gpd.GeoSeries(attempt_cast_to_geometry(val) for val in value)

        sample_is_gpkg = geometry_is_gpkg(sample_val)
        if sample_is_gpkg:
            try:
                value = value.apply(lambda x: gpkg_wkb_to_wkb(x)[0])
            except Exception:
                traceback.print_exc()
                return gpd.GeoSeries(attempt_cast_to_geometry(val) for val in value)

        sample_is_wkt = geometry_is_wkt(sample_val) if not sample_is_gpkg else False
        try:
            return (
                gpd.GeoSeries.from_wkt(value)
                if sample_is_wkt
                else gpd.GeoSeries.from_wkb(value)
            )
        except Exception:
            traceback.print_exc()
            return gpd.GeoSeries(attempt_cast_to_geometry(val) for val in value)

    if 'shapely' in typ:
        return value

    shapely, shapely_wkt, shapely_wkb = mrsm.attempt_import(
        'shapely',
        'shapely.wkt',
        'shapely.wkb',
        lazy=False,
    )

    if isinstance(value, (dict, list)):
        try:
            return shapely.from_geojson(json.dumps(value))
        except Exception:
            return value

    value_is_gpkg = geometry_is_gpkg(value)
    if value_is_gpkg:
        try:
            wkb_data, _, _ = gpkg_wkb_to_wkb(value)
            return shapely_wkb.loads(wkb_data)
        except Exception:
            return value

    value_is_wkt = geometry_is_wkt(value)
    if value_is_wkt is None:
        return value

    try:
        return (
            shapely_wkt.loads(value)
            if value_is_wkt
            else shapely_wkb.loads(value)
        )
    except Exception:
        pass

    return value


def geometry_is_wkt(value: Union[str, bytes]) -> Union[bool, None]:
    """
    Determine whether an input value should be treated as WKT or WKB geometry data.

    Parameters
    ----------
    value: Union[str, bytes]
        The input data to be parsed into geometry data.

    Returns
    -------
    A `bool` (`True` if `value` is WKT and `False` if it should be treated as WKB).
    Return `None` if `value` should be parsed as neither.
    """
    import re
    if not isinstance(value, (str, bytes)):
        return None

    if isinstance(value, bytes):
        return False
    
    wkt_pattern = r'^\s*(POINT|LINESTRING|POLYGON|MULTIPOINT|MULTILINESTRING|MULTIPOLYGON|GEOMETRYCOLLECTION)\s*\(.*\)\s*$'
    if re.match(wkt_pattern, value, re.IGNORECASE):
        return True
    
    if all(c in '0123456789ABCDEFabcdef' for c in value) and len(value) % 2 == 0:
        return False
    
    return None


def geometry_is_gpkg(value: bytes) -> bool:
    """
    Return whether the input `value` is formatted as GeoPackage WKB.
    """
    if not isinstance(value, bytes) or len(value) < 2:
        return False

    return value[0:2] == b'GP'

def gpkg_wkb_to_wkb(gpkg_wkb_bytes: bytes) -> Tuple[bytes, int, bytes]:
    """
    Converts GeoPackage WKB to standard WKB by removing the header.
    
    Parameters
    ----------
    gpkg_wkb_bytes: bytes
        The GeoPackage WKB byte string.
        
    Returns
    -------
    A tuple containing the standard WKB bytes, SRID, and flags.
    """
    magic_number = gpkg_wkb_bytes[0:2]
    if magic_number != b'GP':
        raise ValueError("Invalid GeoPackage WKB header: missing magic number.")
    
    try:
        header = gpkg_wkb_bytes[0:8]
        header_vals = struct.unpack('<ccBBi', header)
        flags = header_vals[-2]
        srid = header_vals[-1]
    except struct.error:
        header = gpkg_wkb_bytes[0:6]
        header_vals = struct.unpack('<ccBBh', header)
        flags = header_vals[-2]
        srid = header_vals[-1]

    envelope_type = (flags >> 1) & 0x07
    envelope_sizes = {
        0: 0,
        1: 32,
        2: 48,
        3: 48,
        4: 64,
    }
    header_length = 8 + envelope_sizes.get(envelope_type, 0)
    standard_wkb_bytes = gpkg_wkb_bytes[header_length:]
    return standard_wkb_bytes, srid, flags


def serialize_geometry(
    geom: Any,
    geometry_format: str = 'wkb_hex',
    srid: Optional[int] = None,
) -> Union[str, Dict[str, Any], bytes, None]:
    """
    Serialize geometry data as WKB, WKB (hex), GPKG-WKB, WKT, or GeoJSON. 

    Parameters
    ----------
    geom: Any
        The potential geometry data to be serialized.

    geometry_format: str, default 'wkb_hex'
        The serialization format for geometry data.
        Accepted formats are `wkb`, `wkb_hex`, `wkt`, `geojson`, and `gpkg_wkb`.

    srid: Optional[int], default None
        If provided, use this as the source CRS when serializing to GeoJSON.

    Returns
    -------
    A string containing the geometry data, or bytes, or a dictionary, or None.
    """
    if value_is_null(geom):
        return None

    shapely, shapely_ops, pyproj, np = mrsm.attempt_import(
        'shapely', 'shapely.ops', 'pyproj', 'numpy',
        lazy=False,
    )
    if geometry_format == 'geojson':
        if srid:
            transformer = pyproj.Transformer.from_crs(f"EPSG:{srid}", "EPSG:4326", always_xy=True)
            geom = shapely_ops.transform(transformer.transform, geom)
        geojson_str = shapely.to_geojson(geom)
        return json.loads(geojson_str)

    if not hasattr(geom, 'wkb_hex'):
        return str(geom)

    byte_order = 1 if np.little_endian else 0

    if geometry_format.startswith("wkb"):
        return shapely.to_wkb(geom, hex=(geometry_format=="wkb_hex"), include_srid=True)

    if geometry_format == 'gpkg_wkb':
        wkb_data = shapely.to_wkb(geom, hex=False, byte_order=byte_order)
        flags = (
            ((byte_order & 0x01) | (0x20))
            if geom.is_empty
            else (byte_order & 0x01)
        )
        srid_val = srid or -1
        header = struct.pack(
            '<ccBBi',
            b'G', b'P',
            0,
            flags,
            srid_val
        )
        return header + wkb_data

    return shapely.to_wkt(geom)


def deserialize_geometry(geom_wkb: Union[str, bytes]):
    """
    Deserialize a WKB string into a shapely geometry object.
    """
    shapely = mrsm.attempt_import('shapely', lazy=False)
    return shapely.wkb.loads(geom_wkb)


def project_geometry(geom, srid: int, to_srid: int = 4326):
    """
    Project a shapely geometry object to a new CRS (SRID).
    """
    pyproj, shapely_ops = mrsm.attempt_import('pyproj', 'shapely.ops', lazy=False)
    transformer = pyproj.Transformer.from_crs(f"EPSG:{srid}", f"EPSG:{to_srid}", always_xy=True)
    return shapely_ops.transform(transformer.transform, geom)


def get_geometry_type_srid(
    dtype: str = 'geometry',
    default_type: str = 'geometry',
    default_srid: Union[int, str] = 0,
) -> Tuple[str, Union[int, str, None]]:
    """
    Given the specified geometry `dtype`, return a tuple in the form (type, SRID).

    Parameters
    ----------
    dtype: Optional[str], default None
        Optionally provide a specific `geometry` syntax (e.g. `geometry[MultiLineString, 4326]`).
        You may specify a supported `shapely` geometry type and an SRID in the dtype modifier:

        - `Point`
        - `LineString`
        - `LinearRing`
        - `Polygon`
        - `MultiPoint`
        - `MultiLineString`
        - `MultiPolygon`
        - `GeometryCollection`

    Returns
    -------
    A tuple in the form (type, SRID).
    Defaults to `(default_type, default_srid)`.

    Examples
    --------
    >>> from meerschaum.utils.dtypes import get_geometry_type_srid
    >>> get_geometry_type_srid()
    ('geometry', 4326)
    >>> get_geometry_type_srid('geometry[]')
    ('geometry', 4326)
    >>> get_geometry_type_srid('geometry[Point, 0]')
    ('Point', 0)
    >>> get_geometry_type_srid('geometry[0, Point]')
    ('Point', 0)
    >>> get_geometry_type_srid('geometry[0]')
    ('geometry', 0)
    >>> get_geometry_type_srid('geometry[MULTILINESTRING, 4326]')
    ('MultiLineString', 4326)
    >>> get_geometry_type_srid('geography')
    ('geometry', 0)
    >>> get_geometry_type_srid('geography[POINT]')
    ('Point', 0)
    >>> get_geometry_type_srid('geometry[POINT, ESRI:102003]')
    ('Point', 'ESRI:102003')
    """
    _rust = _core.get_geometry_type_srid
    return _rust(dtype, default_type=default_type, default_srid=default_srid)
