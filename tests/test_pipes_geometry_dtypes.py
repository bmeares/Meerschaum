"""Geometry and geography columns with default and custom spatial reference systems."""

import pytest

import meerschaum as mrsm

from tests import debug
from tests.connectors import conns, get_flavors


@pytest.mark.parametrize("flavor", get_flavors())
def test_geometry_dtype(flavor: str):
    """
    Test syncing the `geometry` dtype.
    """
    pytest.importorskip('geopandas')
    conn = conns[flavor]
    shapely = mrsm.attempt_import('shapely')
    pipe = mrsm.Pipe(
        'test', 'geometry',
        instance=conn,
    )
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'geometry',
        instance=conn,
        columns={'primary': 'id'},
        dtypes={'id': 'int', 'geom': 'geometry'},
    )

    geom = shapely.MultiLineString([[[0, 0], [1, 2]], [[4, 4], [5, 6]]])
    geom_str = '01050000000200000001020000000200000000000000000000000000000000000000000000000000F03F00000000000000400102000000020000000000000000001040000000000000104000000000000014400000000000001840'
    docs = [
        {'id': 1, 'geom': geom},
    ]
    new_docs = [
        {'id': 1, 'geom': geom_str},
    ]

    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg

    df = pipe.get_data()
    assert df['geom'][0] == geom

    success, msg = pipe.sync(df, debug=debug)
    assert success, msg
    assert pipe.get_rowcount() == len(docs)

    success, msg = pipe.sync(new_docs, debug=debug)
    assert success, msg
    assert pipe.get_rowcount() == len(docs)


@pytest.mark.parametrize("flavor", get_flavors())
def test_geography_dtype(flavor: str):
    """
    Test syncing the `geography` dtype.
    """
    pytest.importorskip('geopandas')
    conn = conns[flavor]
    shapely = mrsm.attempt_import('shapely')
    pipe = mrsm.Pipe(
        'test', 'geography',
        instance=conn,
    )
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'geography',
        instance=conn,
        columns={'primary': 'id'},
        dtypes={'id': 'int', 'geog': 'geography[SRID=4326]'},
        cache=False,
    )

    geog = shapely.MultiLineString([[[0, 0], [1, 2]], [[4, 4], [5, 6]]])
    geog_str = '01050000000200000001020000000200000000000000000000000000000000000000000000000000F03F00000000000000400102000000020000000000000000001040000000000000104000000000000014400000000000001840'
    docs = [
        {'id': 1, 'geog': geog},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg

    df = pipe.get_data()
    assert df['geog'][0] == geog

    success, msg = pipe.sync(df, debug=debug)
    assert success, msg
    assert pipe.get_rowcount() == len(docs)

    new_docs = [
        {'id': 1, 'geog': geog_str},
    ]
    success, msg = pipe.sync(new_docs, debug=debug)
    assert success, msg
    assert pipe.get_rowcount() == len(docs)


@pytest.mark.parametrize("flavor", get_flavors())
def test_geometry_custom_srid(flavor: str):
    """
    Test syncing the `geometry` dtype with a custom SRID.
    """
    pytest.importorskip('geopandas')
    conn = conns[flavor]
    shapely = mrsm.attempt_import('shapely')
    pipe = mrsm.Pipe(
        'test', 'geometry', 'srid',
        instance=conn,
    )
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'geometry', 'srid',
        instance=conn,
        columns={'primary': 'id'},
        dtypes={'id': 'int', 'geom': 'geometry[Point,4326]'},
        cache=False,
    )

    geom = shapely.Point(-82.3511, 34.86965)
    geom_str = '01010000000A68226C789654C0B37BF2B0506F4140'
    docs = [
        {'id': 1, 'geom': geom},
    ]
    success, msg = pipe.sync(docs, debug=debug)
    assert success, msg

    df = pipe.get_data()
    assert df['geom'][0].equals_exact(geom, 5)

    success, msg = pipe.sync(df, debug=debug)
    assert success, msg
    assert pipe.get_rowcount() == len(docs)

    new_docs = [
        {'id': 1, 'geom': geom_str},
    ]
    success, msg = pipe.sync(new_docs, debug=debug)
    assert success, msg
    assert pipe.get_rowcount() == len(docs)


@pytest.mark.parametrize("flavor", get_flavors())
def test_geometry_esri_srid(flavor: str):
    """
    Test support for ESRI CRS.
    """
    pytest.importorskip('geopandas')
    conn = conns[flavor]
    pipe = mrsm.Pipe('test', 'geometry', 'esri', instance=conn)
    pipe.delete()
    pipe = mrsm.Pipe(
        'test', 'geometry', 'esri',
        instance=conn,
        columns={'primary': 'id'},
        dtypes={'id': 'int', 'geo': 'geometry[esri:102003]'},
    )
    pipe.sync([{'id': 1, 'geo': 'POINT (0 0)'}], debug=debug)
    gdf = pipe.get_data(debug=debug)
    assert gdf.crs.list_authority()[0].auth_name == 'ESRI'

    if conn.type != 'sql':
        return

    down_pipe = mrsm.Pipe(str(conn), 'geometry', 'esri', instance=conn)
    down_pipe.delete()
    down_pipe = mrsm.Pipe(
        str(conn), 'geometry', 'esri',
        instance=conn,
        parameters={
            'columns': {'primary': 'id'},
            'sql': 'SELECT * FROM {{ ' + str(pipe) + ' }}',
            'dtypes': '{{ ' + str(pipe) + '.dtypes }}',
        },
    )
    down_pipe.sync(debug=debug)
    gdf = down_pipe.get_data(debug=debug)
    assert gdf.crs.list_authority()[0].auth_name == 'ESRI'
