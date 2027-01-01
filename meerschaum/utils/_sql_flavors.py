"""SQL flavor capabilities, default schemas and partition families."""

from __future__ import annotations

SKIP_IF_EXISTS_FLAVORS = {'mssql', 'oracle'}
DROP_IF_EXISTS_FLAVORS = {
    'timescaledb',
    'timescaledb-ha',
    'postgresql',
    'postgis',
    'citus',
    'mssql',
    'mysql',
    'mariadb',
    'sqlite',
    'geopackage',
}
SKIP_AUTO_INCREMENT_FLAVORS = {'citus', 'duckdb'}

json_flavors = {
    'postgresql',
    'postgis',
    'timescaledb',
    'timescaledb-ha',
    'citus',
    'cockroachdb',
}
NO_SCHEMA_FLAVORS = {
    'oracle',
    'sqlite',
    'geopackage',
    'mysql',
    'mariadb',
    'duckdb',
}
DEFAULT_SCHEMA_FLAVORS = {
    'postgresql': 'public',
    'postgis': 'public',
    'timescaledb': 'public',
    'timescaledb-ha': 'public',
    'citus': 'public',
    'cockroachdb': 'public',
    'mysql': 'mysql',
    'mariadb': 'mysql',
    'mssql': 'dbo',
}
NO_CTE_FLAVORS = {
    'mysql',
    'mariadb',
}

### Non-TimescaleDB flavors that support declarative range partitioning on a datetime column.
### PostgreSQL-style declares an empty parent (`PARTITION BY RANGE`) with children added
### separately; MySQL-style requires the initial partitions inline at `CREATE TABLE`.
PG_PARTITION_FLAVORS = {'postgresql', 'postgis'}
MYSQL_PARTITION_FLAVORS = {'mysql', 'mariadb'}
NATIVE_PARTITION_FLAVORS = PG_PARTITION_FLAVORS | MYSQL_PARTITION_FLAVORS

DROP_INDEX_IF_EXISTS_FLAVORS = {
    'mssql',
    'timescaledb',
    'timescaledb-ha',
    'postgresql',
    'postgis',
    'sqlite',
    'geopackage',
    'citus',
}

COALESCE_UNIQUE_INDEX_FLAVORS = {
    'timescaledb',
    'timescaledb-ha',
    'postgresql',
    'postgis',
    'citus',
}

OMIT_NULLSFIRST_FLAVORS = {
    'mariadb',
    'mysql',
    'mssql',
}

SINGLE_ALTER_TABLE_FLAVORS = {
    'duckdb',
    'sqlite',
    'geopackage',
    'mssql',
    'oracle',
}

NO_SELECT_INTO_FLAVORS = {
    'sqlite',
    'geopackage',
    'oracle',
    'mysql',
    'mariadb',
    'duckdb',
}
