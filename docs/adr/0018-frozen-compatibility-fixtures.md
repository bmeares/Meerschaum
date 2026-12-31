# 0018. Freeze the v4 compatibility fixtures

Status: accepted. Supersedes the live parity oracle in [ADR 0002](0002-no-python-core-in-the-package.md).

## Context

The Rust migration used the released Python implementation to record expected behavior.
Regenerating those results tied routine CI to a second dependency stack, including obsolete
versions of data libraries. Changes in that stack could change the baseline independently of v5.

## Decision

Keep the recorded v4.1.4 cases and the separate Python-mode recordings in `tests/oracle/` frozen.
Run the current code against those results. Add new regression cases separately and document
intentional differences in `crates/meerschaum-py/PARITY.md`. The Rust core remains required.

## Consequences

Routine tests no longer install v4 or regenerate snapshots. They can detect changes in the
recorded behavior but cannot prove that v4 can read newly written state. The release upgrade
check still installs v4.1.4 in an isolated scratch environment, writes SQLite state and checks
that the installed candidate wheel can read and extend it. As on a fresh installation, v4
resolves its own dependencies on first use. An upstream dependency change can therefore
affect this upgrade check. Historical benchmarks take a separately provisioned interpreter.

## Provenance of the final recordings

The API, Valkey, worker and SQLite cases use Meerschaum 4.1.4 with pandas 3.0.0, Polars
1.44.1, SQLAlchemy 2.0.51, NumPy 2.4.2 and PyArrow 27.0.0. The Valkey client was 6.1.1.
The GeoPackage case used GeoPandas 1.1.1, pyogrio 0.12.1 and Shapely 2.1.2.
Tests substitute a fresh identifier for `{tag}` in connector recordings.

The comparisons retain the recorded values and check intentional v5 differences explicitly.
These include existing token scopes, the result after deleting the last Valkey user, the
worker's string label dtype and the type of a computed SQLite column.
