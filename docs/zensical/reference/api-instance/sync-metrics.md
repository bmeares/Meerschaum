# Sync metrics

Find slow or failing syncs, and see how much data each Pipe or Pipeline changes.

Writes made by sync hooks update the destination pipe’s latest status and skip the metrics queue. Each pre- and post-sync hook phase has a five-second deadline. Set `system.engine.sync_hook_timeout_seconds` to a positive duration in seconds to change it. A timeout logs a warning and the sync continues.

## In the console

Open **Performance** in the navigation, or choose **Last 24 hours** on the Overview. Pick a time window, then narrow it to a Pipe or Pipeline.

- **Average sync duration** shows the average time per sync.
- **Rows affected per second of sync** shows the write rate.
- **Syncs** shows successful and failed syncs over time.

The tables below compare Pipes and Pipelines. Choose a name to narrow the view; use your browser's **Back** button to return. **Recent syncs** shows 50 outcomes per page. Changing a filter starts at the first page; **Refresh** keeps your place and reads the latest measurements.

Hover over a chart for its values; drag to zoom and double-click to reset.

![The Performance view for the local climate example](../../assets/screenshots/v5-performance.png){ .mrsm-screenshot }

**Rows affected** counts inserted, updated, upserted, and deleted rows. Replacing data counts the deletion and the new rows. An unchanged sync affects zero rows, even when it spends time fetching or checking data.

## From Python

Read measurements from your instance:

```python
import meerschaum as mrsm

metrics = mrsm.get_engine_metrics(instance='sql:local', pipeline='climate')
summary = metrics['summary']
print(summary['syncs'], 'syncs;', summary['failed'], 'failed')
print(summary['avg_duration_seconds'], 'seconds per sync')
```

Leave out `pipeline` for every Pipe, or pass a `Pipe` as `pipe=`. Use UTC datetimes for `begin=` and `end=` to choose a window.

??? info "History, limits, and access"
    - History follows `system.engine.run_history_days` (default **30 days**). Set `system.engine.metrics_retention_days` for a separate policy. Queries default to the last 24 hours and can span older retained data. The independent scan limit is 366 days. Set `system.engine.metrics_max_query_days` to change it.
    - SQL totals and charts cover the chosen window. Recent history is separate: **1,000** records in the console, up to **5,000** in the SDK. Check `summary_complete` and `history_truncated` for coverage.
    - Backend or Pipeline run limits may produce sampled totals. The page labels these; filter by Pipe or choose a shorter window for more detail. Use `summary_only=True` for summary cards without history or run details.
    - Capture runs in the background and is best effort. Queue or database pressure can drop a measurement without failing the sync.
    - The console and HTTP API filter by your current Pipe, Pipeline, and team access before calculating results. An access change starts a new visible history segment.
    - Clients from before **5.0.0rc16** do not backfill detailed sync history.
    - The local Python SDK uses the instance's credentials. A hosted interface must supply its own access checks.

## In Grafana

??? info "Storage"
    SQL instances keep measurements in the internal `mrsm_engine_metrics` table, with time, Pipe, run, and registration indexes. TimescaleDB uses seven-day chunks on a microsecond time axis. Automatic expiry drops whole chunks, so rows can survive up to one extra chunk interval. Upgrading an RC installation corrects undersized intervals for future chunks; retained history stays intact.

The Stack's [**Syncs** dashboard](../stack/index.md#built-in-dashboards) shows the same affected-row, duration, and failure measurements, and its **Engine** dashboard shows engine runs, Pipe freshness and the dirty-range backlog.

Grafana reads directly with the database credentials configured for its data source. Its visibility follows those database permissions; the console and HTTP API apply their Pipe and team access rules.

[Explore the console →](web-console.md)
