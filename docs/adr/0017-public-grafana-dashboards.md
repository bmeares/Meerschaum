# 0017. Public interactive dashboards use a separate Grafana organization

Status: proposed for 5.2.7. Sources: [external sharing](https://github.com/bmeares/Meerschaum/issues/337), [interactive publishing](https://github.com/bmeares/Meerschaum/issues/338).

## Context

Grafana external shares run saved queries and do not support template variables. A regular dashboard in kiosk mode supports variables, but a Grafana Viewer can send arbitrary queries to accessible data sources. The team's private read-only role can read unpublished data.

## Decision

Let Grafana validate its own external shares. Forward public reader requests without identity. For interactive publishing the operator binds a team's stable ID to a dedicated public organization, one PostgreSQL source and a Viewer service account. Managers explicitly copy, update or withdraw individual dashboards. The public proxy checks the live team, Viewer, source and copy before serving data. Only the server holds the token.

## Consequences

The database login defines the entire public dataset. Operators must restrict its grants and resource use. Interactive copies require Grafana frontend compatibility tests. The public copy can outlive edits to the original. Deleting the team disables its routes. Operators retire the public organization and token separately.
