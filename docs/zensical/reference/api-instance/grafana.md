# Share Grafana dashboards

Open **Grafana** from the console's account menu and save the dashboard in your [team's organization](teams.md#grafana). Choose how visitors should interact with it.

| If you need… | Use | What visitors can query |
|---|---|---|
| A public link to the saved panels | **Share externally** in Grafana | Saved queries on that dashboard |
| Filters, query variables, or a data source variable like `${DS}` | **Publish** in Meerschaum | All data available to the public database user |

## Share externally

1. Select **Share → Share externally → Anyone with the link** in Grafana.
2. Confirm you want to share the entire dashboard, then copy the external link.
3. Open the link in a private window to test the panels.

Keep the generated `/grafana/public-dashboards/…` URL. Grafana checks each share and lets you pause or revoke it. Leave anonymous access disabled. [Grafana's external sharing](https://grafana.com/docs/grafana/latest/visualizations/dashboards/share-dashboards-panels/shared-dashboards/) does not support template variables. Choose the data source directly on each panel or publish an interactive copy.

## Publish an interactive copy

Ask the operator to [set up a public organization](#operator-setup) once. A team manager can then publish, update, and withdraw selected dashboards.

1. Save the dashboard in the team's private Grafana organization. Copy the UID immediately after `/d/` in its URL.
2. In the console's account menu, select **Publish dashboards** (next to **Grafana**, or open `/grafana/publish` directly on the same HTTPS host). Choose your team and enter the UID.
3. Review the saved dashboard, including its SQL, links, variables, saved selections and panel content. **Anyone can see the copy.** Remove private values first.
4. Choose **Publish or update public copy** and share the **Open public dashboard** link. Test it signed out. Visitors can change filters and time ranges in kiosk mode.

The copy runs queries against the live public data source. Edits to the private dashboard appear only when you publish again. Use **Withdraw public copy** on the same form to delete the public copy and stop its queries. An open browser may still display data it already received.

### Publish from the CLI

Team managers can also list, publish, update, and withdraw public copies from a local CLI (using an authenticated `api:` connector) or from an isolated team's web terminal:

```bash
# Publish or update a dashboard copy (omit --team when you manage one configured team)
mrsm publish dashboards <uid> --team <team> -i api:main

# List published copies across the teams you manage
mrsm show dashboards -i api:main

# Withdraw a public copy
mrsm withdraw dashboards <uid> --team <team> -i api:main
```

Pass `-y` (or `-f`) to skip confirmation prompts and overwrite an existing public copy; pass `--nopretty` for JSON output. Inside an isolated team's web terminal, omit `-i` and `--team` — requests run through the terminal bridge for that team only.

## Operator setup

!!! warning "Use a public-only database login"
    A Viewer can issue arbitrary queries against the public source, even outside the panels. Kiosk mode hides navigation. It does not restrict queries. Use a separate PostgreSQL database containing only public data or a role granted access only to reviewed public views. Never reuse the team's normal read-only role. Verify grants as that login, including inherited access and grants to `PUBLIC`.

1. Enable the [Grafana integration](teams.md#grafana). Disable anonymous access. In Stack, set `GF_AUTH_ANONYMOUS_ENABLED` to `"false"` under `stack → docker-compose.yaml → services → grafana → environment`. This also disables existing anonymous links to ordinary dashboards. Use a separate, empty Grafana organization for each team's public copies, with a distinct name such as **Public Rivers**. Keep the server administrator as an Admin there. Give team members access only to their private organization.
2. Add exactly one PostgreSQL data source in the public organization with **Server** access and the dedicated public login. Set query timeouts and connection limits. Verify the public login can read the intended data and cannot read private tables or write data.
3. Create a **Viewer** service account in the public organization. Mount its token as an owner-readable file in the Main API, outside team directories. The browser never receives this token.
4. Add the following under `api.grafana`, keyed by the team's stable Meerschaum UUID. Use the numeric ID of the **public** Grafana organization, the private and public data source UIDs, and the public PostgreSQL connection details. Match the host and port in Grafana’s **Host URL** field exactly.

```yaml
api:
  grafana:
    enabled: true
    public_dashboards:
      "00000000-0000-4000-8000-000000000001":
        org_id: 7
        viewer_token_file: /run/secrets/grafana/rivers-viewer
        source_uid: rivers_internal
        public_uid: rivers_public
        database_user: rivers_public_reader
        database: rivers_public
        database_url: db:5432
```

Restart the API. For Stack, persist token mounts in the API service's `volumes` in `mrsm edit config stack`, then run `mrsm stack up -d`. Changes made only to generated Compose files are lost when Stack regenerates them.

The publisher maps explicit references to `source_uid` to the public source. A data source variable resolves within the public organization. Use standard Grafana panels and PostgreSQL queries. Organization annotations, alert rules, unrelated apps and dashboard browsing are unavailable through the public link. Check the page after upgrading Grafana because the interactive view depends on its frontend.

To disable access immediately, revoke the Viewer token. Withdraw copies before removing the configuration if they should stay offline when you enable the organization again.
