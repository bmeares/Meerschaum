//! Interactive public Grafana dashboard commands (`publish dashboards`, `withdraw dashboards`,
//! `show dashboards`) for both local CLIs (`-i api:<label>`) and isolated team terminals
//! (in-band terminal requests per ADR 0015 / ADR 0017).

use meerschaum_connector_api::{
    APIConnector,
    client::{DashboardApiError, PublishOutcome, PublishedDashboard},
};
use meerschaum_core::SuccessTuple;
use meerschaum_core::access::same_team;
use meerschaum_core::terminal_request::{Status, Verb, is_dashboard_uid};
use serde_json::json;

use crate::builtin::ActionResult;
use crate::dispatch::Runtime;
use crate::format::rich::console::{Overflow, Renderable};
use crate::format::rich::style::StyleRef;
use crate::format::rich::table::{Column, HEAVY_HEAD, Table};
use crate::format::rich::text::Text;
use crate::value::ArgsMap;

use super::terminal_requests::{Bridge, ask_single};
use super::{check_noask, flag, info, instance_keys, session, string, warn, words, yes_no};

const PUBLIC_WARNING: &str = "Anyone with the link can see this dashboard copy, including its \
    saved values and queries, and query all data available to the public database user.";

fn requested_team(args: &ArgsMap) -> Result<Option<String>, String> {
    let from_team = string(args, "team")
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let tags = words(args, "tags");
    if tags.len() > 1 {
        return Err("Specify a single team with `--team <name>` (or `-t <name>`).".into());
    }
    let from_tag = tags
        .into_iter()
        .next()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    match (from_team, from_tag) {
        (Some(a), Some(b)) if !same_team(Some(&a), Some(&b)) => Err(format!(
            "Conflicting team options: `--team {a}` and `-t {b}`."
        )),
        (Some(t), _) | (_, Some(t)) => Ok(Some(t)),
        (None, None) => Ok(None),
    }
}

fn require_uid(args: &ArgsMap, verb: &str) -> Result<String, String> {
    let action = words(args, "action");
    let [uid] = action.as_slice() else {
        return Err(format!(
            "Provide one dashboard UID: `mrsm {verb} dashboards <uid> [--team <team>]`."
        ));
    };
    if !is_dashboard_uid(uid) {
        return Err(format!(
            "Invalid dashboard UID '{uid}': use 1-40 ASCII letters, digits, '-' or '_'."
        ));
    }
    Ok(uid.clone())
}

fn check_team_terminal_flags(
    args: &ArgsMap,
    terminal_team: &str,
    team: Option<&str>,
) -> Result<(), String> {
    if let Some(inst) = string(args, "mrsm_instance") {
        return Err(format!(
            "A team terminal manages dashboards on this server only, not '{inst}': run without `-i`."
        ));
    }
    if let Some(req_team) = team
        && !same_team(Some(req_team), Some(terminal_team))
    {
        return Err(format!(
            "A team terminal manages dashboards for team '{terminal_team}' only, not '{req_team}'."
        ));
    }
    Ok(())
}

fn no_bridge_reply(command: &str) -> SuccessTuple {
    SuccessTuple::fail(format!(
        "The server did not answer the terminal dashboard request. Use the Publish dashboards page \
         in the web console (`/grafana/publish`) or run `{command} -i api:<label>` from a local CLI."
    ))
}

fn load_api_connector(args: &ArgsMap, rt: &mut Runtime<'_>) -> Result<APIConnector, String> {
    let keys = instance_keys(args, rt);
    let (typ, label) = super::session::split_keys(&keys);
    if typ != "api" {
        if let Some(team) = super::lifecycle::team_scope(rt) {
            return Err(format!(
                "Dashboard publishing is not available from outside a bridged terminal in the \
                 sandbox of team '{team}'. Use the Publish dashboards page in the web console \
                 (`/grafana/publish`) or run from a local CLI with `-i api:<label>`."
            ));
        }
        return Err(
            "Select a Meerschaum API instance with `-i api:<label>` (or set `meerschaum:instance` \
             to an `api:` connector)."
                .into(),
        );
    }
    APIConnector::from_config(rt.config(), &label)
        .map_err(|e| format!("Could not load API connector 'api:{label}': {e}"))
}

fn render_dashboards(
    rt: &mut Runtime<'_>,
    items: &[PublishedDashboard],
    nopretty: bool,
) -> ActionResult {
    if nopretty {
        let json = serde_json::to_string_pretty(items).unwrap_or_else(|_| "[]".into());
        rt.print(&format!("{json}\n"));
        return Ok(SuccessTuple::success());
    }
    if items.is_empty() {
        info(rt, "No published dashboards found.");
        return Ok(SuccessTuple::success());
    }
    let text = rt.with_formatter(|f| {
        let mut table = Table::new();
        table.box_chars = Some(HEAVY_HEAD);
        table.header_style = StyleRef::Name("bold".into());
        for header in ["Team", "UID", "Title", "Public URL"] {
            table.add_column(Column {
                header: Text::plain_text(header),
                overflow: Overflow::Fold,
                ..Column::default()
            });
        }
        for item in items {
            table.add_row(vec![
                Some(Box::new(Text::plain_text(&item.team)) as Box<dyn Renderable>),
                Some(Box::new(Text::plain_text(&item.uid)) as Box<dyn Renderable>),
                Some(Box::new(Text::plain_text(&item.title)) as Box<dyn Renderable>),
                Some(Box::new(Text::plain_text(&item.url)) as Box<dyn Renderable>),
            ]);
        }
        f.console().print(&table)
    });
    rt.print(&text);
    Ok(SuccessTuple::success())
}

fn render_publish_outcome(
    rt: &mut Runtime<'_>,
    outcome: &PublishOutcome,
    full_url: &str,
    nopretty: bool,
) -> ActionResult {
    if nopretty {
        let doc = json!({
            "team": outcome.team,
            "team_id": outcome.team_id,
            "uid": outcome.uid,
            "url": full_url,
            "replaced": outcome.replaced,
        });
        let text = serde_json::to_string_pretty(&doc).unwrap_or_else(|_| doc.to_string());
        rt.print(&format!("{text}\n"));
        return Ok(SuccessTuple::success());
    }
    let verb = if outcome.replaced {
        "Updated"
    } else {
        "Published"
    };
    Ok(SuccessTuple::ok(format!(
        "{verb} dashboard '{}' for team '{}':\n    {full_url}\n\
         Anyone with this link can view the copy and query its public data source.",
        outcome.uid, outcome.team
    )))
}

/// `show dashboards [--team <team>] [-i api:<label>]`.
pub fn show_dashboards(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    if !words(args, "action").is_empty() {
        return Ok(SuccessTuple::fail(
            "`show dashboards` takes no positional arguments; filter by team with `--team <name>`.",
        ));
    }
    let team = match requested_team(args) {
        Ok(team) => team,
        Err(msg) => return Ok(SuccessTuple::fail(msg)),
    };
    let nopretty = flag(args, "nopretty");

    if let Some(bridge) = Bridge::find(rt) {
        let terminal_team = super::lifecycle::team_scope(rt).unwrap_or_default();
        if let Err(msg) = check_team_terminal_flags(args, &terminal_team, team.as_deref()) {
            return Ok(SuccessTuple::fail(msg));
        }
        let Some(reply) = ask_single(bridge, Verb::DashboardShow, "", nopretty) else {
            return Ok(no_bridge_reply("mrsm show dashboards"));
        };
        if reply.status != Status::Done {
            return Ok(SuccessTuple::fail(reply.message));
        }
        let items: Vec<PublishedDashboard> = match serde_json::from_str(&reply.message) {
            Ok(items) => items,
            Err(_) => {
                return Ok(SuccessTuple::fail(
                    "Invalid dashboard list received from server.",
                ));
            }
        };
        return render_dashboards(rt, &items, nopretty);
    }

    let api = match load_api_connector(args, rt) {
        Ok(api) => api,
        Err(msg) => return Ok(SuccessTuple::fail(msg)),
    };
    let mut items = match session(rt).block_on(api.list_published_dashboards(team.as_deref())) {
        Ok(items) => items,
        Err(err) => return Ok(SuccessTuple::fail(err.into_message())),
    };
    for item in &mut items {
        item.url = api.absolute_url(&item.url);
    }
    render_dashboards(rt, &items, nopretty)
}

/// `publish dashboards <uid> [--team <team>] [-y|-f] [-i api:<label>]`.
pub fn publish_dashboards(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let uid = match require_uid(args, "publish") {
        Ok(uid) => uid,
        Err(msg) => return Ok(SuccessTuple::fail(msg)),
    };
    let team = match requested_team(args) {
        Ok(team) => team,
        Err(msg) => return Ok(SuccessTuple::fail(msg)),
    };
    let yes = flag(args, "yes");
    let force = flag(args, "force");
    let noask = check_noask(rt, flag(args, "noask"));
    let nopretty = flag(args, "nopretty");
    let auto_overwrite = yes || force;
    let skip_initial_confirm = yes || force || noask;

    if let Some(bridge) = Bridge::find(rt) {
        let terminal_team = super::lifecycle::team_scope(rt).unwrap_or_default();
        if let Err(msg) = check_team_terminal_flags(args, &terminal_team, team.as_deref()) {
            return Ok(SuccessTuple::fail(msg));
        }
        warn(rt, PUBLIC_WARNING);
        if !skip_initial_confirm
            && !yes_no(
                rt,
                &format!("Publish dashboard '{uid}' for team '{terminal_team}'?"),
                "n",
                false,
                false,
            )?
        {
            return Ok(SuccessTuple::fail("Dashboard was not published."));
        }
        let first_payload = if auto_overwrite {
            format!("{uid};overwrite")
        } else {
            uid.clone()
        };
        let Some(mut reply) = ask_single(bridge, Verb::DashboardPublish, &first_payload, nopretty)
        else {
            return Ok(no_bridge_reply(&format!("mrsm publish dashboards {uid}")));
        };
        if reply.status == Status::Conflict {
            if auto_overwrite || noask {
                return Ok(SuccessTuple::fail(reply.message));
            }
            warn(rt, &reply.message);
            if !yes_no(
                rt,
                &format!(
                    "Overwrite the existing public copy of dashboard '{uid}' for team '{terminal_team}'?"
                ),
                "n",
                false,
                false,
            )? {
                return Ok(SuccessTuple::fail("Dashboard was not overwritten."));
            }
            let Some(second) = ask_single(
                bridge,
                Verb::DashboardPublish,
                &format!("{uid};overwrite"),
                nopretty,
            ) else {
                return Ok(no_bridge_reply(&format!("mrsm publish dashboards {uid}")));
            };
            reply = second;
        }
        if reply.status != Status::Done {
            return Ok(SuccessTuple::fail(reply.message));
        }
        return match serde_json::from_str::<PublishOutcome>(&reply.message) {
            Ok(outcome) => render_publish_outcome(rt, &outcome, &outcome.url, nopretty),
            Err(_) => Ok(SuccessTuple::ok(reply.message)),
        };
    }

    let api = match load_api_connector(args, rt) {
        Ok(api) => api,
        Err(msg) => return Ok(SuccessTuple::fail(msg)),
    };
    warn(rt, PUBLIC_WARNING);
    if !skip_initial_confirm
        && !yes_no(
            rt,
            &format!("Publish dashboard '{uid}'?"),
            "n",
            false,
            false,
        )?
    {
        return Ok(SuccessTuple::fail("Dashboard was not published."));
    }
    let sess = session(rt);
    let outcome = match sess.block_on(api.publish_dashboard(&uid, team.as_deref(), auto_overwrite))
    {
        Ok(outcome) => outcome,
        Err(DashboardApiError::AlreadyPublished(msg)) => {
            if auto_overwrite || noask {
                return Ok(SuccessTuple::fail(msg));
            }
            warn(rt, &msg);
            if !yes_no(
                rt,
                &format!("Overwrite the existing public copy of dashboard '{uid}'?"),
                "n",
                false,
                false,
            )? {
                return Ok(SuccessTuple::fail("Dashboard was not overwritten."));
            }
            match sess.block_on(api.publish_dashboard(&uid, team.as_deref(), true)) {
                Ok(outcome) => outcome,
                Err(err) => return Ok(SuccessTuple::fail(err.into_message())),
            }
        }
        Err(DashboardApiError::Message(msg)) => return Ok(SuccessTuple::fail(msg)),
    };
    let full_url = api.absolute_url(&outcome.url);
    render_publish_outcome(rt, &outcome, &full_url, nopretty)
}

/// `withdraw dashboards <uid> [--team <team>] [-y|-f|--noask] [-i api:<label>]`.
pub fn withdraw_dashboards(args: &ArgsMap, rt: &mut Runtime<'_>) -> ActionResult {
    let uid = match require_uid(args, "withdraw") {
        Ok(uid) => uid,
        Err(msg) => return Ok(SuccessTuple::fail(msg)),
    };
    let team = match requested_team(args) {
        Ok(team) => team,
        Err(msg) => return Ok(SuccessTuple::fail(msg)),
    };
    let yes = flag(args, "yes");
    let force = flag(args, "force");
    let noask = check_noask(rt, flag(args, "noask"));
    let nopretty = flag(args, "nopretty");
    let skip_confirm = yes || force || noask;

    if let Some(bridge) = Bridge::find(rt) {
        let terminal_team = super::lifecycle::team_scope(rt).unwrap_or_default();
        if let Err(msg) = check_team_terminal_flags(args, &terminal_team, team.as_deref()) {
            return Ok(SuccessTuple::fail(msg));
        }
        if !skip_confirm
            && !yes_no(
                rt,
                &format!(
                    "Withdraw the public copy of dashboard '{uid}' from team '{terminal_team}'?"
                ),
                "n",
                false,
                false,
            )?
        {
            return Ok(SuccessTuple::fail("Dashboard was not withdrawn."));
        }
        let Some(reply) = ask_single(bridge, Verb::DashboardWithdraw, &uid, nopretty) else {
            return Ok(no_bridge_reply(&format!("mrsm withdraw dashboards {uid}")));
        };
        if reply.status != Status::Done {
            return Ok(SuccessTuple::fail(reply.message));
        }
        if nopretty {
            let doc = json!({"detail": reply.message});
            let text = serde_json::to_string_pretty(&doc).unwrap_or_else(|_| doc.to_string());
            rt.print(&format!("{text}\n"));
            return Ok(SuccessTuple::success());
        }
        return Ok(SuccessTuple::ok(reply.message));
    }

    let api = match load_api_connector(args, rt) {
        Ok(api) => api,
        Err(msg) => return Ok(SuccessTuple::fail(msg)),
    };
    if !skip_confirm
        && !yes_no(
            rt,
            &format!("Withdraw the public copy of dashboard '{uid}'?"),
            "n",
            false,
            false,
        )?
    {
        return Ok(SuccessTuple::fail("Dashboard was not withdrawn."));
    }
    let detail = match session(rt).block_on(api.withdraw_dashboard(&uid, team.as_deref())) {
        Ok(detail) => detail,
        Err(err) => return Ok(SuccessTuple::fail(err.into_message())),
    };
    if nopretty {
        let doc = json!({"detail": detail});
        let text = serde_json::to_string_pretty(&doc).unwrap_or_else(|_| doc.to_string());
        rt.print(&format!("{text}\n"));
        return Ok(SuccessTuple::success());
    }
    Ok(SuccessTuple::ok(detail))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::value::PyValue;

    #[test]
    fn requested_team_reads_team_or_single_t_flag_and_rejects_conflicts() {
        let mut args = ArgsMap::new();
        assert_eq!(requested_team(&args), Ok(None));

        args.insert("team".into(), PyValue::Str("Lab".into()));
        assert_eq!(requested_team(&args), Ok(Some("Lab".into())));

        args.insert("tags".into(), PyValue::str_list(&["lab"]));
        assert_eq!(requested_team(&args), Ok(Some("Lab".into())));

        args.insert("tags".into(), PyValue::str_list(&["Other"]));
        assert!(requested_team(&args).is_err());

        let mut short_only = ArgsMap::new();
        short_only.insert("tags".into(), PyValue::str_list(&["Lab"]));
        assert_eq!(requested_team(&short_only), Ok(Some("Lab".into())));

        short_only.insert("tags".into(), PyValue::str_list(&["Lab", "Other"]));
        assert!(requested_team(&short_only).is_err());
    }

    #[test]
    fn team_terminal_guard_rejects_instance_and_other_teams() {
        let mut args = ArgsMap::new();
        assert!(check_team_terminal_flags(&args, "Lab", None).is_ok());
        assert!(check_team_terminal_flags(&args, "Lab", Some("lab")).is_ok());
        assert!(check_team_terminal_flags(&args, "Lab", Some("Other")).is_err());

        args.insert("mrsm_instance".into(), PyValue::Str("api:main".into()));
        assert!(check_team_terminal_flags(&args, "Lab", None).is_err());
    }

    #[test]
    fn require_uid_validates_grafana_uid_rules() {
        let mut args = ArgsMap::new();
        assert!(require_uid(&args, "publish").is_err());

        args.insert("action".into(), PyValue::str_list(&["rivers-1_a"]));
        assert_eq!(require_uid(&args, "publish"), Ok("rivers-1_a".into()));

        args.insert("action".into(), PyValue::str_list(&["../escape"]));
        assert!(require_uid(&args, "publish").is_err());

        args.insert("action".into(), PyValue::str_list(&["a", "b"]));
        assert!(require_uid(&args, "publish").is_err());
    }
}
