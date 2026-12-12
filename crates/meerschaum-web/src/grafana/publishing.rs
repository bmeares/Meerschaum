//! Opt-in interactive dashboards. Each publication lives in a separate, operator-owned
//! Grafana organization. Visitors may query the entire public PostgreSQL source, so the
//! database grants of its dedicated login are the data boundary. A public request never
//! carries a console session, an auth-proxy login or administrator credentials upstream.

use super::*;
use axum::http::Method;
use axum::response::Html;
use serde::Deserialize;

mod viewer;

const PUBLISHED: &str = "/grafana/published";
const MANAGE: &str = "/grafana/publish";
const POSTGRES: &str = "grafana-postgresql-datasource";

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Publication {
    org_id: i64,
    viewer_token_file: PathBuf,
    source_uid: String,
    public_uid: String,
    database_user: String,
}

fn uid(s: &str) -> bool {
    (1..=40).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
}

type ResultCode<T> = Result<T, StatusCode>;
const CLOSED: StatusCode = StatusCode::NOT_FOUND;
const BUSY: StatusCode = StatusCode::SERVICE_UNAVAILABLE;

struct Site<'a> {
    config: Publication,
    client: &'a GrafanaClient,
    team: Team,
    private: i64,
    dashboard: &'a str,
    prefix: String,
}

impl<'a> Site<'a> {
    async fn load(state: &'a WebState, id: &str, dashboard: &'a str) -> ResultCode<Self> {
        let client = state
            .grafana
            .as_ref()
            .ok_or(CLOSED)?
            .client
            .as_ref()
            .map_err(|_| BUSY)?;
        let settings = state
            .server
            .config
            .grafana
            .get("public_dashboards")
            .and_then(Value::as_map)
            .ok_or(CLOSED)?;
        let config: Publication = serde_json::from_value(
            serde_json::to_value(settings.get(id).ok_or(CLOSED)?).map_err(|_| BUSY)?,
        )
        .map_err(|_| BUSY)?;
        if !uid(dashboard)
            || !uid(id)
            || !uid(&config.source_uid)
            || !uid(&config.public_uid)
            || config.org_id <= MAIN_ORG_ID
            || config.database_user.trim().is_empty()
            || !config.viewer_token_file.is_absolute()
            || settings
                .values()
                .filter(|v| v.get("org_id").and_then(Value::as_i64) == Some(config.org_id))
                .count()
                != 1
        {
            return Err(CLOSED);
        }
        let teams = state
            .server
            .instance()
            .get_teams()
            .await
            .map_err(|_| BUSY)?;
        let team = teams
            .iter()
            .find(|t| !t.is_everyone() && t.id.as_deref() == Some(id))
            .ok_or(CLOSED)?;
        let private = team_org_id(team)
            .filter(|org| *org > MAIN_ORG_ID)
            .ok_or(CLOSED)?;
        if teams.iter().any(|t| {
            team_org_id(t) == Some(config.org_id)
                || (t.id != team.id && team_org_id(t) == Some(private))
        }) {
            return Err(CLOSED);
        }
        Ok(Self {
            client,
            config,
            team: team.clone(),
            private,
            dashboard,
            prefix: format!("{PUBLISHED}/{id}/{dashboard}"),
        })
    }

    async fn admin(
        &self,
        method: Method,
        path: &str,
        org: i64,
        body: Option<Json>,
    ) -> ResultCode<Json> {
        let (status, json) = self
            .client
            .call(method, path, Some(org), body)
            .await
            .map_err(|_| BUSY)?;
        match status {
            200..=299 => Ok(json),
            404 => Err(CLOSED),
            _ => Err(StatusCode::BAD_GATEWAY),
        }
    }

    fn dashboard_path(&self) -> String {
        format!("/api/dashboards/uid/{}", self.dashboard)
    }

    fn marker(&self) -> String {
        format!(
            "mrsm-public-{}",
            self.team.id.as_deref().unwrap_or_default()
        )
    }

    fn published(&self, doc: &Json) -> bool {
        doc["dashboard"]["uid"] == self.dashboard
            && doc["dashboard"]["tags"]
                .as_array()
                .is_some_and(|tags| tags.contains(&json!(self.marker())))
    }

    async fn update(&self, withdraw: bool, viewer_id: u64) -> ResultCode<Response> {
        let path = self.dashboard_path();
        let org = self.config.org_id;
        let old = self.admin(Method::GET, &path, org, None).await;
        let existing = match old {
            Ok(doc) if self.published(&doc) => Some(doc),
            Ok(_) => return Err(StatusCode::CONFLICT),
            Err(CLOSED) if !withdraw => None,
            Err(code) => return Err(code),
        };
        if withdraw {
            self.admin(Method::DELETE, &path, org, None).await?;
            return Ok("Dashboard withdrawn.".into_response());
        }
        let source = self.admin(Method::GET, &path, self.private, None).await?;
        let mut copy = source["dashboard"].clone();
        if copy["uid"] != self.dashboard || !copy["panels"].is_array() {
            return Err(StatusCode::UNPROCESSABLE_ENTITY);
        }
        self.config.map_sources(&mut copy)?;
        copy["id"] = existing
            .as_ref()
            .map(|d| d["dashboard"]["id"].clone())
            .unwrap_or_default();
        copy["version"] = existing
            .as_ref()
            .map(|d| d["dashboard"]["version"].clone())
            .unwrap_or(json!(0));
        copy["tags"] = json!([self.marker()]);
        self.admin(
            Method::POST,
            "/api/dashboards/db",
            org,
            Some(json!({"dashboard":copy,"overwrite":false})),
        )
        .await?;
        // Grafana service accounts may need an explicit dashboard grant even with
        // the Viewer role. Limit the copy to this account and organization admins.
        self.admin(
            Method::POST,
            &format!("{path}/permissions"),
            org,
            Some(json!({"items":[{"userId":viewer_id,"permission":1}]})),
        )
        .await?;
        Ok(Html(format!(
            "<p>Dashboard published.</p><a href=\"{}/d/{}/view?kiosk\">Open public dashboard</a>",
            self.prefix, self.dashboard
        ))
        .into_response())
    }
}

impl Publication {
    /// Rewrite explicit references in panels, nested rows, targets and variable definitions.
    /// A datasource variable resolves in the public organization, which has only one source.
    fn map_sources(&self, value: &mut Json) -> ResultCode<()> {
        match value {
            Json::Array(items) => {
                for item in items {
                    self.map_sources(item)?;
                }
            }
            Json::Object(fields) => {
                if let Some(ds) = fields.get_mut("datasource").filter(|v| !v.is_null()) {
                    let id = ds["uid"].as_str().ok_or(StatusCode::UNPROCESSABLE_ENTITY)?;
                    if id == self.source_uid {
                        *ds = json!({"type":POSTGRES,"uid":self.public_uid});
                    } else if id != "-- Grafana --" && !id.starts_with('$') {
                        return Err(StatusCode::UNPROCESSABLE_ENTITY);
                    }
                }
                for item in fields.values_mut() {
                    self.map_sources(item)?;
                }
            }
            _ => {}
        }
        Ok(())
    }
}

pub(super) async fn handle(state: &WebState, req: Request) -> ResultCode<Response> {
    let path = req.uri().path().to_owned();
    if path == MANAGE && req.method() == Method::GET {
        return chooser(state, req).await;
    }
    let (manage, tail) = if let Some(tail) = path.strip_prefix("/grafana/publish/") {
        (true, tail)
    } else {
        (
            false,
            path.strip_prefix("/grafana/published/").ok_or(CLOSED)?,
        )
    };
    let (id, tail) = tail.split_once('/').ok_or(CLOSED)?;
    let (dashboard, rest) = tail.split_once('/').unwrap_or((tail, ""));
    if req.headers().contains_key(header::UPGRADE) {
        return Err(CLOSED);
    }
    if !manage
        && matches!(*req.method(), Method::GET | Method::HEAD)
        && sharing::asset(&format!("/{rest}"))
    {
        return viewer::asset(state, rest, req).await;
    }
    let site = Site::load(state, id, dashboard).await?;
    if !manage {
        return site.serve(rest, req).await;
    }
    let username = signed_in(state, req.headers()).await?;
    if site.team.role_of(&username) != Some(TeamRole::Manager) {
        return Err(StatusCode::FORBIDDEN);
    }
    match (req.method(), rest) {
        (&Method::GET, "") => {
            let action = format!("{MANAGE}/{id}/{dashboard}");
            let team = ammonia::clean_text(&site.team.name);
            let body = format!(
                r#"<h1>Publish <code>{dashboard}</code> from {team}</h1>
<p>Anyone can read the copy, including its saved values and queries, and query all data available to the public database user. Review the saved dashboard before publishing.</p>
<form method="post" action="{action}/save"><button>Publish or update public copy</button></form>
<form method="post" action="{action}/withdraw"><button>Withdraw public copy</button></form>"#
            );
            Ok(page(&body))
        }
        (&Method::POST, "save" | "withdraw") => {
            if !req
                .headers()
                .get("sec-fetch-site")
                .is_some_and(|v| v == "same-origin")
            {
                return Err(StatusCode::FORBIDDEN);
            }
            let _guard = state
                .grafana
                .as_ref()
                .ok_or(CLOSED)?
                .publication_lock
                .try_lock()
                .map_err(|_| StatusCode::CONFLICT)?;
            let (viewer_id, _) = site.viewer().await?;
            site.update(rest == "withdraw", viewer_id).await
        }
        _ => Err(CLOSED),
    }
}

async fn signed_in(state: &WebState, headers: &HeaderMap) -> ResultCode<String> {
    if state.server.config.no_auth {
        return Err(StatusCode::FORBIDDEN);
    }
    let session = crate::session(state, headers).await?;
    crate::bound_username(&state.server, &session)
        .await
        .map_err(|_| BUSY)?
        .ok_or(StatusCode::UNAUTHORIZED)
}

fn page(body: &str) -> Response {
    Html(format!(r#"<!doctype html><html lang="en"><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>Publish a Grafana dashboard</title>
<style>body{{color-scheme:light dark;background:Canvas;color:CanvasText;max-width:38rem;margin:8vh auto;padding:1rem;font:1rem/1.6 system-ui}}h1{{line-height:1.25}}button,input,select{{display:block;font:inherit;margin:.5rem 0 1rem;padding:.45rem .8rem}}button{{cursor:pointer}}button:first-child{{font-weight:600}}a{{color:LinkText}}</style>
<main>{body}</main></html>"#)).into_response()
}

#[derive(Deserialize)]
struct Selection {
    team: String,
    dashboard: String,
}

async fn chooser(state: &WebState, req: Request) -> ResultCode<Response> {
    let username = signed_in(state, req.headers()).await?;
    let config = state
        .server
        .config
        .grafana
        .get("public_dashboards")
        .and_then(Value::as_map)
        .ok_or(CLOSED)?;
    let teams = state
        .server
        .instance()
        .get_teams()
        .await
        .map_err(|_| BUSY)?;
    let mut options = String::new();
    for team in teams {
        let Some(id) = team
            .id
            .as_deref()
            .filter(|id| uid(id) && config.contains_key(*id))
        else {
            continue;
        };
        if team.is_everyone() || team.role_of(&username) != Some(TeamRole::Manager) {
            continue;
        }
        let name = ammonia::clean_text(&team.name);
        options.push_str(&format!(r#"<option value="{id}">{name}</option>"#));
    }
    if options.is_empty() {
        return Err(StatusCode::FORBIDDEN);
    }
    if req.uri().query().is_some() {
        let axum::extract::Query(Selection { team, dashboard }) =
            axum::extract::Query::try_from_uri(req.uri()).map_err(|_| StatusCode::BAD_REQUEST)?;
        if !uid(&team) || !uid(&dashboard) {
            return Err(StatusCode::BAD_REQUEST);
        }
        return Ok(Redirect::to(&format!("{MANAGE}/{team}/{dashboard}")).into_response());
    }
    Ok(page(&format!(
        r#"<h1>Publish a Grafana dashboard</h1>
<p>Save your dashboard in Grafana first. Copy its UID from the address immediately after <code>/d/</code>.</p>
<form><label>Team<select name="team">{options}</select></label>
<label>Dashboard UID<input name="dashboard" required maxlength="40" pattern="[A-Za-z0-9_\-]+"></label>
<button>Review sharing</button></form>"#
    )))
}
