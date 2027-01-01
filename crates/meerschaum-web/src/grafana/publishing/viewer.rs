//! Serve a Grafana UI confined to one published copy. The browser never gets the
//! service account token. Every query rechecks the copy, its organization and the
//! only data source the operator approved for anonymous visitors.
use super::*;

async fn bounded(mut response: reqwest::Response) -> ResultCode<Vec<u8>> {
    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| BUSY)? {
        if bytes.len() + chunk.len() > 8 * 1024 * 1024 {
            return Err(StatusCode::BAD_GATEWAY);
        }
        bytes.extend_from_slice(&chunk);
    }
    Ok(bytes)
}

async fn read(request: reqwest::RequestBuilder) -> ResultCode<Json> {
    let res = request
        .timeout(Duration::from_secs(10))
        .send()
        .await
        .map_err(|_| BUSY)?;
    if res.status() != StatusCode::OK {
        return Err(CLOSED);
    }
    serde_json::from_slice(&bounded(res).await?).map_err(|_| BUSY)
}

pub(super) async fn asset(state: &WebState, rest: &str, req: Request) -> ResultCode<Response> {
    let client = state
        .grafana
        .as_ref()
        .ok_or(CLOSED)?
        .client
        .as_ref()
        .map_err(|_| BUSY)?;
    let res = client
        .http
        .request(
            req.method().clone(),
            format!("{}{PATH}/{rest}", client.settings.url),
        )
        .headers(sharing::public_headers(req.headers()))
        .send()
        .await
        .map_err(|_| BUSY)?;
    let mut headers = response_headers(res.headers(), false);
    headers.remove(header::SET_COOKIE);
    Ok((res.status(), headers, Body::from_stream(res.bytes_stream())).into_response())
}

impl Site<'_> {
    fn get(&self, token: &str, path: &str) -> reqwest::RequestBuilder {
        self.client
            .http
            .get(format!("{}{path}", self.client.settings.url))
            .bearer_auth(token)
    }

    pub(super) async fn viewer(&self) -> ResultCode<(u64, String)> {
        let cfg = &self.config;
        // A missing or stale anonymous policy is not proof of disabled access.
        let (status, settings) = self
            .client
            .call(Method::GET, "/api/admin/settings", None, None)
            .await
            .map_err(|_| BUSY)?;
        let enabled = &settings["auth.anonymous"]["enabled"];
        if status != 200 || !(enabled == false || enabled == "false") {
            return Err(CLOSED);
        }
        let token = tokio::fs::read_to_string(&cfg.viewer_token_file)
            .await
            .map_err(|_| BUSY)?;
        let token = token.trim();
        if token.is_empty() {
            return Err(CLOSED);
        }
        let user = read(self.get(token, "/api/user")).await?;
        let id = user["uid"]
            .as_str()
            .and_then(|s| s.strip_prefix("service-account:"))
            .and_then(|s| s.parse::<u64>().ok())
            .ok_or(CLOSED)?;
        if user["orgId"] != cfg.org_id || user["isGrafanaAdmin"] != false {
            return Err(CLOSED);
        }
        let account = self
            .client
            .admin(
                Method::GET,
                &format!("/api/serviceaccounts/{id}"),
                cfg.org_id,
                None,
            )
            .await?;
        if account["role"] != "Viewer"
            || account["orgId"] != cfg.org_id
            || account["isDisabled"] != false
            || account["id"] != id
        {
            return Err(CLOSED);
        }
        let sources = read(self.get(token, "/api/datasources")).await?;
        let [source] = sources.as_array().ok_or(CLOSED)?.as_slice() else {
            return Err(CLOSED);
        };
        if source["uid"] != cfg.public_uid
            || source["orgId"] != cfg.org_id
            || source["type"] != POSTGRES
            || source["user"] != cfg.database_user
            || source["url"] != cfg.database_url
            || source["jsonData"]["database"] != cfg.database
            || source["database"]
                .as_str()
                .is_some_and(|db| !db.is_empty() && db != cfg.database)
            || source["access"] != "proxy"
        {
            return Err(CLOSED);
        }
        Ok((id, token.to_owned()))
    }

    pub(super) async fn serve(&self, rest: &str, req: Request) -> ResultCode<Response> {
        // Do not expose the organization's annotations, alert rules, user history or
        // plugin settings. Grafana asks for these even in kiosk mode.
        if req.method() == Method::GET {
            let empty = match rest {
                "api/annotations" | "api/plugins" => Some(json!([])),
                "api/prometheus/grafana/api/v1/rules" => {
                    Some(json!({"status":"success","data":{"groups":[]}}))
                }
                "api/login/ping" => Some(json!({"message":"Logged in"})),
                _ => None,
            };
            if let Some(body) = empty {
                return Ok(axum::Json(body).into_response());
            }
        }
        let page = matches!(rest.split('/').collect::<Vec<_>>().as_slice(),
            ["d",dash,slug] if *dash==self.dashboard && !slug.is_empty() && slug.len()<=256
                && slug.bytes().all(|b|b.is_ascii_alphanumeric() || b"-_".contains(&b)));
        let query = rest == "api/ds/query" && req.method() == Method::POST;
        let legacy = rest == self.dashboard_path().trim_start_matches('/');
        let resource = ["v1", "v1beta1", "v2", "v2beta1"].iter().any(|v| {
            rest.strip_suffix("/dto").unwrap_or(rest)
                == format!(
                    "apis/dashboard.grafana.app/{v}/namespaces/org-{}/dashboards/{}",
                    self.config.org_id, self.dashboard
                )
        });
        if !query && (req.method() != Method::GET || !(page || legacy || resource)) {
            return Err(CLOSED);
        }
        // Finish the upload before checking the live grant and dashboard. A slow
        // request must not retain authority from before a withdrawal.
        let body = if query {
            Some(sharing::query_body(req.into_body()).await?)
        } else {
            None
        };
        let (_, token) = self.viewer().await?;
        let mut doc = read(self.get(&token, &self.dashboard_path())).await?;
        if !self.published(&doc) {
            return Err(CLOSED);
        }
        if legacy || resource {
            if resource {
                doc = read(self.get(&token, &format!("/{rest}"))).await?;
            }
            // Grafana follows the canonical dashboard URL returned with its metadata.
            // Keep that navigation inside this publication, including on slug changes.
            for key in ["access", "meta"] {
                if let Some(path) = doc[key]["url"]
                    .as_str()
                    .and_then(|url| url.strip_prefix(PATH))
                {
                    doc[key]["url"] = json!(format!("{}{path}", self.prefix));
                }
            }
            return Ok(axum::Json(doc).into_response());
        }
        if let Some(body) = body {
            let mut payload: Json =
                serde_json::from_slice(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
            let queries = payload["queries"].as_array().ok_or(CLOSED)?;
            if queries.is_empty()
                || queries.len() > 64
                || queries.iter().any(|q| {
                    q["datasource"]["uid"] != self.config.public_uid
                        || q["datasource"]["type"] != POSTGRES
                })
            {
                return Err(CLOSED);
            }
            // Ignore legacy numeric IDs from the source organization. Select the
            // authorized public source by UID alone.
            if let Some(items) = payload["queries"].as_array_mut() {
                for item in items.iter_mut().filter_map(Json::as_object_mut) {
                    item.retain(|key, _| !key.eq_ignore_ascii_case("datasourceId"));
                }
            }
            let res = self
                .client
                .http
                .post(format!("{}/api/ds/query", self.client.settings.url))
                .bearer_auth(token)
                .json(&payload)
                .timeout(Duration::from_secs(60))
                .send()
                .await
                .map_err(|_| BUSY)?;
            return Ok((
                res.status(),
                [(header::CONTENT_TYPE, "application/json")],
                Body::from_stream(res.bytes_stream()),
            )
                .into_response());
        }
        let res = self
            .get(&token, &format!("{PATH}/{rest}"))
            .timeout(Duration::from_secs(15))
            .send()
            .await
            .map_err(|_| BUSY)?;
        if res.status() != StatusCode::OK {
            return Err(CLOSED);
        }
        let html = String::from_utf8(bounded(res).await?).map_err(|_| BUSY)?;
        Ok(Html(scope_page(&html, &self.prefix)?).into_response())
    }
}

/// Keep Grafana's router, chunks and API under this copy's prefix. Suppress preloading
/// unrelated apps (and their private settings) on the public page. Grafana renders a JSON
/// object on the settings line. Preserve script escaping when re-encoding it.
fn scope_page(html: &str, prefix: &str) -> ResultCode<String> {
    const BASE: &str = r#"<base href="/grafana/""#;
    let (start, tail) = html.split_once("window.grafanaBootData = {").ok_or(BUSY)?;
    if !start.contains(BASE) {
        return Err(BUSY);
    }
    // Permissions inside the user JSON include strings like "provisioning.settings:read".
    // Match the JavaScript property at the start of a line, allowing different indentation.
    let rest = tail
        .match_indices('\n')
        .find_map(|(i, _)| tail[i + 1..].trim_start().strip_prefix("settings:"))
        .ok_or(BUSY)?;
    let user = &tail[..tail.len() - rest.len()];
    let mut stream = serde_json::Deserializer::from_str(rest).into_iter::<Json>();
    let mut settings = stream.next().ok_or(BUSY)?.map_err(|_| BUSY)?;
    let rest = &rest[stream.byte_offset()..];
    if settings["appSubUrl"] != PATH {
        return Err(BUSY);
    }
    settings["appSubUrl"] = json!(prefix);
    settings["apps"] = json!({});
    let encoded = settings
        .to_string()
        .replace('<', "\\u003c")
        .replace('>', "\\u003e")
        .replace('&', "\\u0026");
    let start = start.replace(BASE, &format!(r#"<base href="{prefix}/""#));
    Ok(format!(
        "{start}window.grafanaBootData = {{{user} {encoded}{rest}"
    ))
}
