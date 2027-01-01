//! Grafana validates external share tokens, even when anonymous organization access is off.
//! Restrict this exception to the public reader, its assets and saved panel queries.

use super::settings::PATH;
use axum::body::Body;
use axum::extract::Request;
use axum::http::{HeaderMap, Method, StatusCode, header};
use std::time::Duration;

pub(super) fn asset(path: &str) -> bool {
    path.strip_prefix("/public/").is_some_and(|file| {
        file.split('/').all(|part| {
            !matches!(part, "" | "." | "..")
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"-_.@+".contains(&b))
        })
    })
}

pub(super) fn external(req: &Request) -> bool {
    if req.headers().contains_key(header::UPGRADE) {
        return false;
    }
    let Some(path) = req.uri().path().strip_prefix(PATH) else {
        return false;
    };
    let read = matches!(*req.method(), Method::GET | Method::HEAD);
    if read && asset(path) {
        return true;
    }
    let token = |s: &str| s.len() == 32 && s.bytes().all(|b| b.is_ascii_hexdigit());
    match path.split('/').collect::<Vec<_>>().as_slice() {
        ["", "public-dashboards", id]
        | ["", "public-dashboards", id, ""]
        | ["", "api", "public", "dashboards", id]
        | ["", "api", "public", "dashboards", id, "annotations"] => read && token(id),
        [
            "",
            "api",
            "public",
            "dashboards",
            id,
            "panels",
            panel,
            "query",
        ] => req.method() == Method::POST && token(id) && panel.parse::<u32>().is_ok(),
        _ => false,
    }
}

/// Build an identity-free request from scratch. Never pass session or proxy credentials
/// (including custom Grafana cookie names), request overrides or an upgrade.
pub(super) fn public_headers(headers: &HeaderMap) -> HeaderMap {
    let mut out = HeaderMap::new();
    for name in [
        header::ACCEPT,
        header::ACCEPT_LANGUAGE,
        header::CONTENT_TYPE,
        header::IF_NONE_MATCH,
        header::IF_MODIFIED_SINCE,
    ] {
        if let Some(value) = headers.get(&name) {
            out.insert(name, value.clone());
        }
    }
    out
}

pub(super) async fn query_body(body: Body) -> Result<axum::body::Bytes, StatusCode> {
    tokio::time::timeout(Duration::from_secs(15), axum::body::to_bytes(body, 1 << 20))
        .await
        .map_err(|_| StatusCode::REQUEST_TIMEOUT)?
        .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)
}
