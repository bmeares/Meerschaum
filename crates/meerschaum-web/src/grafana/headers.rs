//! Filter proxy request and response headers, including credentials and session cookies.

use axum::http::{HeaderMap, HeaderName, HeaderValue, header};

/// Headers never forwarded to Grafana: hop-by-hop ones, and anything a browser could use to
/// claim an identity (the auth-proxy headers) or Grafana's own credentials. `Host` is kept:
/// Grafana compares it with `Origin` before it accepts a change. The console's session cookie
/// stays here, and so do the cookies named in `dropped_cookies` (Grafana's own session, for a
/// signed-out request).
pub(super) fn forwarded_headers(
    headers: &HeaderMap,
    upgrade: bool,
    dropped_cookies: &[String],
) -> HeaderMap {
    const DROPPED: &[&str] = &[
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "proxy-authorization",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
        "content-length",
        "authorization",
        "x-grafana-org-id",
    ];
    let mut out = HeaderMap::new();
    for (name, value) in headers {
        let lower = name.as_str().to_ascii_lowercase();
        if DROPPED.contains(&lower.as_str()) || lower.starts_with("x-webauth-") {
            continue;
        }
        if lower == "cookie" {
            // The console's session stays here.
            let kept: Vec<&str> = value
                .to_str()
                .unwrap_or("")
                .split(';')
                .map(str::trim)
                .filter(|item| {
                    let name = item.split_once('=').map_or(*item, |(k, _)| k).trim();
                    !item.is_empty()
                        && name != crate::sessions::COOKIE
                        && !dropped_cookies.iter().any(|c| c.eq_ignore_ascii_case(name))
                })
                .collect();
            if let Ok(value) = HeaderValue::from_str(&kept.join("; "))
                && !kept.is_empty()
            {
                out.insert(header::COOKIE, value);
            }
            continue;
        }
        out.append(name.clone(), value.clone());
    }
    if upgrade {
        out.insert(header::CONNECTION, HeaderValue::from_static("upgrade"));
        if let Some(value) = headers.get(header::UPGRADE) {
            out.insert(header::UPGRADE, value.clone());
        }
    }
    out
}

pub(super) fn response_headers(headers: &reqwest::header::HeaderMap, upgrade: bool) -> HeaderMap {
    let mut out = HeaderMap::new();
    for (name, value) in headers {
        let lower = name.as_str().to_ascii_lowercase();
        let hop = matches!(
            lower.as_str(),
            "connection" | "keep-alive" | "transfer-encoding" | "upgrade" | "content-length"
        );
        if hop && !(upgrade && matches!(lower.as_str(), "connection" | "upgrade")) {
            continue;
        }
        if let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(name.as_str().as_bytes()),
            HeaderValue::from_bytes(value.as_bytes()),
        ) {
            out.append(name, value);
        }
    }
    out
}

pub(super) fn reqwest_headers(headers: &HeaderMap) -> reqwest::header::HeaderMap {
    let mut out = reqwest::header::HeaderMap::new();
    for (name, value) in headers {
        if let (Ok(name), Ok(value)) = (
            reqwest::header::HeaderName::from_bytes(name.as_str().as_bytes()),
            reqwest::header::HeaderValue::from_bytes(value.as_bytes()),
        ) {
            out.append(name, value);
        }
    }
    out
}
