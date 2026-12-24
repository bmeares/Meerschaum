//! Compressed responses (zstd or gzip, by `Accept-Encoding`) for the two kinds of response that
//! gain from it. Everything else leaves the server as its handler wrote it.
//!
//! **Assets** (`Class::Asset`): the static files (`/static/*`), the console's scripts and styles
//! (`/dash/assets/*`, `/dash/_dash-component-suites/*`, the plugin pages' Plotly.js), its callback
//! list and the API docs. The
//! body is read whole and named by its content (`ETag: "<hash>"`, `"<hash>-zstd"`,
//! `"<hash>-gzip"`: one strong tag per representation), and the server answers `If-None-Match`
//! itself. The compressed bytes are kept in memory by that hash, so each file is compressed once
//! per coding, whoever serves it (this server or the Python API host).
//!
//! **Data** (`Class::Data`): the JSON and CSV of `/pipes`, `/pipelines` and `/engine` and the
//! console's entry page (`/dash`, `/dash/login`, whose text no request can influence), with the
//! codings' fastest levels, and only when the body is already complete in memory: a streamed body
//! is never held back. A client on this machine gets data as it is (compressing for a loopback
//! connection only costs time).
//!
//! What is left alone, on purpose: event streams, websockets, logs and terminals (they must not
//! wait for a compressor), and every response that can hold a secret next to text its caller
//! chose, whose compressed length would tell an attacker about the secret (BREACH): `/login`,
//! `/tokens`, `/users`, `/connectors`, the `/execute` family, plugin routes, and the console's
//! callbacks (`POST /dash/_dash-update-component`), which echo their inputs and carry new tokens
//! and session state under the session cookie. The data routes are read with an `Authorization`
//! header, which another site cannot make a browser send.

use std::io::Write as _;
use std::sync::{Arc, Mutex, PoisonError};

use axum::body::{Body, Bytes, HttpBody as _};
use axum::extract::{ConnectInfo, Request, State};
use axum::http::{HeaderMap, HeaderValue, Method, StatusCode, header, response};
use axum::middleware::Next;
use axum::response::{IntoResponse as _, Response};
use indexmap::IndexMap;
use sha2::{Digest as _, Sha256};
use tokio::sync::OnceCell;

/// The smallest asset worth compressing.
const MIN_ASSET_BYTES: usize = 1024;
/// The largest asset read into memory; a larger one (or one of unknown length) passes through.
const MAX_ASSET_BYTES: usize = 32 * 1024 * 1024;
/// The compressed assets kept in memory, all together.
const MAX_CACHED_BYTES: usize = 32 * 1024 * 1024;
/// The smallest data response worth compressing: below it the bytes fit a few packets.
const MIN_DATA_BYTES: usize = 4 * 1024;

/// A content coding this server writes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Coding {
    /// `zstd`: smaller and faster than gzip; every current browser accepts it over HTTPS and on
    /// localhost.
    Zstd,
    /// `gzip`.
    Gzip,
}

impl Coding {
    /// The `Content-Encoding` value, also the suffix of a compressed representation's `ETag`.
    pub fn name(self) -> &'static str {
        match self {
            Coding::Zstd => "zstd",
            Coding::Gzip => "gzip",
        }
    }

    /// The coding to answer a request with: the client's preference (`q`), zstd first among
    /// equals; `None` when it accepts neither or prefers the body as it is (`identity`).
    pub fn negotiate(headers: &HeaderMap) -> Option<Coding> {
        let quality = |coding| accepted_quality(headers, coding).unwrap_or(0.0);
        let (zstd, gzip) = (quality("zstd"), quality("gzip"));
        let (coding, best) = if zstd >= gzip {
            (Coding::Zstd, zstd)
        } else {
            (Coding::Gzip, gzip)
        };
        let identity = named_quality(headers, "identity").unwrap_or(0.0);
        (best > 0.0 && best >= identity).then_some(coding)
    }

    fn compress(self, body: &[u8], class: Class) -> std::io::Result<Vec<u8>> {
        match (self, class) {
            (Coding::Zstd, Class::Asset) => zstd::bulk::compress(body, 12),
            (Coding::Zstd, Class::Data) => zstd::bulk::compress(body, 1),
            (Coding::Gzip, class) => {
                let level = if class == Class::Asset { 7 } else { 1 };
                let mut encoder = flate2::write::GzEncoder::new(
                    Vec::with_capacity(body.len() / 4),
                    flate2::Compression::new(level),
                );
                encoder.write_all(body)?;
                encoder.finish()
            }
        }
    }
}

/// The `q` `Accept-Encoding` gives a coding by name.
fn named_quality(headers: &HeaderMap, coding: &str) -> Option<f32> {
    headers
        .get_all(header::ACCEPT_ENCODING)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|part| {
            let mut pieces = part.split(';').map(str::trim);
            let name = pieces.next()?.to_ascii_lowercase();
            (name.strip_prefix("x-").unwrap_or(&name) == coding).then(|| {
                pieces
                    .find_map(|piece| {
                        piece
                            .strip_prefix("q=")
                            .or_else(|| piece.strip_prefix("Q="))
                    })
                    .and_then(|q| q.trim().parse().ok())
                    .unwrap_or(1.0)
            })
        })
        .next_back()
}

/// The `q` a request's `Accept-Encoding` gives `coding`: its own, else that of `*`. `None` when it
/// names neither.
pub fn accepted_quality(headers: &HeaderMap, coding: &str) -> Option<f32> {
    named_quality(headers, coding).or_else(|| named_quality(headers, "*"))
}

/// Whether `If-None-Match` names `etag` (a list, `*` and weak `W/` prefixes are all handled).
pub fn not_modified(headers: &HeaderMap, etag: &str) -> bool {
    named_etags(headers).any(|tag| tag == "*" || tag == etag)
}

/// The tags of `If-None-Match`, without their weak prefix.
fn named_etags(headers: &HeaderMap) -> impl Iterator<Item = &str> {
    headers
        .get_all(header::IF_NONE_MATCH)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(|tag| tag.trim().trim_start_matches("W/"))
}

/// Which treatment a response gets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Class {
    Asset,
    Data,
}

/// The class of a request (`None`: its response is never touched). `path` is the
/// [`crate::routes::decoded_path`], which the API host routes on.
fn classify(method: &Method, path: &str) -> Option<Class> {
    if path.split('/').any(|segment| segment == "..") {
        return None;
    }
    let under = |prefix: &str| path.starts_with(prefix);
    if (method == Method::GET || method == Method::HEAD)
        && (under("/static/")
            || under("/dash/assets/")
            || under("/dash/_dash-component-suites/")
            || matches!(
                path,
                "/dash/_dash-dependencies"
                    | "/_pages/_assets/plotly.min.js"
                    | "/openapi.json"
                    | "/docs"
                    | "/redoc"
            ))
    {
        return Some(Class::Asset);
    }
    let data = ["/pipes", "/pipelines", "/engine"].iter().any(|route| {
        path.strip_prefix(route)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
    });
    let entry = matches!(path, "/dash" | "/dash/" | "/dash/login");
    (method == Method::GET && (data || entry)).then_some(Class::Data)
}

/// Whether a response of this type gets smaller: text, and the binary formats that are not
/// compressed themselves (`woff2`, PNG, JPEG and archives are).
fn compressible(headers: &HeaderMap, class: Class) -> bool {
    let mime = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(';').next())
        .map(|value| value.trim().to_ascii_lowercase())
        .unwrap_or_default();
    match class {
        Class::Data => matches!(mime.as_str(), "application/json" | "text/csv" | "text/html"),
        Class::Asset => {
            (mime.starts_with("text/") && mime != "text/event-stream")
                || mime.ends_with("+json")
                || mime.ends_with("+xml")
                || matches!(
                    mime.as_str(),
                    "application/javascript"
                        | "application/x-javascript"
                        | "application/json"
                        | "application/xml"
                        | "application/wasm"
                        | "image/x-icon"
                        | "image/vnd.microsoft.icon"
                        | "font/ttf"
                        | "font/otf"
                )
        }
    }
}

/// Whether the response is a complete, public answer in its plain form: not already encoded, not
/// partial, not for one caller only and not marked to be left alone.
fn may_transform(status: StatusCode, headers: &HeaderMap) -> bool {
    let restricted = headers
        .get_all(header::CACHE_CONTROL)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(|directive| directive.trim().to_ascii_lowercase())
        .any(|directive| {
            matches!(directive.as_str(), "no-transform" | "no-store")
                || directive.starts_with("private")
        });
    status == StatusCode::OK
        && !restricted
        && !headers.contains_key(header::CONTENT_ENCODING)
        && !headers.contains_key(header::CONTENT_RANGE)
        && !headers.contains_key(header::SET_COOKIE)
}

/// Add `Accept-Encoding` to `Vary` (the response depends on it whether or not it is compressed).
fn vary_on_encoding(headers: &mut HeaderMap) {
    let named = headers
        .get_all(header::VARY)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|name| name.trim() == "*" || name.trim().eq_ignore_ascii_case("accept-encoding"));
    if !named {
        headers.append(header::VARY, HeaderValue::from_static("Accept-Encoding"));
    }
}

/// The SHA-256 of an asset.
type ContentHash = [u8; 32];
/// A compressed asset once it is ready; `None` when compressing did not make it smaller.
type Compressed = Arc<OnceCell<Option<Bytes>>>;

/// The compressed assets, by content: a changed file is another entry, so nothing here is ever
/// stale. The least recently used ones go first when they outgrow the limit.
pub struct CompressedAssets {
    entries: Mutex<IndexMap<(ContentHash, Coding), Compressed>>,
    limit: usize,
}

impl Default for CompressedAssets {
    fn default() -> Self {
        CompressedAssets {
            entries: Mutex::default(),
            limit: MAX_CACHED_BYTES,
        }
    }
}

impl CompressedAssets {
    /// `body` in `coding`. Requests that ask for one asset at the same time wait for one
    /// compression.
    async fn get(&self, hash: ContentHash, coding: Coding, body: &Bytes) -> Option<Bytes> {
        let entry = {
            let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
            // Removed and inserted again: the map's order is the order of last use.
            let entry = entries.shift_remove(&(hash, coding)).unwrap_or_default();
            entries.insert((hash, coding), entry.clone());
            entry
        };
        if let Some(ready) = entry.get() {
            return ready.clone();
        }
        let compressed = entry
            .get_or_init(|| compress(body.clone(), coding, Class::Asset))
            .await
            .clone();
        self.trim();
        compressed
    }

    fn trim(&self) {
        let mut entries = self.entries.lock().unwrap_or_else(PoisonError::into_inner);
        let size = |entry: &Compressed| entry.get().and_then(Option::as_ref).map_or(0, Bytes::len);
        let mut total: usize = entries.values().map(size).sum();
        while total > self.limit
            && let Some((_, oldest)) = entries.shift_remove_index(0)
        {
            total -= size(&oldest);
        }
    }
}

/// `body` in `coding`, on a thread that may block; `None` when that is not smaller.
async fn compress(body: Bytes, coding: Coding, class: Class) -> Option<Bytes> {
    tokio::task::spawn_blocking(move || {
        coding
            .compress(&body, class)
            .ok()
            .filter(|compressed| compressed.len() < body.len())
            .map(Bytes::from)
    })
    .await
    .ok()
    .flatten()
}

/// The middleware (see the module's documentation).
pub async fn respond(
    State(assets): State<Arc<CompressedAssets>>,
    req: Request,
    next: Next,
) -> Response {
    let class = classify(req.method(), &crate::routes::decoded_path(req.uri().path()));
    match class {
        Some(Class::Asset) => serve_asset(&assets, req, next).await,
        Some(Class::Data) => serve_data(req, next).await,
        None => next.run(req).await,
    }
}

/// An asset, `304` when the client has it. One whose handler names no cache policy (`/static/*`,
/// whose URLs stay the same across upgrades) gets `no-cache`: the browser asks before each use, a
/// `304` without a body while the file is unchanged. Without a policy browsers guess one from the
/// file's age and keep using the previous version's file.
async fn serve_asset(assets: &CompressedAssets, mut req: Request, next: Next) -> Response {
    let head = req.method() == Method::HEAD;
    let request_headers = req.headers().clone();
    let partial = request_headers.contains_key(header::RANGE);
    if !partial {
        // The validators this server hands out are its own: the handler sees a plain `GET`, so
        // that there is a body to name.
        if named_etags(&request_headers).any(is_own_etag) {
            req.headers_mut().remove(header::IF_NONE_MATCH);
            req.headers_mut().remove(header::IF_MODIFIED_SINCE);
        }
        *req.method_mut() = Method::GET;
    }
    let (mut parts, body) = next.run(req).await.into_parts();
    if matches!(
        parts.status,
        StatusCode::OK | StatusCode::PARTIAL_CONTENT | StatusCode::NOT_MODIFIED
    ) && !parts.headers.contains_key(header::CACHE_CONTROL)
    {
        parts
            .headers
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    }
    if parts.status.is_success() || parts.status == StatusCode::NOT_MODIFIED {
        vary_on_encoding(&mut parts.headers);
    }
    // A file read from disk names its length only in the header.
    let length = body.size_hint().exact().or_else(|| {
        let length = parts.headers.get(header::CONTENT_LENGTH)?;
        length.to_str().ok()?.parse().ok()
    });
    let fits = length.is_some_and(|n| n <= MAX_ASSET_BYTES as u64);
    if partial || !fits || !may_transform(parts.status, &parts.headers) {
        let body = if head { Body::empty() } else { body };
        return Response::from_parts(parts, body);
    }
    let Ok(body) = axum::body::to_bytes(body, MAX_ASSET_BYTES).await else {
        return crate::error::ApiError::new(502, "The file could not be read.").into_response();
    };
    let hash: ContentHash = Sha256::digest(&body).into();
    let coding = Coding::negotiate(&request_headers)
        .filter(|_| body.len() >= MIN_ASSET_BYTES && compressible(&parts.headers, Class::Asset));
    let compressed = match coding {
        Some(coding) => assets
            .get(hash, coding, &body)
            .await
            .map(|bytes| (bytes, coding)),
        None => None,
    };
    let etag = etag_of(&hash, compressed.as_ref().map(|(_, coding)| *coding));
    if let Ok(value) = HeaderValue::from_str(&etag) {
        parts.headers.insert(header::ETAG, value);
    }
    if not_modified(&request_headers, &etag) {
        parts.status = StatusCode::NOT_MODIFIED;
        for name in [
            header::CONTENT_LENGTH,
            header::CONTENT_TYPE,
            header::ACCEPT_RANGES,
        ] {
            parts.headers.remove(name);
        }
        return Response::from_parts(parts, Body::empty());
    }
    let body = match compressed {
        Some((bytes, coding)) => {
            encoded(&mut parts, coding);
            bytes
        }
        None => body,
    };
    parts
        .headers
        .insert(header::CONTENT_LENGTH, HeaderValue::from(body.len()));
    let body = if head {
        Body::empty()
    } else {
        Body::from(body)
    };
    Response::from_parts(parts, body)
}

/// A complete JSON or CSV body of a data route, compressed for a client on another machine.
async fn serve_data(req: Request, next: Next) -> Response {
    let coding = Coding::negotiate(req.headers());
    let local = is_local(&req);
    let (mut parts, body) = next.run(req).await.into_parts();
    if !may_transform(parts.status, &parts.headers) || !compressible(&parts.headers, Class::Data) {
        return Response::from_parts(parts, body);
    }
    vary_on_encoding(&mut parts.headers);
    let (Some(coding), Some(length)) = (coding, body.size_hint().exact()) else {
        return Response::from_parts(parts, body);
    };
    if local || length < MIN_DATA_BYTES as u64 {
        return Response::from_parts(parts, body);
    }
    // The body is complete already: this only takes it out of its wrapper.
    let Ok(body) = axum::body::to_bytes(body, usize::MAX).await else {
        return crate::error::ApiError::internal().into_response();
    };
    let body = match compress(body.clone(), coding, Class::Data).await {
        Some(compressed) => {
            encoded(&mut parts, coding);
            compressed
        }
        None => body,
    };
    Response::from_parts(parts, Body::from(body))
}

/// The headers of a body now in `coding`: its length is the new body's, and ranges of the plain
/// file no longer apply.
fn encoded(parts: &mut response::Parts, coding: Coding) {
    parts.headers.remove(header::CONTENT_LENGTH);
    parts.headers.remove(header::ACCEPT_RANGES);
    parts.headers.insert(
        header::CONTENT_ENCODING,
        HeaderValue::from_static(coding.name()),
    );
}

/// Whether the client itself is on this machine. A reverse proxy here connects from a loopback
/// address too, but it names its client in `X-Forwarded-For` or `Forwarded`, or passes on the
/// `Host` its client asked for. A client can write these headers itself: the answer may only
/// decide whether a body is compressed, never what a request is allowed to do.
fn is_local(req: &Request) -> bool {
    req.extensions()
        .get::<ConnectInfo<std::net::SocketAddr>>()
        .is_some_and(|peer| peer.0.ip().to_canonical().is_loopback())
        && !req.headers().contains_key("x-forwarded-for")
        && !req.headers().contains_key(header::FORWARDED)
        && req.headers().get(header::HOST).is_none_or(names_loopback)
}

/// Whether a `Host` value is this machine's own name for itself: `localhost` or a loopback
/// address, with or without a port.
fn names_loopback(host: &HeaderValue) -> bool {
    let Some(authority) = host
        .to_str()
        .ok()
        .and_then(|host| host.parse::<axum::http::uri::Authority>().ok())
    else {
        return false;
    };
    let host = authority.host();
    host.eq_ignore_ascii_case("localhost")
        || host
            .trim_matches(['[', ']'])
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.to_canonical().is_loopback())
}

/// The prefix of the tags made here, so that they are told from the API host's own.
const ETAG_PREFIX: &str = "\"mrsm-";

fn etag_of(hash: &ContentHash, coding: Option<Coding>) -> String {
    use std::fmt::Write as _;
    let mut etag = String::from(ETAG_PREFIX);
    for byte in &hash[..16] {
        let _ = write!(etag, "{byte:02x}");
    }
    if let Some(coding) = coding {
        etag.push('-');
        etag.push_str(coding.name());
    }
    etag.push('"');
    etag
}

fn is_own_etag(tag: &str) -> bool {
    tag.starts_with(ETAG_PREFIX)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn accepting(value: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::ACCEPT_ENCODING,
            HeaderValue::from_str(value).unwrap(),
        );
        headers
    }

    #[test]
    fn negotiation_follows_the_clients_preference() {
        use Coding::{Gzip, Zstd};
        for (accept, expected) in [
            ("gzip, deflate, br, zstd", Some(Zstd)),
            ("gzip, deflate", Some(Gzip)),
            ("X-GZIP", Some(Gzip)),
            ("*", Some(Zstd)),
            ("zstd;q=0, *", Some(Gzip)),
            ("zstd;q=0.5, gzip;q=0.8", Some(Gzip)),
            ("gzip;q=0.5, identity", None),
            ("identity;q=0.5, gzip", Some(Gzip)),
            ("gzip;q=0, zstd; q=0", None),
            ("br", None),
            ("", None),
        ] {
            assert_eq!(Coding::negotiate(&accepting(accept)), expected, "{accept}");
        }
        assert_eq!(Coding::negotiate(&HeaderMap::new()), None);
    }

    #[test]
    fn a_loopback_host_is_told_from_a_public_one() {
        for (host, local) in [
            ("localhost", true),
            ("LOCALHOST:8000", true),
            ("127.0.0.1:8000", true),
            ("127.1.2.3", true),
            ("[::1]:8000", true),
            ("[::ffff:127.0.0.1]", true),
            ("mrsm.example.com", false),
            ("localhost.example.com:8000", false),
            ("192.0.2.7:8000", false),
            ("[2001:db8::1]", false),
            ("", false),
        ] {
            let host = HeaderValue::from_static(host);
            assert_eq!(names_loopback(&host), local, "{host:?}");
        }
    }

    #[test]
    fn only_listed_routes_are_touched() {
        let class = |path| classify(&Method::GET, path);
        for path in [
            "/static/css/a.css",
            "/dash/assets/a.js",
            "/dash/_dash-component-suites/dash/dcc.js",
            "/dash/_dash-dependencies",
            "/openapi.json",
            "/docs",
        ] {
            assert_eq!(class(path), Some(Class::Asset), "{path}");
        }
        for path in ["/pipes/keys", "/engine/runs", "/pipelines", "/dash/login"] {
            assert_eq!(class(path), Some(Class::Data), "{path}");
        }
        for path in [
            "/login",
            "/tokens",
            "/users/me",
            "/connectors",
            "/execute",
            "/logs/job/stream",
            "/webterm/x",
            "/websocket/x",
            "/dash/_dash-layout",
            "/pipesque",
            "/plugin/static/a.js",
            "/static/../login",
        ] {
            assert_eq!(class(path), None, "{path}");
        }
        assert_eq!(classify(&Method::POST, "/pipes/a/b/c/data"), None);
        assert_eq!(
            classify(&Method::POST, "/dash/_dash-update-component"),
            None
        );
    }

    #[tokio::test]
    async fn the_cache_drops_the_least_recently_used_files() {
        let assets = CompressedAssets {
            limit: 10_000,
            ..Default::default()
        };
        // Half of each file is noise: over 2 kB each once compressed.
        let file = |seed: u8| {
            let mut state = u64::from(seed) + 1;
            let mut body = vec![0u8; 4096];
            for byte in body.iter_mut().step_by(2) {
                state = state
                    .wrapping_mul(6_364_136_223_846_793_005)
                    .wrapping_add(1);
                *byte = (state >> 33) as u8;
            }
            Bytes::from(body)
        };
        for seed in 0..8 {
            assets.get([seed; 32], Coding::Zstd, &file(seed)).await;
            // Used again each time: it stays.
            assets.get([0; 32], Coding::Zstd, &file(0)).await;
        }
        let entries = assets.entries.lock().unwrap();
        let held: usize = entries
            .values()
            .map(|e| e.get().unwrap().as_ref().unwrap().len())
            .sum();
        assert!(held <= 10_000, "{held}");
        assert!(entries.contains_key(&([0; 32], Coding::Zstd)));
        assert!(entries.contains_key(&([7; 32], Coding::Zstd)));
        assert!(!entries.contains_key(&([1; 32], Coding::Zstd)));
    }
}
