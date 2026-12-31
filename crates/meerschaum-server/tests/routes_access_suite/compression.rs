//! Which responses the server compresses, what names each representation (`ETag`, `Vary`), and
//! what it leaves alone.

use std::io::Read as _;
use std::net::SocketAddr;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::ConnectInfo;
use axum::http::{HeaderMap, Request, StatusCode, header};
use axum::response::IntoResponse as _;
use axum::routing::{get, post};
use meerschaum_server::AppState;
use meerschaum_server::proxy::HostProxy;

use crate::common::{self, Resp, login, req, send, state_with};

const PLAIN: &[(&str, &str)] = &[];
const GZIP: &[(&str, &str)] = &[("accept-encoding", "gzip, deflate")];
const BROWSER: &[(&str, &str)] = &[("accept-encoding", "gzip, deflate, br, zstd")];

fn with(method: &str, uri: &str, headers: &[&[(&str, &str)]]) -> Request<Body> {
    let mut request = Request::builder().method(method).uri(uri);
    for (name, value) in headers.iter().flat_map(|group| group.iter()) {
        request = request.header(*name, *value);
    }
    request.body(Body::empty()).unwrap()
}

fn value<'a>(headers: &'a HeaderMap, name: &str) -> &'a str {
    headers.get(name).map_or("", |v| v.to_str().unwrap())
}

/// The body as the client reads it, by its `Content-Encoding`.
fn decoded(response: &Resp) -> Vec<u8> {
    match value(&response.headers, "content-encoding") {
        "zstd" => zstd::stream::decode_all(&response.body[..]).unwrap(),
        "gzip" => {
            let mut plain = Vec::new();
            flate2::read::GzDecoder::new(&response.body[..])
                .read_to_end(&mut plain)
                .unwrap();
            plain
        }
        "" => response.body.to_vec(),
        other => panic!("unexpected coding {other}"),
    }
}

fn stylesheet(color: &str) -> String {
    format!(".a {{ color: {color}; }}\n").repeat(500)
}

fn static_app(root: &tempfile::TempDir) -> Router {
    let files = root.path().join("static");
    std::fs::create_dir_all(&files).unwrap();
    std::fs::write(files.join("site.css"), stylesheet("red")).unwrap();
    std::fs::write(files.join("tiny.css"), "a{}").unwrap();
    std::fs::write(files.join("font.woff2"), vec![7u8; 4096]).unwrap();
    let mut config = common::config(root.path());
    config.static_path = Some(files);
    meerschaum_server::app(state_with(config).0)
}

#[tokio::test]
async fn static_files_are_compressed_named_by_content_and_revalidated() {
    let root = tempfile::tempdir().unwrap();
    let app = static_app(&root);
    let css = stylesheet("red").into_bytes();

    let mut tags = Vec::new();
    for (accept, coding) in [(PLAIN, ""), (GZIP, "gzip"), (BROWSER, "zstd")] {
        let first = send(&app, with("GET", "/static/site.css", &[accept])).await;
        assert_eq!(first.status, StatusCode::OK);
        assert_eq!(value(&first.headers, "content-encoding"), coding);
        assert_eq!(decoded(&first), css);
        assert_eq!(value(&first.headers, "vary"), "Accept-Encoding");
        assert_eq!(value(&first.headers, "cache-control"), "no-cache");
        assert!(value(&first.headers, "content-type").starts_with("text/css"));
        assert_eq!(
            value(&first.headers, "content-length"),
            first.body.len().to_string()
        );
        if !coding.is_empty() {
            assert!(first.body.len() * 10 < css.len());
            assert!(!first.headers.contains_key("accept-ranges"));
        }
        let etag = value(&first.headers, "etag").to_string();

        // The same representation again: `304` without a body, also for a weak or listed tag.
        for tag in [etag.clone(), format!("\"other\", W/{etag}")] {
            let again = send(
                &app,
                with(
                    "GET",
                    "/static/site.css",
                    &[
                        accept,
                        &[
                            ("if-none-match", &tag),
                            ("if-modified-since", "Thu, 01 Jan 1970 00:00:00 GMT"),
                        ],
                    ],
                ),
            )
            .await;
            assert_eq!(again.status, StatusCode::NOT_MODIFIED);
            assert!(again.body.is_empty());
            assert_eq!(value(&again.headers, "etag"), etag);
            assert_eq!(value(&again.headers, "vary"), "Accept-Encoding");
            assert_eq!(value(&again.headers, "cache-control"), "no-cache");
            assert!(!again.headers.contains_key("content-encoding"));
        }

        // `HEAD` says what `GET` would, without the body.
        let head = send(&app, with("HEAD", "/static/site.css", &[accept])).await;
        assert_eq!(head.status, StatusCode::OK);
        assert!(head.body.is_empty());
        for name in ["etag", "content-encoding", "content-length", "content-type"] {
            assert_eq!(value(&head.headers, name), value(&first.headers, name));
        }
        tags.push(etag);
    }
    // One strong tag per representation: a gzip copy is not a validator for a zstd one.
    assert!(tags.iter().all(|tag| tag.starts_with('"')));
    tags.dedup();
    assert_eq!(tags.len(), 3);
    let other = send(
        &app,
        with(
            "GET",
            "/static/site.css",
            &[BROWSER, &[("if-none-match", &tags[1])]],
        ),
    )
    .await;
    assert_eq!(other.status, StatusCode::OK);
}

#[tokio::test]
async fn an_upgrade_that_keeps_a_files_size_and_time_is_seen() {
    let root = tempfile::tempdir().unwrap();
    let app = static_app(&root);
    let file = root.path().join("static/site.css");
    let built = std::fs::metadata(&file).unwrap().modified().unwrap();
    let old = send(&app, with("GET", "/static/site.css", &[BROWSER])).await;

    std::fs::write(&file, stylesheet("tan")).unwrap();
    let handle = std::fs::File::options().write(true).open(&file).unwrap();
    handle.set_modified(built).unwrap();
    let new = send(
        &app,
        with(
            "GET",
            "/static/site.css",
            &[BROWSER, &[("if-none-match", value(&old.headers, "etag"))]],
        ),
    )
    .await;
    assert_eq!(new.status, StatusCode::OK);
    assert_eq!(decoded(&new), stylesheet("tan").into_bytes());
}

#[tokio::test]
async fn small_compressed_and_partial_files_are_sent_as_they_are() {
    let root = tempfile::tempdir().unwrap();
    let app = static_app(&root);
    for path in ["/static/tiny.css", "/static/font.woff2"] {
        let r = send(&app, with("GET", path, &[BROWSER])).await;
        assert_eq!(r.status, StatusCode::OK);
        assert!(!r.headers.contains_key("content-encoding"), "{path}");
        assert_eq!(value(&r.headers, "cache-control"), "no-cache");
        assert!(r.headers.contains_key("etag"));
    }
    let part = send(
        &app,
        with(
            "GET",
            "/static/site.css",
            &[BROWSER, &[("range", "bytes=0-9")]],
        ),
    )
    .await;
    assert_eq!(part.status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(&part.body[..], &stylesheet("red").as_bytes()[..10]);
    assert!(!part.headers.contains_key("content-encoding"));
    let missing = send(&app, with("GET", "/static/none.css", &[BROWSER])).await;
    assert_eq!(missing.status, StatusCode::NOT_FOUND);
    assert!(!missing.headers.contains_key("cache-control"));
}

#[tokio::test]
async fn the_api_documents_are_named_and_compressed() {
    let root = tempfile::tempdir().unwrap();
    let app = static_app(&root);
    // `/docs` is a small page: only its tag is new.
    for (path, coding) in [("/openapi.json", "gzip"), ("/docs", "")] {
        let plain = send(&app, with("GET", path, &[])).await;
        let small = send(&app, with("GET", path, &[GZIP])).await;
        assert_eq!(value(&small.headers, "content-encoding"), coding, "{path}");
        assert_eq!(decoded(&small), plain.body);
        let tag = value(&small.headers, "etag");
        let again = send(&app, with("GET", path, &[GZIP, &[("if-none-match", tag)]])).await;
        assert_eq!(again.status, StatusCode::NOT_MODIFIED);
    }
}

#[tokio::test]
async fn pipe_data_is_compressed_for_other_machines_only() {
    let root = tempfile::tempdir().unwrap();
    let app = static_app(&root);
    let bearer = login(&app, "admin", "pass", None).await;
    let json = |uri: &str, body: String| {
        req(
            "POST",
            uri,
            Some(&bearer),
            Some(("application/json", body.into_bytes())),
        )
    };
    let r = send(&app, json("/pipes/sql:src/m/None/register", "{}".into())).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());
    let rows: Vec<_> = (0..500)
        .map(|id| serde_json::json!({"id": id, "city": "Springfield"}))
        .collect();
    let rows = serde_json::Value::from(rows).to_string();
    let r = send(&app, json("/pipes/sql:src/m/None/data", rows)).await;
    assert_eq!(r.status, StatusCode::OK, "{}", r.text());

    let auth: &[(&str, &str)] = &[("authorization", &bearer)];
    for path in ["data", "csv"] {
        let uri = format!("/pipes/sql:src/m/None/{path}");
        let plain = send(&app, with("GET", &uri, &[auth])).await;
        assert!(!plain.headers.contains_key("content-encoding"));
        assert_eq!(value(&plain.headers, "vary"), "Accept-Encoding");
        for (accept, coding) in [(GZIP, "gzip"), (BROWSER, "zstd")] {
            let small = send(&app, with("GET", &uri, &[auth, accept])).await;
            assert_eq!(value(&small.headers, "content-encoding"), coding);
            assert!(small.body.len() * 3 < plain.body.len());
            assert_eq!(decoded(&small), plain.body);
        }
        // A client on this machine, and one behind a reverse proxy on this machine.
        for (forwarded, coding) in [
            (PLAIN, ""),
            (&[("host", "localhost:8000")], ""),
            (&[("host", "[::1]:8000")], ""),
            (&[("host", "mrsm.example.com")], "gzip"),
            (&[("x-forwarded-for", "192.0.2.7")], "gzip"),
            (
                &[("host", "localhost:8000"), ("x-forwarded-for", "192.0.2.7")],
                "gzip",
            ),
        ] {
            let mut request = with("GET", &uri, &[auth, GZIP, forwarded]);
            let peer: SocketAddr = "127.0.0.1:50000".parse().unwrap();
            request.extensions_mut().insert(ConnectInfo(peer));
            let r = send(&app, request).await;
            assert_eq!(value(&r.headers, "content-encoding"), coding);
            assert_eq!(decoded(&r), plain.body);
        }
    }
    // An answer of a few bytes is not worth it.
    let r = send(
        &app,
        with("GET", "/pipes/sql:src/m/None/rowcount", &[auth, GZIP]),
    )
    .await;
    assert_eq!(r.text(), "500");
}

#[tokio::test]
async fn pipe_uploads_limit_the_decoded_bytes_before_syncing() {
    let root = tempfile::tempdir().unwrap();
    let mut config = common::config(root.path());
    config.limits.data = Some(8192);
    let app = meerschaum_server::app(state_with(config).0);
    let bearer = login(&app, "admin", "pass", None).await;
    let path = "/pipes/sql:src/uploads/None/data";
    let post = |bytes: Vec<u8>| {
        Request::post(path)
            .header(header::AUTHORIZATION, &bearer)
            .header(header::CONTENT_ENCODING, "Zstd")
            .body(Body::from(bytes))
            .unwrap()
    };
    let row = |id| {
        let mut bytes = serde_json::json!([{"id": id}]).to_string().into_bytes();
        bytes.resize(8192, b' ');
        bytes
    };
    // An old client posts plain JSON, including at the limit.
    let plain = req(
        "POST",
        path,
        Some(&bearer),
        Some(("application/json", row(1))),
    );
    let r = send(&app, plain).await;
    assert_eq!(r.json()[0], true, "{}", r.text());
    let encoded = zstd::bulk::compress(&row(2), 1).unwrap();
    let r = send(&app, post(encoded.clone())).await;
    assert_eq!(r.json()[0], true, "{}", r.text());

    // A second frame counts against the same allowance. Also check a stream with
    // unknown decoded size so a frame length check alone cannot pass the test.
    let mut extra = encoded.clone();
    extra.extend(zstd::bulk::compress(b" ", 1).unwrap());
    let huge = zstd::stream::encode_all(&vec![b' '; 1024 * 1024][..], 1).unwrap();
    for bytes in [extra, huge] {
        assert!(bytes.len() < 8192);
        let r = send(&app, post(bytes)).await;
        assert_eq!(r.status, StatusCode::PAYLOAD_TOO_LARGE, "{}", r.text());
        assert!(r.text().contains("8192"));
    }
    let mut truncated = encoded;
    truncated.pop();
    for bad in [truncated, b"[]".to_vec()] {
        assert_eq!(send(&app, post(bad)).await.status, StatusCode::BAD_REQUEST);
    }
    let count = req(
        "GET",
        "/pipes/sql:src/uploads/None/rowcount",
        Some(&bearer),
        None,
    );
    assert_eq!(send(&app, count).await.text(), "2");
}

#[tokio::test]
async fn unsupported_request_encodings_are_refused_before_reading_the_body() {
    let root = tempfile::tempdir().unwrap();
    let state = state_with(common::config(root.path())).0;
    let app = meerschaum_server::app(state);
    let path = "/pipes/sql:src/m/None/data";
    for (method, uri, coding) in [
        ("GET", path, "zstd"),
        ("POST", path, "gzip"),
        ("POST", path, "identity, zstd"),
        ("POST", "/login", "zstd"),
    ] {
        let request = with(method, uri, &[&[("content-encoding", coding)]]);
        let r = send(&app, request).await;
        assert_eq!(
            r.status,
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "{method} {uri} {coding}"
        );
    }
    let duplicate = Request::post(path)
        .header(header::CONTENT_ENCODING, "identity")
        .header(header::CONTENT_ENCODING, "zstd")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        send(&app, duplicate).await.status,
        StatusCode::UNSUPPORTED_MEDIA_TYPE
    );
}

#[tokio::test]
async fn responses_with_secrets_are_never_compressed() {
    let root = tempfile::tempdir().unwrap();
    let app = static_app(&root);
    let long = "x".repeat(8000);
    let mut request = req(
        "POST",
        "/login",
        None,
        Some((
            "application/x-www-form-urlencoded",
            format!("username=admin&password=pass&client_id={long}").into_bytes(),
        )),
    );
    let accept = header::HeaderValue::from_static("gzip, zstd");
    request
        .headers_mut()
        .insert(header::ACCEPT_ENCODING, accept);
    let r = send(&app, request).await;
    assert_eq!(r.status, StatusCode::OK);
    let bearer = format!("Bearer {}", r.json()["access_token"].as_str().unwrap());
    assert!(!r.headers.contains_key("content-encoding"));
    let auth: &[(&str, &str)] = &[("authorization", &bearer)];
    for path in ["/users", "/tokens", "/connectors", "/users/me"] {
        let r = send(&app, with("GET", path, &[auth, GZIP])).await;
        assert!(!r.headers.contains_key("content-encoding"), "{path}");
        assert!(!r.headers.contains_key("vary"), "{path}");
    }
}

/// A console whose API host is a small server on a Unix socket.
#[cfg(unix)]
mod host {
    use super::*;

    const SCRIPT: &str = "console.log('meerschaum');\n";

    const JAVASCRIPT: [(&str, &str); 1] = [("content-type", "text/javascript")];

    fn script() -> String {
        SCRIPT.repeat(400)
    }

    fn host_app() -> Router {
        Router::new()
            .route(
                "/_mrsm/host/status",
                get(|| async { axum::Json(serde_json::json!({"console": {"mounted": true}})) }),
            )
            .route(
                "/dash/_dash-component-suites/dcc.v1m1.js",
                get(|| async {
                    (
                        JAVASCRIPT,
                        [(header::CACHE_CONTROL, "public, max-age=31536000")],
                        script(),
                    )
                }),
            )
            .route(
                "/dash/assets/encoded.js",
                get(|| async { (JAVASCRIPT, [(header::CONTENT_ENCODING, "br")], "encoded") }),
            )
            .route(
                "/static/plugin/private.js",
                get(|| async {
                    (
                        JAVASCRIPT,
                        [(header::CACHE_CONTROL, "private, no-cache")],
                        script(),
                    )
                }),
            )
            .route(
                "/dash/_dash-dependencies",
                get(|| async { axum::Json(vec!["callback"; 500]) }),
            )
            .route(
                "/dash/_dash-update-component",
                post(|| async { axum::Json(vec!["token"; 2000]) }),
            )
            .route(
                "/plugin/report",
                get(|| async { axum::Json(vec!["row"; 2000]) }),
            )
            .route(
                "/dash/assets/stream",
                get(|| async {
                    let events = "data: x\n\n".repeat(500);
                    ([(header::CONTENT_TYPE, "text/event-stream")], events).into_response()
                }),
            )
    }

    #[tokio::test]
    async fn the_consoles_files_are_compressed_and_its_callbacks_are_not() {
        let root = tempfile::tempdir().unwrap();
        let socket = root.path().join("host.sock");
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        tokio::spawn(async move { axum::serve(listener, host_app()).await });
        let instance = Arc::new(common::MemoryInstance::new("fixture"));
        let state = AppState::builder(common::config(root.path()), instance)
            .secret(common::SECRET.to_vec())
            .host(Arc::new(HostProxy::new(&socket)))
            .build()
            .unwrap();
        let app = meerschaum_server::app(state);

        let bundle = "/dash/_dash-component-suites/dcc.v1m1.js";
        let r = send(&app, with("GET", bundle, &[BROWSER])).await;
        assert_eq!(value(&r.headers, "content-encoding"), "zstd");
        assert_eq!(decoded(&r), script().into_bytes());
        // The host's own cache policy stays.
        assert_eq!(
            value(&r.headers, "cache-control"),
            "public, max-age=31536000"
        );

        let list = "/dash/_dash-dependencies";
        let r = send(&app, with("GET", list, &[BROWSER])).await;
        assert_eq!(value(&r.headers, "content-encoding"), "zstd");
        let tag = value(&r.headers, "etag");
        let r = send(
            &app,
            with("GET", list, &[BROWSER, &[("if-none-match", tag)]]),
        )
        .await;
        assert_eq!(r.status, StatusCode::NOT_MODIFIED);

        let r = send(&app, with("GET", "/dash/assets/encoded.js", &[BROWSER])).await;
        assert_eq!(value(&r.headers, "content-encoding"), "br");
        assert_eq!(r.text(), "encoded");
        for (method, path) in [
            ("GET", "/static/plugin/private.js"),
            ("GET", "/plugin/report"),
            ("GET", "/dash/assets/stream"),
            ("POST", "/dash/_dash-update-component"),
        ] {
            let r = send(&app, with(method, path, &[BROWSER])).await;
            assert_eq!(r.status, StatusCode::OK, "{path}");
            assert!(!r.headers.contains_key("content-encoding"), "{path}");
        }
    }
}

/// The `api:` connector over a real connection.
mod client {
    use std::sync::Mutex;

    use axum::body::Bytes;
    use axum::middleware::{Next, from_fn};
    use axum::response::Response;
    use meerschaum_connector_api::APIConnector;
    use meerschaum_connector_api::client::RequestOptions;
    use meerschaum_core::{Map, Value};

    use super::*;

    /// What was sent for each request: its coding and the length of its body.
    type Sent = Arc<Mutex<Vec<(String, usize)>>>;

    /// `app` on a free port, with what it sends.
    async fn serve(app: Router) -> (u16, Sent) {
        let sent = Sent::default();
        let record = sent.clone();
        let app = app.layer(from_fn(move |request: Request<Body>, next: Next| {
            let record = record.clone();
            async move {
                let (parts, body) = next.run(request).await.into_parts();
                let body = axum::body::to_bytes(body, usize::MAX).await.unwrap();
                let coding = value(&parts.headers, "content-encoding").to_string();
                record.lock().unwrap().push((coding, body.len()));
                Response::from_parts(parts, Body::from(body))
            }
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let service = app.into_make_service_with_connect_info::<SocketAddr>();
        tokio::spawn(async move { axum::serve(listener, service).await });
        (port, sent)
    }

    fn connector(port: u16) -> APIConnector {
        let mut attributes = Map::new();
        for (key, attribute) in [
            ("host", Value::Str("127.0.0.1".into())),
            ("port", Value::Int(port.into())),
            ("username", Value::Str("admin".into())),
            ("password", Value::Str("pass".into())),
        ] {
            attributes.insert(key.into(), attribute);
        }
        APIConnector::new(Some("compressed"), attributes).unwrap()
    }

    fn anonymous(headers: &[(&str, &str)]) -> RequestOptions {
        RequestOptions {
            use_token: false,
            headers: headers
                .iter()
                .map(|(name, value)| (name.to_string(), value.to_string()))
                .collect(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn a_redirect_cannot_forward_an_invited_compressed_post() {
        use meerschaum_connector_api::client::Body as Upload;
        use meerschaum_connector_api::routes::PIPE_UPLOAD_ENCODING;

        let (other, received) = serve(Router::new().route("/sink", post(|| async { "ok" }))).await;
        let path = "/pipes/sql:src/m/None/data";
        let attrs = "/pipes/sql:src/m/None/attributes";
        for status in [
            StatusCode::TEMPORARY_REDIRECT,
            StatusCode::PERMANENT_REDIRECT,
        ] {
            let location = format!("http://127.0.0.1:{other}/sink");
            let routes = Router::new()
                .route(attrs, get(|| async { [(PIPE_UPLOAD_ENCODING, "zstd")] }))
                .route(
                    path,
                    post(move |headers: HeaderMap| async move {
                        (
                            status,
                            [(header::LOCATION, location)],
                            value(&headers, "content-encoding").to_owned(),
                        )
                    }),
                );
            let (port, _) = serve(routes).await;
            let client = connector(port);
            client.get(attrs, anonymous(&[])).await.unwrap();
            let chunk = Upload::PipeData(" ".repeat(8192) + "[]");
            let response = client
                .post(path, anonymous(&[]).with_body(chunk))
                .await
                .unwrap();
            assert_eq!(response.status, status.as_u16());
            assert_eq!(response.text(), "zstd");
            assert!(received.lock().unwrap().is_empty());

            // An ordinary, uncompressed POST still follows the redirect.
            let plain = Upload::PipeData("[]".into());
            let response = client
                .post(path, anonymous(&[]).with_body(plain))
                .await
                .unwrap();
            assert_eq!(response.text(), "ok");
            let mut sent = received.lock().unwrap();
            assert_eq!(sent.len(), 1);
            sent.clear();
        }
    }

    #[tokio::test]
    async fn a_large_pipes_listing_is_read_compressed() {
        let root = tempfile::tempdir().unwrap();
        let app = static_app(&root);
        let bearer = login(&app, "admin", "pass", None).await;
        for i in 0..300 {
            let parameters = serde_json::json!({
                "columns": {"datetime": "ts", "id": "id"},
                "dtypes": {"ts": "datetime64[ns, UTC]", "id": "int64", "value": "float64"},
                "tags": ["weather", format!("station-{i}")],
                "description": format!("Readings of the weather station {i}."),
            });
            let body = ("application/json", parameters.to_string().into_bytes());
            let uri = format!("/pipes/sql:src/m{i}/None/register");
            let r = send(&app, req("POST", &uri, Some(&bearer), Some(body))).await;
            assert_eq!(r.status, StatusCode::OK, "{}", r.text());
        }
        let (port, sent) = serve(app).await;
        let connector = connector(port);
        // As a client on another machine, whose proxy names it.
        let options = |more: &[(&str, &str)]| RequestOptions {
            use_token: true,
            ..anonymous(&[&[("x-forwarded-for", "192.0.2.7")], more].concat())
        };
        let plain = connector
            .get("/pipes", options(&[("accept-encoding", "identity")]))
            .await
            .unwrap();
        let small = connector.get("/pipes", options(&[])).await.unwrap();
        assert!(plain.ok() && small.ok());
        assert_eq!(small.bytes, plain.bytes);
        assert_eq!(small.json().unwrap(), plain.json().unwrap());

        let sent = sent.lock().unwrap();
        let [.., (before, before_bytes), (after, after_bytes)] = &sent[..] else {
            panic!("{sent:?}");
        };
        println!("a listing of 300 pipes: {before_bytes} bytes, {after_bytes} compressed");
        assert_eq!((before.as_str(), after.as_str()), ("", "zstd"));
        assert_eq!(*before_bytes, plain.bytes.len());
        assert!(after_bytes * 5 < *before_bytes);
    }

    fn encoded(coding: &str, body: &[u8]) -> Bytes {
        use std::io::Write as _;
        match coding {
            "zstd" => zstd::bulk::compress(body, 3).unwrap().into(),
            "gzip" => {
                let mut encoder = flate2::write::GzEncoder::new(Vec::new(), Default::default());
                encoder.write_all(body).unwrap();
                encoder.finish().unwrap().into()
            }
            _ => Bytes::copy_from_slice(body),
        }
    }

    #[tokio::test]
    async fn a_limit_counts_the_decompressed_bytes() {
        const SIZE: usize = 4 * 1024 * 1024;
        let mut app = Router::new();
        for coding in ["identity", "gzip", "zstd"] {
            let body = encoded(coding, &vec![b'a'; SIZE]);
            app = app.route(
                &format!("/{coding}"),
                get(move || async move { ([(header::CONTENT_ENCODING, coding)], body) }),
            );
        }
        let (port, sent) = serve(app).await;
        let connector = connector(port);
        for coding in ["identity", "gzip", "zstd"] {
            let path = format!("/{coding}");
            let unbounded = connector.get(&path, anonymous(&[])).await.unwrap();
            assert_eq!(unbounded.bytes.len(), SIZE, "{coding}");
            let exact = connector.with_response_byte_limit(SIZE);
            let exact = exact.get(&path, anonymous(&[])).await.unwrap();
            assert_eq!(exact.bytes.len(), SIZE, "{coding}");
            let error = connector
                .with_response_byte_limit(SIZE - 1)
                .get(&path, anonymous(&[]))
                .await
                .unwrap_err();
            assert!(error.to_string().contains("size limit"), "{error}");
        }
        // The compressed bodies are far below the limit they break.
        let sent = sent.lock().unwrap();
        assert!(sent.iter().any(|(c, n)| c == "gzip" && *n < SIZE / 100));
        assert!(sent.iter().any(|(c, n)| c == "zstd" && *n < SIZE / 100));
    }

    #[tokio::test]
    async fn files_ranges_and_head_requests_arrive_as_sent() {
        let archive = encoded("gzip", &[7u8; 5000]);
        let served = archive.clone();
        let app = Router::new()
            .route(
                "/plugin.tar.gz",
                get(move || async move { ([("content-type", "application/gzip")], served) }),
            )
            .route(
                "/part",
                get(|headers: HeaderMap| async move {
                    assert_eq!(value(&headers, "range"), "bytes=0-3");
                    (
                        StatusCode::PARTIAL_CONTENT,
                        [("content-range", "bytes 0-3/10")],
                        "0123",
                    )
                }),
            )
            .route(
                "/head",
                get(|| async { ([("content-encoding", "zstd")], encoded("zstd", b"body")) }),
            );
        let (port, _) = serve(app).await;
        let connector = connector(port);
        let file = connector.get("/plugin.tar.gz", anonymous(&[])).await;
        assert_eq!(file.unwrap().bytes, archive);
        let range = [("range", "bytes=0-3"), ("accept-encoding", "identity")];
        let part = connector.get("/part", anonymous(&range)).await.unwrap();
        assert_eq!((part.status, &part.bytes[..]), (206, &b"0123"[..]));
        let head = connector
            .make_request(
                meerschaum_connector_api::client::Method::Head,
                "/head",
                anonymous(&[]),
            )
            .await
            .unwrap();
        assert_eq!((head.status, head.bytes.len()), (200, 0));
    }

    #[tokio::test]
    async fn an_event_stream_is_never_asked_for_compressed() {
        use futures_util::StreamExt as _;
        let asked = Arc::new(Mutex::new(Vec::new()));
        let seen = asked.clone();
        let app = Router::new().fallback(move |headers: HeaderMap| {
            let seen = seen.clone();
            async move {
                let accept = value(&headers, "accept-encoding").to_string();
                seen.lock().unwrap().push(accept);
                StatusCode::NOT_FOUND
            }
        });
        let (port, _) = serve(app).await;
        let mut events = connector(port).follow_engine_run("run", None, None).await;
        if let Ok(events) = &mut events {
            assert!(events.next().await.is_none_or(|event| event.is_err()));
        }
        assert_eq!(asked.lock().unwrap().last().unwrap(), "identity");
    }
}
