//! Only a pipe data POST may carry compressed content. Decide this on the matched route,
//! including when the fallback would otherwise forward the request to the API host.

use std::io::Read as _;

use axum::body::{Body, Bytes};
use axum::extract::{MatchedPath, Request};
use axum::http::{HeaderMap, HeaderValue, Method, header};
use axum::middleware::Next;
use axum::response::{IntoResponse as _, Response};
use meerschaum_connector_api::routes::PIPE_UPLOAD_ENCODING;

use crate::error::ApiError;
use crate::routes::{PIPE_DATA_ROUTE, body_bytes, body_too_large};

const ATTRIBUTES_ROUTE: &str = "/pipes/{connector_keys}/{metric_key}/{location_key}/attributes";

/// A single coding only. Neither a list nor duplicate fields can hide a second coding.
fn coding(headers: &HeaderMap) -> Option<&str> {
    let mut values = headers.get_all(header::CONTENT_ENCODING).iter();
    let Some(value) = values.next() else {
        return Some("identity");
    };
    if values.next().is_some() {
        return None;
    }
    value.to_str().ok().map(str::trim)
}

pub(crate) async fn negotiate(req: Request, next: Next) -> Response {
    let route = req
        .extensions()
        .get::<MatchedPath>()
        .map(MatchedPath::as_str);
    let data = req.method() == Method::POST && route == Some(PIPE_DATA_ROUTE);
    if !coding(req.headers()).is_some_and(|name| {
        name.eq_ignore_ascii_case("identity") || (data && name.eq_ignore_ascii_case("zstd"))
    }) {
        return ApiError::new(415, "Unsupported Content-Encoding for this route.").into_response();
    }
    // The client already reads the pipe's attributes before posting the first chunk.
    let advertise = (data || (req.method() == Method::GET && route == Some(ATTRIBUTES_ROUTE)))
        && !super::is_local(&req);
    let mut response = next.run(req).await;
    if advertise && response.status().is_success() {
        response
            .headers_mut()
            .insert(PIPE_UPLOAD_ENCODING, HeaderValue::from_static("zstd"));
    }
    response
}

/// Called after authorization, with the tighter native batch allowance when applicable.
/// The wire body retains the route's usual limit even for a client sending compressed data.
pub(crate) async fn read(
    headers: &HeaderMap,
    body: Body,
    limit: Option<usize>,
) -> Result<Bytes, ApiError> {
    let bytes = body_bytes(body, limit).await?;
    if !coding(headers).is_some_and(|name| name.eq_ignore_ascii_case("zstd")) {
        return Ok(bytes);
    }
    tokio::task::spawn_blocking(move || decode(bytes, limit.unwrap_or(usize::MAX)))
        .await
        .map_err(|e| ApiError::exception("Failed to decode pipe data", e))?
}

fn decode(bytes: Bytes, limit: usize) -> Result<Bytes, ApiError> {
    let invalid = |_| ApiError::new(400, "Invalid zstd pipe data.");
    let mut decoder = zstd::stream::read::Decoder::with_buffer(&bytes[..]).map_err(invalid)?;
    // Bound decoder workspace independently of the frame header (8 MiB HTTP zstd window).
    decoder.window_log_max(23).map_err(invalid)?;
    let mut plain = Vec::new();
    // Count all frames together. At exactly the limit probe for EOF separately so a
    // single excess byte cannot force the output buffer to double in size.
    decoder
        .by_ref()
        .take(limit as u64)
        .read_to_end(&mut plain)
        .map_err(invalid)?;
    if decoder.read(&mut [0]).map_err(invalid)? != 0 {
        return Err(body_too_large(limit));
    }
    Ok(plain.into())
}
