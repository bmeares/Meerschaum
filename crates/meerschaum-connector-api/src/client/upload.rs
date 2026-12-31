//! Pipe data uploads. Learn the server's preference on the existing attributes read and
//! refresh it on each chunk. Never probe with a write or replay a failed POST.

use reqwest::{RequestBuilder, Response, header};

use super::{APIConnector, Method, authentication::MAX_AUTHENTICATED_REQUEST_BYTES};
use crate::routes::{MIN_DATA_BYTES, PIPE_UPLOAD_ENCODING};
use crate::{ConnectorError, ConnectorResult};

impl APIConnector {
    pub(super) fn observe_upload_encoding(
        &self,
        method: Method,
        path: &str,
        url: &str,
        response: &Response,
    ) {
        if !path.starts_with("/pipes/")
            || path.split('/').count() != 6
            || !matches!(
                (method, path.rsplit('/').next()),
                (Method::Get, Some("attributes")) | (Method::Post, Some("data"))
            )
        {
            return;
        }
        // No invitation from a redirect, a failed request, or a server that stopped
        // advertising support. A local server omits the header for loopback clients.
        let mut offers = response.headers().get_all(PIPE_UPLOAD_ENCODING).iter();
        let accepted = response.status().is_success()
            && offers.next().is_some_and(|v| v == "zstd")
            && offers.next().is_none()
            && reqwest::Url::parse(url).is_ok_and(|requested| &requested == response.url());
        if let Ok(mut current) = self.upload_url.lock() {
            *current = accepted.then(|| self.url.clone());
        }
    }

    pub(super) async fn pipe_upload(
        &self,
        request: RequestBuilder,
        json: String,
    ) -> ConnectorResult<RequestBuilder> {
        if json.len() < MIN_DATA_BYTES
            // Let authenticate_request enforce its existing bound on the original body.
            || (self.request_authentication.is_some() && json.len() > MAX_AUTHENTICATED_REQUEST_BYTES)
            || !self.upload_url.lock().is_ok_and(|url| url.as_ref() == Some(&self.url))
        {
            return Ok(request.body(json));
        }
        let (body, compressed) =
            tokio::task::spawn_blocking(move || match zstd::bulk::compress(json.as_bytes(), 1) {
                Ok(bytes) if bytes.len() < json.len() => (bytes, true),
                _ => (json.into_bytes(), false),
            })
            .await
            .map_err(|e| ConnectorError::Backend(format!("Failed to compress pipe data: {e}")))?;
        if !compressed {
            return Ok(request.body(body));
        }
        let request = request.header(header::CONTENT_ENCODING, "zstd");
        // Signed transports already forbid redirects and need the bytes for authentication.
        // Otherwise a one-shot body retains its length but prevents reqwest replaying a POST
        // on a 307 or 308 to a server that never offered compression.
        let body = reqwest::Body::from(body);
        Ok(if self.request_authentication.is_some() {
            request.body(body)
        } else {
            request.body(reqwest::Body::wrap(body))
        })
    }
}
