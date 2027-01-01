// Principal checks, route request accessors, response builders and handler return types.

impl Principal {
    pub fn is_user(&self) -> bool {
        self.kind == "user"
    }
    pub fn is_token(&self) -> bool {
        self.kind == "token"
    }
}

impl RouteRequest {
    /// The path parameter `name`.
    pub fn path_param(&self, name: &str) -> Option<&str> {
        self.path_params.get(name).map(String::as_str)
    }
    /// The first value of the query parameter `name`.
    pub fn query_param(&self, name: &str) -> Option<&str> {
        self.query_params
            .get(name)
            .and_then(|v| v.first())
            .map(String::as_str)
    }
    /// The first value of the header `name` (any case).
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .get(&name.to_ascii_lowercase())
            .and_then(|v| v.first())
            .map(String::as_str)
    }
    /// The value of the request cookie `name`.
    pub fn cookie(&self, name: &str) -> Option<&str> {
        self.headers
            .get("cookie")?
            .iter()
            .flat_map(|h| h.split(';'))
            .filter_map(|pair| pair.trim().split_once('='))
            .find(|(k, _)| k.trim() == name)
            .map(|(_, v)| v.trim())
    }
    /// The body as UTF-8 text.
    pub fn text(&self) -> Result<&str> {
        std::str::from_utf8(&self.body).map_err(error)
    }
    /// The body parsed as JSON.
    pub fn json<T: serde::de::DeserializeOwned>(&self) -> Result<T> {
        serde_json::from_slice(&self.body).map_err(error)
    }
    /// Whether the caller holds `scope` (or `*`).
    pub fn has_scope(&self, scope: &str) -> bool {
        self.scopes.iter().any(|s| s == "*" || s == scope)
    }
}

impl Default for RouteResponse {
    fn default() -> Self {
        Self {
            status: 200,
            headers: Vec::new(),
            body: Vec::new(),
        }
    }
}

impl RouteResponse {
    /// A `200` with `content_type` and `body`.
    pub fn bytes(content_type: &str, body: impl Into<Vec<u8>>) -> Self {
        Self::default()
            .header("content-type", content_type)
            .with_body(body)
    }
    /// A `200` `application/json` response.
    pub fn json(value: &impl serde::Serialize) -> Self {
        Self::bytes(
            "application/json",
            serde_json::to_vec(value).unwrap_or_else(|_| b"null".to_vec()),
        )
    }
    /// A `200` `text/plain; charset=utf-8` response.
    pub fn text(text: impl Into<String>) -> Self {
        Self::bytes("text/plain; charset=utf-8", text.into().into_bytes())
    }
    /// An empty response with `status`.
    pub fn empty(status: u16) -> Self {
        Self::default().with_status(status)
    }
    /// A `{"detail": message}` JSON error, the shape the core API uses.
    pub fn error(status: u16, message: impl Into<String>) -> Self {
        Self::json(&serde_json::json!({"detail": message.into()})).with_status(status)
    }
    pub fn with_status(mut self, status: u16) -> Self {
        self.status = status;
        self
    }
    /// Append a header (several values of one name are kept, e.g. `set-cookie`).
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }
    pub fn with_body(mut self, body: impl Into<Vec<u8>>) -> Self {
        self.body = body.into();
        self
    }
}

/// Return types accepted from a route handler: a [`RouteResponse`], a JSON `Value` (served as
/// `application/json`), a `String` or `&str` (`text/plain`), a `Vec<u8>`
/// (`application/octet-stream`), `(u16, T)` to set the status, or any of these in a `Result` (an
/// `Err` is a `500 {"detail": message}`).
pub trait IntoRouteResponse {
    fn into_route_response(self) -> Result<RouteResponse>;
}

impl IntoRouteResponse for RouteResponse {
    fn into_route_response(self) -> Result<RouteResponse> {
        Ok(self)
    }
}

impl IntoRouteResponse for Value {
    fn into_route_response(self) -> Result<RouteResponse> {
        Ok(RouteResponse::json(&self))
    }
}

impl IntoRouteResponse for String {
    fn into_route_response(self) -> Result<RouteResponse> {
        Ok(RouteResponse::text(self))
    }
}

impl IntoRouteResponse for &str {
    fn into_route_response(self) -> Result<RouteResponse> {
        Ok(RouteResponse::text(self))
    }
}

impl IntoRouteResponse for Vec<u8> {
    fn into_route_response(self) -> Result<RouteResponse> {
        Ok(RouteResponse::bytes("application/octet-stream", self))
    }
}

impl<T: IntoRouteResponse> IntoRouteResponse for (u16, T) {
    fn into_route_response(self) -> Result<RouteResponse> {
        Ok(self.1.into_route_response()?.with_status(self.0))
    }
}

impl<T: IntoRouteResponse> IntoRouteResponse for Result<T> {
    fn into_route_response(self) -> Result<RouteResponse> {
        match self {
            Ok(value) => value.into_route_response(),
            Err(Error::Unsupported(m)) => Err(Error::Unsupported(m)),
            Err(e) => Ok(RouteResponse::error(500, e.to_string())),
        }
    }
}
