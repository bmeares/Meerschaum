//! The web terminal of the console: `/webterm/{session_id}` (+ its websocket) is the standalone
//! page v4 served, which the Dash console embeds in an iframe (D21). The PTY bridge and its
//! authentication live in `meerschaum_server::webterm`; this module gives it the console's
//! session store, the page and the assets (`/webterm/assets/{name}`).
use super::*;
use meerschaum_server::webterm::{SessionLookup, WebtermConfig};

pub use meerschaum_server::webterm::ShellCommand;

/// What the console needs to serve the terminal. `None` in [`WebConfig::webterm`] (or
/// `--no-webterm`) serves no terminal at all.
#[derive(Clone)]
pub struct WebtermSettings {
    /// The program each terminal runs (`<mrsm> -i <instance>`).
    pub shell: ShellCommand,
    /// `Some(false)` forces a plain shell per connection even when tmux is enabled and installed.
    pub use_tmux: Option<bool>,
}

impl WebtermSettings {
    /// Settings for a shell, with tmux per `api:webterm:tmux:enabled`.
    pub fn new(shell: ShellCommand) -> Self {
        Self {
            shell,
            use_tmux: None,
        }
    }
}

fn escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&#39;")
}

/// A URL path segment: everything but RFC 3986's unreserved characters is escaped (a session id
/// is a UUID, so normally nothing is).
fn segment(id: &str) -> String {
    const UNRESERVED: &percent_encoding::AsciiSet = &percent_encoding::NON_ALPHANUMERIC
        .remove(b'-')
        .remove(b'_')
        .remove(b'.')
        .remove(b'~');
    percent_encoding::utf8_percent_encode(id, UNRESERVED).to_string()
}

/// The console session store as the terminal's authentication: the session's user while the
/// session carries the user's current credential ([`bound_username`]).
struct Lookup(Arc<dyn sessions::SessionStore>, AppState);

#[async_trait::async_trait]
impl SessionLookup for Lookup {
    async fn binding(&self, session_id: &str) -> Result<Option<(String, String)>, String> {
        if uuid::Uuid::parse_str(session_id).is_err() {
            return Ok(None);
        }
        let Some(data) = self.0.get(session_id).await? else {
            return Ok(None);
        };
        let Some(username) = bound_username(&self.1, &data)
            .await
            .map_err(|e| e.detail_text())?
        else {
            return Ok(None);
        };
        Ok(data["credential"]
            .as_str()
            .map(|credential| (username, credential.to_string())))
    }

    async fn username(&self, session_id: &str) -> Result<Option<String>, String> {
        // Session ids are UUIDs, like the cookie's.
        if uuid::Uuid::parse_str(session_id).is_err() {
            return Ok(None);
        }
        let Some(data) = self.0.get(session_id).await? else {
            return Ok(None);
        };
        bound_username(&self.1, &data)
            .await
            .map_err(|e| e.detail_text())
    }
}

/// The terminal's configuration for this console, if one is served.
pub(crate) fn config(server: &AppState, config: &WebConfig) -> Option<WebtermConfig> {
    let settings = config.webterm.as_ref()?;
    if server.config.no_webterm {
        return None;
    }
    let mut webterm = WebtermConfig::new(
        server,
        Arc::new(Lookup(config.sessions.clone(), server.clone())),
        Arc::new(standalone_page),
        settings.shell.clone(),
    );
    if settings.use_tmux == Some(false) {
        webterm = webterm.with_tmux(None);
    }
    Some(webterm)
}

const SCRIPTS: [&str; 4] = [
    "xterm.js",
    "addon-fit.js",
    "addon-unicode11.js",
    "webterm.js",
];

fn scripts() -> String {
    SCRIPTS
        .iter()
        .map(|name| format!("<script defer src=\"/webterm/assets/{name}\"></script>"))
        .collect()
}

/// `/webterm/{session_id}`: the page v4's `termpage.html` was, on the vendored assets.
pub(crate) fn standalone_page(session_id: &str) -> String {
    format!(
        "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\">\
<meta name=\"viewport\" content=\"width=device-width,initial-scale=1\">\
<meta name=\"referrer\" content=\"no-referrer\"><title>Meerschaum Shell</title>\
<link rel=\"stylesheet\" href=\"/webterm/assets/xterm.css\">\
<link rel=\"stylesheet\" href=\"/webterm/assets/webterm.css\"></head>\
<body class=\"mrsm-webterm-standalone\">\
<div class=\"mrsm-webterm-screen\" id=\"xterm-div\" data-mrsm-webterm data-mode=\"standalone\" data-ws=\"/websocket/{id}\"></div>\
{scripts}</body></html>",
        id = escape(&segment(session_id)),
        scripts = scripts(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;
    use std::sync::Mutex;

    use meerschaum_core::users::User;
    use meerschaum_server::{ServerConfig, auth};

    use crate::test_memory as memory;

    /// Console sessions in memory.
    #[derive(Default)]
    struct Sessions(Mutex<HashMap<String, Json>>);

    #[async_trait::async_trait]
    impl sessions::SessionStore for Sessions {
        async fn get(&self, id: &str) -> Result<Option<Json>, String> {
            Ok(self.0.lock().unwrap().get(id).cloned())
        }
        async fn set(&self, id: &str, payload: Json, _ttl: i64) -> Result<(), String> {
            self.0.lock().unwrap().insert(id.into(), payload);
            Ok(())
        }
        async fn delete(&self, id: &str) -> Result<(), String> {
            self.0.lock().unwrap().remove(id);
            Ok(())
        }
    }

    /// A terminal belongs only to a password login: a console session carrying its user's current
    /// password credential. The team terminal's plugin requests act as that full login, so no
    /// session without the credential (or with a stale one) may open a terminal.
    #[tokio::test]
    async fn only_a_session_bound_to_the_password_credential_opens_a_terminal() {
        let root = tempfile::tempdir().unwrap();
        let instance = Arc::new(memory::MemoryInstance::new("fixture"));
        instance.seed_user("dana", "pass", None);
        let server =
            AppState::builder(ServerConfig::for_root("sql:fixture", root.path()), instance)
                .secret(b"0123456789abcdef0123456789abcdef0123456789abcdef".to_vec())
                .build()
                .unwrap();
        let credential = auth::user_credential(&server, &User::new("dana", None))
            .await
            .unwrap()
            .unwrap();
        let store = Arc::new(Sessions::default());
        let ids = [
            "11111111-1111-4111-8111-111111111111",
            "22222222-2222-4222-8222-222222222222",
            "33333333-3333-4333-8333-333333333333",
        ];
        for (id, data) in ids.iter().zip([
            json!({"username": "dana", "credential": credential}),
            json!({"username": "dana"}),
            json!({"username": "dana", "credential": "a-stale-credential"}),
        ]) {
            sessions::SessionStore::set(store.as_ref(), id, data, 60)
                .await
                .unwrap();
        }
        let lookup = Lookup(store, server);
        assert_eq!(
            lookup.username(ids[0]).await.unwrap().as_deref(),
            Some("dana")
        );
        assert_eq!(
            lookup.binding(ids[0]).await.unwrap(),
            Some(("dana".to_string(), credential))
        );
        for id in &ids[1..] {
            assert_eq!(lookup.username(id).await.unwrap(), None, "{id}");
            assert_eq!(lookup.binding(id).await.unwrap(), None, "{id}");
        }
    }

    #[test]
    fn session_ids_stay_readable_in_urls() {
        assert_eq!(
            segment("a7a50e0b-d588-495e-8aed-9d40d2f73560"),
            "a7a50e0b-d588-495e-8aed-9d40d2f73560"
        );
        assert_eq!(segment("a/b c\"<"), "a%2Fb%20c%22%3C");
        let page = standalone_page("11111111-1111-4111-8111-111111111111");
        assert!(page.contains("data-ws=\"/websocket/11111111-1111-4111-8111-111111111111\""));
    }
}
