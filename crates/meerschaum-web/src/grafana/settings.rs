//! Read Grafana configuration and locate or generate its administrator password.

use meerschaum_core::config::grafana_readonly::read_or_generate_secret;
use meerschaum_core::{Map, Value};
use std::path::{Path, PathBuf};

/// The path Grafana is served under.
pub const PATH: &str = "/grafana";

/// The header carrying the signed-in username to Grafana (its `auth.proxy` `header_name`).
pub const USER_HEADER: &str = "x-webauth-user";

/// The file (in `API_CONFIG_RESOURCES_PATH`, beside `.api_secret_key`) that keeps the generated
/// password of Grafana's administrator when `api:grafana:admin_password` is not set.
pub const ADMIN_PASSWORD_FILENAME: &str = meerschaum_server::config::GRAFANA_PASSWORD_FILENAME;

/// Grafana's own default administrator password: never used, and replaced when found.
pub const DEFAULT_ADMIN_PASSWORD: &str = "admin";

/// `api:grafana:proxy_subnet` by default: the network between the stack's API server and its
/// Grafana (outside Docker's default address pools).
pub const DEFAULT_PROXY_SUBNET: &str = "10.213.71.0/29";

/// Where the generated administrator password is kept: `<API_CONFIG_RESOURCES_PATH>/`
/// [`ADMIN_PASSWORD_FILENAME`] (`api_config_dir` is `<root>/api`).
pub fn admin_password_path(api_config_dir: &Path) -> PathBuf {
    api_config_dir.join(ADMIN_PASSWORD_FILENAME)
}

/// The password in `path`, or a new one (32 random bytes as hex) written there, as the API's
/// secret key is (`generate_secret_key`). The file is readable by its owner only.
pub fn read_or_generate_admin_password(path: &Path) -> Result<String, String> {
    read_or_generate_secret(path, "Grafana's administrator password")
}

/// A setting of `api:grafana` as text: a string (trimmed), or a list joined with commas (as
/// Grafana reads lists such as `GF_AUTH_PROXY_WHITELIST`). `None` when unset or empty.
pub fn setting_text(section: &Map, key: &str) -> Option<String> {
    let text = match section.get(key)? {
        Value::Null => return None,
        Value::List(items) => items
            .iter()
            .filter(|v| !v.is_null())
            .map(|v| v.py_str().trim().to_string())
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join(","),
        Value::Str(s) => s.trim().to_string(),
        other => other.py_str().trim().to_string(),
    };
    (!text.is_empty()).then_some(text)
}

/// `api:grafana`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GrafanaSettings {
    /// How this server reaches Grafana (`http://grafana:3000`), without a trailing slash.
    pub url: String,
    /// Grafana's server administrator.
    pub admin_user: String,
    pub admin_password: String,
    /// `database_url`: how Grafana reaches the teams' database server (`host:port`), when it
    /// differs from the host and port of the connector the teams branch from.
    pub database_url: Option<String>,
}

impl GrafanaSettings {
    /// The settings of an enabled integration (`Ok(None)` when `enabled` is not true). `url`
    /// defaults to the stack's Grafana (`http://grafana:3000`, which resolves inside the stack's
    /// network only), the administrator to `admin`. Without `admin_password`, the password in
    /// `password_file` is used (generated there the first time). Grafana's default password
    /// (`admin`) is refused.
    pub fn from_section(
        section: &Map,
        password_file: &Path,
    ) -> Result<Option<GrafanaSettings>, String> {
        if !section.get("enabled").is_some_and(Value::truthy) {
            return Ok(None);
        }
        // The stack's own Grafana by default.
        let url = setting_text(section, "url")
            .unwrap_or_else(|| "http://grafana:3000".into())
            .trim_end_matches('/')
            .to_string();
        let admin_password = match setting_text(section, "admin_password") {
            Some(password) if password == DEFAULT_ADMIN_PASSWORD => {
                return Err(
                    "api:grafana:admin_password is Grafana's default password ('admin'): set \
                     another one, or remove it to have Meerschaum generate one."
                        .to_string(),
                );
            }
            Some(password) => password,
            None => read_or_generate_admin_password(password_file)?,
        };
        Ok(Some(GrafanaSettings {
            url,
            admin_user: setting_text(section, "admin_user").unwrap_or_else(|| "admin".into()),
            admin_password,
            database_url: setting_text(section, "database_url"),
        }))
    }
}
