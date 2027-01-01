//! Read the plugin manifest to decide whether to start the Python API host.

use async_trait::async_trait;
use serde::Deserialize;
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

/// The parts of the plugin manifest (§4.3) that decide whether the API host is needed: the
/// plugins registering `@api_plugin`, `@dash_plugin`, a Python `@web_page` or an MCP tool.
///
/// The manifest is produced by the CLI when plugins are installed or set up; this is the
/// subset the server reads.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize)]
pub struct HostManifest {
    /// Plugins with `@api_plugin` functions.
    #[serde(default)]
    pub api_plugins: Vec<String>,
    /// Plugins with `@dash_plugin` functions.
    #[serde(default)]
    pub dash_plugins: Vec<String>,
    /// Plugins with Python `@web_page` layouts.
    #[serde(default)]
    pub web_pages: Vec<String>,
    /// Plugins registering MCP tools or resources.
    #[serde(default)]
    pub mcp_tools: Vec<String>,
    /// The Dash web console is available (the `dash` extra imports, [`super::console::probe_console`]): the
    /// host runs for it even when no plugin needs it (D21).
    #[serde(default)]
    pub console: bool,
}

impl HostManifest {
    /// Whether the API host is needed: by an installed plugin or by the Dash console.
    pub fn needs_host(&self) -> bool {
        !self.reasons().is_empty()
    }

    /// Whether the API host must start eagerly at server startup (plugins providing custom HTTP
    /// routes or MCP tools). Console-only deployments (`console`, `dash_plugins`, `web_pages`)
    /// start lazily on the first console/page request and stop when idle.
    pub fn needs_eager_host(&self) -> bool {
        !self.api_plugins.is_empty() || !self.mcp_tools.is_empty()
    }

    /// Whether any plugin registers Python MCP tools or resources.
    pub fn has_mcp_tools(&self) -> bool {
        !self.mcp_tools.is_empty()
    }

    /// Sorted, deduplicated plugin names that contribute to the API host (`api_plugins`,
    /// `dash_plugins`, `web_pages`, `mcp_tools`). Passed to `meerschaum.api.host` via
    /// [`super::launcher::HOST_PLUGINS_ENV`] so non-web ETL plugins are not imported by the web host.
    pub fn web_plugin_names(&self) -> Vec<String> {
        self.api_plugins
            .iter()
            .chain(&self.dash_plugins)
            .chain(&self.web_pages)
            .chain(&self.mcp_tools)
            .filter(|name| !name.is_empty())
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect()
    }

    /// Why the host is needed (`api_plugins`, `dash_plugins`, `web_pages`, `mcp_tools`,
    /// `console`); empty when it never starts.
    pub fn reasons(&self) -> Vec<&'static str> {
        [
            ("api_plugins", !self.api_plugins.is_empty()),
            ("dash_plugins", !self.dash_plugins.is_empty()),
            ("web_pages", !self.web_pages.is_empty()),
            ("mcp_tools", !self.mcp_tools.is_empty()),
            ("console", self.console),
        ]
        .into_iter()
        .filter_map(|(name, present)| present.then_some(name))
        .collect()
    }

    /// The same manifest with the console reason set (the start-up probe's answer).
    pub fn with_console(mut self, console: bool) -> HostManifest {
        self.console = console;
        self
    }

    /// Read a manifest JSON file (a missing file means no plugin needs the host).
    pub fn from_file(path: &Path) -> std::io::Result<HostManifest> {
        match std::fs::read_to_string(path) {
            Ok(s) => serde_json::from_str(&s).map_err(std::io::Error::other),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(HostManifest::default()),
            Err(e) => Err(e),
        }
    }
}

/// Where the plugin manifest comes from (the seam with the manifest's producer).
#[async_trait]
pub trait ManifestSource: Send + Sync {
    /// Read the current manifest (a missing manifest means no plugin needs the host).
    async fn load(&self) -> std::io::Result<HostManifest>;
}

/// A manifest JSON file.
#[derive(Debug, Clone)]
pub struct FileManifest(pub PathBuf);

#[async_trait]
impl ManifestSource for FileManifest {
    async fn load(&self) -> std::io::Result<HostManifest> {
        HostManifest::from_file(&self.0)
    }
}

/// A fixed manifest (tests, embedders).
#[derive(Debug, Clone, Default)]
pub struct StaticManifest(pub HostManifest);

#[async_trait]
impl ManifestSource for StaticManifest {
    async fn load(&self) -> std::io::Result<HostManifest> {
        Ok(self.0.clone())
    }
}

/// A manifest source with the console reason forced on or off: `console` is a property of the
/// interpreter and flags of this process ([`super::console::probe_console`]), not of the plugin tree, so it is
/// applied on top of whatever the manifest file says.
#[derive(Debug, Clone)]
pub struct WithConsole<S>(pub S, pub bool);

#[async_trait]
impl<S: ManifestSource> ManifestSource for WithConsole<S> {
    async fn load(&self) -> std::io::Result<HostManifest> {
        Ok(self.0.load().await?.with_console(self.1))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn manifest_flags() {
        assert!(!HostManifest::default().needs_host());
        let m: HostManifest = serde_json::from_str(r#"{"api_plugins": ["portal"]}"#).unwrap();
        assert!(m.needs_host());
        let dir = tempfile::tempdir().unwrap();
        assert!(
            !HostManifest::from_file(&dir.path().join("missing.json"))
                .unwrap()
                .needs_host()
        );
    }

    #[test]
    fn manifest_reasons_include_the_console() {
        assert!(HostManifest::default().reasons().is_empty());
        let console = HostManifest::default().with_console(true);
        assert!(console.needs_host());
        assert_eq!(console.reasons(), vec!["console"]);
        let m: HostManifest =
            serde_json::from_str(r#"{"web_pages": ["a"], "console": true}"#).unwrap();
        assert_eq!(m.reasons(), vec!["web_pages", "console"]);
    }
}
