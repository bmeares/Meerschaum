//! Unpack installs (5.2.4, [ADR 0015](../../../docs/adr/0015-team-terminals-request-plugin-installs-in-band.md)):
//! a repository plugin installed for a member of an isolated team by a job outside the team's
//! scope that runs none of the plugin's code.
//!
//! The job runs [`sysargs`] with [`ENV_VAR`] set to the plugin's name and `api:this_server`
//! ([`REPOSITORY`]) holding a short-lived bearer of the member that may only read plugins. With
//! [`ENV_VAR`] set, `install plugins` only downloads and unpacks the archive: no virtual
//! environment, no packages, no `setup()`, and native plugins (which need a build) are refused.
//! The job has an owner and no `team`, so it is not team-scoped and is private to its owner.

/// Restricts `install plugins` to unpacking the plugin it names.
pub const ENV_VAR: &str = "MRSM_PLUGIN_UNPACK";

/// The repository of an unpack install: this server (the console's `THIS_SERVER_REPOSITORY`).
pub const REPOSITORY: &str = "api:this_server";

/// The variable that defines [`REPOSITORY`] for the job.
pub const REPOSITORY_VAR: &str = "MRSM_API_THIS_SERVER";

/// How long the member's bearer in [`REPOSITORY_VAR`] lasts.
pub const TOKEN_MINUTES: i64 = 5;

/// The command of the unpack install of `name`.
pub fn sysargs(name: &str) -> Vec<String> {
    ["install", "plugins", name, "-r", REPOSITORY]
        .iter()
        .map(|s| s.to_string())
        .collect()
}
