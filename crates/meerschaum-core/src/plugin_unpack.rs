//! Unpack installs ([ADR 0015](../../../docs/adr/0015-team-terminals-request-plugin-installs-in-band.md)):
//! a repository plugin installed for a member of an isolated team by a job outside the team's
//! scope that runs none of the plugin's code.
//!
//! The job runs [`sysargs`] with [`ENV_VAR`] set to the plugin's name and `api:this_server`
//! ([`REPOSITORY`]) holding a short-lived bearer of the member that may only read plugins. With
//! [`ENV_VAR`] set, `install plugins` only downloads and unpacks the archive: no virtual
//! environment, no packages, no `setup()`, and native plugins (which need a build) are refused.
//! The job has an owner and no `team`, so it is not team-scoped and is private to its owner.

use std::path::{Path, PathBuf};

/// Restricts `install plugins` to unpacking the plugin it names.
pub const ENV_VAR: &str = "MRSM_PLUGIN_UNPACK";

/// Subdirectory under `<root>/` where unpacked team plugins are stored, outside the
/// server's shared `plugins/` directory so unsandboxed host discovery never imports them.
pub const UNPACKED_DIR: &str = "team_plugins";

/// Directory where unpack installs place isolated-team plugins (`<root>/team_plugins`).
pub fn unpacked_plugins_dir(root_dir: &Path) -> PathBuf {
    root_dir.join(UNPACKED_DIR)
}

/// The repository of an unpack install: this server (the console's `THIS_SERVER_REPOSITORY`).
pub const REPOSITORY: &str = "api:this_server";

/// The variable that defines [`REPOSITORY`] for the job.
pub const REPOSITORY_VAR: &str = "MRSM_API_THIS_SERVER";

/// The largest regular member a plugin archive may hold (a plugin is source code): what an
/// unpack install extracts and what a terminal publish packages.
pub const MAX_MEMBER_BYTES: u64 = 256 * 1024 * 1024;

/// The most members (files and directories) a plugin archive may hold.
pub const MAX_MEMBERS: usize = 10_000;

/// The most bytes of members one plugin archive may hold in all.
pub const MAX_ARCHIVE_EXTRACTED_BYTES: u64 = 1024 * 1024 * 1024;

/// How long the member's bearer in [`REPOSITORY_VAR`] lasts.
pub const TOKEN_MINUTES: i64 = 5;

/// The command of the unpack install of `name`.
pub fn sysargs(name: &str) -> Vec<String> {
    ["install", "plugins", name, "-r", REPOSITORY]
        .iter()
        .map(|s| s.to_string())
        .collect()
}

/// The command of the unpack reinstall of `name` (the console's Reinstall): [`sysargs`] with
/// `--force`, which replaces the unpacked files of the same version. It still runs none of the
/// plugin's code.
pub fn force_sysargs(name: &str) -> Vec<String> {
    let mut args = sysargs(name);
    args.push("--force".into());
    args
}

/// Refuse an install job that would do more than an unpack install: it must set [`ENV_VAR`] to
/// one plugin name, run exactly [`sysargs`] (or [`force_sysargs`]) of that name, and belong to
/// no team. A job without
/// [`ENV_VAR`] is refused, so a member's team-less job never runs a full install (and with it
/// the plugin's code) outside the team's sandbox.
pub fn check_job(
    sysargs: &[String],
    env: &[(String, String)],
    team: Option<&str>,
) -> Result<(), String> {
    let refused = |why: &str| Err(format!("Refused the plugin install: {why}."));
    let names: Vec<&str> = env
        .iter()
        .filter(|(key, _)| key == ENV_VAR)
        .map(|(_, value)| value.trim())
        .collect();
    let [name] = names.as_slice() else {
        return refused(&format!("it must name one plugin in `{ENV_VAR}`"));
    };
    if name.is_empty()
        || (sysargs != self::sysargs(name).as_slice()
            && sysargs != self::force_sysargs(name).as_slice())
    {
        return refused(&format!(
            "it may only unpack plugin '{name}' from '{REPOSITORY}'"
        ));
    }
    if team.is_some_and(|team| !team.trim().is_empty()) {
        return refused("an unpack install belongs to no team");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn env(name: Option<&str>) -> Vec<(String, String)> {
        let mut env = vec![(REPOSITORY_VAR.to_string(), "{}".to_string())];
        if let Some(name) = name {
            env.push((ENV_VAR.to_string(), name.to_string()));
        }
        env
    }

    #[test]
    fn only_the_unpack_install_of_the_named_plugin_passes() {
        assert_eq!(
            check_job(&sysargs("gauge"), &env(Some("gauge")), None),
            Ok(())
        );
        assert_eq!(
            check_job(&force_sysargs("gauge"), &env(Some("gauge")), None),
            Ok(())
        );
        // A full install (no `MRSM_PLUGIN_UNPACK`), another plugin, other arguments, a team.
        for (args, env, team) in [
            (sysargs("gauge"), env(None), None),
            (sysargs("gauge"), env(Some("")), None),
            (sysargs("meter"), env(Some("gauge")), None),
            (
                [sysargs("gauge"), vec!["--skip-deps".into()]].concat(),
                env(Some("gauge")),
                None,
            ),
            (
                [force_sysargs("gauge"), vec!["--force".into()]].concat(),
                env(Some("gauge")),
                None,
            ),
            (sysargs("gauge"), env(Some("gauge")), Some("Lab")),
        ] {
            assert!(
                check_job(&args, &env, team).is_err(),
                "{args:?} {env:?} {team:?}"
            );
        }
    }
}
