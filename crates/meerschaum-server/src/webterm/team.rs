//! Team terminals (5.1): socket derivation, active team server tracking, and detached-session
//! sweeper for [`crate::team_execution`].
//!
//! Grant changes: a team terminal's sandbox is fixed when its shell starts. When the
//! server's team scope refresh finds a connector or a plugin revoked from a team, it calls
//! [`revoke_team_terminals`]: open terminals of the team close with the reason at their next
//! check (the bridge) and detached sessions end at the next sweep. A widened grant, or a plugin
//! installed for the team, ends nothing: reopening a terminal whose session started under another
//! `Stamp` (its team scope's fingerprint, its sandbox rules, the team's revocations or its
//! plugin changes) starts a fresh session instead of reattaching.
//!
//! Multiplexer lifecycle (atomic `0600` env files, `env -i` wrappers, lockdown verification,
//! session launch, and `new-window`) is unified in `TmuxMux` under `TmuxProfile::Team`.

use std::collections::{BTreeMap, HashMap};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;

use super::{
    MAX_SOCKET_PATH, TermMode, TmuxMux, TmuxProfile, TmuxSettings, create_private_dir,
    restricted_tmux, tmux_output,
};
use crate::AppState;

/// What a team terminal's shell started under: the fingerprint of its team's scope and
/// configuration (the shell's `MRSM_TEAM_FINGERPRINT`), the digest of its sandbox rules (the
/// spec file its `MRSM_TEAM_SANDBOX` names), and the team's revocations and plugin changes
/// ([`note_plugin_change`]) then.
///
/// The rules change without the fingerprint (a team job's directory, a team secret published)
/// and are rewritten in place of the old file. A shell confined to the old file cannot read the
/// new one, so its next worker would refuse to start: such a session is not reattached.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Stamp {
    fingerprint: Option<String>,
    sandbox: Option<String>,
    revocations: u64,
    plugin_changes: u64,
}

impl Stamp {
    /// The stamp of a shell of `team` started now as `shell`.
    pub(super) fn of(team: &str, shell: &super::ShellCommand) -> Stamp {
        Stamp {
            fingerprint: shell_var(shell, meerschaum_core::team_scope::FINGERPRINT_VAR)
                .map(str::to_string),
            sandbox: shell_var(shell, meerschaum_core::team_scope::sandbox::SPEC_VAR)
                .and_then(|path| std::fs::read(path).ok())
                .map(|rules| {
                    use sha2::Digest;
                    sha2::Sha256::digest(rules)
                        .iter()
                        .map(|byte| format!("{byte:02x}"))
                        .collect::<String>()
                }),
            revocations: revocations(team),
            plugin_changes: count(plugin_changes(), team),
        }
    }
}

/// The value `shell` gives `name`: its last assignment, which is the one the process sees.
fn shell_var<'a>(shell: &'a super::ShellCommand, name: &str) -> Option<&'a str> {
    shell
        .env
        .iter()
        .rev()
        .find(|(key, _)| key == name)
        .map(|(_, value)| value.as_str())
}

/// A session of a team's server: its user and what its shell started under.
struct TeamSession {
    user: String,
    stamp: Stamp,
}

/// A team's tmux server known to this process: its team, its sessions and the state whose users
/// the sweeper checks.
struct TeamServer {
    team: String,
    settings: TmuxSettings,
    sessions: BTreeMap<String, TeamSession>,
    state: Option<AppState>,
    sweeping: bool,
}

impl TeamServer {
    /// The multiplexer of this team's server.
    fn mux(&self) -> TmuxMux {
        TmuxMux::new(self.settings.clone(), TmuxProfile::Team(self.team.clone()))
    }
}

fn servers() -> &'static Mutex<HashMap<PathBuf, TeamServer>> {
    static SERVERS: std::sync::OnceLock<Mutex<HashMap<PathBuf, TeamServer>>> =
        std::sync::OnceLock::new();
    SERVERS.get_or_init(Default::default)
}

/// How many times each team (by lowercase name) had a grant revoked while this process ran.
fn revoked() -> &'static Mutex<HashMap<String, u64>> {
    static REVOKED: std::sync::OnceLock<Mutex<HashMap<String, u64>>> = std::sync::OnceLock::new();
    REVOKED.get_or_init(Default::default)
}

/// A connector or a plugin was revoked from `team`: its team terminals end, open ones with the
/// reason at their next check, detached ones at the next sweep. Administrators' and other teams'
/// terminals are not touched.
pub fn revoke_team_terminals(team: &str) {
    let key = team.trim().to_lowercase();
    if key.is_empty() {
        return;
    }
    tracing::info!("Ending the team terminals of team '{team}': its grants were revoked.");
    *revoked()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .entry(key)
        .or_default() += 1;
}

/// How many times `team` had a grant revoked while this process ran.
pub(super) fn revocations(team: &str) -> u64 {
    count(revoked(), team)
}

/// How many plugin changes ([`note_plugin_change`]) each team (by lowercase name) had while this
/// process ran.
fn plugin_changes() -> &'static Mutex<HashMap<String, u64>> {
    static CHANGES: std::sync::OnceLock<Mutex<HashMap<String, u64>>> = std::sync::OnceLock::new();
    CHANGES.get_or_init(Default::default)
}

/// A terminal request installed a plugin for `team` or changed its grants (ADR 0015): its
/// sandbox holds plugins that existed when its shell started, so the team's next terminal open
/// starts a fresh shell instead of reattaching. Open terminals are not touched.
pub(super) fn note_plugin_change(team: &str) {
    let key = team.trim().to_lowercase();
    if !key.is_empty() {
        *plugin_changes()
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .entry(key)
            .or_default() += 1;
    }
}

/// The count of `team` in `counts`.
fn count(counts: &Mutex<HashMap<String, u64>>, team: &str) -> u64 {
    counts
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(&team.trim().to_lowercase())
        .copied()
        .unwrap_or(0)
}

/// Whether the session `name` on `socket` started under `stamp` (a session this process did not
/// record never did).
pub(super) fn session_is_current(socket: &Path, name: &str, stamp: &Stamp) -> bool {
    servers()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(socket)
        .and_then(|server| server.sessions.get(name))
        .is_some_and(|session| &session.stamp == stamp)
}

/// The tmux settings of `team`'s terminals next to `base` (the administrators'): a socket of its
/// own (`<stem>-t-<hash of the team>.sock` next to theirs, or in a private directory of the
/// temporary directory when that path is too long for a socket) and the locked-down
/// configuration of the restricted terminals. `None` without a dedicated socket.
pub fn team_tmux(base: &TmuxSettings, team: &str) -> Option<TmuxSettings> {
    let socket = team_socket_path(base.socket.as_ref()?, team)?;
    Some(TmuxSettings {
        socket: Some(socket),
        ..restricted_tmux(base)?
    })
}

/// Exact socket used by the Team multiplexer for this base socket and stable Team name or ID.
pub fn team_socket_path(socket: &Path, team: &str) -> Option<PathBuf> {
    use sha2::Digest;
    let digest = sha2::Sha256::digest(team.trim().to_lowercase().as_bytes());
    let hash: String = digest.iter().take(8).map(|b| format!("{b:02x}")).collect();
    let stem = socket
        .file_stem()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| "tmux".into());
    let mut path = socket.with_file_name(format!("{stem}-t-{hash}.sock"));
    if path.as_os_str().len() > MAX_SOCKET_PATH {
        let user = std::env::var("USER")
            .unwrap_or_else(|_| "user".into())
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '_' || *c == '-')
            .collect::<String>();
        let dir = std::env::temp_dir().join(format!("mrsm-webterm-{user}"));
        create_private_dir(&dir).ok()?;
        let root: String = sha2::Sha256::digest(socket.to_string_lossy().as_bytes())
            .iter()
            .take(4)
            .map(|b| format!("{b:02x}"))
            .collect();
        path = dir.join(format!("{root}-t-{hash}.sock"));
    }
    Some(path)
}

/// The environment of every tmux command on a team's server (or an isolated `clear_env` command):
/// nothing of the server's but what tmux needs to find programs and read UTF-8 (the server's
/// global environment is the first client's).
pub(super) fn minimal_env() -> Vec<(String, String)> {
    ["PATH", "LANG", "LC_ALL", "LC_CTYPE"]
        .iter()
        .filter_map(|name| std::env::var(name).ok().map(|v| (name.to_string(), v)))
        .collect()
}

/// Record an active team session (started under `stamp`) so the sweeper ends it if the user
/// loses team access or the team loses a grant.
pub(super) fn record_team_session(
    socket: &Path,
    team: &str,
    settings: &TmuxSettings,
    session: &str,
    term_name: &str,
    stamp: Stamp,
) {
    let mut servers = servers().lock().unwrap_or_else(|e| e.into_inner());
    let server = servers
        .entry(socket.to_path_buf())
        .or_insert_with(|| TeamServer {
            team: team.to_string(),
            settings: settings.clone(),
            sessions: BTreeMap::new(),
            state: None,
            sweeping: false,
        });
    server.sessions.insert(
        session.to_string(),
        TeamSession {
            user: term_name.to_string(),
            stamp,
        },
    );
}

/// End the session `name` of every team's server (a user whose terminal is now of another mode
/// or another team never reattaches it).
pub fn end_team_sessions_of(name: &str) {
    end_team_sessions_except(name, None);
}

pub(super) fn end_team_sessions_except(name: &str, keep: Option<&Path>) {
    let targets: Vec<TmuxMux> = {
        let mut servers = servers().lock().unwrap_or_else(|e| e.into_inner());
        servers
            .iter_mut()
            .filter(|(socket, _)| Some(socket.as_path()) != keep)
            .filter_map(|(_, server)| server.sessions.remove(name).map(|_| server.mux()))
            .collect()
    };
    for mux in targets {
        mux.end_session(name);
    }
}

/// Watch the team servers this process started for `state`'s terminals: every `every`, end the
/// sessions whose users may no longer open that team's terminal, and the detached sessions
/// started before the team lost a grant (an attached one is ended by its terminal, which shows
/// the reason), and stop a server with none left. One task per server, started with its first
/// terminal.
pub(super) fn start_team_sweeper(state: &AppState, every: Duration) {
    let every = every.max(Duration::from_millis(200));
    let to_start: Vec<PathBuf> = {
        let mut servers = servers().lock().unwrap_or_else(|e| e.into_inner());
        servers
            .iter_mut()
            .filter(|(_, server)| !server.sweeping)
            .map(|(socket, server)| {
                server.sweeping = true;
                server.state = Some(state.clone());
                socket.clone()
            })
            .collect()
    };
    for socket in to_start {
        tokio::spawn(sweep(socket, every));
    }
}

async fn sweep(socket: PathBuf, every: Duration) {
    let mut interval = tokio::time::interval(every);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        let snapshot = {
            let servers = servers().lock().unwrap_or_else(|e| e.into_inner());
            servers.get(&socket).map(|server| {
                (
                    server.team.clone(),
                    server.settings.clone(),
                    server
                        .sessions
                        .iter()
                        .map(|(name, s)| (name.clone(), s.user.clone(), s.stamp.revocations))
                        .collect::<Vec<_>>(),
                    server.state.clone(),
                )
            })
        };
        let Some((team, tmux, sessions, Some(state))) = snapshot else {
            return;
        };
        let mux = TmuxMux::new(tmux, TmuxProfile::Team(team.clone()));
        let revoked_now = revocations(&team);
        for (session, user, revoked_then) in sessions {
            let keep = matches!(
                super::authorize_user(&state, &user, true).await,
                super::Access::Granted { mode: TermMode::Team(ref now), .. }
                    if meerschaum_core::access::same_team(Some(now), Some(&team))
            );
            let revoked = keep && revoked_then != revoked_now && {
                let (mux, name) = (mux.clone(), session.clone());
                tokio::task::spawn_blocking(move || !session_attached(&mux, &name))
                    .await
                    .unwrap_or(true)
            };
            if !keep || revoked {
                tracing::info!(
                    "Ending the team terminal of '{user}' (team '{team}'): {}.",
                    if keep {
                        "the team lost a grant"
                    } else {
                        "it may no longer be opened"
                    }
                );
                let (mux, ending) = (mux.clone(), session.clone());
                let _ = tokio::task::spawn_blocking(move || mux.end_session(&ending)).await;
                let mut servers = servers().lock().unwrap_or_else(|e| e.into_inner());
                if let Some(server) = servers.get_mut(&socket) {
                    server.sessions.remove(&session);
                }
            }
        }
        // Sessions whose shells exited are gone from tmux; a server with none left stops.
        let probe = mux.clone();
        let live: Option<Vec<String>> = tokio::task::spawn_blocking(move || {
            if !probe.server_running() {
                return None;
            }
            probe.command(None).and_then(|mut command| {
                command.args(["list-sessions", "-F", "#{session_name}"]);
                tmux_output(&mut command).map(|o| {
                    String::from_utf8_lossy(&o.stdout)
                        .lines()
                        .map(str::to_string)
                        .collect()
                })
            })
        })
        .await
        .ok()
        .flatten();
        enum SweepCleanup {
            EndSessions(TmuxMux, Vec<String>),
            StopServer(String, TmuxSettings),
            None,
        }
        let cleanup = {
            let mut servers = servers().lock().unwrap_or_else(|e| e.into_inner());
            let Some(server) = servers.get_mut(&socket) else {
                return;
            };
            match live {
                Some(live) if !live.is_empty() => {
                    server.sessions.retain(|name, _| live.contains(name));
                    // A session this process does not know (another API's, or a stale one) has no
                    // user to check: it ends (outside the mutex, on a blocking thread).
                    let unknown: Vec<String> = live
                        .into_iter()
                        .filter(|n| !server.sessions.contains_key(n))
                        .collect();
                    if unknown.is_empty() {
                        SweepCleanup::None
                    } else {
                        SweepCleanup::EndSessions(server.mux(), unknown)
                    }
                }
                _ => match servers.remove(&socket).map(|s| (s.team, s.settings)) {
                    Some((team, settings)) => SweepCleanup::StopServer(team, settings),
                    None => SweepCleanup::None,
                },
            }
        };
        match cleanup {
            SweepCleanup::EndSessions(mux, names) => {
                let _ = tokio::task::spawn_blocking(move || {
                    for name in &names {
                        mux.end_session(name);
                    }
                })
                .await;
            }
            SweepCleanup::StopServer(team, settings) => {
                let _ =
                    tokio::task::spawn_blocking(move || stop_team_server(&team, &settings)).await;
                return;
            }
            SweepCleanup::None => {}
        }
    }
}

/// Whether a client is attached to the session `name` (fails closed: a session tmux does not
/// list as attached counts as detached, so the sweeper ends it).
fn session_attached(mux: &TmuxMux, name: &str) -> bool {
    let Some(mut command) = mux.command(None) else {
        return false;
    };
    command.args(["list-sessions", "-F", "#{session_attached} #{session_name}"]);
    tmux_output(&mut command)
        .filter(|output| output.status.success())
        .is_some_and(|output| {
            String::from_utf8_lossy(&output.stdout).lines().any(|line| {
                line.split_once(' ')
                    .is_some_and(|(attached, session)| session == name && attached != "0")
            })
        })
}

/// Stop a team's tmux server (its socket only).
fn stop_team_server(team: &str, tmux: &TmuxSettings) {
    let mux = TmuxMux::new(tmux.clone(), TmuxProfile::Team(team.to_string()));
    if let Some(socket) = &tmux.socket
        && !super::stop_owned_server(socket)
        && let Some(mut command) = mux.command(None)
    {
        command.arg("kill-server");
        let _ = tmux_output(&mut command);
    }
}

/// Stop every team's tmux server this process knows (the terminal may not use tmux now:
/// `WebtermConfig::active_tmux`).
pub fn stop_team_servers() {
    let all: Vec<(String, TmuxSettings)> = servers()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .drain()
        .map(|(_, server)| (server.team, server.settings))
        .collect();
    for (team, settings) in all {
        stop_team_server(&team, &settings);
    }
}

/// The team servers this process knows (for tests): `(socket, team, sessions)`.
pub fn team_servers() -> Vec<(PathBuf, String, Vec<String>)> {
    servers()
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .iter()
        .map(|(socket, server)| {
            (
                socket.clone(),
                server.team.clone(),
                server.sessions.keys().cloned().collect(),
            )
        })
        .collect()
}

#[cfg(test)]
mod stamp_tests {
    use super::*;

    fn shell(env: Vec<(String, String)>) -> super::super::ShellCommand {
        super::super::ShellCommand {
            program: "mrsm".into(),
            args: Vec::new(),
            env,
            clear_env: true,
            cwd: None,
        }
    }

    /// A variable assigned twice is what the shell sees: its last assignment.
    #[test]
    fn a_stamp_reads_the_last_assignment_of_each_variable() {
        let var = |value: &str| {
            (
                meerschaum_core::team_scope::FINGERPRINT_VAR.to_string(),
                value.to_string(),
            )
        };
        let team = "stamp-last-team";
        assert_eq!(
            Stamp::of(team, &shell(vec![var("old"), var("new")])),
            Stamp::of(team, &shell(vec![var("new")]))
        );
        assert_ne!(
            Stamp::of(team, &shell(vec![var("old"), var("new")])),
            Stamp::of(team, &shell(vec![var("old")]))
        );
    }

    #[test]
    fn a_session_whose_sandbox_rules_were_rewritten_is_not_current() {
        let dir = tempfile::tempdir().unwrap();
        let spec = dir.path().join("terminal.json");
        std::fs::write(&spec, br#"{"mode": "require_sockets", "rules": []}"#).unwrap();
        let env = vec![
            (
                meerschaum_core::team_scope::FINGERPRINT_VAR.to_string(),
                "same scope".to_string(),
            ),
            (
                meerschaum_core::team_scope::sandbox::SPEC_VAR.to_string(),
                spec.to_string_lossy().into_owned(),
            ),
        ];
        let team = "stamp-test-team";
        let first = Stamp::of(team, &shell(env.clone()));
        assert_eq!(first, Stamp::of(team, &shell(env.clone())));
        // A team job's directory or a published team secret: new rules, the same fingerprint.
        std::fs::write(
            &spec,
            br#"{"mode": "require_sockets", "rules": ["a new rule"]}"#,
        )
        .unwrap();
        assert_ne!(first, Stamp::of(team, &shell(env)));
    }
}
