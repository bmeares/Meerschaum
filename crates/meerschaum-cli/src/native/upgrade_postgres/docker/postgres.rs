//! Run PostgreSQL client tools in a container and manage the exported snapshot lifetime.

use super::{
    Docker, Done, Input, Json, Output, Res, StepError, container_logs_tail, container_state,
    isolate, stop_requested,
};
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, ChildStdin, Stdio};
use std::sync::mpsc::{Receiver, RecvTimeoutError, channel};
use std::time::{Duration, Instant};

/// Run a client tool inside a container as the database superuser the image created
/// (`POSTGRES_USER`, else `postgres`), over the container's local socket. The user and password
/// come from the container's own environment, so no credential is passed on a command line.
const PG_ENV: &str = "export PGUSER=\"${PGUSER:-${POSTGRES_USER:-postgres}}\"; \
if [ -z \"${PGPASSWORD:-}\" ] && [ -n \"${POSTGRES_PASSWORD:-}\" ]; then \
export PGPASSWORD=\"$POSTGRES_PASSWORD\"; fi; exec \"$@\"";

/// The server's refusal of a login, from the end of `psql`'s stderr (`None`: it worked, or
/// failed for a reason that says nothing about the credentials).
pub fn login_refusal(succeeded: bool, stderr: &str) -> Option<String> {
    (!succeeded && stderr.contains("authentication failed")).then(|| stderr.trim().to_string())
}

/// A `dbname='...'` connection string (a bare `-d` value with `=` would be read as one).
pub fn conninfo(database: &str) -> String {
    format!(
        "dbname='{}'",
        database.replace('\\', "\\\\").replace('\'', "\\'")
    )
}

/// A PostgreSQL server reachable through `docker exec` into its container.
#[derive(Debug, Clone)]
pub struct PgContainer {
    pub container: String,
}

impl PgContainer {
    pub fn new(container: impl Into<String>) -> PgContainer {
        PgContainer {
            container: container.into(),
        }
    }

    fn tool_args(&self, program: &str, args: &[String]) -> Vec<String> {
        let mut full = vec![
            "exec".to_string(),
            "-i".to_string(),
            self.container.clone(),
            "sh".to_string(),
            "-c".to_string(),
            PG_ENV.to_string(),
            "mrsm-upgrade".to_string(),
            program.to_string(),
        ];
        full.extend(args.iter().cloned());
        full
    }

    /// Run a client tool with the given input and output.
    pub fn tool(
        &self,
        program: &str,
        args: &[String],
        input: Input<'_>,
        output: Output<'_>,
    ) -> Res<Done> {
        Docker::new(&self.tool_args(program, args)).run_with(input, output)
    }

    fn psql_args(database: &str) -> Vec<String> {
        vec![
            "-X".into(),
            "-q".into(),
            "-A".into(),
            "-t".into(),
            "-v".into(),
            "ON_ERROR_STOP=1".into(),
            "-d".into(),
            conninfo(database),
        ]
    }

    /// Run SQL with `psql -X` in a NEW session: `ON_ERROR_STOP`, unaligned tuples only, no
    /// command tags (`-q`). The first statement of `sql` is the first statement of the session
    /// (no `psqlrc`).
    pub fn psql(&self, database: &str, sql: &str) -> Res<String> {
        let done = self.tool(
            "psql",
            &Self::psql_args(database),
            Input::Bytes(sql.as_bytes()),
            Output::Capture,
        )?;
        if !done.ok() {
            return Err(StepError::new(format!(
                "SQL failed in database '{database}':\n{}",
                done.stderr_tail(20)
            )));
        }
        Ok(done.stdout_text())
    }

    /// What the server says when the stack's own login (`POSTGRES_USER` with `POSTGRES_PASSWORD`
    /// from the container's environment) is refused over TCP from the container's own
    /// (non-loopback) address, the way the stack's services connect. `None`: it works, or the
    /// check could not be made (nothing is claimed then). A restored or rolled-back volume
    /// carries the roles' passwords of its own time, which the stack config may no longer say.
    pub fn refused_login(&self) -> Option<String> {
        const SCRIPT: &str = "export PGUSER=\"${POSTGRES_USER:-postgres}\" \
             PGPASSWORD=\"${POSTGRES_PASSWORD:-}\" PGCONNECT_TIMEOUT=10; \
             host=$(hostname -i 2>/dev/null | cut -d' ' -f1); [ -n \"$host\" ] || exit 0; \
             exec psql -X -At -h \"$host\" -d template1 -c 'SELECT 1'";
        let done = Docker::new(&["exec", &self.container, "sh", "-c", SCRIPT])
            .run()
            .ok()?;
        login_refusal(done.ok(), &done.stderr_tail(3))
    }

    /// One JSON value from a query that returns it (the last non-empty line of the output).
    pub fn json(&self, database: &str, sql: &str) -> Res<Json> {
        let out = self.psql(database, sql)?;
        let line = out
            .lines()
            .map(str::trim)
            .rfind(|l| !l.is_empty())
            .unwrap_or("null");
        serde_json::from_str(line).map_err(|e| {
            StepError::new(format!(
                "Cannot parse the server's answer in database '{database}': {e}"
            ))
        })
    }

    /// Whether the server answers SQL on its real listener (not the setup server the image's
    /// entrypoint runs with `listen_addresses=''` while it initializes a new volume).
    pub fn ready(&self) -> bool {
        self.psql(
            "template1",
            "SELECT current_setting('listen_addresses') <> '';",
        )
        .is_ok_and(|out| out.trim() == "t")
    }

    /// Open a session that exports a snapshot (`pg_export_snapshot()`) and keeps it until
    /// [`Snapshot::finish`]: `pg_dump --snapshot` and other sessions (`SET TRANSACTION
    /// SNAPSHOT`) then see exactly the same data.
    pub fn export_snapshot(&self, database: &str) -> Res<Snapshot> {
        let mut cmd = Docker::new(&self.tool_args("psql", &Self::psql_args(database))).command();
        isolate(&mut cmd);
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped());
        let mut child = cmd
            .spawn()
            .map_err(|e| StepError::new(format!("Cannot run `docker`: {e}")))?;
        let mut stdin = child
            .stdin
            .take()
            .ok_or_else(|| StepError::new("No input pipe to `psql`."))?;
        let stderr = child
            .stderr
            .take()
            .ok_or_else(|| StepError::new("No error pipe from `psql`."))?;
        let (send, lines) = channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stderr).lines().map_while(Result::ok) {
                if send.send(line).is_err() {
                    break;
                }
            }
        });
        // `\warn` writes to stderr, which is not buffered: the ID arrives at once (psql 13+).
        stdin
            .write_all(
                b"BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;\n\
                  SELECT pg_catalog.pg_export_snapshot() AS mrsm_snapshot \\gset\n\
                  \\warn MRSM_SNAPSHOT :mrsm_snapshot\n",
            )
            .and_then(|_| stdin.flush())
            .map_err(|e| StepError::new(format!("Cannot talk to `psql`: {e}")))?;
        let mut snapshot = Snapshot {
            child,
            stdin: Some(stdin),
            lines,
            id: String::new(),
        };
        snapshot.id = snapshot.wait_for_id(database)?;
        Ok(snapshot)
    }
}

/// A session holding an exported snapshot.
pub struct Snapshot {
    child: Child,
    stdin: Option<ChildStdin>,
    lines: Receiver<String>,
    pub id: String,
}

impl Snapshot {
    fn wait_for_id(&mut self, database: &str) -> Res<String> {
        let deadline = Instant::now() + Duration::from_secs(120);
        let mut said = Vec::new();
        loop {
            if stop_requested() {
                return Err(StepError::interrupted());
            }
            match self.lines.recv_timeout(Duration::from_millis(200)) {
                Ok(line) => {
                    if let Some(id) = line.trim().strip_prefix("MRSM_SNAPSHOT ") {
                        let id = id.trim();
                        if !id.is_empty()
                            && id.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
                        {
                            return Ok(id.to_string());
                        }
                    }
                    said.push(line);
                }
                Err(RecvTimeoutError::Disconnected) => {
                    return Err(StepError::new(format!(
                        "Cannot export a snapshot of '{database}':\n{}",
                        said.join("\n")
                    )));
                }
                Err(RecvTimeoutError::Timeout) => {}
            }
            if Instant::now() > deadline {
                return Err(StepError::new(format!(
                    "Exporting a snapshot of '{database}' timed out:\n{}",
                    said.join("\n")
                )));
            }
        }
    }

    /// End the snapshot's transaction and the session.
    pub fn finish(mut self) -> Res<()> {
        if let Some(mut stdin) = self.stdin.take() {
            let _ = stdin.write_all(b"COMMIT;\n\\q\n");
        }
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            match self.child.try_wait() {
                Ok(Some(_)) => return Ok(()),
                Ok(None) if Instant::now() < deadline => {
                    std::thread::sleep(Duration::from_millis(50))
                }
                _ => {
                    let _ = self.child.kill();
                    let _ = self.child.wait();
                    return Ok(());
                }
            }
        }
    }
}

impl Drop for Snapshot {
    fn drop(&mut self) {
        self.stdin.take();
        if matches!(self.child.try_wait(), Ok(None)) {
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

/// Wait until `pg` answers on its real listener, the container stops, or `timeout` passes.
pub fn wait_ready(pg: &PgContainer, timeout: Duration) -> Res<()> {
    let started = Instant::now();
    loop {
        if stop_requested() {
            return Err(StepError::interrupted());
        }
        if pg.ready() {
            return Ok(());
        }
        if let Ok(state) = container_state(&pg.container)
            && matches!(state.status.as_str(), "exited" | "dead")
        {
            return Err(StepError::new(format!(
                "The container '{}' stopped while PostgreSQL was starting:\n{}",
                pg.container,
                container_logs_tail(&pg.container, 30)
            )));
        }
        if started.elapsed() > timeout {
            return Err(StepError::new(format!(
                "PostgreSQL in '{}' did not become ready within {} seconds:\n{}",
                pg.container,
                timeout.as_secs(),
                container_logs_tail(&pg.container, 30)
            )));
        }
        std::thread::sleep(Duration::from_millis(500));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn connection_strings_quote_any_database_name() {
        assert_eq!(conninfo("meerschaum"), "dbname='meerschaum'");
        assert_eq!(conninfo("a=b c"), "dbname='a=b c'");
        assert_eq!(conninfo("it's\\"), "dbname='it\\'s\\\\'");
    }

    #[test]
    fn only_a_refused_password_says_something_about_the_credentials() {
        let refused = "psql: error: connection to server at \"172.18.0.2\", port 5432 failed: FATAL:  password authentication failed for user \"mrsm\"";
        assert_eq!(login_refusal(false, refused).as_deref(), Some(refused));
        // It worked, or it failed for another reason (no route, starting up, no such tool).
        assert_eq!(login_refusal(true, ""), None);
        assert_eq!(login_refusal(true, refused), None);
        assert_eq!(
            login_refusal(false, "psql: error: connection refused"),
            None
        );
        assert_eq!(login_refusal(false, "sh: psql: not found"), None);
    }
}
