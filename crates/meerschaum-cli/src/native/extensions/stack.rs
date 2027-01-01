//! Verify the stack database endpoint and ownership of services before tuning or restarting them.

use super::{ConnectionSpec, HINT_TIMEOUT, Runtime, full_keys, session, sql_spec};
use crate::dispatch::CommandSpec;
use serde_json::Value as Json;
use std::net::IpAddr;
use std::path::Path;

/// Classify only this root's owned, running database and its exact connection endpoint. The
/// container's Compose origin, published/internal port and configured database must match;
/// read-only SQL identity/address checks prove that a localhost override did not reach another
/// PostgreSQL server (including when Docker uses a remote daemon). Failure is conservative:
/// ordinary explicit extension updates still work, without stack tuning or service restarts.
pub fn is_stack_instance(rt: &mut Runtime<'_>, keys: &str) -> bool {
    if full_keys(keys) != "sql:main" {
        return false;
    }
    let compose_path = rt.config().paths().path("STACK_COMPOSE_PATH");
    let Ok(spec) = sql_spec("main", rt.config()) else {
        return false;
    };
    let db_hostname = rt
        .config()
        .get(&["stack", "docker-compose.yaml", "services", "db", "hostname"])
        .map(|v| v.py_str());
    if !stack_candidate(
        keys,
        compose_path.exists(),
        spec.host.as_deref(),
        db_hostname.as_deref(),
    ) {
        return false;
    }
    let Some(container) = owned_service(rt, "db", true) else {
        return false;
    };
    let Some(database) = stack_database(&container) else {
        return false;
    };
    if spec.database.as_deref() != Some(database.as_str()) {
        return false;
    }
    let Some(id) = container.get("Id").and_then(Json::as_str) else {
        return false;
    };
    let Some(expected_id) = container_query(
        rt,
        id,
        &database,
        "SELECT system_identifier::text FROM pg_catalog.pg_control_system()",
    ) else {
        return false;
    };
    if expected_id.is_empty() {
        return false;
    }
    // A cloned cluster on a remote Docker host can share its system ID and private IPs with
    // a local server. Hold a uniquely named live probe connection and require the owned
    // container to see that exact backend, rather than inferring identity from static fields.
    let challenge = format!("mrsm-stack-{}", uuid::Uuid::new_v4().simple());
    let mut probe_spec = spec.clone();
    probe_spec
        .params
        .insert("application_name".into(), challenge.clone());
    let sql = "SELECT json_build_object('system_identifier', system_identifier::text, 'address', host(inet_server_addr()), 'port', inet_server_port(), 'database', current_database(), 'backend_pid', pg_backend_pid())::text FROM pg_catalog.pg_control_system()";
    let actual = session(rt).block_on(async {
        tokio::time::timeout(HINT_TIMEOUT, async {
            let connector =
                meerschaum_connector_sql::SqlConnector::connect("stack_identity", probe_spec)
                    .await
                    .ok()?;
            let actual = match connector.value(sql).await {
                Some(meerschaum_connector_sql::driver::SqlValue::Text(text)) => {
                    serde_json::from_str::<Json>(&text).ok()?
                }
                _ => return None,
            };
            Some((connector, actual))
        })
        .await
        .ok()
        .flatten()
    });
    let Some((_connection, actual)) = actual else {
        return false;
    };
    if !stack_endpoint_matches(&spec, &container, &expected_id, &actual) {
        return false;
    }
    let Some(pid) = actual.get("backend_pid").and_then(Json::as_u64) else {
        return false;
    };
    // Both interpolated fields originate here / from the server, never arbitrary user text.
    let proof_sql = format!(
        "SELECT coalesce(json_agg(json_build_object('backend_pid', pid, 'application_name', application_name)), '[]') FROM pg_catalog.pg_stat_activity WHERE pid = {pid} AND application_name = '{challenge}'"
    );
    let proof = container_query(rt, id, &database, &proof_sql)
        .and_then(|text| serde_json::from_str::<Json>(&text).ok());
    proof.is_some_and(|proof| live_backend_matches(&actual, &challenge, &proof))
}

fn container_query(rt: &mut Runtime<'_>, id: &str, database: &str, sql: &str) -> Option<String> {
    // Never inherit PGHOST: the owned container's loopback server is the one being checked.
    let probe = CommandSpec {
        scrub_secrets: true,
        program: "docker".into(),
        args: ["exec", id, "sh", "-c", "export PGHOST=127.0.0.1 PGUSER=\"${POSTGRES_USER:-postgres}\"; export PGPASSWORD=\"${POSTGRES_PASSWORD:-}\"; exec psql -X -q -At -v ON_ERROR_STOP=1 -d \"$1\" -c \"$2\"", "mrsm-stack-identity", database, sql].into_iter().map(str::to_string).collect(),
        quiet: true, ..CommandSpec::default()
    };
    let out = rt.host.output(&probe, Some(HINT_TIMEOUT)).ok()?;
    (out.code == 0 && !out.timed_out)
        .then(|| String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn live_backend_matches(actual: &Json, challenge: &str, proof: &Json) -> bool {
    let Some(pid) = actual.get("backend_pid").and_then(Json::as_u64) else {
        return false;
    };
    proof.as_array().is_some_and(|rows| {
        rows.len() == 1
            && rows[0].get("backend_pid").and_then(Json::as_u64) == Some(pid)
            && rows[0].get("application_name").and_then(Json::as_str) == Some(challenge)
    })
}

fn stack_database(container: &Json) -> Option<String> {
    let env = container.pointer("/Config/Env")?.as_array()?;
    let value = |key: &str| {
        env.iter()
            .filter_map(Json::as_str)
            .filter_map(|s| s.split_once('='))
            .find_map(|(k, v)| (k == key && !v.is_empty()).then_some(v.to_string()))
    };
    Some(
        value("POSTGRES_DB")
            .or_else(|| value("POSTGRES_USER"))
            .unwrap_or_else(|| "postgres".into()),
    )
}

fn ip(value: &str) -> Option<IpAddr> {
    value
        .trim()
        .trim_start_matches('[')
        .trim_end_matches(']')
        .parse::<IpAddr>()
        .ok()
        .map(|ip| ip.to_canonical())
}

/// Pure endpoint proof shared by classification regressions. Never infer server identity from
/// a connector label, a localhost hostname, or a Compose project name alone.
fn stack_endpoint_matches(
    spec: &ConnectionSpec,
    container: &Json,
    expected_id: &str,
    actual: &Json,
) -> bool {
    if actual.get("system_identifier").and_then(Json::as_str) != Some(expected_id)
        || actual.get("database").and_then(Json::as_str) != spec.database.as_deref()
        || stack_database(container).as_deref() != spec.database.as_deref()
    {
        return false;
    }
    let Some(address) = actual.get("address").and_then(Json::as_str).and_then(ip) else {
        return false;
    };
    let Some(server_port) = actual
        .get("port")
        .and_then(Json::as_u64)
        .and_then(|p| u16::try_from(p).ok())
    else {
        return false;
    };
    let networks = container
        .pointer("/NetworkSettings/Networks")
        .and_then(Json::as_object);
    if !networks.is_some_and(|networks| {
        networks.values().any(|network| {
            ["IPAddress", "GlobalIPv6Address"]
                .iter()
                .any(|key| network.get(key).and_then(Json::as_str).and_then(ip) == Some(address))
        })
    }) {
        return false;
    }
    let Some(host) = spec.host.as_deref() else {
        return false;
    };
    let port = spec.port.unwrap_or(5432);
    let local = host.eq_ignore_ascii_case("localhost")
        || ip(host).is_some_and(|address| address.is_loopback());
    if !local {
        return port == server_port;
    }
    let binding_key = format!("{server_port}/tcp");
    let bindings = container
        .pointer("/NetworkSettings/Ports")
        .and_then(|p| p.get(&binding_key))
        .and_then(Json::as_array);
    bindings.is_some_and(|bindings| {
        bindings.iter().any(|binding| {
            let published = binding
                .get("HostPort")
                .and_then(Json::as_str)
                .and_then(|p| p.parse::<u16>().ok());
            let bind = binding.get("HostIp").and_then(Json::as_str).and_then(ip);
            let host_ip = ip(host);
            published == Some(port)
                && bind.is_some_and(|bind| {
                    if host.eq_ignore_ascii_case("localhost") {
                        bind.is_unspecified() || bind.is_loopback()
                    } else {
                        Some(bind) == host_ip
                            || (bind.is_unspecified()
                                && host_ip.is_some_and(|host| host.is_ipv4() == bind.is_ipv4()))
                    }
                })
        })
    })
}

/// The config half of [`is_stack_instance`] (unit-tested): `sql:main`, a written compose file and
/// a local host.
pub fn stack_candidate(
    keys: &str,
    compose_exists: bool,
    host: Option<&str>,
    db_hostname: Option<&str>,
) -> bool {
    if full_keys(keys) != "sql:main" || !compose_exists {
        return false;
    }
    let Some(host) = host.map(|h| h.trim().trim_start_matches('[').trim_end_matches(']')) else {
        return false;
    };
    let host = host.to_ascii_lowercase();
    matches!(host.as_str(), "localhost" | "127.0.0.1" | "::1" | "db")
        || db_hostname.is_some_and(|d| !d.is_empty() && d.eq_ignore_ascii_case(&host))
}

/// The stack's Compose project name.
fn stack_project(rt: &mut Runtime<'_>) -> String {
    rt.config()
        .get(&["stack", "project_name"])
        .map(|v| v.py_str())
        .unwrap_or_else(|| "mrsm".into())
}

/// Read a single service container, accepting only a matching Compose origin from this root.
fn owned_service(rt: &mut Runtime<'_>, service: &str, running: bool) -> Option<Json> {
    let project = stack_project(rt);
    let compose_path = rt.config().paths().path("STACK_COMPOSE_PATH");
    let mut args: Vec<String> = vec![
        "ps".into(),
        "-q".into(),
        "--filter".into(),
        format!("label=com.docker.compose.project={project}"),
        "--filter".into(),
        format!("label=com.docker.compose.service={service}"),
    ];
    if running {
        args.extend(["--filter".into(), "status=running".into()]);
    } else {
        args.insert(1, "-a".into());
    }
    let spec = CommandSpec {
        scrub_secrets: true,
        program: "docker".into(),
        args,
        quiet: true,
        ..CommandSpec::default()
    };
    let out = rt.host.output(&spec, Some(HINT_TIMEOUT)).ok()?;
    if out.code != 0 || out.timed_out {
        return None;
    }
    let ids = String::from_utf8_lossy(&out.stdout)
        .split_whitespace()
        .map(str::to_string)
        .collect::<Vec<_>>();
    if ids.len() != 1 {
        return None;
    }
    let spec = CommandSpec {
        scrub_secrets: true,
        program: "docker".into(),
        args: vec![
            "container".into(),
            "inspect".into(),
            "--format".into(),
            "{{json .}}".into(),
            ids[0].clone(),
        ],
        quiet: true,
        ..CommandSpec::default()
    };
    let out = rt.host.output(&spec, Some(HINT_TIMEOUT)).ok()?;
    if out.code != 0 || out.timed_out {
        return None;
    }
    let container: Json = serde_json::from_slice(&out.stdout).ok()?;
    container_owned(&container, &project, service, &compose_path, running).then_some(container)
}

fn container_owned(
    container: &Json,
    project: &str,
    service: &str,
    compose_path: &Path,
    running: bool,
) -> bool {
    let Some(labels) = container
        .pointer("/Config/Labels")
        .and_then(Json::as_object)
    else {
        return false;
    };
    let labels = labels
        .iter()
        .filter_map(|(k, v)| v.as_str().map(|v| (k.clone(), v.to_string())))
        .collect::<std::collections::BTreeMap<_, _>>();
    labels.get("com.docker.compose.project").map(String::as_str) == Some(project)
        && labels.get("com.docker.compose.service").map(String::as_str) == Some(service)
        && (!running || container.pointer("/State/Running").and_then(Json::as_bool) == Some(true))
        && crate::native::upgrade_postgres::created_from(&labels, compose_path)
}

/// Whether this root owns a container for `service`; foreign containers sharing the project
/// never qualify for automatic extension-related restarts.
pub fn stack_service_container(rt: &mut Runtime<'_>, service: &str, running: bool) -> bool {
    owned_service(rt, service, running).is_some()
}

#[cfg(test)]
mod tests {
    use super::super::{
        server_plan,
        tests::{ext, status},
    };
    use super::*;
    fn owned_db() -> Json {
        serde_json::json!({
            "Id": "scratch-db-1", "State": {"Running": true},
            "Config": {"Env": ["POSTGRES_USER=mrsm", "POSTGRES_DB=meerschaum"], "Labels": {
                "com.docker.compose.project": "scratch",
                "com.docker.compose.service": "db",
                "com.docker.compose.project.config_files": "/scratch/stack/docker-compose.yaml"
            }},
            "NetworkSettings": {
                "Ports": {"5432/tcp": [{"HostIp": "127.0.0.1", "HostPort": "55432"}]},
                "Networks": {"scratch_backend": {"IPAddress": "192.0.2.2", "GlobalIPv6Address": "2001:db8::2"}}
            }
        })
    }

    fn endpoint() -> Json {
        serde_json::json!({"system_identifier": "123456", "address": "192.0.2.2", "port": 5432, "database": "meerschaum"})
    }

    #[test]
    fn stack_origin_must_identify_this_root_and_each_restarted_service() {
        let path = Path::new("/scratch/stack/docker-compose.yaml");
        let owned = owned_db();
        assert!(container_owned(&owned, "scratch", "db", path, true));
        let mut foreign = owned.clone();
        foreign["Config"]["Labels"]["com.docker.compose.project.config_files"] =
            Json::from("/foreign/stack/docker-compose.yaml");
        assert!(!container_owned(&foreign, "scratch", "db", path, true));
        assert!(!container_owned(
            &owned,
            "another-project",
            "db",
            path,
            true
        ));
        assert!(!container_owned(&owned, "scratch", "api", path, true));
        // A foreign API or Grafana container is refused even when the db itself is owned.
        for service in ["api", "grafana"] {
            foreign["Config"]["Labels"]["com.docker.compose.service"] = Json::from(service);
            assert!(!container_owned(&foreign, "scratch", service, path, true));
        }
    }

    #[test]
    fn stack_endpoint_requires_the_published_port_database_identity_and_container_address() {
        let container = owned_db();
        let spec =
            ConnectionSpec::from_uri("postgresql://u:p@127.0.0.1:55432/meerschaum", None, None)
                .unwrap();
        let actual = endpoint();
        assert!(stack_endpoint_matches(&spec, &container, "123456", &actual));
        let mut bad = spec.clone();
        bad.port = Some(55433);
        assert!(!stack_endpoint_matches(&bad, &container, "123456", &actual));
        bad = spec.clone();
        bad.database = Some("another_db".into());
        assert!(!stack_endpoint_matches(&bad, &container, "123456", &actual));
        for (key, value) in [
            ("system_identifier", Json::from("foreign-server")),
            ("address", Json::from("192.0.2.3")),
            ("database", Json::from("another_db")),
            ("port", Json::from(5433)),
        ] {
            let mut foreign = actual.clone();
            foreign[key] = value;
            let classified = stack_endpoint_matches(&spec, &container, "123456", &foreign);
            assert!(!classified, "{key}");
            let plan = server_plan(
                &[status(
                    "meerschaum",
                    vec![ext("timescaledb", "2.29.2", "2.30.2")],
                )],
                classified,
                true,
            );
            assert!(plan.telemetry_from.is_none() && plan.preload.is_none());
        }
        // Same identifier is insufficient for a cloned cluster at another endpoint.
        let mut clone = actual.clone();
        clone["address"] = Json::from("192.0.2.99");
        assert!(!stack_endpoint_matches(&spec, &container, "123456", &clone));
    }

    #[test]
    fn a_remote_clone_with_the_same_static_identity_must_observe_the_live_nonce() {
        let container = owned_db();
        let spec =
            ConnectionSpec::from_uri("postgresql://u:p@127.0.0.1:55432/meerschaum", None, None)
                .unwrap();
        let mut actual = endpoint();
        actual["backend_pid"] = Json::from(1234);
        // Two hosts can have identical private IPs, DB name, port and physical-cluster ID.
        assert!(stack_endpoint_matches(&spec, &container, "123456", &actual));
        assert!(!live_backend_matches(
            &actual,
            "unique-session-proof",
            &serde_json::json!([])
        ));
        assert!(!live_backend_matches(
            &actual,
            "unique-session-proof",
            &serde_json::json!([{"backend_pid": 1234, "application_name": "another-session"}])
        ));
        assert!(!live_backend_matches(
            &actual,
            "unique-session-proof",
            &serde_json::json!([{"backend_pid": 9999, "application_name": "unique-session-proof"}])
        ));
        assert!(live_backend_matches(
            &actual,
            "unique-session-proof",
            &serde_json::json!([{"backend_pid": 1234, "application_name": "unique-session-proof"}])
        ));
    }

    #[test]
    fn in_network_endpoints_use_the_internal_port_and_ipv6_bindings_match_address_family() {
        let mut container = owned_db();
        let mut spec =
            ConnectionSpec::from_uri("postgresql://u:p@db:5432/meerschaum", None, None).unwrap();
        assert!(stack_endpoint_matches(
            &spec,
            &container,
            "123456",
            &endpoint()
        ));
        spec.port = Some(55432);
        assert!(!stack_endpoint_matches(
            &spec,
            &container,
            "123456",
            &endpoint()
        ));
        spec.host = Some("::1".into());
        container["NetworkSettings"]["Ports"]["5432/tcp"] =
            serde_json::json!([{"HostIp": "::", "HostPort": "55432"}]);
        let mut actual = endpoint();
        actual["address"] = Json::from("2001:db8::2");
        assert!(stack_endpoint_matches(&spec, &container, "123456", &actual));
        spec.host = Some("127.0.0.1".into());
        assert!(!stack_endpoint_matches(
            &spec, &container, "123456", &actual
        ));
    }

    #[test]
    fn the_stack_database_is_local_and_has_a_compose_file() {
        assert!(stack_candidate(
            "sql:main",
            true,
            Some("localhost"),
            Some("db")
        ));
        assert!(stack_candidate("sql", true, Some("127.0.0.1"), Some("db")));
        assert!(stack_candidate("sql:main", true, Some("[::1]"), None));
        // Inside the stack's network (the `api` service): the db hostname.
        assert!(stack_candidate("sql:main", true, Some("db"), Some("db")));
        assert!(stack_candidate("sql:main", true, Some("pg"), Some("pg")));
        // A remote server is never the stack, even with a compose file written long ago.
        assert!(!stack_candidate(
            "sql:main",
            true,
            Some("db.example.com"),
            Some("db")
        ));
        assert!(!stack_candidate(
            "sql:main",
            true,
            Some("10.0.0.5"),
            Some("db")
        ));
        assert!(!stack_candidate("sql:main", true, None, Some("db")));
        // No compose file, or another instance.
        assert!(!stack_candidate(
            "sql:main",
            false,
            Some("localhost"),
            Some("db")
        ));
        assert!(!stack_candidate(
            "sql:other",
            true,
            Some("localhost"),
            Some("db")
        ));
    }
}
