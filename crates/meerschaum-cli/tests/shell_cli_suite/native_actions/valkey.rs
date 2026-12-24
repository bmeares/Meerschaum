//! Read-only actions on a Valkey instance, which lists its pipes without their parameters.
//!
//! Runs when `MRSM_TEST_VALKEY_URI` names a disposable database.

use super::*;

#[test]
fn read_only_actions_use_the_registered_parameters() {
    let Some(uri) = std::env::var("MRSM_TEST_VALKEY_URI")
        .ok()
        .filter(|uri| !uri.is_empty())
    else {
        eprintln!("SKIPPED: set MRSM_TEST_VALKEY_URI to an owned disposable Valkey instance");
        return;
    };
    let home = Home::new().with_env("MRSM_VALKEY_SCRATCH", uri);
    let suffix = uuid::Uuid::new_v4().simple().to_string();
    let (metric, tag) = (format!("counted_{suffix}"), format!("tag_{suffix}"));
    let run = |args: &[&str]| {
        let mut full = args.to_vec();
        full.extend(["-i", "valkey:scratch", "-m", &metric, "--noask"]);
        let out = home.run_in(&full, "");
        assert_eq!(out.code, 0, "{args:?}: {}", out.text);
        out.text
    };
    let created = home.sql("CREATE TABLE src AS SELECT 1 AS id UNION SELECT 2 UNION SELECT 3");
    assert_eq!(created.code, 0, "{}", created.text);
    run(&[
        "register",
        "pipes",
        "-c",
        "sql:local",
        "--params",
        &format!(
            r#"{{"columns":{{"id":"id"}},"query":"SELECT * FROM src","target":"target_{suffix}","tags":["{tag}"]}}"#
        ),
    ]);
    run(&["sync", "pipes"]);

    // The rows are in the pipe's own `target`, not in the table a pipe has by default.
    let counts = run(&["show", "rowcounts", "--nopretty"]);
    assert!(counts.lines().any(|line| line.trim() == "3"), "{counts}");
    let tags = run(&["show", "tags"]);
    assert!(tags.contains(&tag), "{tags}");
    let shown = run(&["show", "columns"]);
    assert!(shown.contains("BIGINT"), "{shown}");
    let data = run(&["show", "data"]);
    assert!(
        data.contains("[3 rows x 1 columns]") || data.contains("[3 rows x 1 column]"),
        "{data}"
    );

    let dropped = home.run_in(
        &[
            "delete",
            "pipes",
            "-i",
            "valkey:scratch",
            "-m",
            &metric,
            "--yes",
        ],
        "",
    );
    assert_eq!(dropped.code, 0, "{}", dropped.text);
}
