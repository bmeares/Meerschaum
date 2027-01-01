use super::*;
use crate::config::Seconds;
use crate::startup::StartupPolicy;

#[cfg(unix)]
#[test]
fn typed_result_protocol_bounds_ascii_escapes_and_non_bmp_without_raising_ordinary_limits() {
    fn envelope(message: &str) -> String {
        use std::fmt::Write;
        let mut output = String::from("[true,\"");
        for character in message.chars() {
            match character {
                '\"' => output.push_str("\\\""),
                '\\' => output.push_str("\\\\"),
                character if !character.is_ascii() || character.is_control() => {
                    let mut encoded = [0u16; 2];
                    for unit in character.encode_utf16(&mut encoded) {
                        write!(&mut output, "\\u{unit:04x}").unwrap();
                    }
                }
                character => output.push(character),
            }
        }
        output.push_str("\"]");
        output
    }
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("result.json");
    let limit = meerschaum_core::team_scope::api_execution::MAX_METADATA_BYTES;
    for message in ["\"\\".repeat(limit / 2 - 32), "é😀".repeat(limit / 6 - 32)] {
        let encoded = envelope(&message);
        assert!(encoded.len() > ResultProtocol::Ordinary.envelope_limit());
        assert!(encoded.len() <= ResultProtocol::Metadata.envelope_limit());
        std::fs::write(&path, &encoded).unwrap();
        assert!(!result::read_result_file(&path).unwrap().0);
        for protocol in [ResultProtocol::Metadata, ResultProtocol::Extension] {
            std::fs::write(&path, &encoded).unwrap();
            let result = result::read_result_file_with_protocol(&path, protocol).unwrap();
            assert!(result.0 && result.1 == message);
        }
    }
    let oversized = "x".repeat(limit + 1);
    for protocol in [ResultProtocol::Metadata, ResultProtocol::Extension] {
        std::fs::write(&path, envelope(&oversized)).unwrap();
        assert!(
            !result::read_result_file_with_protocol(&path, protocol)
                .unwrap()
                .0
        );
    }
    let limit = meerschaum_core::team_scope::api_execution::MAX_REGISTRATION_BYTES;
    let message = "é😀".repeat(limit / 6 - 32);
    let encoded = envelope(&message);
    assert!(encoded.len() > ResultProtocol::Ordinary.envelope_limit());
    std::fs::write(&path, &encoded).unwrap();
    let result =
        result::read_result_file_with_protocol(&path, ResultProtocol::Registration).unwrap();
    assert!(result.0 && result.1 == message);
    std::fs::write(&path, envelope(&"x".repeat(limit + 1))).unwrap();
    assert!(
        !result::read_result_file_with_protocol(&path, ResultProtocol::Registration)
            .unwrap()
            .0
    );
}

#[test]
fn unsafe_or_malformed_worker_result_is_a_failure_instead_of_exit_success() {
    use std::os::unix::fs::symlink;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("result.json");
    assert!(
        result::read_result_file(&path).is_none(),
        "Missing legacy result retains exit-status behavior."
    );
    std::fs::write(&path, br#"[true,"owned"]"#).unwrap();
    assert_eq!(
        result::read_result_file(&path),
        Some((true, "owned".into()))
    );
    for bytes in [b"malformed".as_slice(), br#"[true,123]"#] {
        std::fs::write(&path, bytes).unwrap();
        assert!(!result::read_result_file(&path).unwrap().0);
    }
    let outside = root.path().join("outside.json");
    std::fs::write(&outside, br#"[true,"outside"]"#).unwrap();
    symlink(&outside, &path).unwrap();
    assert!(!result::read_result_file(&path).unwrap().0);
    assert_eq!(std::fs::read(&outside).unwrap(), br#"[true,"outside"]"#);
    std::fs::write(&path, vec![b'x'; 2 * 1024 * 1024 + 1]).unwrap();
    assert!(!result::read_result_file(&path).unwrap().0);
}

#[test]
fn args_round_trip() {
    let opts = SupervisorOptions {
        compute_deadline: None,
        daemon_id: "my job".into(),
        jobs_dir: "/r/jobs".into(),
        log_path: "/r/logs/my job.log".into(),
        error_log_path: "/r/daemon_errors.log".into(),
        log_offset_path: "/r/logs/.my job.log.offset".into(),
        keep_output: false,
        write_timestamps: true,
        timestamp_format: "%H:%M".into(),
        num_files_to_keep: 3,
        max_file_size: 1000,
        refresh_files_seconds: Seconds::Float(0.5),
        capture_stdin: false,
        cwd: "/tmp".into(),
        command: vec!["mrsm".into(), "--".into(), "-x".into()],
        startup: Some(StartupPolicy {
            kind: crate::startup::StartKind::Bulk,
            jitter_seconds: 1.5,
            max_load: 1.5,
            min_free_memory_percent: 10.0,
            max_concurrent: 2,
            slot_timeout_seconds: 300.0,
            settle_seconds: 15.0,
            dir: "/r/jobs/.startup".into(),
        }),
        launch_id: Some("aB3".into()),
        lifecycle_owner: LifecycleOwner::current().ok(),
        job_generation: None,
        result_protocol: ResultProtocol::Ordinary,
    };
    let mut args = vec![SUPERVISOR_ARG.to_string()];
    args.extend(opts.to_args());
    assert!(args.iter().any(|a| a == "daemon_id='my job'"));
    assert_eq!(SupervisorOptions::from_args(args).unwrap(), opts);
}

#[test]
fn launch_states() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("jobs").join("x");
    let props = dir.join("properties.json");
    assert_eq!(launch_state(&dir, &props, Some("a")), LaunchState::Deleted);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(&props, r#"{"process": {"launch_id": "a"}}"#).unwrap();
    assert_eq!(launch_state(&dir, &props, Some("a")), LaunchState::Current);
    assert_eq!(
        launch_state(&dir, &props, Some("b")),
        LaunchState::Superseded
    );
    // A launcher without ids, or properties without one, cannot be compared.
    assert_eq!(launch_state(&dir, &props, None), LaunchState::Current);
    std::fs::write(&props, r#"{"label": "x"}"#).unwrap();
    assert_eq!(launch_state(&dir, &props, Some("b")), LaunchState::Current);
    // A file that stays unreadable is not taken for a deleted job.
    std::fs::write(&props, "{").unwrap();
    assert_eq!(launch_state(&dir, &props, Some("b")), LaunchState::Current);
}

#[cfg(unix)]
#[test]
fn pid_file_guard_removes_owned_pids_and_preserves_newer_launches() {
    let root = tempfile::tempdir().unwrap();
    let pid_path = root.path().join("process.pid");

    // Removes own PID on early exit / drop.
    std::fs::write(&pid_path, "1111").unwrap();
    {
        let _guard = unix::PidFileGuard::new(pid_path.clone(), 1111, None);
    }
    assert!(!pid_path.exists());

    // Removes tracked worker PID on drop.
    std::fs::write(&pid_path, "2222").unwrap();
    {
        let mut guard = unix::PidFileGuard::new(pid_path.clone(), 1111, None);
        guard.track_worker(2222);
    }
    assert!(!pid_path.exists());

    // Preserves PID file when superseded by another launch's PID.
    std::fs::write(&pid_path, "3333").unwrap();
    {
        let mut guard = unix::PidFileGuard::new(pid_path.clone(), 1111, None);
        guard.track_worker(2222);
    }
    assert_eq!(std::fs::read_to_string(&pid_path).unwrap(), "3333");
}
