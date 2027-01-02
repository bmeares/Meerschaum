//! Tests of the schedule grammar and the fire times of its triggers.

use super::*;

fn now() -> Fire {
    chrono::DateTime::parse_from_rfc3339("2025-03-14T15:26:53.589793+00:00").unwrap()
}

#[test]
fn daily_and_weekday() {
    let mut t = parse_schedule("daily", now()).unwrap();
    assert_eq!(
        isoformat(&t.next().unwrap()),
        "2025-03-14T15:26:53.589793+00:00"
    );
    assert_eq!(
        isoformat(&t.next().unwrap()),
        "2025-03-15T15:26:53.589793+00:00"
    );
    let mut t = parse_schedule("mon", now()).unwrap();
    assert_eq!(
        isoformat(&t.next().unwrap()),
        "2025-03-17T15:26:53.589793+00:00"
    );
    assert_eq!(
        isoformat(&t.next().unwrap()),
        "2025-03-17T16:26:53.589793+00:00"
    );
}

#[test]
fn combined_schedules_that_never_meet_end_quickly() {
    for schedule in [
        "jan & feb",
        "mon & tue",
        "* * * 1 * & * * * 2 *",
        "jan & feb tz America/New_York",
    ] {
        let begin = std::time::Instant::now();
        assert_eq!(parse_schedule(schedule, now()).unwrap().next(), None);
        assert!(
            begin.elapsed() < std::time::Duration::from_secs(8),
            "{schedule}: {:?}",
            begin.elapsed()
        );
    }
}

#[test]
fn combined_schedules_that_meet_late_keep_their_fires() {
    // Each needs more single steps than `AND_STEPS`; the parts alone give the expected fires.
    for (left, right, zone) in [
        ("mon-fri", "0 0 29 2 *", ""),
        ("jan", "2029", ""),
        ("sat", "0 15 1 1 *", ""),
        ("*/7 * * * *", "0 9 29 2 mon-fri", ""),
        ("mon", "0 * 29 2 *", " tz America/New_York"),
    ] {
        let part = |p: &str| {
            parse_schedule(&format!("{p} starting 2025-03-14 15:00{zone}"), now()).unwrap()
        };
        let (mut a, mut b) = (part(left), part(right));
        let (mut x, mut y) = (a.next().unwrap(), b.next().unwrap());
        let mut both = part(&format!("{left} & {right}"));
        let mut steps = 0;
        for _ in 0..3 {
            while x != y {
                steps += 1;
                assert!(steps < 500_000, "{left} & {right} never meet");
                if x < y {
                    x = a.next().unwrap();
                } else {
                    y = b.next().unwrap();
                }
            }
            assert_eq!(both.next(), Some(x), "{left} & {right}{zone}");
            (x, y) = (a.next().unwrap(), b.next().unwrap());
        }
        assert!(steps > 1_000, "{left} & {right}: {steps} steps");
    }
}

#[test]
fn periods_are_the_longest_gap_between_fires() {
    assert_eq!(period_seconds_at("every 10 minutes", now()), Some(600.0));
    assert_eq!(period_seconds_at("daily", now()), Some(86400.0));
    assert_eq!(period_seconds_at("hourly", now()), Some(3600.0));
    assert_eq!(period_seconds_at("weekly", now()), Some(7.0 * 86400.0));
    assert_eq!(period_seconds_at("not a schedule", now()), None);
    // Combined schedules are not searched (their fire times can take long to find).
    let begin = std::time::Instant::now();
    assert_eq!(period_seconds_at("daily and mon-fri", now()), None);
    assert!(begin.elapsed() < std::time::Duration::from_secs(1));
}

#[test]
fn periods_of_zoned_schedules_include_the_clock_change() {
    let march = chrono::DateTime::parse_from_rfc3339("2027-03-01T00:00:00Z").unwrap();
    // The day the clock springs forward is 23 hours; the longest gap is still a day.
    assert_eq!(
        period_seconds_at("daily starting 2027-03-12 21:00 tz America/New_York", march),
        Some(86400.0)
    );
    // The day it falls back is 25 hours.
    assert_eq!(
        period_seconds_at("daily starting 2027-11-05 21:00 tz America/New_York", march),
        Some(90000.0)
    );
    assert_eq!(
        period_seconds_at("every 10 minutes tz Asia/Tokyo jitter 30", march),
        Some(600.0)
    );
}

#[test]
fn quirky_errors() {
    let e = parse_schedule("every 5 fortnights", now()).unwrap_err();
    assert!(e.py_message().starts_with("Invalid interval 'fs'."));
    let e = parse_schedule("daily starting Tomorrow", now()).unwrap_err();
    assert_eq!(
        e.py_message(),
        "\n\x1b[1;31m 🛑 Unknown string format: Tomorrow\x1b[0m"
    );
}

fn new_york(as_of: &str) -> ParseEnv {
    ParseEnv::in_zone(
        "America/New_York",
        chrono::DateTime::parse_from_rfc3339(as_of)
            .unwrap()
            .to_utc(),
        NaiveDate::from_ymd_opt(2026, 11, 14).unwrap(),
    )
}

fn start(schedule: &str, env: &ParseEnv) -> (Result<String, String>, Vec<String>) {
    let mut warnings = Vec::new();
    let start = parse_start_time_in(schedule, Some(now()), env, &mut warnings)
        .map(|f| isoformat(&f))
        .map_err(|e| e.to_string());
    (start, warnings)
}

#[test]
fn either_abbreviation_of_the_local_zone_is_the_local_zone() {
    let env = new_york("2026-11-14T12:00:00Z");
    for name in ["EDT", "EST"] {
        // PARITY: dateutil maps both `time.tzname` entries to `tzlocal()`.
        assert_eq!(
            start(&format!("daily starting 21:00 {name}"), &env).0,
            Ok("2026-11-14T21:00:00-05:00".to_string())
        );
        assert_eq!(
            start(&format!("daily starting 2026-07-01 21:00 {name}"), &env).0,
            Ok("2026-07-01T21:00:00-04:00".to_string())
        );
    }
    // A repeated wall time takes the occurrence that carries the name.
    assert_eq!(
        start("daily starting 2026-11-01 01:30 EST", &env).0,
        Ok("2026-11-01T01:30:00-05:00".to_string())
    );
    assert_eq!(
        start("daily starting 2026-11-01 01:30 EDT", &env).0,
        Ok("2026-11-01T01:30:00-04:00".to_string())
    );
}

#[test]
fn utc_names_and_offsets_do_not_need_a_local_zone() {
    let env = ParseEnv {
        local: None,
        today: NaiveDate::from_ymd_opt(2026, 11, 14).unwrap(),
        host: None,
    };
    for (text, want) in [
        ("21:00 UTC", "2026-11-14T21:00:00+00:00"),
        ("21:00 GMT", "2026-11-14T21:00:00+00:00"),
        ("21:00 Z", "2026-11-14T21:00:00+00:00"),
        ("21:00Z", "2026-11-14T21:00:00+00:00"),
        ("21:00 -0400", "2026-11-14T21:00:00-04:00"),
        ("21:00 UTC+3", "2026-11-14T21:00:00-03:00"),
        ("21:00 GMT-3", "2026-11-14T21:00:00+03:00"),
        ("21:00 EDT+3", "2026-11-14T21:00:00-03:00"),
    ] {
        let (got, warnings) = start(&format!("daily starting {text}"), &env);
        assert_eq!(got.as_deref(), Ok(want), "{text}");
        assert!(warnings.is_empty(), "{text}");
    }
    // PARITY: dateutil reads zone names only in capitals.
    for text in [
        "21:00 utc",
        "21:00 gmt",
        "21:00 edt",
        "2026-07-01 EDT",
        "21:00 ABCDEF",
    ] {
        assert!(
            start(&format!("daily starting {text}"), &env).0.is_err(),
            "{text}"
        );
    }
}

#[test]
fn an_unknown_abbreviation_warns_once_and_reads_utc() {
    let env = new_york("2026-11-14T12:00:00Z");
    let (got, warnings) = start("daily starting 21:00 PDT", &env);
    assert_eq!(got, Ok("2026-11-14T21:00:00+00:00".to_string()));
    assert_eq!(warnings.len(), 1);
    assert!(warnings[0].starts_with("tzname PDT identified but not understood."));
    // Without a local zone even EDT is unknown (a host whose zone cannot be named).
    let none = ParseEnv {
        local: None,
        ..new_york("2026-11-14T12:00:00Z")
    };
    let (got, warnings) = start("daily starting 21:00 EDT", &none);
    assert_eq!(got, Ok("2026-11-14T21:00:00+00:00".to_string()));
    assert_eq!(warnings.len(), 1);
    // A schedule parse carries the same warning to its caller.
    let (_, warnings) = parse_schedule_in("daily starting 21:00 PDT", now(), None, &env).unwrap();
    assert_eq!(warnings.len(), 1);
}

#[test]
fn a_resumed_fire_keeps_its_cadence() {
    let spec = JitterSpec {
        default_seconds: 30.0,
        seed: "prune",
    };
    // A `daily` job drew 08:46 in an earlier process and restarts at 05:21 the next day.
    let mut before = parse_schedule_jittered("daily", now(), Some(spec)).unwrap();
    let resumed = before.next_after(now()).unwrap();
    let restart = resumed - Duration::hours(3);
    let mut restarted = parse_schedule_jittered("daily", restart, Some(spec)).unwrap();
    assert_ne!(
        restarted.next_after(resumed),
        Some(resumed + Duration::days(1))
    );
    let mut t = parse_schedule_resumed("daily", resumed, Some(spec)).unwrap();
    assert_eq!(t.next_after(resumed), Some(resumed + Duration::days(1)));
    // Cron fields do not depend on the anchor.
    let mut cron = parse_schedule_resumed("30 3 * * *", resumed, Some(spec)).unwrap();
    let mut fresh = parse_schedule_jittered("30 3 * * *", restart, Some(spec)).unwrap();
    assert_eq!(cron.next_after(resumed), fresh.next_after(resumed));
}

#[test]
fn anchored_rebuild_matches_uninterrupted_sequence_across_all_schedules() {
    let ny = |ts: &str| {
        let origin = chrono::DateTime::parse_from_rfc3339(ts).unwrap();
        let local = LocalZone::from_name("America/New_York", origin.to_utc()).unwrap();
        let env = ParseEnv {
            today: local.today(origin.to_utc()),
            host: Some(local.tz()),
            local: Some(Arc::new(local)),
        };
        (origin, env)
    };
    let spec = JitterSpec {
        default_seconds: 0.0,
        seed: "job",
    };

    let verify = |schedule: &str, origin: Fire, env: &ParseEnv, resume_indices: &[usize]| {
        let max_idx = resume_indices.iter().copied().max().unwrap_or(0);
        let need = max_idx + 26;
        let (mut uninterrupted, _) = parse_schedule_in(schedule, origin, Some(spec), env).unwrap();
        // A running job calls `next()` once and then `next_after(previous)` after every run.
        let mut seq = Vec::with_capacity(need);
        let mut cur = uninterrupted.next().unwrap();
        seq.push(cur);
        for _ in 1..need {
            cur = uninterrupted.next_after(cur).unwrap();
            seq.push(cur);
        }
        for &idx in resume_indices {
            let saved = seq[idx];
            // Give the restarted process a deliberately different `today` (30 days later) to prove
            // `parse_schedule_anchored_in` derives `today` from `origin` in the local zone.
            let later_env = ParseEnv {
                today: env.today + Duration::days(30),
                ..env.clone()
            };
            let mut rebuilt =
                parse_schedule_anchored_in(schedule, origin, Some(spec), &later_env).unwrap();
            let mut got = Vec::with_capacity(25);
            let mut prev = saved;
            for _ in 0..25 {
                prev = rebuilt.next_after(prev).unwrap();
                got.push(prev);
            }
            assert_eq!(
                got,
                &seq[idx + 1..idx + 26],
                "schedule={schedule:?} origin={origin} resumed at seq[{idx}]={saved}"
            );
        }
    };

    // Standard origin (regular winter day): 25+ runs compared after runs 0, 1, 5, and 20.
    let (origin, env) = ny("2026-01-15T20:00:00+00:00");
    let cases = [
        // Relative, calendar, zoned, jittered, and cron schedules
        "every 20 seconds starting in 4 seconds",
        "weekly starting 11:00 tomorrow",
        "daily starting 11:00 tomorrow",
        "every 6 hours starting 11:00 tomorrow",
        "every 5 hours starting 11:00",
        "monthly starting 2026-01-31",
        "every 2 days starting 11:00 tomorrow",
        "every 1 minute starting in 1 hour",
        "daily starting 11:00 tomorrow tz America/New_York",
        "every 6 hours starting 11:00 EST",
        "every 20 seconds starting in 4 seconds jitter 5 seconds",
        "30 3 * * *",
        // Combined (`or`, `&`) and named-frequency schedules
        "every 4 seconds or every 6 seconds starting 04:17:53",
        "every 4 seconds & every 6 seconds starting 04:17:53",
        "daily starting 02:30 tz America/New_York",
        "every 30 minutes starting 00:30 tz America/New_York",
        "mon",
        "jan",
        // Clock-change, local-zone, and sub-day schedules
        "daily starting 02:30 tomorrow tz local",
        "daily starting 02:30 EST",
        "every 12 hours starting 02:30 tz America/New_York",
        "monthly starting 02:30 tz America/New_York",
        "daily starting 02:00 tz America/New_York",
        "weekly starting 02:30 tomorrow tz America/New_York",
        "every 90 minutes",
        "every 6 hours or every 8 hours starting 11:00",
        // Pipe-combined (`|`) and afternoon-anchored schedules
        "daily | 25 4 * * * starting 06:00",
        "every 10 seconds | every 15 seconds starting 00:00",
        "mon | 0 12 * * * starting 11:30",
        "every 12 hours starting 14:30 tz America/New_York",
    ];
    for schedule in cases {
        verify(schedule, origin, &env, &[0, 1, 5, 20]);
    }

    // Late-evening anchor where UTC date (Jan 16) differs from local America/New_York date (Jan 15).
    let (late_origin, late_env) = ny("2026-01-16T03:30:00+00:00");
    assert_eq!(
        late_env.today,
        NaiveDate::from_ymd_opt(2026, 1, 15).unwrap()
    );
    for schedule in [
        "every 5 hours starting 11:00",
        "daily starting 02:30 EST",
        "daily starting 02:30 tomorrow tz local",
    ] {
        verify(schedule, late_origin, &late_env, &[0, 1, 5, 20]);
    }

    // Spring-forward (2026-03-08, 2027-03-14) and autumn fall-back (2026-11-01): resume directly
    // on the shifted / repeated clock-change runs.
    let (spring_2026, env_s26) = ny("2026-03-07T12:00:00-05:00");
    let (spring_2027, env_s27) = ny("2027-03-13T12:00:00-05:00");
    let (autumn_2026, env_a26) = ny("2026-10-31T12:00:00-04:00");
    for (start_at, zenv) in [
        (spring_2026, &env_s26),
        (spring_2027, &env_s27),
        (autumn_2026, &env_a26),
    ] {
        for schedule in [
            "daily starting 02:30 tz America/New_York",
            "daily starting 02:30 tomorrow tz local",
            "daily starting 02:30 EST",
            "daily starting 01:30 tz America/New_York",
            "daily starting 02:00 tz America/New_York",
            "every 12 hours starting 02:30 tz America/New_York",
            "every 12 hours starting 14:30 tz America/New_York",
            "weekly starting 02:30 tomorrow tz America/New_York",
            "every 6 hours or every 8 hours starting 11:00",
        ] {
            verify(schedule, start_at, zenv, &[0, 1, 2, 3, 5, 20]);
        }
    }
    // Monthly anchored one month before each clock-change day so seq[0] lands on the change day.
    for ts in [
        "2026-02-08T12:00:00-05:00",
        "2027-02-14T12:00:00-05:00",
        "2026-10-01T12:00:00-04:00",
    ] {
        let (start_at, zenv) = ny(ts);
        verify(
            "monthly starting 02:30 tz America/New_York",
            start_at,
            &zenv,
            &[0, 1, 5, 20],
        );
    }
    // Sub-hourly / 90-minute schedules anchored just past midnight on each clock-change day so
    // seq[0..=6] steps directly through the spring gap and the repeated autumn hour.
    for ts in [
        "2026-03-08T00:15:00-05:00",
        "2027-03-14T00:15:00-05:00",
        "2026-11-01T00:15:00-04:00",
    ] {
        let (start_at, zenv) = ny(ts);
        for schedule in [
            "every 30 minutes starting 00:30 tz America/New_York",
            "every 90 minutes",
        ] {
            verify(schedule, start_at, &zenv, &[0, 1, 2, 3, 4, 5, 6, 20]);
        }
    }
}

#[test]
fn anchored_rebuild_reflects_changed_default_jitter() {
    let origin = chrono::DateTime::parse_from_rfc3339("2026-01-15T08:00:00+00:00").unwrap();
    let env = ParseEnv {
        local: None,
        today: NaiveDate::from_ymd_opt(2026, 1, 15).unwrap(),
        host: None,
    };
    let schedule = "daily starting 11:00";
    let with_jitter = JitterSpec {
        default_seconds: 600.0,
        seed: "jitter-job",
    };
    let (mut first_run, _) = parse_schedule_in(schedule, origin, Some(with_jitter), &env).unwrap();
    let saved = first_run.next().unwrap();
    let base = chrono::DateTime::parse_from_rfc3339("2026-01-15T11:00:00+00:00").unwrap();
    assert!(saved > base, "expected non-zero jitter offset: {saved}");

    // Restart with default jitter changed to 0: the next run snaps back to 11:00:00.
    let no_jitter = JitterSpec {
        default_seconds: 0.0,
        seed: "jitter-job",
    };
    let mut rebuilt = parse_schedule_anchored_in(schedule, origin, Some(no_jitter), &env).unwrap();
    assert_eq!(
        rebuilt.next_after(saved),
        Some(chrono::DateTime::parse_from_rfc3339("2026-01-16T11:00:00+00:00").unwrap())
    );
}
