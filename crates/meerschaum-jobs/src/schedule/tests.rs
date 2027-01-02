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
fn resumed_schedules_match_uninterrupted_sequence_for_relative_and_absolute_starts() {
    let origin = chrono::DateTime::parse_from_rfc3339("2026-01-15T20:00:00+00:00").unwrap();
    let env = ParseEnv::in_zone(
        "America/New_York",
        origin.to_utc(),
        NaiveDate::from_ymd_opt(2026, 1, 15).unwrap(),
    );
    let spec = JitterSpec {
        default_seconds: 0.0,
        seed: "job",
    };
    let cases = [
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
    ];
    for schedule in cases {
        let (mut uninterrupted, _) = parse_schedule_in(schedule, origin, Some(spec), &env).unwrap();
        let seq: Vec<Fire> = (0..5).map(|_| uninterrupted.next().unwrap()).collect();

        // Resume before the first run (at `seq[0]`) and after a later run (at `seq[1]`).
        for idx in [0usize, 1] {
            let saved = seq[idx];
            // Advance `env.today` to the saved fire's date, as a process restarting on that day sees.
            let later_env =
                ParseEnv::in_zone("America/New_York", saved.to_utc(), saved.date_naive());
            let mut resumed =
                parse_schedule_resumed_in(schedule, saved, Some(spec), &later_env).unwrap();
            let got = [
                resumed.next_after(saved).unwrap(),
                resumed.next().unwrap(),
                resumed.next().unwrap(),
            ];
            assert_eq!(
                got,
                [seq[idx + 1], seq[idx + 2], seq[idx + 3]],
                "schedule={schedule:?} resumed at seq[{idx}]={saved}"
            );
        }
    }
}
