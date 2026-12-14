use super::*;

const REQ: &str = "\x1b]7701;mrsm.install;gauge\x07";

fn scan(chunks: &[&str]) -> (String, Vec<Found>) {
    let mut scanner = Scanner::default();
    let mut out = String::new();
    let mut found = Vec::new();
    for chunk in chunks {
        let (text, requests) = scanner.push(chunk);
        out.push_str(&text);
        found.extend(requests);
    }
    out.push_str(&scanner.flush());
    (out, found)
}

#[test]
fn a_request_is_stripped_from_the_output_around_it() {
    let (out, found) = scan(&[&format!("before {REQ} after")]);
    assert_eq!(out, "before  after");
    assert_eq!(found, [Found::Request(Verb::Install, "gauge".into())]);
}

#[test]
fn a_request_split_across_writes_is_reassembled() {
    let bytes: Vec<String> = REQ.chars().map(String::from).collect();
    let mut chunks: Vec<&str> = vec!["a"];
    chunks.extend(bytes.iter().map(String::as_str));
    chunks.push("b");
    let (out, found) = scan(&chunks);
    assert_eq!(out, "ab");
    assert_eq!(found, [Found::Request(Verb::Install, "gauge".into())]);
}

#[test]
fn the_string_terminator_ends_a_request_too() {
    let (out, found) = scan(&["\x1b]7701;mrsm.install;gauge\x1b\\x"]);
    assert_eq!(out, "x");
    assert_eq!(found, [Found::Request(Verb::Install, "gauge".into())]);
}

#[test]
fn other_escape_sequences_pass_through_untouched() {
    for text in [
        "\x1b]0;window title\x07",
        "\x1b]7701;mrsm.reply;done;00\x07",
        "\x1b]77010;mrsm.install;gauge\x07",
        "\x1b[1;31mred\x1b[0m",
        "\x1bPtmux;\x1b\x1b]52;c;aGk=\x07\x1b\\",
        "7701;mrsm.install;gauge",
        "\x1b",
    ] {
        let (out, found) = scan(&[text]);
        assert_eq!(out, text, "{text:?}");
        assert!(found.is_empty(), "{text:?}");
    }
}

#[test]
fn output_interleaved_into_a_request_never_becomes_part_of_its_name() {
    // A request cut off by another program's output (a newline, a colour, a non-ASCII character)
    // is abandoned and shown as it was; the rest is never read as the plugin's name.
    for text in [
        "\x1b]7701;mrsm.install;gau\r\nge\x07",
        "\x1b]7701;mrsm.install;gau\x1b[31mge\x07",
        "\x1b]7701;mrsm.install;gaugé\x07",
    ] {
        let (out, found) = scan(&[text]);
        assert_eq!(out, text, "{text:?}");
        assert!(found.is_empty(), "{text:?}");
    }
    // A request embedded inside another unclosed OSC or DCS escape string is ignored until that
    // enclosing escape string closes; a request after it closes is recognized.
    for nested in [
        format!("\x1b]0;title {REQ}"),
        format!("\x1bPpayload{REQ}\x1b\\"),
        format!("\x1b]7701;mrsm.inst{REQ}"),
    ] {
        let (out, found) = scan(&[&nested]);
        assert_eq!(out, nested, "{nested:?}");
        assert!(found.is_empty(), "{nested:?}");
    }
    let (out, found) = scan(&[&format!("\x1b]0;title\x07{REQ}")]);
    assert_eq!(out, "\x1b]0;title\x07");
    assert_eq!(found, [Found::Request(Verb::Install, "gauge".into())]);
}

#[test]
fn an_oversized_request_is_never_recognized() {
    let long = format!(
        "\x1b]7701;mrsm.install;{}\x07",
        "a".repeat(MAX_REQUEST_BYTES)
    );
    let (out, found) = scan(&[&long]);
    assert_eq!(out, long);
    assert!(found.is_empty());
}

#[test]
fn a_complete_request_whose_name_breaks_the_plugin_name_rule_is_invalid() {
    for name in [
        "",
        "gauge;user=admin",
        "gauge -r api:main",
        "../gauge",
        "gauge@api:main",
        "..",
    ] {
        let text = format!("\x1b]7701;mrsm.install;{name}\x07");
        let (out, found) = scan(&[&text]);
        assert_eq!(out, "", "{name:?}");
        assert_eq!(found, [Found::Invalid], "{name:?}");
    }
}

#[test]
fn the_cli_writes_the_request_the_bridge_reads() {
    assert_eq!(request(Verb::Install, "gauge", false).unwrap(), REQ);
    // Under tmux, wrapped in its passthrough (escapes doubled), which tmux unwraps.
    assert_eq!(
        request(Verb::Install, "gauge", true).unwrap(),
        "\x1bPtmux;\x1b\x1b]7701;mrsm.install;gauge\x07\x1b\\"
    );
    assert!(request(Verb::Install, "../gauge", false).is_none());
}

#[test]
fn replies_are_inert_and_round_trip() {
    let mut reader = ReplyReader::default();
    // Multibyte UTF-8 in the hex field must be ignored cleanly rather than panicking on slicing.
    assert!(
        reader
            .push("\x1b]7701;mrsm.reply;done;éa\x07".as_bytes())
            .is_empty()
    );
    let reply = Reply {
        status: Status::Refused,
        message: "Plugin 'x' may not exist.\n\x1b[31m;\x07é".into(),
    };
    let wire = encode_reply(&reply);
    assert!(wire.starts_with("\x1b]7701;mrsm.reply;refused;"));
    assert!(wire.ends_with('\x07'));
    let body = &wire[2..wire.len() - 1];
    assert!(
        body.chars()
            .all(|c| c.is_ascii_alphanumeric() || ".;".contains(c)),
        "{wire:?}"
    );
    // Keys typed around the reply, and the reply split in two reads.
    let mut replies = ReplyReader::default();
    let mut got = replies.push(format!("xy{}", &wire[..9]).as_bytes());
    got.extend(replies.push(format!("{}z", &wire[9..]).as_bytes()));
    assert_eq!(got, [reply]);
}

#[test]
fn plugin_names_follow_the_console_rule() {
    for name in ["gauge", "Gauge_2", "a-b"] {
        assert!(is_plugin_name(name), "{name}");
    }
    for name in ["", ".", "..", "a.b", "a/b", "a b", "é", &"a".repeat(65)] {
        assert!(!is_plugin_name(name), "{name}");
    }
}

#[test]
fn each_verb_is_its_own_request() {
    let delete = request(Verb::Delete, "gauge", false).unwrap();
    assert_eq!(delete, "\x1b]7701;mrsm.delete;gauge\x07");
    let (out, found) = scan(&[&format!("a{delete}b{REQ}c")]);
    assert_eq!(out, "abc");
    assert_eq!(
        found,
        [
            Found::Request(Verb::Delete, "gauge".into()),
            Found::Request(Verb::Install, "gauge".into()),
        ]
    );
    // Split across writes inside the verb.
    let (out, found) = scan(&["x\x1b]7701;mrsm.de", "lete;gauge\x07y"]);
    assert_eq!(out, "xy");
    assert_eq!(found, [Found::Request(Verb::Delete, "gauge".into())]);
    // An unknown verb is another program's escape string, shown untouched.
    for text in [
        "\x1b]7701;mrsm.drop;gauge\x07",
        "\x1b]7701;mrsm.deletex;gauge\x07",
        "\x1b]7701;mrsm.;gauge\x07",
    ] {
        let (out, found) = scan(&[text]);
        assert_eq!(out, text, "{text:?}");
        assert!(found.is_empty(), "{text:?}");
    }
    let (_, found) = scan(&["\x1b]7701;mrsm.delete;../gauge\x07"]);
    assert_eq!(found, [Found::Invalid]);
    let publish = request(Verb::Publish, "gauge", false).unwrap();
    assert_eq!(publish, "\x1b]7701;mrsm.publish;gauge\x07");
    let (out, found) = scan(&["a\x1b]7701;mrsm.pub", "lish;gauge\x07b"]);
    assert_eq!(out, "ab");
    assert_eq!(found, [Found::Request(Verb::Publish, "gauge".into())]);
    for text in [
        "\x1b]7701;mrsm.publisher;gauge\x07",
        "\x1b]7701;mrsm.pub;gauge\x07",
    ] {
        let (out, found) = scan(&[text]);
        assert_eq!(out, text, "{text:?}");
        assert!(found.is_empty(), "{text:?}");
    }
}

#[test]
fn dashboard_verbs_validate_payloads_and_reject_team_or_flag_injection() {
    let show = request(Verb::DashboardShow, "", false).unwrap();
    assert_eq!(show, "\x1b]7701;mrsm.dashboard.show;\x07");
    let pub_req = request(Verb::DashboardPublish, "rivers-1_a", false).unwrap();
    assert_eq!(pub_req, "\x1b]7701;mrsm.dashboard.publish;rivers-1_a\x07");
    let pub_over = request(Verb::DashboardPublish, "rivers;overwrite", true).unwrap();
    assert_eq!(
        pub_over,
        "\x1bPtmux;\x1b\x1b]7701;mrsm.dashboard.publish;rivers;overwrite\x07\x1b\\"
    );
    let withdraw = request(Verb::DashboardWithdraw, "rivers", false).unwrap();
    assert_eq!(withdraw, "\x1b]7701;mrsm.dashboard.withdraw;rivers\x07");

    let (out, found) = scan(&[&format!(
        "a{show}b{pub_req}c\x1b]7701;mrsm.dashboard.publish;rivers;overwrite\x07d{withdraw}e"
    )]);
    assert_eq!(out, "abcde");
    assert_eq!(
        found,
        [
            Found::Request(Verb::DashboardShow, "".into()),
            Found::Request(Verb::DashboardPublish, "rivers-1_a".into()),
            Found::Request(Verb::DashboardPublish, "rivers;overwrite".into()),
            Found::Request(Verb::DashboardWithdraw, "rivers".into()),
        ]
    );
    assert_eq!(
        parse_dashboard_publish_payload("rivers"),
        Some(("rivers", false))
    );
    assert_eq!(
        parse_dashboard_publish_payload("rivers;overwrite"),
        Some(("rivers", true))
    );

    // Split across writes inside the verb and payload.
    let (out, found) = scan(&[
        "x\x1b]7701;mrsm.dash",
        "board.pub",
        "lish;rivers;over",
        "write\x07y",
    ]);
    assert_eq!(out, "xy");
    assert_eq!(
        found,
        [Found::Request(
            Verb::DashboardPublish,
            "rivers;overwrite".into()
        )]
    );

    // Hostile payloads: team names, flags, traversal, empty UID, >40 chars, extra segments.
    let too_long = "a".repeat(MAX_DASHBOARD_UID_BYTES + 1);
    for (verb, bad) in [
        (Verb::DashboardShow, "Lab"),
        (Verb::DashboardShow, ";team=other"),
        (Verb::DashboardPublish, ""),
        (Verb::DashboardPublish, ";overwrite"),
        (Verb::DashboardPublish, "rivers;team=other"),
        (Verb::DashboardPublish, "rivers;overwrite;team=other"),
        (Verb::DashboardPublish, "rivers --team other"),
        (Verb::DashboardPublish, "../rivers"),
        (Verb::DashboardPublish, too_long.as_str()),
        (Verb::DashboardWithdraw, ""),
        (Verb::DashboardWithdraw, "rivers;overwrite"),
        (Verb::DashboardWithdraw, "rivers;team=other"),
        (Verb::DashboardWithdraw, "../rivers"),
        (Verb::DashboardWithdraw, too_long.as_str()),
    ] {
        assert!(request(verb, bad, false).is_none(), "{verb:?} {bad:?}");
        let wire = format!(
            "\x1b]7701;mrsm.{};{bad}\x07",
            match verb {
                Verb::DashboardShow => "dashboard.show",
                Verb::DashboardPublish => "dashboard.publish",
                Verb::DashboardWithdraw => "dashboard.withdraw",
                _ => unreachable!(),
            }
        );
        let (out, found) = scan(&[&wire]);
        assert_eq!(out, "", "{verb:?} {bad:?}");
        assert_eq!(found, [Found::Invalid], "{verb:?} {bad:?}");
    }
}

#[test]
fn conflict_status_and_large_dashboard_list_replies_round_trip() {
    let conflict = Reply {
        status: Status::Conflict,
        message: "Dashboard 'rivers' is already published.".into(),
    };
    assert!(conflict.status.is_final());
    let wire = encode_reply(&conflict);
    assert!(wire.starts_with("\x1b]7701;mrsm.reply;conflict;"));
    let mut reader = ReplyReader::default();
    assert_eq!(reader.push(wire.as_bytes()), [conflict]);

    // A 32 KiB JSON list hex-encodes to >64 KiB and must still reassemble cleanly across chunks.
    let big = Reply {
        status: Status::Done,
        message: "x".repeat(32 * 1024),
    };
    let wire = encode_reply(&big);
    let (head, tail) = wire.split_at(wire.len() / 2);
    let mut reader = ReplyReader::default();
    assert!(reader.push(head.as_bytes()).is_empty());
    assert_eq!(reader.push(tail.as_bytes()), [big]);
}
