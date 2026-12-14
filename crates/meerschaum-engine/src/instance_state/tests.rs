use super::*;
use chrono::TimeZone;

#[test]
fn bounds_round_trip_as_json() {
    let dt = Bound::Datetime(Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap());
    assert_eq!(bound_from_json(&bound_to_json(&dt)), Some(dt));
    assert_eq!(
        bound_from_json(&bound_to_json(&Bound::Int(-5))),
        Some(Bound::Int(-5))
    );
    assert_eq!(
        bound_from_json(&serde_json::json!("2026-01-02T03:04:05Z")),
        Some(dt)
    );
}

#[test]
fn node_rows_round_trip() {
    let mut row = NodeRow::new(
        "r1",
        &PipeRef::from_string("a|b|c|None"),
        Action::Backfill,
        "x",
    );
    row.status = NodeStatus::UpstreamFailed;
    row.begin = Some(Bound::Int(3));
    row.inserted = 7;
    row.duration_seconds = Some(1.5);
    let back = node_from_doc(&node_doc(&row, Utc::now())).unwrap();
    assert_eq!(back, row);
}

#[tokio::test]
async fn sql_ledger_reads_push_seq_bounds_into_database() {
    use crate::registry::StaticRegistry;
    use meerschaum_connector_sql::SqlConnector;

    let conn = Arc::new(
        SqlConnector::from_uri("main", "sqlite:///:memory:")
            .await
            .unwrap(),
    );
    let reg = StaticRegistry::new().with_instance("sql:main", conn);
    let state = InstanceState::new(Arc::new(reg), "sql:main").with_read_limit(3);

    let parent = PipeRef::from_string("sql:main|a|b|None");
    let empty_parent = PipeRef::from_string("sql:main|a|empty|None");

    // Before the ledger table exists.
    assert_eq!(state.latest_seq("sql:main", &parent).await.unwrap(), None);
    assert!(
        state
            .ledger_after("sql:main", &parent, 0)
            .await
            .unwrap()
            .is_empty()
    );

    let spans: Vec<_> = (1..=10)
        .map(|i| (Some(Bound::Int(i)), Some(Bound::Int(i + 1))))
        .collect();
    let written = state
        .append_ledger("sql:main", &parent, spans)
        .await
        .unwrap();
    assert_eq!(written.len(), 10);

    // `latest_seq` succeeds via `get_sync_time` even though 10 rows > `read_limit(3)`.
    assert_eq!(
        state.latest_seq("sql:main", &parent).await.unwrap(),
        Some(10)
    );
    assert_eq!(
        state.latest_seq("sql:main", &empty_parent).await.unwrap(),
        None
    );

    // `ledger_after(8)` pushes `seq >= 9` into SQL and fetches only 2 rows (within limit 3).
    let tail = state.ledger_after("sql:main", &parent, 8).await.unwrap();
    let tail_seqs: Vec<i64> = tail.iter().map(|e| e.seq).collect();
    assert_eq!(tail_seqs, vec![9, 10]);

    // Unbounded tail larger than `read_limit(3)` is still rejected.
    assert!(state.ledger_after("sql:main", &parent, 5).await.is_err());

    // `i64::MAX` does not overflow.
    assert!(
        state
            .ledger_after("sql:main", &parent, i64::MAX)
            .await
            .unwrap()
            .is_empty()
    );
}
