use super::*;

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
