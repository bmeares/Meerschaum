// Typed SQL parameters with identical JSON encodings in the two SDKs.

/// Encode a [`Bound`] or ISO-8601 string as a typed `timestamptz` SQL parameter for
/// [`read_sql_with`] / [`exec_sql_with`]. The packaged SDK also accepts `DateTime<Utc>` and
/// `NaiveDateTime`.
pub fn sql_timestamptz(value: impl Into<Bound>) -> Value {
    value.into().to_sql_param()
}

/// Encode an ISO-8601 timestamp as a typed naive `timestamp` SQL parameter.
pub fn sql_timestamp(iso: &str) -> Value {
    json!({"$mrsm_sql": "timestamp", "value": iso})
}

/// Encode a `YYYY-MM-DD` date string as a typed `date` SQL parameter.
pub fn sql_date(iso: &str) -> Value {
    json!({"$mrsm_sql": "date", "value": iso})
}

/// Encode any JSON value explicitly as a `json` / `jsonb` SQL parameter (for passing a JSON
/// array into a `jsonb` column instead of binding it as a SQL array).
pub fn sql_json(value: Value) -> Value {
    json!({"$mrsm_sql": "json", "value": value})
}
