// Axis checks, typed SQL parameters and conversions independent of the datetime library.

impl Bound {
    /// The integer of an integer axis bound.
    pub fn as_int(&self) -> Option<i64> {
        match self {
            Bound::Int(i) => Some(*i),
            Bound::Datetime(_) => None,
        }
    }
    /// Whether this is a datetime bound.
    pub fn is_datetime(&self) -> bool {
        matches!(self, Bound::Datetime(_))
    }

    /// Encode this bound as a typed SQL parameter value for [`crate::host::read_sql_with`],
    /// [`crate::host::exec_sql_with`], and [`crate::Transaction`] queries: integer bounds stay JSON
    /// integers; datetime bounds travel as typed `timestamptz` parameters so PostgreSQL accepts
    /// `WHERE time >= :begin` without casts.
    pub fn to_sql_param(&self) -> Value {
        match self {
            Bound::Int(i) => json!(i),
            Bound::Datetime(s) => json!({"$mrsm_sql": "timestamptz", "value": s}),
        }
    }

    pub(super) fn json(bound: Option<&Bound>) -> Value {
        match bound {
            None => Value::Null,
            Some(Bound::Int(i)) => json!(i),
            Some(Bound::Datetime(s)) => json!(s),
        }
    }
}

impl std::fmt::Display for Bound {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Bound::Int(i) => write!(f, "{i}"),
            Bound::Datetime(s) => f.write_str(s),
        }
    }
}

impl From<i64> for Bound {
    fn from(value: i64) -> Self {
        Bound::Int(value)
    }
}

impl From<i32> for Bound {
    fn from(value: i32) -> Self {
        Bound::Int(value.into())
    }
}

impl From<String> for Bound {
    fn from(value: String) -> Self {
        Bound::Datetime(value)
    }
}
