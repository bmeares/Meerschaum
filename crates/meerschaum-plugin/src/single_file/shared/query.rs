// Query options and builders for both forms of Pipe::get_data_with.

/// The options of [`Pipe::get_data_with`] (Python's `pipe.get_data(...)` keywords).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Query {
    /// Rows at or after this bound.
    pub begin: Option<Bound>,
    /// Rows before this bound.
    pub end: Option<Bound>,
    /// Filters: `{"col": value}` (`=`), `{"col": [a, b]}` (`IN`), `"_value"` negates.
    pub params: Option<Value>,
    /// Only these columns.
    pub select_columns: Option<Vec<String>>,
    /// Not these columns.
    pub omit_columns: Option<Vec<String>>,
    /// At most this many rows.
    pub limit: Option<i64>,
    /// `"asc"` (default) or `"desc"`, by the datetime axis then the other index columns.
    pub order: Option<String>,
}

impl Query {
    pub fn new() -> Query {
        Query::default()
    }
    pub fn begin(mut self, begin: impl Into<Bound>) -> Query {
        self.begin = Some(begin.into());
        self
    }
    pub fn end(mut self, end: impl Into<Bound>) -> Query {
        self.end = Some(end.into());
        self
    }
    pub fn params(mut self, params: Value) -> Query {
        self.params = Some(params);
        self
    }
    pub fn select<S: Into<String>>(mut self, columns: impl IntoIterator<Item = S>) -> Query {
        self.select_columns = Some(columns.into_iter().map(Into::into).collect());
        self
    }
    pub fn omit<S: Into<String>>(mut self, columns: impl IntoIterator<Item = S>) -> Query {
        self.omit_columns = Some(columns.into_iter().map(Into::into).collect());
        self
    }
    pub fn limit(mut self, limit: i64) -> Query {
        self.limit = Some(limit);
        self
    }
    pub fn order(mut self, order: impl Into<String>) -> Query {
        self.order = Some(order.into());
        self
    }
    pub(super) fn args(&self) -> Value {
        json!({
            "begin": Bound::json(self.begin.as_ref()),
            "end": Bound::json(self.end.as_ref()),
            "params": self.params,
            "select_columns": self.select_columns,
            "omit_columns": self.omit_columns,
            "limit": self.limit,
            "order": self.order,
        })
    }
}

fn window(begin: Option<Bound>, end: Option<Bound>, params: Option<&Value>) -> Value {
    json!({
        "begin": Bound::json(begin.as_ref()),
        "end": Bound::json(end.as_ref()),
        "params": params,
    })
}
