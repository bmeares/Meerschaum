/// An active host-managed SQL transaction opened by [`host::transaction`].
pub struct Transaction {
    tx_id: u64,
    generation: u64,
    finished: std::cell::Cell<bool>,
    _thread: PhantomData<Rc<()>>,
}
impl Transaction {
    fn call(&self, method: &str, mut args: Value) -> Result<Value> {
        if self.finished.get() {
            return Err(error("this SQL transaction has already finished"));
        }
        if let Some(obj) = args.as_object_mut() {
            obj.insert("tx_id".into(), json!(self.tx_id));
        }
        host_call(
            Some(self.generation),
            method,
            None,
            args,
            None,
            &format!("tx.{method}()"),
        )
    }
    fn pipe_call(
        &self,
        pipe: &Pipe<'_>,
        method: &str,
        mut args: Value,
        data: Option<Frame>,
    ) -> Result<Value> {
        if self.finished.get() {
            return Err(error("this SQL transaction has already finished"));
        }
        if pipe.generation != Some(self.generation) {
            return Err(error(UNAVAILABLE));
        }
        if let Some(obj) = args.as_object_mut() {
            obj.insert("tx_id".into(), json!(self.tx_id));
        }
        let pipe_meta = Some(pipe.metadata.as_ref());
        host_call(
            Some(self.generation),
            method,
            pipe_meta,
            args,
            data,
            &format!("tx.{method}()"),
        )
    }
    /// Run a query inside this transaction and return its rows as JSON objects.
    pub fn read_sql(&self, query: &str) -> Result<Vec<Value>> {
        self.read_sql_with(query, &json!({}))
    }
    /// Run a parameterized query (`:name` binds) inside this transaction and return its rows.
    pub fn read_sql_with(&self, query: &str, params: &Value) -> Result<Vec<Value>> {
        host_rows(self.call("tx_read_sql", json!({"query": query, "params": params}))?)
    }
    /// Execute a statement inside this transaction.
    pub fn exec_sql(&self, query: &str) -> Result<SuccessTuple> {
        self.exec_sql_with(query, &json!({}))
    }
    /// Execute a parameterized statement (`:name` binds) inside this transaction.
    pub fn exec_sql_with(&self, query: &str, params: &Value) -> Result<SuccessTuple> {
        host_tuple(self.call("tx_exec_sql", json!({"query": query, "params": params}))?)
    }
    /// Sync rows into a registered `pipe` on this active transaction.
    pub fn sync_pipe(&self, pipe: &Pipe<'_>, data: impl sdk::FetchOutput) -> Result<SuccessTuple> {
        self.sync_pipe_with(pipe, data, None)
    }
    /// [`sync_pipe`](Transaction::sync_pipe) restricted to incoming rows matching `params`
    /// without deleting unmatched stored rows.
    pub fn sync_pipe_with(
        &self,
        pipe: &Pipe<'_>,
        data: impl sdk::FetchOutput,
        params: Option<&Value>,
    ) -> Result<SuccessTuple> {
        let args = match params {
            Some(params) => json!({"params": params}),
            None => json!({}),
        };
        host_tuple(self.pipe_call(pipe, "tx_sync_pipe", args, data.into_frame()?)?)
    }
    /// Replace rows of a registered `pipe` in `[begin, end)` (matching `params`) with `data` on
    /// this active transaction.
    pub fn replace_pipe(
        &self,
        pipe: &Pipe<'_>,
        data: impl sdk::FetchOutput,
        begin: Option<Bound>,
        end: Option<Bound>,
        params: Option<&Value>,
    ) -> Result<SuccessTuple> {
        let args = json!({
            "replace": true,
            "begin": Bound::json(begin.as_ref()),
            "end": Bound::json(end.as_ref()),
            "params": params,
        });
        host_tuple(self.pipe_call(pipe, "tx_sync_pipe", args, data.into_frame()?)?)
    }
    /// Read rows of `pipe` in `[begin, end)` matching `params` inside this transaction.
    pub fn get_pipe_data(
        &self,
        pipe: &Pipe<'_>,
        begin: Option<Bound>,
        end: Option<Bound>,
        params: Option<&Value>,
    ) -> Result<Vec<Value>> {
        self.get_pipe_data_with(
            pipe,
            &Query {
                begin,
                end,
                params: params.cloned(),
                ..Query::default()
            },
        )
    }
    /// [`get_pipe_data`](Transaction::get_pipe_data) with every option of [`Query`].
    pub fn get_pipe_data_with(&self, pipe: &Pipe<'_>, query: &Query) -> Result<Vec<Value>> {
        host_rows(self.pipe_call(pipe, "tx_get_pipe_data", query.args(), None)?)
    }
    fn commit(&self) -> Result<()> {
        if self.finished.replace(true) {
            return Ok(());
        }
        let res = host_tuple(host_call(
            Some(self.generation),
            "tx_commit",
            None,
            json!({"tx_id": self.tx_id}),
            None,
            "host::transaction()",
        )?)?;
        if res.success {
            Ok(())
        } else {
            Err(error(res.message))
        }
    }
    fn rollback(&self) {
        if self.finished.replace(true) {
            return;
        }
        let _ = host_call(
            Some(self.generation),
            "tx_rollback",
            None,
            json!({"tx_id": self.tx_id}),
            None,
            "host::transaction()",
        );
    }
}
impl Drop for Transaction {
    fn drop(&mut self) {
        self.rollback();
    }
}
