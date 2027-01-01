// Pipe display, keys, parameters and target naming in both SDKs.

impl std::fmt::Debug for Pipe<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self}")
    }
}

impl std::fmt::Display for Pipe<'_> {
    /// `Pipe('connector', 'metric', 'location', instance='instance')`, like Python's `repr`.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Pipe('{}', '{}'",
            self.connector_keys(),
            self.metric_key()
        )?;
        if let Some(location) = self.location_key() {
            write!(f, ", '{location}'")?;
        }
        if !self.instance_keys().is_empty() {
            write!(f, ", instance='{}'", self.instance_keys())?;
        }
        f.write_str(")")
    }
}

impl<'a> Pipe<'a> {
    pub fn keys(&self) -> &Value {
        self.metadata.get("keys").unwrap_or(&self.metadata)
    }
    pub fn parameters(&self) -> &Value {
        &self.metadata["parameters"]
    }
    pub fn connector_keys(&self) -> &str {
        self.keys()["connector_keys"].as_str().unwrap_or("")
    }
    pub fn metric_key(&self) -> &str {
        self.keys()["metric_key"].as_str().unwrap_or("")
    }
    pub fn location_key(&self) -> Option<&str> {
        self.keys()["location_key"].as_str()
    }
    pub fn instance_keys(&self) -> &str {
        self.keys()["instance_keys"].as_str().unwrap_or("")
    }
    /// The datetime axis column (`parameters.columns.datetime`).
    pub fn datetime_column(&self) -> Option<&str> {
        self.parameters()["columns"]["datetime"].as_str()
    }
    /// The target table's name (`pipe.target`): `parameters.target`, else
    /// `<connector_keys with ':' as '_'>_<metric_key>[_<location_key>]`. Quote it for your
    /// database's SQL dialect.
    pub fn target(&self) -> String {
        if let Some(target) = self.parameters()["target"].as_str() {
            return target.to_string();
        }
        let mut target = format!(
            "{}_{}",
            self.connector_keys().replace(':', "_"),
            self.metric_key()
        );
        if let Some(location) = self.location_key() {
            target.push('_');
            target.push_str(location);
        }
        target
    }

    /// This view with other parameters (`mrsm.Pipe(..., parameters=...)`): what [`sync`] and
    /// [`register`] use for a Pipe that is not registered yet.
    ///
    /// [`sync`]: Pipe::sync
    /// [`register`]: Pipe::register
    pub fn with_parameters(mut self, parameters: Value) -> Pipe<'a> {
        self.metadata.to_mut()["parameters"] = parameters;
        self.own = false;
        self
    }
}

fn parse_pipe_id(value: Value) -> Result<Option<i64>> {
    match value {
        Value::Null => Ok(None),
        Value::Number(n) => n
            .as_i64()
            .map(Some)
            .ok_or_else(|| error(format!("pipe id '{n}' is not a 64-bit integer"))),
        Value::String(s) => s
            .parse::<i64>()
            .map(Some)
            .map_err(|_| error(format!("pipe id '{s}' is not an integer"))),
        other => Err(error(format!("invalid pipe id returned by host: {other}"))),
    }
}
