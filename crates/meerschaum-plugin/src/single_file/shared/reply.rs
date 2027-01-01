// A plugin reply carries a JSON value and an optional frame.

pub struct Reply {
    pub value: Value,
    pub data: Option<Frame>,
}

impl Reply {
    pub fn json(value: Value) -> Self {
        Self { value, data: None }
    }
    pub fn data(data: Option<Frame>) -> Self {
        Self {
            value: Value::Null,
            data,
        }
    }
}
