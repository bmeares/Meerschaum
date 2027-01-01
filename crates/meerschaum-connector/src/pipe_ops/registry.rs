//! Build internal registry pipes and their column maps.

use meerschaum_core::{Map, Pipe, Value};

pub(super) fn str_map(pairs: &[(&str, &str)]) -> Value {
    Value::Map(
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), Value::Str(v.to_string())))
            .collect(),
    )
}

pub(super) fn build_internal_pipe(instance_keys: &str, metric: &str, kwargs: Map) -> Pipe {
    let mut builder = Pipe::builder("mrsm", metric).instance(instance_keys);
    for (k, v) in kwargs {
        builder = builder.kwarg(&k, v);
    }
    builder.build().unwrap_or_else(|_| {
        // The keys are static and valid; fall back to a bare pipe rather than panic.
        Pipe::builder("mrsm", metric)
            .instance(instance_keys)
            .kwarg("temporary", true)
            .build()
            .expect("static internal pipe keys are valid")
    })
}
