//! Plugin-side tables of open stream handles (subscriptions, log monitors).
//!
//! A handle is an opaque `u64` the host holds between calls. Each entry is locked on its own, so
//! a slow `next_batch` on one handle never blocks another handle or a regular plugin call.
use crate::{Result, error};

include!("single_file/shared/handles.rs");
