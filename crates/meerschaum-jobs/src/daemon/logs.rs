//! Open and read rotating daemon logs and track their read offsets.

use super::{Daemon, Map, Value};
use crate::rotating::{RotatingFile, RotatingFileOptions};
use std::fs;
use std::path::PathBuf;

impl Daemon {
    fn logs_cf(&mut self) -> Map {
        self.properties()
            .get("logs")
            .and_then(Value::as_map)
            .cloned()
            .unwrap_or_default()
    }

    /// `log_path`: `properties['logs']['path']` or `logs/<id>.log`.
    pub fn log_path(&mut self) -> PathBuf {
        let logs = self.logs_cf();
        match logs.get("path").and_then(Value::as_str) {
            Some(p) => PathBuf::from(p),
            None => self.paths.log.clone(),
        }
    }

    /// The rotating-log settings, `properties['logs']` over the configuration.
    pub fn log_options(&mut self) -> RotatingFileOptions {
        let logs = self.logs_cf();
        let cfg = &self.ctx.config;
        RotatingFileOptions {
            write_timestamps: logs
                .get("write_timestamps")
                .filter(|v| !v.is_null())
                .map(Value::truthy)
                .unwrap_or(cfg.timestamps_enabled),
            timestamp_format: logs
                .get("timestamp_format")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| cfg.timestamp_format.clone()),
            num_files_to_keep: logs
                .get("num_files_to_keep")
                .and_then(Value::as_i64)
                .unwrap_or(cfg.num_files_to_keep),
            max_file_size: logs
                .get("max_file_size")
                .and_then(Value::as_i64)
                .unwrap_or(cfg.max_file_size),
        }
    }

    /// A fresh `RotatingFile` over the daemon's logs (`rotating_log`).
    pub fn rotating_log(&mut self) -> Option<RotatingFile> {
        let path = self.log_path();
        let opts = self.log_options();
        RotatingFile::new(path, opts).ok()
    }

    /// `log_text`: the text of every log subfile.
    pub fn log_text(&mut self) -> Option<String> {
        Some(self.rotating_log()?.read())
    }

    /// `readlines()`: the lines since the persisted cursor (`logs/.<id>.log.offset`), which is
    /// then advanced.
    pub fn readlines(&mut self) -> Vec<String> {
        let Some(mut log) = self.rotating_log() else {
            return Vec::new();
        };
        log.set_cursor(self.read_log_offset());
        let lines = log.readlines();
        let (ix, pos) = log.cursor();
        if let Some(parent) = self.paths.log_offset.parent() {
            let _ = fs::create_dir_all(parent);
        }
        let _ = fs::write(&self.paths.log_offset, format!("{ix} {pos}"));
        lines
    }

    /// `_read_log_offset()`.
    pub fn read_log_offset(&self) -> (i64, u64) {
        let Ok(text) = fs::read_to_string(&self.paths.log_offset) else {
            return (0, 0);
        };
        let parts: Vec<&str> = text.split(' ').collect();
        let parsed = (
            parts
                .first()
                .and_then(|p| meerschaum_core::pyfmt::parse_py_int(p)),
            parts
                .get(1)
                .and_then(|p| meerschaum_core::pyfmt::parse_py_int(p)),
        );
        match parsed {
            (Some(a), Some(b)) if b >= 0 => (a, b as u64),
            _ => (0, 0),
        }
    }
}
