//! Tests of the use cases of the logs: where they go and what they carry.
//!
//! Each test writes to its own temporary file and reads it back.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::{Destination, LogFileKind, LogFormat, LogLevel, Logger, LoggerConfig};

/// A temporary log file, removed when the test ends.
struct TempLog(PathBuf);

impl TempLog {
    /// A path that no other test uses. The file starts missing.
    fn new() -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let name = format!(
            "mosaicod-logging-{}-{}.log",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let path = std::env::temp_dir().join(name);
        let _ = std::fs::remove_file(&path);
        Self(path)
    }

    fn config(&self, level: LogLevel, format: LogFormat) -> LoggerConfig {
        LoggerConfig {
            level,
            format,
            destination: Destination::File(self.0.clone()),
            audit_file: None,
        }
    }

    fn text(&self) -> String {
        std::fs::read_to_string(&self.0).unwrap_or_default()
    }

    /// The logs of a JSON file, one object per line.
    fn json_lines(&self) -> Vec<serde_json::Value> {
        self.text()
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    }
}

impl Drop for TempLog {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.0);
    }
}

/// Sends the logs of `log` to `logger` only, without installing it, so each test
/// keeps its own destination.
fn emit(logger: &Logger, log: impl FnOnce()) {
    tracing::dispatcher::with_default(logger.dispatch(), log);
}

/// A logger that writes to a new temporary file, and that file.
fn file_logger(level: LogLevel, format: LogFormat) -> (Logger, TempLog) {
    let log = TempLog::new();
    let logger = Logger::with_filter(&log.config(level, format), None).unwrap();
    (logger, log)
}

#[test]
fn the_destination_receives_the_logs() {
    let (logger, log) = file_logger(LogLevel::Info, LogFormat::Plain);

    emit(&logger, || {
        tracing::info!(tag = "ingest", "wrote {} rows", 42)
    });

    let text = log.text();
    assert!(text.contains("INFO"), "{text}");
    assert!(text.contains("wrote 42 rows"), "{text}");
    assert!(text.contains("tag=\"ingest\""), "{text}");
}

#[test]
fn logs_below_the_level_are_dropped() {
    let (logger, log) = file_logger(LogLevel::Warning, LogFormat::Plain);

    emit(&logger, || tracing::info!("too detailed"));
    emit(&logger, || tracing::warn!("disk almost full"));

    let text = log.text();
    assert!(!text.contains("too detailed"), "{text}");
    assert!(text.contains("disk almost full"), "{text}");
}

#[test]
fn debug_level_keeps_trace_logs() {
    let (logger, log) = file_logger(LogLevel::Debug, LogFormat::Plain);

    emit(&logger, || tracing::trace!("every detail"));

    assert!(log.text().contains("every detail"));
}

/// Logs of other crates, like `sqlx`, are too noisy, so we drop them.
#[test]
fn logs_of_other_crates_are_dropped() {
    let (logger, log) = file_logger(LogLevel::Debug, LogFormat::Plain);

    emit(
        &logger,
        || tracing::info!(target: "sqlx::query", "select 1"),
    );

    assert_eq!(log.text(), "");
}

/// A developer can still keep the logs of other crates with `RUST_LOG`.
#[test]
fn rust_log_replaces_the_level() {
    let log = TempLog::new();
    let cfg = log.config(LogLevel::Warning, LogFormat::Plain);
    let logger = Logger::with_filter(&cfg, Some("sqlx=debug")).unwrap();

    emit(
        &logger,
        || tracing::debug!(target: "sqlx::query", "select 1"),
    );

    assert!(log.text().contains("select 1"));
}

#[test]
fn a_blank_rust_log_keeps_the_level() {
    let log = TempLog::new();
    let cfg = log.config(LogLevel::Warning, LogFormat::Plain);
    let logger = Logger::with_filter(&cfg, Some(" ")).unwrap();

    emit(&logger, || tracing::info!("too detailed"));

    assert_eq!(log.text(), "");
}

/// Use case: a log interceptor or a log agent reads the logs and forwards them to an
/// aggregator. JSON lines carry the time, the level and the fields, so they don't have
/// to parse the text.
#[test]
fn json_output_is_one_object_per_log() {
    let (logger, log) = file_logger(LogLevel::Info, LogFormat::Json);

    emit(&logger, || {
        tracing::info!(tag = "ingest", rows = 42, "batch written")
    });
    emit(&logger, || tracing::error!(status = 500, "write failed"));

    let lines = log.json_lines();
    assert_eq!(lines.len(), 2);
    assert!(lines[0]["timestamp"].is_string());
    assert_eq!(lines[0]["level"], "INFO");
    assert_eq!(lines[0]["fields"]["message"], "batch written");
    assert_eq!(lines[0]["fields"]["tag"], "ingest");
    assert_eq!(lines[0]["fields"]["rows"], 42);
    assert_eq!(lines[1]["level"], "ERROR");
    assert_eq!(lines[1]["fields"]["status"], 500);
}

/// A file is not a terminal, so it never holds color codes, even in the pretty format.
#[test]
fn a_file_has_no_colors() {
    let (logger, log) = file_logger(LogLevel::Info, LogFormat::Pretty);

    emit(&logger, || {
        tracing::info!(user = "alice", "sequence downloaded")
    });

    let text = log.text();
    assert!(text.contains("sequence downloaded"), "{text}");
    assert!(!text.contains('\u{1b}'), "{text}");
}

/// Use case: the company keeps the logs for legal compliance, so a restart must not
/// remove the logs that the file already holds.
#[test]
fn a_restart_keeps_the_old_logs() {
    let log = TempLog::new();
    let cfg = log.config(LogLevel::Info, LogFormat::Json);

    let first_run = Logger::with_filter(&cfg, None).unwrap();
    emit(&first_run, || tracing::info!("before the restart"));

    let second_run = Logger::with_filter(&cfg, None).unwrap();
    emit(&second_run, || tracing::info!("after the restart"));

    let messages: Vec<_> = log
        .json_lines()
        .into_iter()
        .map(|line| line["fields"]["message"].clone())
        .collect();
    assert_eq!(messages, ["before the restart", "after the restart"]);
}

/// Some dependencies, like DataFusion, write their logs with the `log` crate, so the
/// installed logger must receive them too.
///
/// It is the only test that installs a logger, because a process can install one
/// only once. The other tests use [`emit`], which sends the logs to their own logger,
/// so they are not affected.
#[test]
fn installed_logger_receives_the_log_crate_records() {
    let log = TempLog::new();
    let cfg = log.config(LogLevel::Warning, LogFormat::Plain);
    let logger = Logger::with_filter(&cfg, Some("datafusion=debug")).unwrap();

    logger.install().unwrap();
    log::debug!(target: "datafusion::optimizer", "plan optimized");

    let text = log.text();
    assert!(text.contains("plan optimized"), "{text}");
}

#[test]
fn a_file_that_cant_be_opened_is_an_error() {
    let missing_dir = TempLog::new();
    let path = missing_dir.0.join("mosaicod.log");
    let cfg = LoggerConfig {
        level: LogLevel::Info,
        format: LogFormat::Json,
        destination: Destination::File(path.clone()),
        audit_file: None,
    };

    let err = Logger::with_filter(&cfg, None).err().unwrap();

    assert_eq!(err.path, path);
}

/// A logger that writes the logs and the audit logs to two new temporary files, and
/// those files.
fn audit_logger(level: LogLevel, filter: Option<&str>) -> (Logger, TempLog, TempLog) {
    let log = TempLog::new();
    let audit = TempLog::new();
    let cfg = LoggerConfig {
        audit_file: Some(audit.0.clone()),
        ..log.config(level, LogFormat::Plain)
    };
    let logger = Logger::with_filter(&cfg, filter).unwrap();
    (logger, log, audit)
}

/// Use case: the aggregator of the company collects the audit logs from their own file,
/// so they never mix with the other logs.
#[test]
fn audit_logs_go_only_to_the_audit_file() {
    let (logger, log, audit) = audit_logger(LogLevel::Info, None);

    emit(&logger, || {
        crate::audit!(user = "alice", status = 200, "sequence downloaded");
        tracing::info!("server started");
    });

    let lines = audit.json_lines();
    assert_eq!(lines.len(), 1);
    assert_eq!(lines[0]["target"], crate::AUDIT_TARGET);
    assert_eq!(lines[0]["fields"]["message"], "sequence downloaded");
    assert_eq!(lines[0]["fields"]["user"], "alice");
    assert_eq!(lines[0]["fields"]["status"], 200);

    let text = log.text();
    assert!(text.contains("server started"), "{text}");
    assert!(!text.contains("sequence downloaded"), "{text}");
}

/// Use case: the sysadmin follows a suspicious request. The audit log carries the
/// fields of the request span, so the call doesn't have to repeat them.
#[test]
fn audit_logs_keep_the_span_fields() {
    let (logger, _log, audit) = audit_logger(LogLevel::Info, None);

    emit(&logger, || {
        let request = tracing::info_span!("request", user = "alice", method = "do_get");
        let _entered = request.enter();
        crate::audit!(status = 200, "sequence downloaded");
    });

    let lines = audit.json_lines();
    assert_eq!(lines.len(), 1, "a span is not an audit log");
    assert_eq!(lines[0]["span"]["name"], "request");
    assert_eq!(lines[0]["span"]["user"], "alice");
    assert_eq!(lines[0]["span"]["method"], "do_get");
}

/// The audit logs skip the spans of other crates and the detailed spans, which carry
/// no context they need.
#[test]
fn audit_logs_skip_the_spans_they_dont_need() {
    let (logger, _log, audit) = audit_logger(LogLevel::Info, None);

    emit(&logger, || {
        let request = tracing::info_span!("request", user = "alice");
        let _request = request.enter();
        let query = tracing::info_span!(target: "sqlx::query", "query");
        let _query = query.enter();
        let chunk = tracing::debug_span!("chunk", index = 3);
        let _chunk = chunk.enter();
        crate::audit!(status = 200, "sequence downloaded");
    });

    let lines = audit.json_lines();
    let names: Vec<_> = lines[0]["spans"]
        .as_array()
        .unwrap()
        .iter()
        .map(|span| span["name"].clone())
        .collect();
    assert_eq!(names, ["request"]);
}

/// The level and `RUST_LOG` pick the logs for the developers, so they never drop the
/// audit logs that the company must keep.
#[test]
fn audit_logs_ignore_the_level_and_rust_log() {
    let (logger, log, audit) = audit_logger(LogLevel::Warning, Some("sqlx=debug"));

    emit(&logger, || {
        crate::audit!(user = "bob", status = 403, "permission denied")
    });

    assert_eq!(audit.json_lines().len(), 1);
    assert_eq!(log.text(), "");
}

/// Use case: the company doesn't collect the audit logs, so we drop them, and they
/// don't end up in the other logs.
#[test]
fn audit_logs_are_dropped_without_an_audit_file() {
    let (logger, log) = file_logger(LogLevel::Debug, LogFormat::Plain);

    emit(&logger, || {
        crate::audit!(user = "alice", "sequence downloaded")
    });

    assert_eq!(log.text(), "");
}

#[test]
fn an_audit_file_that_cant_be_opened_is_an_error() {
    let missing_dir = TempLog::new();
    let log = TempLog::new();
    let cfg = LoggerConfig {
        audit_file: Some(missing_dir.0.join("audit.log")),
        ..log.config(LogLevel::Info, LogFormat::Json)
    };

    let err = Logger::with_filter(&cfg, None).err().unwrap();

    assert_eq!(err.kind, LogFileKind::Audit);
    assert_eq!(err.path, missing_dir.0.join("audit.log"));
}
