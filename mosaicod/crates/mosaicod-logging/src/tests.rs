//! Tests of the use cases of the logs: where they go and what they carry.
//!
//! Each test writes to its own temporary file and reads it back.

use std::path::PathBuf;
use std::sync::atomic::{AtomicUsize, Ordering};

use crate::{Destination, LogFormat, LogLevel, Logger, LoggerConfig};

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

/// Use case: the sysadmin looks for malicious accesses, like a user that downloads every
/// sequence to dump the database. The user, the resource and the status code are
/// separate fields, so the aggregator can filter and count them.
#[test]
fn audit_fields_are_separate() {
    let (logger, log) = file_logger(LogLevel::Info, LogFormat::Json);

    emit(&logger, || {
        tracing::info!(
            tag = "audit",
            user = "alice",
            sequence = "run_42",
            status = 200,
            "sequence downloaded"
        )
    });
    emit(&logger, || {
        tracing::warn!(
            tag = "audit",
            user = "bob",
            status = 403,
            "permission denied"
        )
    });

    let lines = log.json_lines();
    assert_eq!(lines.len(), 2);

    let fields = &lines[0]["fields"];
    assert_eq!(fields["message"], "sequence downloaded");
    assert_eq!(fields["tag"], "audit");
    assert_eq!(fields["user"], "alice");
    assert_eq!(fields["sequence"], "run_42");
    assert_eq!(fields["status"], 200);

    assert_eq!(lines[1]["level"], "WARN");
    assert_eq!(lines[1]["fields"]["user"], "bob");
    assert_eq!(lines[1]["fields"]["status"], 403);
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
    };

    let err = Logger::with_filter(&cfg, None).err().unwrap();

    assert_eq!(err.path, path);
}
