use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use tracing::{Dispatch, Level, Metadata};
use tracing_subscriber::EnvFilter;
use tracing_subscriber::filter::{FilterExt, Targets, filter_fn};
use tracing_subscriber::fmt::{self, MakeWriter};
use tracing_subscriber::layer::Filter;
use tracing_subscriber::prelude::*;
use tracing_subscriber::util::TryInitError;

use crate::level::MOSAICOD_TARGET;
use crate::{AUDIT_TARGET, Destination, LogFormat, LoggerConfig};

/// The `tracing` variable that developers use to pick the logs to keep, including the
/// logs of other crates, like `RUST_LOG=mosaicod_store=trace,sqlx=debug`. When set, it
/// replaces the level of the configuration.
pub const RUST_LOG_VAR: &str = "RUST_LOG";

/// Receives the logs and writes them to the destination of a [`LoggerConfig`].
///
/// Call [`Logger::install`] once at startup, so every `tracing` macro of the process,
/// like `tracing::info!`, goes through this logger.
pub struct Logger {
    dispatch: Dispatch,
}

impl Logger {
    /// Creates a logger for `cfg`. It fails when the log file can't be opened.
    pub fn new(cfg: &LoggerConfig) -> Result<Self, LogFileError> {
        Self::with_filter(cfg, std::env::var(RUST_LOG_VAR).ok().as_deref())
    }

    /// Same as [`Self::new`], but takes the value of [`RUST_LOG_VAR`] as an argument, so
    /// tests do not have to change the environment of the process.
    pub(crate) fn with_filter(
        cfg: &LoggerConfig,
        filter: Option<&str>,
    ) -> Result<Self, LogFileError> {
        let writer = match &cfg.destination {
            Destination::Stdout => LogWriter::Stdout,
            Destination::File(path) => LogWriter::File(open_log_file(path, LogFileKind::Logs)?),
        };
        let audit_writer = match &cfg.audit_file {
            Some(path) => Some(LogWriter::File(open_log_file(path, LogFileKind::Audit)?)),
            None => None,
        };

        // Only terminals show colors.
        let ansi = cfg.format == LogFormat::Pretty && matches!(writer, LogWriter::Stdout);

        // A valid filter replaces the level. An invalid or blank one is ignored.
        let filter = filter
            .filter(|filter| !filter.trim().is_empty())
            .and_then(|filter| EnvFilter::try_new(filter).ok());
        let level = filter.is_none().then(|| cfg.level.as_targets());

        // Each format has its own layer type. We wrap both in `Option`, so only the one
        // we need is active, without putting the layers in a `Box`.
        let (json_layer, text_layer) = match cfg.format {
            LogFormat::Json => {
                let json = fmt::layer().json().with_writer(writer);
                (Some(json.with_filter(main_filter(filter, level))), None)
            }
            LogFormat::Pretty | LogFormat::Plain => {
                let text = fmt::layer()
                    .with_target(false)
                    .with_ansi(ansi)
                    .with_writer(writer);
                (None, Some(text.with_filter(main_filter(filter, level))))
            }
        };

        // The audit logs are always JSON, because an aggregator reads them. They keep
        // every level, so the level of the configuration can't hide them.
        let audit_layer = audit_writer.map(|writer| {
            fmt::layer()
                .json()
                .with_writer(writer)
                .with_filter(filter_fn(is_audit_or_its_span))
        });

        let subscriber = tracing_subscriber::registry()
            .with(json_layer)
            .with(text_layer)
            .with(audit_layer);

        Ok(Self {
            dispatch: Dispatch::new(subscriber),
        })
    }

    /// The tracing dispatcher behind this logger, so tests can use a logger without
    /// installing it.
    #[cfg(test)]
    pub(crate) fn dispatch(&self) -> &Dispatch {
        &self.dispatch
    }

    /// Makes this logger the one used by every `tracing` macro of the process.
    ///
    /// It also forwards the records of the `log` crate to this logger, because some
    /// dependencies, like DataFusion, use `log` instead of `tracing`. Without it,
    /// `RUST_LOG=datafusion=debug` would show nothing.
    ///
    /// It fails when a logger is already installed.
    pub fn install(&self) -> Result<(), TryInitError> {
        self.dispatch.clone().try_init()
    }
}

/// Gives the formatter a place to write each log.
///
/// The formatter asks for a writer at every log. A boxed writer would allocate memory
/// each time, while this enum only borrows the file or takes the stdout handle.
enum LogWriter {
    Stdout,
    File(File),
}

/// The writer of one log.
enum LogOutput<'a> {
    Stdout(io::Stdout),
    File(&'a File),
}

impl<'a> MakeWriter<'a> for LogWriter {
    type Writer = LogOutput<'a>;

    fn make_writer(&'a self) -> Self::Writer {
        match self {
            Self::Stdout => LogOutput::Stdout(io::stdout()),
            Self::File(file) => LogOutput::File(file),
        }
    }
}

impl Write for LogOutput<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Stdout(stdout) => stdout.write(buf),
            Self::File(file) => file.write(buf),
        }
    }

    fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
        match self {
            Self::Stdout(stdout) => stdout.write_all(buf),
            Self::File(file) => file.write_all(buf),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Stdout(stdout) => stdout.flush(),
            Self::File(file) => file.flush(),
        }
    }
}

/// The filter of the logs that are not audit logs: `filter`, the value of `RUST_LOG`,
/// when set, otherwise `level`.
///
/// The audit logs never go to the destination of the other logs, whatever the level or
/// `RUST_LOG` say. Each layer has its own filter, so `RUST_LOG` can't drop the audit
/// logs either.
///
/// It is generic over the subscriber, because the JSON and the text layers sit at
/// different places of the subscriber.
fn main_filter<S>(filter: Option<EnvFilter>, level: Option<Targets>) -> impl Filter<S> {
    // `Option` has its own `and`, so we call the one of `FilterExt` by name.
    FilterExt::and(FilterExt::and(filter, level), filter_fn(is_not_audit))
}

/// Whether the audit layer keeps `meta`: the audit logs, and the spans they can run in.
///
/// The spans carry the context of an audit log, like the user of the request, so we
/// keep the info spans of mosaicod. We skip the more detailed spans and the spans of
/// other crates, because the audit logs don't need them.
fn is_audit_or_its_span(meta: &Metadata<'_>) -> bool {
    meta.target() == AUDIT_TARGET
        || (meta.is_span()
            && meta.target().starts_with(MOSAICOD_TARGET)
            && *meta.level() <= Level::INFO)
}

/// Whether a log is not an audit log, see [`crate::audit!`].
fn is_not_audit(meta: &Metadata<'_>) -> bool {
    meta.target() != AUDIT_TARGET
}

/// Opens `path` to add logs at its end, and creates it when missing. We never remove
/// what the file already holds, because it might be kept for legal compliance.
fn open_log_file(path: &Path, kind: LogFileKind) -> Result<File, LogFileError> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|source| LogFileError {
            kind,
            path: path.to_owned(),
            source,
        })
}

/// Which of the log files a [`LogFileError`] is about.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogFileKind {
    /// The file of the logs, see [`Destination::File`].
    Logs,
    /// The file of the audit logs, see [`LoggerConfig::audit_file`].
    Audit,
}

/// A log file can't be opened.
#[derive(Debug)]
pub struct LogFileError {
    pub kind: LogFileKind,
    pub path: PathBuf,
    pub source: io::Error,
}

impl std::fmt::Display for LogFileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let name = match self.kind {
            LogFileKind::Logs => "log file",
            LogFileKind::Audit => "audit log file",
        };
        write!(
            f,
            "unable to open the {name} {}: {}",
            self.path.display(),
            self.source
        )
    }
}

impl std::error::Error for LogFileError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}
