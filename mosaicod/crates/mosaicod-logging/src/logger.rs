use std::fs::{File, OpenOptions};
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use tracing::Dispatch;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::{self, MakeWriter};
use tracing_subscriber::prelude::*;
use tracing_subscriber::util::TryInitError;

use crate::{Destination, LogFormat, LoggerConfig};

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
            Destination::File(path) => LogWriter::File(open_log_file(path)?),
        };

        // Only terminals show colors.
        let ansi = cfg.format == LogFormat::Pretty && matches!(writer, LogWriter::Stdout);

        // A valid filter replaces the level. An invalid or blank one is ignored.
        let filter = filter
            .filter(|filter| !filter.trim().is_empty())
            .and_then(|filter| EnvFilter::try_new(filter).ok());
        let level = filter.is_none().then(|| cfg.level.as_targets());

        // Each format has its own layer type. We wrap both in `Option`, so only the one
        // we need is active, without putting the layers in a `Box`. The same goes for
        // the two kinds of filter.
        let (json_layer, text_layer) = match cfg.format {
            LogFormat::Json => (Some(fmt::layer().json().with_writer(writer)), None),
            LogFormat::Pretty | LogFormat::Plain => {
                let text = fmt::layer()
                    .with_target(false)
                    .with_ansi(ansi)
                    .with_writer(writer);
                (None, Some(text))
            }
        };

        let subscriber = tracing_subscriber::registry()
            .with(filter)
            .with(level)
            .with(json_layer)
            .with(text_layer);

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

/// Opens `path` to add logs at its end, and creates it when missing. We never remove
/// what the file already holds, because it might be kept for legal compliance.
fn open_log_file(path: &Path) -> Result<File, LogFileError> {
    OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|source| LogFileError {
            path: path.to_owned(),
            source,
        })
}

/// The log file can't be opened.
#[derive(Debug)]
pub struct LogFileError {
    pub path: PathBuf,
    pub source: io::Error,
}

impl std::fmt::Display for LogFileError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "unable to open the log file {}: {}",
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
