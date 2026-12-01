use clap::ValueEnum;
use tracing_subscriber::filter::{LevelFilter, Targets};

/// The prefix shared by the names of all mosaicod crates.
///
/// Logs from other crates, such as `tonic` or `sqlx`, are too noisy, so we only keep
/// the logs whose target starts with this prefix.
pub(crate) const MOSAICOD_TARGET: &str = "mosaico";

/// How many details we write to the logs.
#[derive(Debug, Copy, Clone, PartialEq, Eq, ValueEnum)]
pub enum LogLevel {
    /// Only warnings and errors.
    Warning,
    /// Warnings, errors and the main events, like a new connection.
    Info,
    /// Every log, useful to understand a problem.
    Debug,
}

impl LogLevel {
    /// The most detailed level of tracing that we keep.
    pub fn as_level_filter(self) -> LevelFilter {
        match self {
            Self::Warning => LevelFilter::WARN,
            Self::Info => LevelFilter::INFO,
            Self::Debug => LevelFilter::TRACE,
        }
    }

    /// A filter that keeps the logs of mosaicod at this level and drops the logs of
    /// other crates.
    pub fn as_targets(self) -> Targets {
        Targets::new().with_target(MOSAICOD_TARGET, self.as_level_filter())
    }
}

impl std::fmt::Display for LogLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Warning => write!(f, "warning"),
            Self::Info => write!(f, "info"),
            Self::Debug => write!(f, "debug"),
        }
    }
}

impl std::str::FromStr for LogLevel {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        <Self as ValueEnum>::from_str(s, true)
    }
}

/// How we write the logs, on the standard output or in a file.
#[derive(Debug, Copy, Clone, PartialEq, Eq, ValueEnum)]
pub enum LogFormat {
    /// One JSON object per line, for programs that read the logs.
    Json,
    /// Text with colors, for people reading a terminal.
    Pretty,
    /// Text without colors, for files and terminals without colors.
    Plain,
}

impl std::fmt::Display for LogFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Json => write!(f, "json"),
            Self::Plain => write!(f, "plain"),
            Self::Pretty => write!(f, "pretty"),
        }
    }
}

impl std::str::FromStr for LogFormat {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        <Self as ValueEnum>::from_str(s, true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_level_keeps_every_log() {
        assert_eq!(LogLevel::Debug.as_level_filter(), LevelFilter::TRACE);
    }

    #[test]
    fn level_and_format_parse_ignoring_case() {
        assert_eq!("INFO".parse::<LogLevel>(), Ok(LogLevel::Info));
        assert_eq!("Json".parse::<LogFormat>(), Ok(LogFormat::Json));
        assert!("verbose".parse::<LogLevel>().is_err());
    }

    #[test]
    fn filter_drops_logs_of_other_crates() {
        use tracing::Level;

        let targets = LogLevel::Info.as_targets();

        assert!(targets.would_enable("mosaicod_core::store", &Level::INFO));
        assert!(!targets.would_enable("mosaicod_core::store", &Level::DEBUG));
        assert!(!targets.would_enable("sqlx::query", &Level::WARN));
    }
}
