use std::path::{Path, PathBuf};

use crate::{LogFormat, LogLevel};

/// Where the logs go and which logs we keep.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoggerConfig {
    pub level: LogLevel,
    pub format: LogFormat,
    pub destination: Destination,
}

/// The place that receives the logs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Destination {
    /// The standard output of the process.
    Stdout,
    /// A file. We add the logs at its end and never remove what it already holds.
    File(PathBuf),
}

impl LoggerConfig {
    /// Picks where the logs go:
    ///
    /// - with a `file`, the logs go only to that file, for example because a log agent
    ///   reads the file and sends it to an aggregator, or because the company must keep
    ///   the logs for legal compliance
    /// - otherwise the logs go to the standard output, where the user reads them or a
    ///   log interceptor forwards them somewhere else
    pub fn new(level: LogLevel, format: LogFormat, file: Option<&Path>) -> Self {
        let destination = match file {
            Some(path) => Destination::File(path.to_owned()),
            None => Destination::Stdout,
        };

        Self {
            level,
            format,
            destination,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn destination(file: Option<&str>) -> Destination {
        LoggerConfig::new(LogLevel::Info, LogFormat::Json, file.map(Path::new)).destination
    }

    /// Use case: we start mosaicod without caring where the logs end, or a log
    /// interceptor reads the standard output.
    #[test]
    fn logs_go_to_stdout_by_default() {
        assert_eq!(destination(None), Destination::Stdout);
    }

    /// Use case: the company assigns a destination for the logs, so they go only there.
    #[test]
    fn logs_go_only_to_the_assigned_file() {
        assert_eq!(
            destination(Some("/var/log/mosaicod.log")),
            Destination::File("/var/log/mosaicod.log".into())
        );
    }
}
