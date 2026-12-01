//! The logs of mosaicod, the ones a sysadmin reads and filters in tools like Loki or
//! CloudWatch.
//!
//! Every log comes from the [`tracing`] crate. Where the logs go depends on the
//! configuration (see [`LoggerConfig::new`]):
//!
//! - when the configuration assigns a destination, the logs go only there, for example
//!   to a file that a log agent sends to the aggregator of the company
//! - otherwise the logs go to the standard output, where the user reads them or a log
//!   interceptor forwards them somewhere else
//!
//! A log file also covers companies that must keep the logs for legal compliance: we
//! only add logs at its end and never remove what it already holds.
//!
//! The logs help the sysadmin spot malicious accesses too. For example, a user that
//! downloads every sequence of a large instance might be dumping the database. So the
//! logs carry fields, like the user or the status code, that the aggregator can filter:
//!
//! ```
//! use mosaicod_logging::{LogFormat, LogLevel, Logger, LoggerConfig};
//!
//! // Without a file, the logs go to the standard output.
//! let cfg = LoggerConfig::new(LogLevel::Info, LogFormat::Json, None, None);
//! Logger::new(&cfg).unwrap().install().unwrap();
//!
//! tracing::info!(user = "alice", status = 200, "sequence downloaded");
//! ```
//!
//! The audit logs, written with [`audit!`], go to their own file instead (see
//! [`LoggerConfig::audit_file`]).

mod config;
mod level;
mod logger;

pub use config::*;
pub use level::*;
pub use logger::*;

/// The target of the audit logs, see [`audit!`].
pub const AUDIT_TARGET: &str = "mosaicod::audit";

/// Used by [`audit!`], so its callers don't need to depend on `tracing`.
#[doc(hidden)]
pub use tracing as __tracing;

/// Writes an audit log: who did what on which resource, and how it ended.
///
/// The audit logs go only to the audit file of the configuration (see
/// [`LoggerConfig::audit_file`]), always as JSON, so an aggregator can filter the fields
/// and spot malicious accesses. Without an audit file, we drop them.
///
/// It takes the same arguments as `tracing::info!`, and the log keeps the fields of the
/// spans it runs in, like the request:
///
/// ```
/// let user = "alice";
/// mosaicod_logging::audit!(user, sequence = "run_42", status = 200, "sequence downloaded");
/// ```
#[macro_export]
macro_rules! audit {
    ($($arg:tt)+) => {
        $crate::__tracing::info!(target: $crate::AUDIT_TARGET, $($arg)+)
    };
}

#[cfg(test)]
mod tests;
