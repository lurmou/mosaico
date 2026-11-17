//! What this crate provides without the `otel` feature: the same names as with it, doing
//! nothing, so the callers need no `cfg` of their own.

use mosaicod_core::types::LogTelemetry;

/// The setup never fails without the `otel` feature, so this error is never built. It is
/// a plain type rather than an uninhabited one, so the callers can handle it as with the
/// feature.
#[derive(Debug)]
pub struct Error(());

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("telemetry is not compiled in")
    }
}

impl std::error::Error for Error {}

/// Passes every call through, since there is nothing to measure.
pub type RpcLayer = tower::layer::util::Identity;

/// Telemetry that is always disabled.
#[derive(Debug, Default)]
pub struct Telemetry;

impl Telemetry {
    pub fn disabled() -> Self {
        Self
    }

    /// Returns a disabled instance, whatever the environment says.
    pub fn from_env(_service_version: &'static str, _commit: &'static str) -> Result<Self, Error> {
        Ok(Self)
    }

    /// Adds nothing to the logger.
    pub fn log_telemetry(&self) -> LogTelemetry {
        LogTelemetry::default()
    }
}
