//! OpenTelemetry support for `mosaicod`.
//!
//! Every crate of mosaicod that records a metric depends on this one and calls the typed
//! API of [`metrics`]. The OpenTelemetry crates sit behind the `otel` feature: without it,
//! [`metrics`] compiles to empty functions, [`Telemetry`] never exports anything, and
//! [`RpcLayer`] passes every call through, so nothing else needs a feature of its own.
//!
//! With the `otel` feature, the crate exports metrics and traces over OTLP (HTTP/protobuf)
//! to an OpenTelemetry Collector. By default logs are not exported here: they go to stdout
//! and are collected by the platform (e.g. the Collector `filelog` receiver on Kubernetes).
//! With `OTEL_LOGS_EXPORTER=otlp` they are also exported over OTLP, next to metrics and
//! traces, and the Collector should then stop reading them from stdout. It provides:
//!
//! * [`Telemetry`], which sets up the meter, tracer and logger providers from the standard
//!   `OTEL_*` environment variables, installs them globally and flushes them on shutdown.
//!   Telemetry is disabled when no OTLP endpoint is configured, so `mosaicod` behaves as
//!   before unless explicitly opted in.
//! * [`RpcLayer`], a tower layer that records a duration histogram and an in-flight counter
//!   for every gRPC call and opens a server span for it.

pub mod metrics;

#[cfg(feature = "otel")]
mod pool;
#[cfg(feature = "otel")]
mod provider;
#[cfg(feature = "otel")]
mod rpc;
#[cfg(feature = "otel")]
mod spawn;

#[cfg(feature = "otel")]
pub use provider::{Error, Telemetry};
#[cfg(feature = "otel")]
pub use rpc::{RpcBody, RpcLayer, RpcResponseFuture, RpcService};

#[cfg(not(feature = "otel"))]
mod disabled;
#[cfg(not(feature = "otel"))]
pub use disabled::{Error, RpcLayer, Telemetry};

/// Whether this build can export telemetry, which needs the `otel` feature.
pub const COMPILED: bool = cfg!(feature = "otel");

/// Name of the meter and of the tracer of mosaicod, which every metric shares.
#[cfg(feature = "otel")]
const METER_NAME: &str = "mosaicod";

/// Bucket boundaries, in seconds, of every duration histogram of mosaicod. They span from
/// a fast database query to a long upload, so calls, queries and store requests share them.
#[cfg(feature = "otel")]
const DURATION_BOUNDARIES_SECONDS: [f64; 15] = [
    0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0, 600.0,
];

/// Target of the spans created by [`RpcLayer`].
///
/// It intentionally does not start with `mosaico`, so the default log filter
/// (`mosaico=<level>`) does not print these spans as a prefix on every log line. They are
/// only consumed by the OpenTelemetry layer.
#[cfg(feature = "otel")]
const RPC_SPAN_TARGET: &str = "otel::rpc";

/// Target prefix of the client spans of the database (`otel::client::db`) and of the object
/// store (`otel::client::store`), which `mosaicod-db` and `mosaicod-store` create. Like
/// [`RPC_SPAN_TARGET`], it keeps them out of the log output.
#[cfg(feature = "otel")]
const CLIENT_SPAN_TARGET: &str = "otel::client";
