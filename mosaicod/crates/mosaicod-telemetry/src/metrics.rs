//! The metrics of mosaicod, as a typed API for every crate that records one.
//!
//! This module owns the name, the unit and the attributes of every metric, so the crates
//! that record them only call a function. It is always compiled: with the `otel` feature
//! the functions record into OpenTelemetry instruments, and without it they are empty and
//! [`Timer`] reads no clock, so a build without telemetry pays nothing for them.
//!
//! The instruments are created on first use, after [`Telemetry`](crate::Telemetry) has
//! installed the meter provider. Until telemetry is enabled at runtime, they record into
//! the no-op provider of OpenTelemetry.

/// Method of a Flight data stream, which also sets its direction.
#[derive(Clone, Copy, Debug)]
pub enum FlightMethod {
    /// A stream received from the client.
    DoPut,
    /// A stream sent to the client.
    DoGet,
}

/// How a Flight data stream ended, when it reached its end.
#[derive(Clone, Copy, Debug)]
pub enum StreamOutcome {
    Ok,
    Error,
}

/// Why `AuthLayer` rejected a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthRejection {
    /// The call carries no API key.
    Missing,
    /// The API key is not a valid token.
    Malformed,
    /// No API key is registered under the fingerprint of the token.
    Unknown,
    /// The fingerprint is registered, but the rest of the token does not match it.
    PayloadMismatch,
    /// The API key has expired.
    Expired,
    /// The API key could not be checked, for example because the database failed.
    Error,
}

/// Why a hook event or a hook delivery failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HookFailure {
    /// The queue of events was full, so the event was dropped.
    QueueFull,
    /// The hooks could not be loaded from the database, so the event was dropped.
    LoadHooks,
    /// The event could not be serialized, so it was dropped.
    Serialize,
    /// The last attempt of a delivery got no response.
    Transport,
    /// The last attempt of a delivery got an error status.
    Status,
}

/// A dependency that the dependency check probes.
#[derive(Clone, Copy, Debug)]
pub enum Dependency {
    Database,
    ObjectStore,
}

/// Measures the duration of an operation. Without the `otel` feature it is empty and
/// reads no clock.
#[derive(Clone, Copy, Debug)]
pub struct Timer {
    #[cfg(feature = "otel")]
    start: std::time::Instant,
}

impl Timer {
    #[inline]
    pub fn start() -> Self {
        Self {
            #[cfg(feature = "otel")]
            start: std::time::Instant::now(),
        }
    }
}

/// Records one request to the object store: `operation` is the method of the store, such
/// as `get`, and `error_type` a fixed name of the error of a failed request.
#[inline]
pub fn store_request(operation: &'static str, timer: Timer, error_type: Option<&'static str>) {
    #[cfg(feature = "otel")]
    imp::store_request(operation, timer, error_type);
    #[cfg(not(feature = "otel"))]
    let _ = (operation, timer, error_type);
}

/// Counts one Flight message of a data stream, with its size in bytes.
#[inline]
pub fn flight_message(method: FlightMethod, bytes: usize) {
    #[cfg(feature = "otel")]
    imp::flight_message(method, bytes);
    #[cfg(not(feature = "otel"))]
    let _ = (method, bytes);
}

/// Counts one record batch of a data stream.
#[inline]
pub fn flight_batch(method: FlightMethod) {
    #[cfg(feature = "otel")]
    imp::flight_batch(method);
    #[cfg(not(feature = "otel"))]
    let _ = method;
}

/// Times one Flight data stream. If it is dropped before [`FlightStream::finish`], the
/// stream counts as `cancelled`, since the client went away before its end.
#[derive(Debug)]
pub struct FlightStream {
    #[cfg(feature = "otel")]
    method: FlightMethod,
    #[cfg(feature = "otel")]
    timer: Timer,
    #[cfg(feature = "otel")]
    finished: bool,
}

impl FlightStream {
    #[inline]
    pub fn start(method: FlightMethod) -> Self {
        #[cfg(not(feature = "otel"))]
        let _ = method;

        Self {
            #[cfg(feature = "otel")]
            method,
            #[cfg(feature = "otel")]
            timer: Timer::start(),
            #[cfg(feature = "otel")]
            finished: false,
        }
    }

    #[inline]
    pub fn finish(mut self, outcome: StreamOutcome) {
        #[cfg(feature = "otel")]
        {
            self.finished = true;
            imp::flight_stream(self.method, self.timer, outcome.as_str());
        }
        #[cfg(not(feature = "otel"))]
        let _ = (&mut self, outcome);
    }
}

#[cfg(feature = "otel")]
impl Drop for FlightStream {
    fn drop(&mut self) {
        if !self.finished {
            imp::flight_stream(self.method, self.timer, "cancelled");
        }
    }
}

/// Counts one call rejected by `AuthLayer`.
#[inline]
pub fn auth_rejection(reason: AuthRejection) {
    #[cfg(feature = "otel")]
    imp::auth_rejection(reason);
    #[cfg(not(feature = "otel"))]
    let _ = reason;
}

/// Counts one hook event or delivery that failed.
#[inline]
pub fn hook_failure(reason: HookFailure) {
    #[cfg(feature = "otel")]
    imp::hook_failure(reason);
    #[cfg(not(feature = "otel"))]
    let _ = reason;
}

/// Registers the gauges of the connection pool of the database. `size` and `idle` read the
/// connections that the pool holds at each export, and `max` is its limit.
pub fn register_pool(
    size: impl Fn() -> u32 + Send + Sync + 'static,
    idle: impl Fn() -> usize + Send + Sync + 'static,
    max: u32,
) {
    #[cfg(feature = "otel")]
    imp::register_pool(size, idle, max);
    #[cfg(not(feature = "otel"))]
    let _ = (size, idle, max);
}

/// Publishes the `instance_id` under which the process registered itself, the one that
/// `mosaicod ps` lists, as the `mosaicod.instance.info` gauge. Its attribute links the
/// telemetry of a pod to its row of `mosaicod ps`.
pub fn instance_registered(instance_id: i32) {
    #[cfg(feature = "otel")]
    imp::instance_registered(instance_id);
    #[cfg(not(feature = "otel"))]
    let _ = instance_id;
}

/// Publishes the result of the last check of `dependency`.
#[inline]
pub fn dependency_up(dependency: Dependency, up: bool) {
    #[cfg(feature = "otel")]
    imp::dependency_up(dependency, up);
    #[cfg(not(feature = "otel"))]
    let _ = (dependency, up);
}

#[cfg(feature = "otel")]
impl FlightMethod {
    fn name(self) -> &'static str {
        match self {
            Self::DoPut => "DoPut",
            Self::DoGet => "DoGet",
        }
    }

    fn direction(self) -> &'static str {
        match self {
            Self::DoPut => "in",
            Self::DoGet => "out",
        }
    }
}

#[cfg(feature = "otel")]
impl StreamOutcome {
    fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Error => "error",
        }
    }
}

#[cfg(feature = "otel")]
impl AuthRejection {
    fn as_str(self) -> &'static str {
        match self {
            Self::Missing => "missing",
            Self::Malformed => "malformed",
            Self::Unknown => "unknown",
            Self::PayloadMismatch => "payload_mismatch",
            Self::Expired => "expired",
            Self::Error => "error",
        }
    }
}

#[cfg(feature = "otel")]
impl HookFailure {
    fn as_str(self) -> &'static str {
        match self {
            Self::QueueFull => "queue_full",
            Self::LoadHooks => "load_hooks",
            Self::Serialize => "serialize",
            Self::Transport => "transport",
            Self::Status => "status",
        }
    }
}

#[cfg(feature = "otel")]
impl Dependency {
    fn as_str(self) -> &'static str {
        match self {
            Self::Database => "database",
            Self::ObjectStore => "object_store",
        }
    }
}

#[cfg(feature = "otel")]
pub(crate) mod imp {
    use std::sync::{
        LazyLock,
        atomic::{AtomicI64, Ordering},
    };

    use opentelemetry::{
        KeyValue, global,
        metrics::{Counter, Histogram, ObservableGauge},
    };

    use super::{AuthRejection, Dependency, FlightMethod, HookFailure, Timer};
    use crate::{DURATION_BOUNDARIES_SECONDS, METER_NAME};

    /// Value of the `db.client.connection.pool.name` attribute. mosaicod has one pool.
    pub(crate) const POOL_NAME: &str = "mosaicod";

    /// Value of a dependency gauge before its first check, which reports nothing.
    const UNKNOWN: i64 = -1;

    static INSTRUMENTS: LazyLock<Instruments> = LazyLock::new(Instruments::new);

    struct Instruments {
        store_duration: Histogram<f64>,
        flight_bytes: Counter<u64>,
        flight_batches: Counter<u64>,
        flight_duration: Histogram<f64>,
        auth_rejections: Counter<u64>,
        hook_failures: Counter<u64>,
        dependencies: [AtomicI64; 2],
        _dependency_up: ObservableGauge<i64>,
    }

    impl Instruments {
        fn new() -> Self {
            let meter = global::meter(METER_NAME);

            Self {
                store_duration: meter
                    .f64_histogram("mosaicod.store.request.duration")
                    .with_description(
                        "Duration of the object store requests, until the response, or \
                         until the end of the stream for listings and deletions.",
                    )
                    .with_unit("s")
                    .with_boundaries(DURATION_BOUNDARIES_SECONDS.to_vec())
                    .build(),
                flight_bytes: meter
                    .u64_counter("mosaicod.flight.bytes")
                    .with_description("Bytes of the Flight messages of the data streams.")
                    .with_unit("By")
                    .build(),
                flight_batches: meter
                    .u64_counter("mosaicod.flight.record_batches")
                    .with_description("Record batches of the data streams.")
                    .with_unit("{batch}")
                    .build(),
                flight_duration: meter
                    .f64_histogram("mosaicod.flight.stream.duration")
                    .with_description("Duration of the data streams, until their last message.")
                    .with_unit("s")
                    .with_boundaries(DURATION_BOUNDARIES_SECONDS.to_vec())
                    .build(),
                auth_rejections: meter
                    .u64_counter("mosaicod.auth.rejections")
                    .with_description("Calls rejected because of their API key, by reason.")
                    .with_unit("{call}")
                    .build(),
                hook_failures: meter
                    .u64_counter("mosaicod.hook.failures")
                    .with_description("Hook events or deliveries that failed, by reason.")
                    .with_unit("{failure}")
                    .build(),
                dependencies: [AtomicI64::new(UNKNOWN), AtomicI64::new(UNKNOWN)],
                _dependency_up: meter
                    .i64_observable_gauge("mosaicod.dependency.up")
                    .with_description("Whether a dependency answers: 1 if it does, 0 otherwise.")
                    .with_callback(|observer| {
                        for dependency in [Dependency::Database, Dependency::ObjectStore] {
                            let value = INSTRUMENTS.dependencies[dependency as usize]
                                .load(Ordering::Relaxed);
                            if value != UNKNOWN {
                                observer.observe(
                                    value,
                                    &[KeyValue::new("dependency", dependency.as_str())],
                                );
                            }
                        }
                    })
                    .build(),
            }
        }
    }

    fn seconds(timer: Timer) -> f64 {
        timer.start.elapsed().as_secs_f64()
    }

    pub(super) fn store_request(
        operation: &'static str,
        timer: Timer,
        error_type: Option<&'static str>,
    ) {
        let operation = KeyValue::new("operation", operation);
        let elapsed = seconds(timer);
        match error_type {
            Some(error_type) => INSTRUMENTS.store_duration.record(
                elapsed,
                &[operation, KeyValue::new("error.type", error_type)],
            ),
            None => INSTRUMENTS.store_duration.record(elapsed, &[operation]),
        }
    }

    fn flight_attributes(method: FlightMethod) -> [KeyValue; 2] {
        [
            KeyValue::new("rpc.method", method.name()),
            KeyValue::new("direction", method.direction()),
        ]
    }

    pub(super) fn flight_message(method: FlightMethod, bytes: usize) {
        INSTRUMENTS.flight_bytes.add(
            u64::try_from(bytes).unwrap_or(u64::MAX),
            &flight_attributes(method),
        );
    }

    pub(super) fn flight_batch(method: FlightMethod) {
        INSTRUMENTS
            .flight_batches
            .add(1, &flight_attributes(method));
    }

    pub(super) fn flight_stream(method: FlightMethod, timer: Timer, outcome: &'static str) {
        INSTRUMENTS.flight_duration.record(
            seconds(timer),
            &[
                KeyValue::new("rpc.method", method.name()),
                KeyValue::new("outcome", outcome),
            ],
        );
    }

    pub(super) fn auth_rejection(reason: AuthRejection) {
        INSTRUMENTS
            .auth_rejections
            .add(1, &[KeyValue::new("reason", reason.as_str())]);
    }

    pub(super) fn hook_failure(reason: HookFailure) {
        INSTRUMENTS
            .hook_failures
            .add(1, &[KeyValue::new("reason", reason.as_str())]);
    }

    pub(super) fn dependency_up(dependency: Dependency, up: bool) {
        INSTRUMENTS.dependencies[dependency as usize].store(i64::from(up), Ordering::Relaxed);
    }

    pub(super) fn instance_registered(instance_id: i32) {
        let attributes = [KeyValue::new(
            "mosaicod.instance_id",
            i64::from(instance_id),
        )];

        global::meter(METER_NAME)
            .u64_observable_gauge("mosaicod.instance.info")
            .with_description("Identifier of the process in `mosaicod ps`, always 1.")
            .with_callback(move |observer| observer.observe(1, &attributes))
            .build();
    }

    pub(super) fn register_pool(
        size: impl Fn() -> u32 + Send + Sync + 'static,
        idle: impl Fn() -> usize + Send + Sync + 'static,
        max: u32,
    ) {
        let meter = global::meter(METER_NAME);
        let pool_name = KeyValue::new("db.client.connection.pool.name", POOL_NAME);

        let name = pool_name.clone();
        meter
            .i64_observable_up_down_counter("db.client.connection.count")
            .with_description("Connections of the pool, by state.")
            .with_unit("{connection}")
            .with_callback(move |observer| {
                let size = i64::from(size());
                let idle = i64::try_from(idle()).unwrap_or(i64::MAX);
                for (value, state) in [(idle, "idle"), ((size - idle).max(0), "used")] {
                    observer.observe(
                        value,
                        &[
                            name.clone(),
                            KeyValue::new("db.client.connection.state", state),
                        ],
                    );
                }
            })
            .build();

        let max = i64::from(max);
        meter
            .i64_observable_up_down_counter("db.client.connection.max")
            .with_description("Maximum number of connections of the pool.")
            .with_unit("{connection}")
            .with_callback(move |observer| {
                observer.observe(max, std::slice::from_ref(&pool_name));
            })
            .build();
    }
}

#[cfg(all(test, feature = "otel"))]
mod tests {
    use opentelemetry_sdk::metrics::{
        InMemoryMetricExporter, SdkMeterProvider,
        data::{AggregatedMetrics, MetricData},
    };

    use super::*;

    /// Every metric of the API, recorded once against an in-memory provider. A single test,
    /// since the instruments bind to the global provider on first use.
    #[test]
    fn every_metric_is_recorded() {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        opentelemetry::global::set_meter_provider(provider.clone());

        store_request("get", Timer::start(), None);
        store_request("get", Timer::start(), Some("not_found"));
        flight_message(FlightMethod::DoPut, 100);
        flight_batch(FlightMethod::DoGet);
        FlightStream::start(FlightMethod::DoGet).finish(StreamOutcome::Ok);
        drop(FlightStream::start(FlightMethod::DoPut));
        auth_rejection(AuthRejection::Expired);
        hook_failure(HookFailure::QueueFull);
        dependency_up(Dependency::Database, true);
        register_pool(|| 4, || 3, 10);
        instance_registered(42);

        provider.force_flush().unwrap();

        let mut points = Vec::new();
        for rm in exporter.get_finished_metrics().unwrap() {
            for sm in rm.scope_metrics() {
                for metric in sm.metrics() {
                    let name = metric.name().to_owned();
                    let mut push = |attributes: Vec<String>, value: String| {
                        let mut attributes = attributes;
                        attributes.sort();
                        points.push(format!("{name} {} = {value}", attributes.join(",")));
                    };
                    let attrs = |it: &mut dyn Iterator<Item = &KeyValueRef>| {
                        it.map(|kv| format!("{}={}", kv.key, kv.value)).collect()
                    };
                    match metric.data() {
                        AggregatedMetrics::F64(MetricData::Histogram(h)) => {
                            for dp in h.data_points() {
                                push(attrs(&mut dp.attributes()), format!("#{}", dp.count()));
                            }
                        }
                        AggregatedMetrics::U64(MetricData::Sum(s)) => {
                            for dp in s.data_points() {
                                push(attrs(&mut dp.attributes()), dp.value().to_string());
                            }
                        }
                        AggregatedMetrics::I64(MetricData::Sum(s)) => {
                            for dp in s.data_points() {
                                push(attrs(&mut dp.attributes()), dp.value().to_string());
                            }
                        }
                        AggregatedMetrics::U64(MetricData::Gauge(g)) => {
                            for dp in g.data_points() {
                                push(attrs(&mut dp.attributes()), dp.value().to_string());
                            }
                        }
                        AggregatedMetrics::I64(MetricData::Gauge(g)) => {
                            for dp in g.data_points() {
                                push(attrs(&mut dp.attributes()), dp.value().to_string());
                            }
                        }
                        _ => panic!("unexpected data for {name}"),
                    }
                }
            }
        }
        points.sort();

        assert_eq!(
            points,
            [
                "db.client.connection.count db.client.connection.pool.name=mosaicod,db.client.connection.state=idle = 3",
                "db.client.connection.count db.client.connection.pool.name=mosaicod,db.client.connection.state=used = 1",
                "db.client.connection.max db.client.connection.pool.name=mosaicod = 10",
                "mosaicod.auth.rejections reason=expired = 1",
                "mosaicod.dependency.up dependency=database = 1",
                "mosaicod.flight.bytes direction=in,rpc.method=DoPut = 100",
                "mosaicod.flight.record_batches direction=out,rpc.method=DoGet = 1",
                "mosaicod.flight.stream.duration outcome=cancelled,rpc.method=DoPut = #1",
                "mosaicod.flight.stream.duration outcome=ok,rpc.method=DoGet = #1",
                "mosaicod.hook.failures reason=queue_full = 1",
                "mosaicod.instance.info mosaicod.instance_id=42 = 1",
                "mosaicod.store.request.duration error.type=not_found,operation=get = #1",
                "mosaicod.store.request.duration operation=get = #1",
            ]
        );
    }

    type KeyValueRef = opentelemetry::KeyValue;
}
