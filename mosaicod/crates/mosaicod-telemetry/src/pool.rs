//! Wait time of the connection pool of the database.
//!
//! `sqlx` measures how long each acquire of a pooled connection waited, and reports it in a
//! `tracing` event, which `mosaicod-db` turns on. [`PoolWaitLayer`] reads these events and
//! records them in the `db.client.connection.wait_time` histogram, so every acquire is
//! measured, whether it serves a single query or a transaction.

use opentelemetry::{
    KeyValue,
    metrics::{Histogram, Meter},
};
use tracing::{
    Event, Subscriber,
    field::{Field, Visit},
};
use tracing_subscriber::layer::{Context, Layer};

use crate::{DURATION_BOUNDARIES_SECONDS, metrics::imp::POOL_NAME};

/// Target of the acquire events of `sqlx`.
pub(crate) const ACQUIRE_TARGET: &str = "sqlx::pool::acquire";

/// Field of the acquire events with the wait in seconds. `sqlx` 0.8 spells it
/// `aquired_after_secs`, and 0.9 fixes it to `acquired_after_secs`.
const WAIT_FIELDS: [&str; 2] = ["acquired_after_secs", "aquired_after_secs"];

/// Records the wait of every connection acquire. See the [module documentation](self).
pub(crate) struct PoolWaitLayer {
    wait_time: Histogram<f64>,
    attributes: [KeyValue; 1],
}

impl PoolWaitLayer {
    pub(crate) fn new(meter: &Meter) -> Self {
        Self {
            wait_time: meter
                .f64_histogram("db.client.connection.wait_time")
                .with_description("Time spent waiting for a free connection of the pool.")
                .with_unit("s")
                .with_boundaries(DURATION_BOUNDARIES_SECONDS.to_vec())
                .build(),
            attributes: [KeyValue::new("db.client.connection.pool.name", POOL_NAME)],
        }
    }
}

impl<S: Subscriber> Layer<S> for PoolWaitLayer {
    fn on_event(&self, event: &Event<'_>, _ctx: Context<'_, S>) {
        if event.metadata().target() != ACQUIRE_TARGET {
            return;
        }

        let mut wait = WaitVisitor(None);
        event.record(&mut wait);
        if let Some(seconds) = wait.0 {
            self.wait_time.record(seconds, &self.attributes);
        }
    }
}

/// Reads the wait from the fields of an acquire event.
struct WaitVisitor(Option<f64>);

impl Visit for WaitVisitor {
    fn record_f64(&mut self, field: &Field, value: f64) {
        if WAIT_FIELDS.contains(&field.name()) {
            self.0 = Some(value);
        }
    }

    fn record_debug(&mut self, _field: &Field, _value: &dyn std::fmt::Debug) {}
}

#[cfg(test)]
mod tests {
    use opentelemetry::metrics::MeterProvider as _;
    use opentelemetry_sdk::metrics::{
        InMemoryMetricExporter, SdkMeterProvider,
        data::{AggregatedMetrics, MetricData},
    };
    use tracing_subscriber::prelude::*;

    use super::*;

    #[test]
    fn records_both_spellings_of_the_wait() {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        let layer = PoolWaitLayer::new(&provider.meter("test"));

        tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
            tracing::debug!(target: "sqlx::pool::acquire", aquired_after_secs = 0.25, "acquired");
            tracing::warn!(target: "sqlx::pool::acquire", acquired_after_secs = 3.0, "slow");
            tracing::debug!(target: "sqlx::query", aquired_after_secs = 9.0, "other target");
        });

        provider.force_flush().unwrap();
        let mut counts = Vec::new();
        for rm in exporter.get_finished_metrics().unwrap() {
            for sm in rm.scope_metrics() {
                for metric in sm.metrics() {
                    let AggregatedMetrics::F64(MetricData::Histogram(h)) = metric.data() else {
                        continue;
                    };
                    for dp in h.data_points() {
                        counts.push((metric.name().to_owned(), dp.count(), dp.sum()));
                    }
                }
            }
        }

        assert_eq!(
            counts,
            vec![("db.client.connection.wait_time".to_owned(), 2, 3.25)]
        );
    }
}
