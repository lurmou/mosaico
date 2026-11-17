//! The gRPC health service, which the probes of Kubernetes call.
//!
//! It reports two statuses. The default one, the empty service name, answers the liveness
//! probe and stays `SERVING` while the process runs, even during the drain, so the probe
//! never restarts a replica that is shutting down. [`READY_SERVICE`] answers the readiness
//! probe: it is `NOT_SERVING` until the database and the object store are reachable and the
//! migrations have run, and again from the start of the drain.

use tonic_health::{
    ServingStatus,
    pb::health_server::HealthServer,
    server::{HealthReporter, HealthService},
};

/// Name of the status that answers the readiness probe, which selects it with the
/// `service` field of its `grpc:` probe.
pub const READY_SERVICE: &str = "mosaicod.ready";

/// Handle to the statuses of the health service.
#[derive(Clone, Debug)]
pub struct Health {
    reporter: HealthReporter,
}

impl Health {
    /// Creates the statuses. The default one starts `SERVING`. [`READY_SERVICE`] is
    /// unknown until [`Health::set_ready`] sets it, which the readiness probe treats as not
    /// ready.
    pub fn new() -> Self {
        Self {
            reporter: HealthReporter::new(),
        }
    }

    /// Returns a gRPC service that answers with these statuses. Every service returned
    /// shares them.
    pub fn service(&self) -> HealthServer<HealthService> {
        HealthServer::new(HealthService::from_health_reporter(self.reporter.clone()))
    }

    /// Sets whether the replica is ready for traffic.
    pub async fn set_ready(&self, ready: bool) {
        let status = if ready {
            ServingStatus::Serving
        } else {
            ServingStatus::NotServing
        };
        self.reporter
            .set_service_status(READY_SERVICE, status)
            .await;
    }
}
