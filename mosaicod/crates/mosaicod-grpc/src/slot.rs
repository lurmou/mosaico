//! The Flight service, which answers `UNAVAILABLE` until mosaicod is ready.
//!
//! The server starts before mosaicod connects to the database and the object store, so the
//! health service can answer the probes during the startup. The Flight service needs both,
//! so the server holds a [`FlightSlot`] instead, which [`FlightSlot::fill`] completes once
//! they are reachable.

use std::{
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::{Arc, OnceLock},
    task::{Context, Poll},
};

use arrow_flight::flight_service_server::FlightServiceServer;
use mosaicod_grpc_common::middleware::AuthMiddleware;
use mosaicod_grpc_flight as grpc_flight;
use tonic::{Status, body::Body, server::NamedService};
use tower::Service;

/// The complete Flight service: the API key check, then the Flight methods.
pub(crate) type FlightService = AuthMiddleware<FlightServiceServer<grpc_flight::Service>>;

type ResponseFuture =
    Pin<Box<dyn Future<Output = Result<http::Response<Body>, Infallible>> + Send + 'static>>;

/// Holds the Flight service once mosaicod is ready, and answers `UNAVAILABLE` before.
#[derive(Clone, Default)]
pub(crate) struct FlightSlot(Arc<OnceLock<FlightService>>);

impl FlightSlot {
    /// Puts the Flight service in the slot. Only the first call has an effect.
    pub(crate) fn fill(&self, service: FlightService) {
        let _ = self.0.set(service);
    }
}

impl NamedService for FlightSlot {
    const NAME: &'static str = <FlightServiceServer<grpc_flight::Service> as NamedService>::NAME;
}

impl Service<http::Request<Body>> for FlightSlot {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = ResponseFuture;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, req: http::Request<Body>) -> Self::Future {
        match self.0.get() {
            Some(service) => {
                let mut service = service.clone();
                Box::pin(async move {
                    std::future::poll_fn(|cx| {
                        <FlightService as Service<http::Request<Body>>>::poll_ready(
                            &mut service,
                            cx,
                        )
                    })
                    .await?;
                    service.call(req).await
                })
            }
            None => Box::pin(async {
                Ok(Status::unavailable("mosaicod is starting, retry later").into_http())
            }),
        }
    }
}
