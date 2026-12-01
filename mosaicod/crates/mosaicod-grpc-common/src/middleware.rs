use std::{
    pin::Pin,
    task::{Context, Poll},
};

use mosaicod_core::{self as core, error::BoxPublicError, types};
use mosaicod_facade::{self as facade, auth::TokenError};
use tower::{Layer, Service};
use tracing::{Instrument, Span, field, info_span, warn};

use crate::error::{PublicErrorGrpcExt, Result};

// Skeleton from: https://github.com/hyperium/tonic/blob/master/examples/src/tower/server.rs

const MOSAICO_API_KEY_TOKEN: &str = "mosaico-api-key-token";

/// Context used to pass auth data.
#[derive(Clone)]
pub struct AuthContext {
    permissions: types::auth::Permissions,
}

impl AuthContext {
    pub fn permissions(&self) -> &types::auth::Permissions {
        &self.permissions
    }
}

#[derive(Clone)]
pub struct AuthLayer {
    context: facade::Context,

    /// If permissions passthrough is enabled no auth check is performed
    /// and a fake permission token with all permission is
    /// generated for every request.
    permissions_passthrough: Option<types::auth::Permissions>,
}

impl AuthLayer {
    pub fn new(context: facade::Context) -> Self {
        Self {
            context,
            permissions_passthrough: None,
        }
    }

    /// Enable auth passthrough. No internal check is
    /// performed to validate api keys and a fake permissions
    /// are generated to perform every action.
    pub fn with_permission_passthrough(mut self, permissions: types::auth::Permissions) -> Self {
        self.permissions_passthrough = Some(permissions);
        self
    }
}

impl<S> Layer<S> for AuthLayer {
    type Service = AuthMiddleware<S>;

    fn layer(&self, service: S) -> Self::Service {
        AuthMiddleware {
            inner: service,
            context: self.context.clone(),
            permissions_passthrough: self.permissions_passthrough,
        }
    }
}

#[derive(Clone)]
pub struct AuthMiddleware<S> {
    inner: S,
    context: facade::Context,
    permissions_passthrough: Option<types::auth::Permissions>,
}

type BoxFuture<'a, T> = Pin<Box<dyn std::future::Future<Output = T> + Send + 'a>>;

impl<S, ReqBody, ResBody> Service<http::Request<ReqBody>> for AuthMiddleware<S>
where
    S: Service<http::Request<ReqBody>, Response = http::Response<ResBody>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    ReqBody: Send + 'static,
    ResBody: Default,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = BoxFuture<'static, std::result::Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<std::result::Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut req: http::Request<ReqBody>) -> Self::Future {
        // See: https://docs.rs/tower/latest/tower/trait.Service.html#be-careful-when-cloning-inner-services
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);

        let token = req
            .headers()
            .get(MOSAICO_API_KEY_TOKEN)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        let context = self.context.clone();
        let permissions_passthrough = self.permissions_passthrough;

        let span = request_span(req.uri().path());

        Box::pin(
            async move {
                let auth_ctx_result = match permissions_passthrough {
                    // Inject permissions to bypass api key management
                    Some(permissions) => Ok(AuthContext { permissions }),
                    None => authenticate(&context, &token).await,
                };

                let response = match auth_ctx_result {
                    Ok(auth_ctx) => {
                        req.extensions_mut().insert(auth_ctx);
                        inner.call(req).await
                    }
                    Err(err) => {
                        // Here we are calling .to_status() and not .log_to_status()
                        // in order to avoid logging every unauthenticated request. The
                        // audit log below still records it.
                        Ok(err.to_status().into_http())
                    }
                };

                audit_response(&response);
                response
            }
            .instrument(span),
        )
    }
}

/// The span of a request to the gRPC `method`.
///
/// Every log written while serving the request, the audit log included, carries the
/// fields of this span. [`authenticate`] fills `key`, and the handlers fill `resource`
/// and `action`.
fn request_span(method: &str) -> Span {
    info_span!(
        "request",
        method,
        key = field::Empty,
        resource = field::Empty,
        action = field::Empty,
    )
}

/// Checks the API key in `token` and returns the permissions it grants.
async fn authenticate(context: &facade::Context, token: &str) -> Result<AuthContext> {
    if token.is_empty() {
        Err(core::Error::missing_api_key())?
    }

    // Rejects malformed tokens before any DB request.
    let token: types::auth::Token = token.parse()?;

    // The fingerprint is public, so the logs can carry it.
    Span::current().record("key", token.fingerprint());

    // Both rejections get the same error, so a client cannot probe which
    // fingerprints are registered.
    let api_key_does_not_exist = || -> BoxPublicError {
        core::Error::unauthorized("API key does not exist.".to_string()).into()
    };
    let handle = facade::auth::Handle::try_from_token(context, &token)
        .await
        .map_err(|e| match e {
            TokenError::UnknownFingerprint => api_key_does_not_exist(),
            TokenError::PayloadMismatch => {
                // Legitimate clients practically never get here: typos fail
                // parsing and revoked keys are unknown fingerprints. The
                // fingerprint is public, so logging it is safe.
                warn!(
                    fingerprint = token.fingerprint(),
                    "API key rejected: payload does not match the key registered under this fingerprint"
                );
                api_key_does_not_exist()
            }
            TokenError::Other(e) => e,
        })?;

    if handle.api_key().is_expired() {
        Err(core::Error::unauthorized("API key is expired.".to_string()))?;
    }

    Ok(AuthContext {
        permissions: handle.api_key().permission,
    })
}

/// Writes the audit log of a request, with the gRPC status of its response.
///
/// A streamed response, like the data of `do_get`, sends its final status after the
/// data. So for a stream we only know that the request was accepted, and an error in
/// the middle of the stream goes to the other logs.
fn audit_response<B, E>(response: &std::result::Result<http::Response<B>, E>) {
    let Ok(response) = response else {
        mosaicod_logging::audit!("request failed before a response");
        return;
    };

    match tonic::Status::from_header_map(response.headers()) {
        Some(status) if status.code() != tonic::Code::Ok => mosaicod_logging::audit!(
            status = status.code() as i32,
            error = status.message(),
            "request refused"
        ),
        _ => mosaicod_logging::audit!(status = tonic::Code::Ok as i32, "request served"),
    }
}

/// Records the resource of the current request, like a sequence or a topic, in its
/// audit log.
pub fn record_resource(locator: &dyn std::fmt::Display) {
    Span::current().record("resource", tracing::field::display(locator));
}

/// Records the Flight action of the current request in its audit log.
pub fn record_action(action: &dyn std::fmt::Display) {
    Span::current().record("action", tracing::field::display(action));
}

pub fn auth_context<T>(req: &tonic::Request<T>) -> Result<AuthContext> {
    req.extensions()
        .get::<AuthContext>()
        .cloned()
        .ok_or_else(|| core::Error::unauthenticated().into())
}

#[cfg(test)]
mod tests {
    use std::io;
    use std::sync::{Arc, Mutex};

    use tracing_subscriber::fmt::MakeWriter;

    use super::*;

    /// Keeps the logs in memory, so the tests can read them.
    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Captured {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for Captured {
        type Writer = Self;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    /// Runs `serve` like a request to `method`, and returns its audit logs.
    fn audit_logs(method: &str, serve: impl FnOnce()) -> Vec<serde_json::Value> {
        let captured = Captured::default();
        let subscriber = tracing_subscriber::fmt()
            .json()
            .with_writer(captured.clone())
            .finish();

        tracing::subscriber::with_default(subscriber, || {
            let _request = request_span(method).entered();
            serve();
        });

        let text = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        text.lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .filter(|line| line["target"] == mosaicod_logging::AUDIT_TARGET)
            .collect()
    }

    fn response(status: Option<tonic::Status>) -> std::result::Result<http::Response<()>, ()> {
        Ok(match status {
            Some(status) => status.into_http(),
            None => http::Response::new(()),
        })
    }

    /// Use case: the sysadmin counts the sequences that each API key downloads.
    #[test]
    fn a_served_request_records_who_did_what() {
        let logs = audit_logs("/arrow.flight.protocol.FlightService/DoGet", || {
            Span::current().record("key", "fp_1234");
            record_resource(&"run_42/camera");
            audit_response(&response(None));
        });

        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0]["fields"]["message"], "request served");
        assert_eq!(logs[0]["fields"]["status"], 0);
        let span = &logs[0]["span"];
        assert_eq!(span["method"], "/arrow.flight.protocol.FlightService/DoGet");
        assert_eq!(span["key"], "fp_1234");
        assert_eq!(span["resource"], "run_42/camera");
    }

    /// Use case: the sysadmin spots a key that tries to delete without the permission.
    #[test]
    fn a_refused_request_records_the_status_and_the_reason() {
        let logs = audit_logs("/arrow.flight.protocol.FlightService/DoAction", || {
            record_action(&"SequenceDelete");
            record_resource(&"run_42");
            let refused = tonic::Status::permission_denied("not enough permissions");
            audit_response(&response(Some(refused)));
        });

        assert_eq!(logs.len(), 1);
        assert_eq!(logs[0]["fields"]["message"], "request refused");
        assert_eq!(
            logs[0]["fields"]["status"],
            tonic::Code::PermissionDenied as i32
        );
        assert_eq!(logs[0]["fields"]["error"], "not enough permissions");
        assert_eq!(logs[0]["span"]["action"], "SequenceDelete");
        assert_eq!(logs[0]["span"]["resource"], "run_42");
    }

    /// A request without a response, like a broken connection, still leaves a trace.
    #[test]
    fn a_failed_request_is_recorded() {
        let logs = audit_logs("/arrow.flight.protocol.FlightService/DoPut", || {
            audit_response::<(), ()>(&Err(()));
        });

        assert_eq!(logs.len(), 1);
        assert_eq!(
            logs[0]["fields"]["message"],
            "request failed before a response"
        );
    }
}
