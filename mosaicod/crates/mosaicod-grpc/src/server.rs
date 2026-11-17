use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use mosaicod_config::default;
use mosaicod_core::{error::PublicResult as Result, types, types::auth::Permissions};
use mosaicod_db as db;
use mosaicod_ext as ext;
use mosaicod_grpc_common as grpc_common;
use mosaicod_grpc_flight as grpc_flight;
use mosaicod_hook as hook;
use mosaicod_instance_registry::instance_heartbeat_loop;
use mosaicod_os::local_hostname;
use mosaicod_store as store;
use mosaicod_telemetry::metrics;
use tonic::transport::Server as TonicServer;
use tower::Layer as _;
use tracing::{debug, info, warn};

use crate::dependency::dependency_check_loop;
use crate::health::Health;
use crate::slot::{FlightService, FlightSlot};

/// Mosaico server.
/// Handles incoming requests and manages the database and store.
pub struct Server {
    /// Shutdown notifier used to signal server shutdown.
    pub shutdown: grpc_common::ShutdownNotifier,

    pub options: Options,

    /// Statuses of the gRPC health service.
    health: Health,
}

#[derive(Clone)]
pub struct TlsConfig {
    pub certificate_file: std::path::PathBuf,
    pub private_key_file: std::path::PathBuf,
}

#[derive(Clone)]
pub struct Options {
    pub host: IpAddr,

    /// Default port.
    pub port: u16,

    /// If this option is `Some` the server will try to enable TLS.
    tls: Option<TlsConfig>,

    /// If this option is true the server will require API keys for every operation.
    enable_api_key_management: bool,

    /// Enable gzip encoding in gRPC.
    gzip: bool,

    /// Port of a plain-text server with only the health service.
    health_port: Option<u16>,

    /// Age after which a connection is closed.
    max_connection_age: Option<Duration>,

    /// Time that the calls in progress get once a connection reaches its maximum age.
    max_connection_age_grace: Option<Duration>,

    /// Whether the dependency check runs, which only publishes a metric.
    dependency_check: bool,
}

impl Options {
    pub fn new(host: IpAddr, port: u16) -> Self {
        Self {
            host,
            port,
            tls: None,
            enable_api_key_management: false,
            gzip: false,
            health_port: None,
            max_connection_age: None,
            max_connection_age_grace: None,
            dependency_check: false,
        }
    }

    /// Enable TLS.
    pub fn tls(&mut self, tls: TlsConfig) {
        self.tls = Some(tls);
    }

    /// Enables gzip compression for both incoming and outgoing gRPC messages.
    pub fn gzip(&mut self, enable: bool) {
        self.gzip = enable;
    }

    /// Enable API key management.
    pub fn enable_api_key_management(&mut self) {
        self.enable_api_key_management = true;
    }

    /// Serves the health service alone, in plain text, on `port`, for the probes that
    /// cannot speak TLS. The main port serves it too, so without TLS the extra port only
    /// lets the probes use the same port whether TLS is enabled or not.
    pub fn health_port(&mut self, port: u16) {
        self.health_port = Some(port);
    }

    /// Closes every connection once it is `age` old, and gives its calls in progress up
    /// to `grace` to finish, or no limit without one.
    pub fn max_connection_age(&mut self, age: Duration, grace: Option<Duration>) {
        self.max_connection_age = Some(age);
        self.max_connection_age_grace = grace;
    }

    /// Runs the periodic check of the database and of the object store, which publishes
    /// the `mosaicod.dependency.up` metric. Enable it only when telemetry is on.
    pub fn dependency_check(&mut self, enable: bool) {
        self.dependency_check = enable;
    }
}

impl Server {
    /// Creates a new server.
    pub fn new(host: IpAddr, port: u16) -> Self {
        Self {
            options: Options::new(host, port),
            health: Health::new(),
            shutdown: grpc_common::ShutdownNotifier::default(),
        }
    }

    /// Returns the handle that drains the server on shutdown.
    pub fn drain(&self) -> Drain {
        Drain {
            health: self.health.clone(),
            shutdown: self.shutdown.clone(),
        }
    }

    /// Starts the server, connects to its dependencies, and waits for the server to stop.
    ///
    /// The server starts at once, before `connect` runs, so the health service answers
    /// the probes during the startup: the liveness status is `SERVING`, the readiness
    /// status `NOT_SERVING`, and the Flight methods answer `UNAVAILABLE`. `connect` returns
    /// the object store and the database once both are reachable. It retries the failures
    /// that may go away, and fails on the others, which stops the server with its error.
    ///
    /// Once connected, the process registers itself in the instance registry (see
    /// `mosaicod ps`), starts the heartbeat, serves the Flight methods and reports itself
    /// ready, then calls `on_start`. Once the server has stopped, the instance deregisters
    /// itself rather than leaving its row to be reaped later as stale.
    ///
    /// This method startup a Tokio runtime to handle async operations.
    pub fn start_and_wait<C, F>(
        &mut self,
        rt: tokio::runtime::Runtime,
        connect: C,
        on_start: F,
    ) -> Result<()>
    where
        C: Future<Output = Result<(store::StoreRef, db::Database)>>,
        F: FnOnce(),
    {
        let shutdown = self.shutdown.clone();
        let opts = self.options.clone();
        let port = opts.port;
        let health = self.health.clone();
        let slot = FlightSlot::default();

        let res: Result<()> = rt.block_on(async {
            health.set_ready(false).await;

            let handle_flight = rt.spawn({
                let (slot, health, opts, shutdown) =
                    (slot.clone(), health.clone(), opts.clone(), shutdown.clone());
                async move {
                    debug!("grpc server starting");
                    let res = serve_slot(slot, health, opts, shutdown.clone())
                        .await
                        .map_err(|err| {
                            format!("grpc server on port {port}: {}", with_sources(&*err))
                        });
                    shutdown.shutdown();
                    res
                }
            });

            let handle_health = health_server(&opts).map(|port| {
                let (health, host, shutdown) = (health.clone(), opts.host, shutdown.clone());
                rt.spawn(async move {
                    let res = serve_health(health, host, port, shutdown.clone())
                        .await
                        .map_err(|err| {
                            format!("health server on port {port}: {}", with_sources(&*err))
                        });
                    shutdown.shutdown();
                    res
                })
            });

            let started = async {
                // A shutdown during the startup stops the retries of `connect`.
                let (store, db) = tokio::select! {
                    res = connect => res?,
                    _ = shutdown.wait_for_shutdown() => return Ok(None),
                };

                let hooks = hook::Dispatcher::spawn(db.clone(), shutdown.token())?;

                let instance = db::instance_registry_create(
                    &mut db.connection(),
                    types::InstanceKind::Server,
                    &local_hostname(),
                    std::process::id() as i32,
                    chrono::Utc::now().timestamp(),
                    // The server has no one-shot mode: it always runs until shut down.
                    false,
                )
                .await?;
                metrics::instance_registered(instance.instance_id);

                let handle_heartbeat = rt.spawn(instance_heartbeat_loop(
                    db.clone(),
                    instance.instance_id,
                    shutdown.token(),
                ));

                let handle_dependencies = opts.dependency_check.then(|| {
                    rt.spawn(dependency_check_loop(
                        db.clone(),
                        store.clone(),
                        shutdown.token(),
                    ))
                });

                slot.fill(flight_service(store, db.clone(), hooks, &opts)?);
                health.set_ready(true).await;
                info!("mosaicod is ready");

                Ok::<_, mosaicod_core::error::BoxPublicError>(Some((
                    db,
                    instance.instance_id,
                    handle_heartbeat,
                    handle_dependencies,
                )))
            }
            .await;

            // Any failure of the startup stops the server, which is already listening.
            if !matches!(started, Ok(Some(_))) {
                shutdown.shutdown();
            }

            if let Ok(Some(_)) = &started {
                on_start();
            }

            // A server that fails, such as on a port already in use, fails the process,
            // and its error is reported first, since it also stops the startup.
            let mut failure = served(handle_flight.await);
            if let Some(handle) = handle_health {
                failure = failure.or(served(handle.await));
            }
            let failure = failure.map(|e| mosaicod_core::Error::internal(Some(e)));

            let registered = match started {
                Ok(registered) => registered,
                Err(e) => return Err(failure.map_or(e, Into::into)),
            };

            if let Some((db, instance_id, handle_heartbeat, handle_dependencies)) = registered {
                let _ = handle_heartbeat.await;
                if let Some(handle) = handle_dependencies {
                    let _ = handle.await;
                }

                if let Err(e) =
                    db::instance_registry_delete(&mut db.connection(), instance_id).await
                {
                    warn!("failed to deregister instance {}: {}", instance_id, e);
                }
            }

            failure.map_or(Ok(()), |e| Err(e.into()))
        });

        res?;

        debug!("grpc server stopped");

        Ok(())
    }
}

/// Returns the error of a server task that failed, or `None` if it stopped normally.
fn served(
    joined: std::result::Result<std::result::Result<(), String>, tokio::task::JoinError>,
) -> Option<String> {
    match joined {
        Ok(res) => res.err(),
        Err(e) => Some(format!("server task failed: {e}")),
    }
}

/// Formats `error` followed by its sources, which hold the cause of a failure, such as a
/// port already in use for the transport of tonic, or an unreachable host for a connection.
pub fn with_sources(error: &dyn std::error::Error) -> String {
    let mut text = error.to_string();
    let mut source = error.source();
    while let Some(e) = source {
        text.push_str(": ");
        text.push_str(&e.to_string());
        source = e.source();
    }
    text
}

/// Returns the port of the plain-text health server, if one is set.
fn health_server(opts: &Options) -> Option<u16> {
    if opts.health_port.is_none() && opts.tls.is_some() {
        warn!(
            "TLS is enabled and no health port is set, so probes that cannot speak TLS \
             cannot reach the health service"
        );
    }
    opts.health_port
}

/// Drains the server on shutdown. See [`Drain::run`].
#[derive(Clone)]
pub struct Drain {
    health: Health,
    shutdown: grpc_common::ShutdownNotifier,
}

impl Drain {
    /// Reports the server as not ready at once, so that the load balancer stops sending
    /// it new connections, then stops the server after `delay`. The stop sends `GOAWAY`
    /// on every connection and waits for the calls in progress.
    pub async fn run(self, delay: Duration) {
        self.health.set_ready(false).await;
        info!("draining, the server stops in {delay:?}");
        tokio::time::sleep(delay).await;
        self.shutdown.shutdown();
    }

    /// Stops the server at once, without the delay.
    pub fn stop(&self) {
        self.shutdown.shutdown();
    }
}

/// Builds the Flight service, behind the API key check.
fn flight_service(
    store: store::StoreRef,
    db: db::Database,
    hooks: hook::Dispatcher,
    opts: &Options,
) -> Result<FlightService> {
    let mut grpc_flight_svc = grpc_flight::Service::try_new(store, db, hooks)
        .map_err(|e| mosaicod_core::Error::internal(Some(e)))?;

    if opts.enable_api_key_management {
        grpc_flight_svc.enable_api_key_manegement();
    }

    let mut auth_layer = grpc_common::middleware::AuthLayer::new(grpc_flight_svc.context());

    // If API key management is disabled define a custom permission with all permissions
    // and enable permissions passthrough in the auth middleware
    if !opts.enable_api_key_management {
        auth_layer = auth_layer.with_permission_passthrough(Permissions::all());
    }

    let mut flight_svc =
        arrow_flight::flight_service_server::FlightServiceServer::new(grpc_flight_svc);

    // Decoding is bounded by the user-tunable `grpc_max_decode_message_size`. Encoding is
    // pinned to the fixed absolute ceiling instead of that tunable: since it governs
    // outgoing (retrieval) messages, tying it to a value that can be lowered later
    // would risk making previously-accepted, already-stored data unretrievable.
    flight_svc = flight_svc
        .max_decoding_message_size(default::params().grpc_max_decode_message_size.value)
        .max_encoding_message_size(default::GRPC_MSG_MAX_SIZE_BYTES);

    if opts.gzip {
        flight_svc = flight_svc
            .send_compressed(tonic::codec::CompressionEncoding::Gzip)
            .accept_compressed(tonic::codec::CompressionEncoding::Gzip);
        info!("gzip compression for gRPC requests is enabled");
    }

    // The health service is outside of this layer, so the probes need no API key.
    Ok(auth_layer.layer(flight_svc))
}

/// Configures all gRPC services and start to serve requests.
/// This function is blocking until a shutdown signal is received, if configured.
///
/// Unlike [`Server::start_and_wait`], it starts with the store and the database already
/// connected, so it serves the Flight methods and reports itself ready at once.
pub async fn serve(
    store: store::StoreRef,
    db: db::Database,
    hooks: hook::Dispatcher,
    opts: Options,
    shutdown: Option<grpc_common::ShutdownNotifier>,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let slot = FlightSlot::default();
    slot.fill(flight_service(store, db, hooks, &opts).map_err(|e| e.to_string())?);

    let health = Health::new();
    health.set_ready(true).await;

    serve_slot(slot, health, opts, shutdown.unwrap_or_default()).await
}

/// Serves the Flight methods of `slot` and the health service on the main port, until
/// `shutdown`. The shutdown drains the server: it sends `GOAWAY` on every connection, then
/// waits for the calls in progress.
async fn serve_slot(
    slot: FlightSlot,
    health: Health,
    opts: Options,
    shutdown: grpc_common::ShutdownNotifier,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    let addr = SocketAddr::new(opts.host, opts.port);

    let mut builder = TonicServer::builder();

    let mut tls_enabled = false;

    if let Some(tls) = &opts.tls {
        builder = builder.tls_config(ext::tonic::load_tls_config(
            &tls.certificate_file,
            &tls.private_key_file,
        )?)?;
        tls_enabled = true;
    }

    if !tls_enabled {
        warn!("TLS is currently disabled. Traffic is being sent unencrypted.");
    }

    if !opts.enable_api_key_management {
        warn!("API key management is currently disabled.");
    } else if !tls_enabled {
        warn!(
            "API key management is currently enabled but TLS is disabled. Sensitive credential are sent unencrypted and could be intercepted."
        );
    }

    if let Some(age) = opts.max_connection_age {
        builder = builder.max_connection_age(age);
    }
    if let Some(grace) = opts.max_connection_age_grace {
        builder = builder.max_connection_age_grace(grace);
    }

    // The RPC metrics layer wraps the API key check, which is inside the Flight service,
    // so rejected calls are measured too. Without telemetry, it passes every call through.
    let server = builder
        .layer(mosaicod_telemetry::RpcLayer::new())
        .add_service(slot)
        .add_service(health.service());

    server
        .serve_with_shutdown(addr, async {
            shutdown.wait_for_shutdown().await;
            debug!("received shutdown notification");
        })
        .await?;

    Ok(())
}

/// Serves the health service alone, in plain text, on `port`, until `shutdown`.
async fn serve_health(
    health: Health,
    host: IpAddr,
    port: u16,
    shutdown: grpc_common::ShutdownNotifier,
) -> std::result::Result<(), Box<dyn std::error::Error>> {
    info!("serving the health service in plain text on port {port}");

    TonicServer::builder()
        .add_service(health.service())
        .serve_with_shutdown(SocketAddr::new(host, port), async {
            shutdown.wait_for_shutdown().await;
        })
        .await?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::mpsc;
    use std::thread;
    use std::time::Duration as StdDuration;

    use super::*;

    /// If the flight service fails on its very first attempt to start (e.g. because of an
    /// invalid bind address), `start_and_wait` must still join both the flight and the cleanup
    /// background tasks instead of hanging forever waiting on a shutdown signal that never
    /// comes, and it must return the error, so the process does not exit successfully.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    async fn test_start_and_wait_joins_all_tasks_on_first_failure(
        pool: sqlx::Pool<db::DatabaseType>,
    ) {
        // `start_and_wait` reads `default::params()` internally, so it must be initialized first.
        mosaicod_config::testing::load();

        let test_store =
            store::testing::Store::new_random_on_tmp().expect("failed to create test store");

        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("failed to build tokio runtime");

        // `start_and_wait` now runs a DB query (instance registration) as soon as it starts, on
        // `rt`. `pool`, however, was established under the ambient `#[sqlx::test]` runtime: a
        // `sqlx::Pool`'s already-open connections are tied to the reactor of whichever runtime
        // was driving them when they were opened, and can't be safely reused from a different
        // runtime. So a fresh pool, opened from within `rt` itself (from the dedicated thread
        // below, since `rt.block_on` can't be called from within the ambient test runtime), is
        // required here.
        let connect_options = pool.connect_options();

        let (tx, rx) = mpsc::channel();

        let handle = thread::spawn(move || {
            let test_db = rt.block_on(async {
                let fresh_pool = sqlx::postgres::PgPoolOptions::new()
                    .connect_with((*connect_options).clone())
                    .await
                    .expect("failed to open a fresh pool on `rt`");
                db::testing::Database::new(fresh_pool)
            });

            // "123.123.123.123" is a valid IP address, but no interface has this IP associated.
            // So `serve()` fails immediately while parsing the bind address.
            let mut server = Server::new("123.123.123.123".parse().unwrap(), 0);

            let (store, db) = ((*test_store).clone(), (*test_db).clone());
            let result = server.start_and_wait(rt, async { Ok((store, db)) }, || {});
            // The receiver may already be gone if the test failed on the timeout below.
            let _ = tx.send(result.is_err());
        });

        let completed = rx.recv_timeout(StdDuration::from_secs(60));

        assert!(
            completed.is_ok(),
            "start_and_wait() did not return within the timeout: the cleanup background task \
             likely never joined after the flight server failed on its first attempt to start"
        );
        assert!(
            completed.unwrap(),
            "start_and_wait() should return an error when the flight server fails to start"
        );

        handle.join().expect("start_and_wait thread panicked");
    }

    /// Returns a port that no process listens on.
    fn free_port() -> u16 {
        std::net::TcpListener::bind("127.0.0.1:0")
            .and_then(|listener| listener.local_addr())
            .expect("failed to find a free port")
            .port()
    }

    /// Opens a connection to the server, or returns `None` if it is not reachable.
    async fn channel(port: u16) -> Option<tonic::transport::Channel> {
        tonic::transport::Endpoint::from_shared(format!("http://127.0.0.1:{port}"))
            .ok()?
            .connect()
            .await
            .ok()
    }

    /// Returns the health status of `service`, or `None` if the server is not reachable.
    async fn health_status(port: u16, service: &str) -> Option<i32> {
        use tonic_health::pb::{HealthCheckRequest, health_client::HealthClient};

        let mut client = HealthClient::new(channel(port).await?);
        let request = HealthCheckRequest {
            service: service.to_owned(),
        };
        Some(client.check(request).await.ok()?.into_inner().status)
    }

    /// Returns the status code of a Flight call.
    async fn flight_code(port: u16) -> tonic::Code {
        use arrow_flight::{Empty, flight_service_client::FlightServiceClient};

        let channel = channel(port)
            .await
            .expect("failed to connect to the flight service");
        let mut client = FlightServiceClient::new(channel);
        match client.list_actions(Empty {}).await {
            Ok(_) => tonic::Code::Ok,
            Err(status) => status.code(),
        }
    }

    /// Waits up to `timeout` for `check` to hold, polling it every 100 ms.
    async fn eventually<F: Future<Output = bool>>(
        timeout: StdDuration,
        mut check: impl FnMut() -> F,
    ) {
        let deadline = tokio::time::Instant::now() + timeout;
        while !check().await {
            assert!(
                tokio::time::Instant::now() < deadline,
                "condition not met within {timeout:?}"
            );
            tokio::time::sleep(StdDuration::from_millis(100)).await;
        }
    }

    /// Covers the startup and the drain that the probes of Kubernetes see. While the
    /// database is not connected, the server listens, the liveness status is `SERVING`,
    /// the readiness status `NOT_SERVING`, and the Flight methods answer `UNAVAILABLE`.
    /// Once connected, the server is ready. The drain reports it as not ready at once,
    /// keeps serving during the delay, then stops the server, which returns `Ok`.
    #[sqlx::test(migrator = "db::testing::MIGRATOR")]
    async fn startup_waits_for_dependencies_then_drains(pool: sqlx::Pool<db::DatabaseType>) {
        use tonic_health::ServingStatus;

        const SERVING: Option<i32> = Some(ServingStatus::Serving as i32);
        const NOT_SERVING: Option<i32> = Some(ServingStatus::NotServing as i32);
        const DRAIN_DELAY: StdDuration = StdDuration::from_secs(2);

        mosaicod_config::testing::load();

        let test_store =
            store::testing::Store::new_random_on_tmp().expect("failed to create test store");
        let store = (*test_store).clone();
        let connect_options = pool.connect_options();

        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("failed to build tokio runtime");

        let port = free_port();
        let mut server = Server::new("127.0.0.1".parse().unwrap(), port);
        let drain = server.drain();

        // `connect` waits for the test to let it go, as if the database were unreachable.
        // The pool is opened inside it, on `rt`, for the reason that the test above explains.
        let (connected_tx, connected_rx) = tokio::sync::oneshot::channel::<()>();
        let connect = async move {
            let _ = connected_rx.await;
            let pool = sqlx::postgres::PgPoolOptions::new()
                .connect_with((*connect_options).clone())
                .await
                .expect("failed to open a fresh pool on `rt`");
            Ok((store, (*db::testing::Database::new(pool)).clone()))
        };

        let (stopped_tx, stopped_rx) = tokio::sync::oneshot::channel();
        let handle = thread::spawn(move || {
            let result = server.start_and_wait(rt, connect, || {});
            let _ = stopped_tx.send(result.map_err(|e| e.to_string()));
        });

        // Starting: alive, not ready, and the Flight methods are unavailable.
        eventually(StdDuration::from_secs(10), async || {
            health_status(port, "").await == SERVING
        })
        .await;
        assert_eq!(
            health_status(port, crate::health::READY_SERVICE).await,
            NOT_SERVING
        );
        assert_eq!(flight_code(port).await, tonic::Code::Unavailable);

        // Connected: ready, and the Flight methods are served.
        connected_tx.send(()).unwrap();
        eventually(StdDuration::from_secs(30), async || {
            health_status(port, crate::health::READY_SERVICE).await == SERVING
        })
        .await;
        assert_ne!(flight_code(port).await, tonic::Code::Unavailable);

        // Draining: not ready at once, but still alive and serving until the delay ends.
        let drain_started = tokio::time::Instant::now();
        tokio::spawn(drain.run(DRAIN_DELAY));
        eventually(StdDuration::from_secs(1), async || {
            health_status(port, crate::health::READY_SERVICE).await == NOT_SERVING
        })
        .await;
        assert_eq!(health_status(port, "").await, SERVING);
        assert_ne!(flight_code(port).await, tonic::Code::Unavailable);

        let stopped = tokio::time::timeout(StdDuration::from_secs(30), stopped_rx)
            .await
            .expect("the server did not stop after the drain")
            .expect("start_and_wait thread dropped its result");
        assert_eq!(stopped, Ok(()));
        assert!(drain_started.elapsed() >= DRAIN_DELAY);
        assert_eq!(health_status(port, "").await, None);

        handle.join().expect("start_and_wait thread panicked");
    }
}
