use std::net::IpAddr;
use std::num::NonZero;
use std::thread;
use std::time::{Duration, Instant};

use clap::Args;
use mosaicod_config::default;
use mosaicod_core::{self as core, error::PublicResult as Result};
use mosaicod_db as db;
use mosaicod_grpc as grpc;
use mosaicod_store as store;
use signal_hook::{consts::SIGINT, consts::SIGTERM, iterator::Signals};
use tracing::{debug, info, warn};

use crate::{Context, Execute, common, print};

/// Start the mosaicod server.
#[derive(Args, Debug)]
pub struct Server {
    /// Specify a host address. Defaults to MOSAICOD_HOST, then the loopback address
    /// `127.0.0.1`.
    #[arg(long)]
    pub host: Option<IpAddr>,

    /// Defines the port to listen on. Defaults to MOSAICOD_PORT, then `6726`.
    #[arg(long)]
    pub port: Option<NonZero<u16>>,
}

fn tls_config() -> grpc::TlsConfig {
    grpc::TlsConfig {
        certificate_file: default::params().tls_certificate_file.value.clone().into(),
        private_key_file: default::params().tls_private_key_file.value.clone().into(),
    }
}

impl Execute for Server {
    fn execute(self, ctx: &Context) -> Result<()> {
        server(self, ctx)
    }
}

/// Time between two attempts to reach the object store or the database at startup.
const CONNECT_RETRY_INTERVAL: Duration = Duration::from_secs(5);

/// Start mosaicod server.
///
/// If `json_log` is enabled logs will be formatted in JSON format and startup info
/// are hidden.
fn server(args: Server, ctx: &Context) -> Result<()> {
    info!("startup multi-threaded runtime");
    let rt = common::init_runtime()?;

    // The configuration is checked at once: an invalid one fails the startup, while the
    // object store and the database are only reached once the server is listening.
    info!("startup store");
    let store = common::init_store()?;
    let store_display_name = print::store_display_name(&store);

    let params = default::params();

    let db_config = db::Config {
        db_url: params.db_url.value.parse().map_err(|_| {
            core::Error::invalid_configuration(
                params.db_url.env.clone(),
                "unable to parse".to_owned(),
            )
        })?,
        user: params.db_user.value.clone(),
        password: params.db_password.value.clone(),
        max_connections: params.max_db_connections.value.get(),
    };

    let host = args.host.unwrap_or(params.host.value);
    let port = args.port.unwrap_or(params.port.value).get();

    let mut server = grpc::Server::new(host, port);

    if params.api_key_enabled.value {
        server.options.enable_api_key_management();
    }

    if params.tls_enabled.value {
        server.options.tls(tls_config());
    }

    if params.gzip_enabled.value {
        server.options.gzip(true);
    }

    if params.health_port.value != 0 {
        server.options.health_port(params.health_port.value);
    }

    if params.max_connection_age.value != 0 {
        let grace = params.max_connection_age_grace.value;
        server.options.max_connection_age(
            seconds(params.max_connection_age.value),
            (grace != 0).then(|| seconds(grace)),
        );
    }

    server.options.dependency_check(ctx.telemetry_enabled);

    // (cabba) NOTE: maybe we need to return a more specific error ?
    let mut signals = Signals::new([SIGINT, SIGTERM]).map_err(|_| {
        core::Error::internal(Some("unable to create termination signal".to_owned()))
    })?;

    // The first signal drains the server: the health service reports it as not ready, so
    // the Service of Kubernetes stops sending it connections, and after the delay the
    // server sends `GOAWAY` and waits for the calls in progress. A second signal stops it
    // at once.
    let drain = server.drain();
    let runtime = rt.handle().clone();
    let delay = seconds(params.shutdown_delay.value);
    thread::spawn(move || {
        let mut draining = false;
        for sig in signals.forever() {
            debug!("received signal {:?}", sig);
            if draining {
                drain.stop();
            } else {
                draining = true;
                runtime.spawn(drain.clone().run(delay));
            }
        }
    });

    let connect = connect(store, &db_config);

    server.start_and_wait(rt, connect, || {
        if !ctx.is_json_output {
            print::startup_info(
                &host,
                port,
                &store_display_name,
                &db_config,
                &default::version(),
                common::startup_time(),
            );
        }
    })?;

    Ok(())
}

/// Reaches the object store and connects to the database, then runs the migrations.
///
/// A failure that may go away, such as an unreachable endpoint, is retried every
/// [`CONNECT_RETRY_INTERVAL`] until `MOSAICOD_CONNECT_TIMEOUT` expires. Any other one,
/// such as wrong credentials or a failed migration, fails the startup at once.
async fn connect(
    store: store::StoreRef,
    config: &db::Config,
) -> Result<(store::StoreRef, db::Database)> {
    let params = default::params();
    let timeout = seconds(params.store_connection_timeout.value.get());
    let limit = seconds(params.connect_timeout.value);
    let deadline = (!limit.is_zero()).then(|| Instant::now() + limit);

    retry("object store", deadline, async || {
        store.check_connectivity(timeout).await
    })
    .await?;

    info!("startup database connection");
    let db = retry("database", deadline, async || {
        db::Database::connect(config).await
    })
    .await?;

    db.migrate().await?;

    Ok((store, db))
}

/// An error of the startup that may go away by itself.
trait Retryable: std::error::Error {
    fn is_retryable(&self) -> bool;
}

impl Retryable for store::Error {
    fn is_retryable(&self) -> bool {
        self.is_retryable()
    }
}

impl Retryable for db::Error {
    fn is_retryable(&self) -> bool {
        self.is_retryable()
    }
}

/// Runs `attempt` until it succeeds, fails for good, or `deadline` passes. The deadline
/// also stops an attempt in progress, since a single one may wait for a long time, such as
/// for the acquire timeout of the pool of the database.
async fn retry<T, E>(
    dependency: &str,
    deadline: Option<Instant>,
    mut attempt: impl AsyncFnMut() -> std::result::Result<T, E>,
) -> Result<T>
where
    E: Retryable + Into<core::error::BoxPublicError>,
{
    let mut last_error = None;

    loop {
        let result = match deadline {
            Some(deadline) => match tokio::time::timeout_at(deadline.into(), attempt()).await {
                Ok(result) => result,
                Err(_) => return Err(gave_up(dependency, last_error)),
            },
            None => attempt().await,
        };

        match result {
            Ok(value) => return Ok(value),
            Err(e) if e.is_retryable() => {
                let reason = grpc::with_sources(&e);
                warn!(
                    "{dependency} not reachable, retrying in {CONNECT_RETRY_INTERVAL:?}: {reason}"
                );
                last_error = Some(reason);
                tokio::time::sleep(CONNECT_RETRY_INTERVAL).await;
            }
            Err(e) => return Err(e.into()),
        }
    }
}

/// Returns the error of a startup that stops retrying `dependency`, with the reason of
/// its last failure. Without one, the only attempt was still waiting when the time ran out.
fn gave_up(dependency: &str, last_error: Option<String>) -> core::error::BoxPublicError {
    let limit = seconds(default::params().connect_timeout.value);
    let reason = last_error.unwrap_or_else(|| "no attempt finished".to_owned());
    core::Error::internal(Some(format!(
        "{dependency} not reachable within MOSAICOD_CONNECT_TIMEOUT ({limit:?}): {reason}"
    )))
    .into()
}

fn seconds(value: u32) -> Duration {
    Duration::from_secs(u64::from(value))
}
