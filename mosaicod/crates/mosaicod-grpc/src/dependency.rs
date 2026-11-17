//! Periodic check of the database and of the object store.
//!
//! The check publishes the `mosaicod.dependency.up` gauge through `mosaicod-telemetry`, 1
//! when a dependency answers and 0 otherwise. It never changes how the server answers, so
//! during an outage the gauge is the signal that shows it and that alerts can use.

use std::time::Duration;

use mosaicod_db as db;
use mosaicod_store as store;
use mosaicod_telemetry::metrics::{self, Dependency};
use tokio_util::sync::CancellationToken;
use tracing::debug;

/// Time between two checks.
const CHECK_INTERVAL: Duration = Duration::from_secs(10);

/// Longest wait for the answer of a dependency, after which it counts as down.
const CHECK_TIMEOUT: Duration = Duration::from_secs(5);

/// Checks the database and the object store every [`CHECK_INTERVAL`], until `shutdown` is
/// canceled.
pub async fn dependency_check_loop(
    db: db::Database,
    store: store::StoreRef,
    shutdown: CancellationToken,
) {
    let mut interval = tokio::time::interval(CHECK_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    loop {
        tokio::select! {
            _ = interval.tick() => {}
            _ = shutdown.cancelled() => break,
        }

        let (database, object_store) = tokio::join!(
            async {
                tokio::time::timeout(CHECK_TIMEOUT, db.ping())
                    .await
                    .is_ok_and(|res| res.is_ok())
            },
            async { store.check_connectivity(CHECK_TIMEOUT).await.is_ok() },
        );

        debug!(database, object_store, "dependency check");
        metrics::dependency_up(Dependency::Database, database);
        metrics::dependency_up(Dependency::ObjectStore, object_store);
    }
}
