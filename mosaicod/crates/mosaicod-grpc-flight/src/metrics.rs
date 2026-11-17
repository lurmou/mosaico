//! Measures the data stream that `DoGet` sends.
//!
//! `DoPut` and `DoGet` report their messages, record batches and stream duration through
//! [`mosaicod_telemetry::metrics`]. The stream of `DoGet` reaches its end after the handler
//! returns, so [`measure_sent`] wraps it to count each message and to end the timer with it.

use std::task::Poll;

use arrow_flight::FlightData;
use futures::{Stream, StreamExt as _};
use mosaicod_telemetry::metrics::{self, FlightMethod, FlightStream, StreamOutcome};

/// Returns the size of a Flight message, as `mosaicod.flight.bytes` counts it.
pub(crate) fn message_size(data: &FlightData) -> usize {
    data.data_header.len() + data.data_body.len() + data.app_metadata.len()
}

/// Counts the messages that `stream` sends, and ends `timer` with the stream: `ok` at its
/// end, `error` at its first error, `cancelled` if it is dropped first.
pub(crate) fn measure_sent<E>(
    mut stream: impl Stream<Item = Result<FlightData, E>> + Unpin + Send + 'static,
    method: FlightMethod,
    timer: FlightStream,
) -> impl Stream<Item = Result<FlightData, E>> + Send + 'static {
    let mut timer = Some(timer);

    futures::stream::poll_fn(move |cx| {
        let item = stream.poll_next_unpin(cx);
        let outcome = match &item {
            Poll::Ready(Some(Ok(data))) => {
                metrics::flight_message(method, message_size(data));
                None
            }
            Poll::Ready(Some(Err(_))) => Some(StreamOutcome::Error),
            Poll::Ready(None) => Some(StreamOutcome::Ok),
            Poll::Pending => None,
        };
        if let Some(outcome) = outcome
            && let Some(timer) = timer.take()
        {
            timer.finish(outcome);
        }
        item
    })
}
