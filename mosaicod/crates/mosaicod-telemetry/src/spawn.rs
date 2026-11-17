//! Keeps the span of a call on the tasks that DataFusion spawns for it.
//!
//! DataFusion runs a query on tasks of its own, which start without the span of the call,
//! so the requests that they make to the object store would not belong to its trace.
//! DataFusion passes every task it spawns through a [`JoinSetTracer`], and
//! [`SpanTracer`] runs each one inside the span that was current when it was spawned.

use std::any::Any;

use datafusion_common_runtime::{JoinSetTracer, set_join_set_tracer};
use futures::future::BoxFuture;
use tracing::Instrument as _;

struct SpanTracer;

impl JoinSetTracer for SpanTracer {
    fn trace_future(
        &self,
        fut: BoxFuture<'static, Box<dyn Any + Send>>,
    ) -> BoxFuture<'static, Box<dyn Any + Send>> {
        // Outside a call there is no span to keep, so the task needs no wrapper.
        if tracing::Span::current().is_none() {
            return fut;
        }
        Box::pin(fut.in_current_span())
    }

    fn trace_block(
        &self,
        f: Box<dyn FnOnce() -> Box<dyn Any + Send> + Send>,
    ) -> Box<dyn FnOnce() -> Box<dyn Any + Send> + Send> {
        let span = tracing::Span::current();
        if span.is_none() {
            return f;
        }
        Box::new(move || span.in_scope(f))
    }
}

/// Installs [`SpanTracer`] for the whole process. DataFusion accepts one tracer only, so a
/// second call does nothing.
pub(crate) fn install() {
    let _ = set_join_set_tracer(&SpanTracer);
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc, Mutex};

    use tracing::span;
    use tracing_subscriber::{Layer, layer::Context, prelude::*, registry::LookupSpan};

    use super::*;

    /// The name of a new span and the name of its parent.
    type NewSpan = (String, Option<String>);

    /// Records every new span.
    #[derive(Clone, Default)]
    struct Recorder(Arc<Mutex<Vec<NewSpan>>>);

    impl<S> Layer<S> for Recorder
    where
        S: tracing::Subscriber + for<'a> LookupSpan<'a>,
    {
        fn on_new_span(&self, attrs: &span::Attributes<'_>, _id: &span::Id, ctx: Context<'_, S>) {
            let parent = ctx.lookup_current().map(|span| span.name().to_owned());
            self.0
                .lock()
                .unwrap()
                .push((attrs.metadata().name().to_owned(), parent));
        }
    }

    #[tokio::test]
    async fn tasks_keep_the_span_that_spawned_them() {
        let recorder = Recorder::default();
        let _default =
            tracing::subscriber::set_default(tracing_subscriber::registry().with(recorder.clone()));

        // Wrapped inside the call, run after it, as on a task of DataFusion.
        let (future, block) = tracing::info_span!("call").in_scope(|| {
            let future = SpanTracer.trace_future(Box::pin(async {
                tracing::info_span!("in_future").in_scope(|| {});
                Box::new(()) as Box<dyn Any + Send>
            }));
            let block = SpanTracer.trace_block(Box::new(|| {
                tracing::info_span!("in_block").in_scope(|| {});
                Box::new(()) as Box<dyn Any + Send>
            }));
            (future, block)
        });
        future.await;
        block();

        assert_eq!(
            *recorder.0.lock().unwrap(),
            vec![
                ("call".to_owned(), None),
                ("in_future".to_owned(), Some("call".to_owned())),
                ("in_block".to_owned(), Some("call".to_owned())),
            ]
        );
    }

    #[test]
    fn install_registers_the_tracer_once() {
        install();
        assert!(set_join_set_tracer(&SpanTracer).is_err());
    }
}
