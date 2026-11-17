//! Checks the client spans of [`InstrumentedStore`]: a request made inside a call opens a
//! span that is a child of the call, and a request made outside of one opens none.

use std::sync::{Arc, Mutex};

use mosaicod_store::InstrumentedStore;
use object_store::{ObjectStoreExt as _, memory::InMemory, path::Path};
use tracing::{Instrument as _, span};
use tracing_subscriber::{Layer, layer::Context, prelude::*, registry::LookupSpan};

/// A span as [`Recorder`] saw it open.
#[derive(Debug, PartialEq, Eq)]
struct NewSpan {
    target: String,
    name: String,
    parent: Option<String>,
}

/// Records every new span, with the name of its parent.
#[derive(Clone, Default)]
struct Recorder(Arc<Mutex<Vec<NewSpan>>>);

impl<S> Layer<S> for Recorder
where
    S: tracing::Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &span::Attributes<'_>, _id: &span::Id, ctx: Context<'_, S>) {
        let parent = if attrs.is_contextual() {
            ctx.lookup_current().map(|span| span.name().to_owned())
        } else {
            attrs
                .parent()
                .and_then(|id| ctx.span(id))
                .map(|span| span.name().to_owned())
        };

        let metadata = attrs.metadata();
        self.0.lock().unwrap().push(NewSpan {
            target: metadata.target().to_owned(),
            name: metadata.name().to_owned(),
            parent,
        });
    }
}

#[tokio::test]
async fn requests_open_client_spans_only_inside_a_call() {
    let recorder = Recorder::default();
    let _default =
        tracing::subscriber::set_default(tracing_subscriber::registry().with(recorder.clone()));

    let store = InstrumentedStore::new(InMemory::new());
    let path = Path::from("chunk");

    store.put(&path, "data".into()).await.unwrap();
    assert!(recorder.0.lock().unwrap().is_empty());

    store
        .put(&path, "data".into())
        .instrument(tracing::info_span!(target: "otel::rpc", "rpc"))
        .await
        .unwrap();

    assert_eq!(
        *recorder.0.lock().unwrap(),
        vec![
            NewSpan {
                target: "otel::rpc".to_owned(),
                name: "rpc".to_owned(),
                parent: None,
            },
            NewSpan {
                target: "otel::client::store".to_owned(),
                name: "object_store".to_owned(),
                parent: Some("rpc".to_owned()),
            },
        ]
    );
}
