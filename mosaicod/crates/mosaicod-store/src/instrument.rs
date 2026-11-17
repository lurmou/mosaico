//! Spans and metrics of the object store requests.
//!
//! [`InstrumentedStore`] wraps the object store of [`Store`](crate::Store), which
//! DataFusion also reads through its registry, so it sees every request. For each request
//! it reports the duration to [`mosaicod_telemetry::metrics::store_request`], by operation
//! and by error type, and it opens a span with the OpenTelemetry `client` kind when the
//! request is made inside a call. Without telemetry, the metric and the span cost almost
//! nothing.

use std::{fmt, future::Future, ops::Range, task::Poll};

use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt as _, stream::BoxStream};
use mosaicod_telemetry::metrics::{self, Timer};
use object_store::{
    CopyOptions, Error, GetOptions, GetResult, GetResultPayload, ListResult, MultipartUpload,
    ObjectMeta, ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions,
    Result, UploadPart, path::Path,
};
use tracing::{Instrument as _, Span, field::Empty};

/// Target of the spans. It matches the `otel::client` prefix that `mosaicod-telemetry`
/// records, and it stays out of the log output, whose filter only lets `mosaico*` in.
const SPAN_TARGET: &str = "otel::client::store";

/// An object store that measures every request to `inner`.
#[derive(Debug)]
pub struct InstrumentedStore<T> {
    inner: T,
}

impl<T> InstrumentedStore<T> {
    pub fn new(inner: T) -> Self {
        Self { inner }
    }
}

impl<T: fmt::Display> fmt::Display for InstrumentedStore<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "InstrumentedStore({})", self.inner)
    }
}

#[async_trait]
impl<T: ObjectStore> ObjectStore for InstrumentedStore<T> {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let request = Request::start("put", Some(location));
        request
            .run(self.inner.put_opts(location, payload, opts))
            .await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        let request = Request::start("put_multipart", Some(location));
        let upload = request
            .run(self.inner.put_multipart_opts(location, opts))
            .await?;

        Ok(Box::new(InstrumentedUpload {
            inner: upload,
            location: location.clone(),
        }))
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let request = Request::start("get", Some(location));
        let span = request.span.clone();
        let result = request.run(self.inner.get_opts(location, options)).await?;

        // The body is read after the response, so the span stays open until the stream of
        // the body ends or is dropped. The metric stops at the response, like for any
        // other request.
        let payload = match result.payload {
            GetResultPayload::Stream(stream) => {
                GetResultPayload::Stream(in_span_stream(stream, span))
            }
            other => other,
        };

        Ok(GetResult { payload, ..result })
    }

    async fn get_ranges(&self, location: &Path, ranges: &[Range<u64>]) -> Result<Vec<Bytes>> {
        let request = Request::start("get_ranges", Some(location));
        request.run(self.inner.get_ranges(location, ranges)).await
    }

    fn delete_stream(
        &self,
        locations: BoxStream<'static, Result<Path>>,
    ) -> BoxStream<'static, Result<Path>> {
        let request = Request::start("delete", None);
        let stream = request
            .span
            .in_scope(|| self.inner.delete_stream(locations));
        request.run_stream(stream)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let request = Request::start("list", prefix);
        let stream = request.span.in_scope(|| self.inner.list(prefix));
        request.run_stream(stream)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let request = Request::start("list", prefix);
        let stream = request
            .span
            .in_scope(|| self.inner.list_with_offset(prefix, offset));
        request.run_stream(stream)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let request = Request::start("list_with_delimiter", prefix);
        request.run(self.inner.list_with_delimiter(prefix)).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        let request = Request::start("copy", Some(from));
        request.run(self.inner.copy_opts(from, to, options)).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        let request = Request::start("rename", Some(from));
        request.run(self.inner.rename_opts(from, to, options)).await
    }
}

/// A multipart upload that measures every part and its completion.
#[derive(Debug)]
struct InstrumentedUpload {
    inner: Box<dyn MultipartUpload>,
    location: Path,
}

#[async_trait]
impl MultipartUpload for InstrumentedUpload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        // The request starts here, in the context of the caller, even if the part is
        // uploaded later on another task.
        let request = Request::start("put_part", Some(&self.location));
        let upload = request.span.in_scope(|| self.inner.put_part(data));
        Box::pin(request.run(upload))
    }

    async fn complete(&mut self) -> Result<PutResult> {
        let request = Request::start("complete_multipart", Some(&self.location));
        request.run(self.inner.complete()).await
    }

    async fn abort(&mut self) -> Result<()> {
        let request = Request::start("abort_multipart", Some(&self.location));
        request.run(self.inner.abort()).await
    }
}

/// One request to the object store, measured from [`Request::start`] until it ends.
struct Request {
    operation: &'static str,
    timer: Timer,
    span: Span,
}

impl Request {
    fn start(operation: &'static str, path: Option<&Path>) -> Self {
        Self {
            operation,
            timer: Timer::start(),
            span: request_span(operation, path),
        }
    }

    /// Runs `future` inside the span, then records the request.
    async fn run<T>(self, future: impl Future<Output = Result<T>>) -> Result<T> {
        let result = future.instrument(self.span.clone()).await;
        self.finish(result.as_ref().err());
        result
    }

    /// Polls `stream` inside the span, and records the request when the stream fails or
    /// ends. A stream dropped before its end is not recorded, since its duration would only
    /// measure how long the caller kept it.
    fn run_stream<T: Send + 'static>(
        self,
        mut stream: BoxStream<'static, Result<T>>,
    ) -> BoxStream<'static, Result<T>> {
        let mut request = Some(self);

        futures::stream::poll_fn(move |cx| {
            let Some(current) = request.as_ref() else {
                return stream.poll_next_unpin(cx);
            };
            let item = current.span.in_scope(|| stream.poll_next_unpin(cx));
            match &item {
                Poll::Ready(Some(Err(e))) => request.take().unwrap().finish(Some(e)),
                Poll::Ready(None) => request.take().unwrap().finish(None),
                _ => (),
            }
            item
        })
        .boxed()
    }

    fn finish(self, error: Option<&Error>) {
        if error.is_some() {
            self.span.record("otel.status_code", "ERROR");
        }

        metrics::store_request(self.operation, self.timer, error.map(error_type));
    }
}

/// Opens the span of one request. The path is an attribute of the span only, never a
/// metric attribute, since each path would create a new time series.
fn request_span(operation: &'static str, path: Option<&Path>) -> Span {
    // A client span outside of a call, such as on a task that lost the span of its call,
    // would start a trace of its own with a single span, so none is opened.
    if Span::current().is_none() {
        return Span::none();
    }

    tracing::info_span!(
        target: SPAN_TARGET,
        "object_store",
        otel.name = %format_args!("object_store.{operation}"),
        otel.kind = "client",
        otel.status_code = Empty,
        object_store.operation = operation,
        object_store.path = path.map(Path::as_ref),
    )
}

/// Polls `stream` inside `span`, and marks the span as failed on the first error.
fn in_span_stream<T: Send + 'static>(
    mut stream: BoxStream<'static, Result<T>>,
    span: Span,
) -> BoxStream<'static, Result<T>> {
    if span.is_none() {
        return stream;
    }

    futures::stream::poll_fn(move |cx| {
        let _entered = span.enter();
        let item = stream.poll_next_unpin(cx);
        if let Poll::Ready(Some(Err(_))) = &item {
            span.record("otel.status_code", "ERROR");
        }
        item
    })
    .boxed()
}

/// Returns the `error.type` attribute of `error`, one of a small fixed set of values.
fn error_type(error: &Error) -> &'static str {
    match error {
        Error::NotFound { .. } => "not_found",
        Error::AlreadyExists { .. } => "already_exists",
        Error::Precondition { .. } => "precondition",
        Error::NotModified { .. } => "not_modified",
        Error::PermissionDenied { .. } => "permission_denied",
        Error::Unauthenticated { .. } => "unauthenticated",
        Error::Generic { .. } => "generic",
        _ => "other",
    }
}

#[cfg(test)]
mod tests {
    use object_store::{ObjectStoreExt as _, memory::InMemory};

    use super::*;

    #[tokio::test]
    async fn forwards_every_request() {
        let store = InstrumentedStore::new(InMemory::new());
        let path = Path::from("a/b");

        store
            .put(&path, Bytes::from_static(b"data").into())
            .await
            .unwrap();
        let bytes = store.get(&path).await.unwrap().bytes().await.unwrap();
        assert_eq!(bytes.as_ref(), b"data");

        let listed: Vec<_> = store.list(Some(&Path::from("a"))).collect().await;
        assert_eq!(listed.len(), 1);

        let mut upload = store.put_multipart(&Path::from("a/c")).await.unwrap();
        upload
            .put_part(Bytes::from_static(b"part").into())
            .await
            .unwrap();
        upload.complete().await.unwrap();
        assert_eq!(
            store
                .get(&Path::from("a/c"))
                .await
                .unwrap()
                .bytes()
                .await
                .unwrap()
                .as_ref(),
            b"part"
        );

        store.delete(&path).await.unwrap();
        assert!(store.get(&path).await.is_err());
    }

    #[test]
    fn error_types_are_fixed() {
        let not_found = Error::NotFound {
            path: "a".to_owned(),
            source: "missing".into(),
        };
        assert_eq!(error_type(&not_found), "not_found");
    }
}
