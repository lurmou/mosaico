//! Client spans of the database queries.
//!
//! Every query runs through [`AsExec::as_exec`](crate::AsExec::as_exec), which wraps the
//! executor in [`TracedExecutor`]. It opens one span per query run inside a call, with the
//! OpenTelemetry `client` kind, so a trace shows how long each query took within its call. When
//! telemetry is off, no layer is interested in these spans and they cost almost nothing.

use std::task::Poll;

use futures::{FutureExt as _, StreamExt as _, future::BoxFuture, stream::BoxStream};
use sqlx::{Database, Describe, Either, Error, Execute, Executor};
use tracing::{Span, field::Empty};

use crate::core::DatabaseType;

/// Target of the spans. It matches the `otel::client` prefix that `mosaicod-telemetry`
/// records, and it stays out of the log output, whose filter only lets `mosaico*` in.
const SPAN_TARGET: &str = "otel::client::db";

/// Value of the `db.system.name` attribute, also the span name of an unknown operation.
const DB_SYSTEM: &str = "postgresql";

/// An executor that opens a client span for every query it runs.
///
/// With a pool, the span also covers the wait for a free connection, which is part of the
/// time the request spends on the query.
#[derive(Debug)]
pub struct TracedExecutor<E>(pub E);

impl<'c, E> Executor<'c> for TracedExecutor<E>
where
    E: Executor<'c, Database = DatabaseType>,
{
    type Database = DatabaseType;

    fn fetch_many<'e, 'q: 'e, Q>(
        self,
        query: Q,
    ) -> BoxStream<
        'e,
        Result<
            Either<<Self::Database as Database>::QueryResult, <Self::Database as Database>::Row>,
            Error,
        >,
    >
    where
        'c: 'e,
        Q: 'q + Execute<'q, Self::Database>,
    {
        let span = query_span(query.sql());
        if span.is_none() {
            return self.0.fetch_many(query);
        }
        let stream = span.in_scope(|| self.0.fetch_many(query));
        in_span_stream(stream, span)
    }

    fn fetch_optional<'e, 'q: 'e, Q>(
        self,
        query: Q,
    ) -> BoxFuture<'e, Result<Option<<Self::Database as Database>::Row>, Error>>
    where
        'c: 'e,
        Q: 'q + Execute<'q, Self::Database>,
    {
        let span = query_span(query.sql());
        if span.is_none() {
            return self.0.fetch_optional(query);
        }
        let mut future = span.in_scope(|| self.0.fetch_optional(query));

        futures::future::poll_fn(move |cx| {
            let _entered = span.enter();
            let result = future.poll_unpin(cx);
            if let Poll::Ready(Err(_)) = &result {
                record_error(&span);
            }
            result
        })
        .boxed()
    }

    fn prepare_with<'e, 'q: 'e>(
        self,
        sql: &'q str,
        parameters: &'e [<Self::Database as Database>::TypeInfo],
    ) -> BoxFuture<'e, Result<<Self::Database as Database>::Statement<'q>, Error>>
    where
        'c: 'e,
    {
        self.0.prepare_with(sql, parameters)
    }

    fn describe<'e, 'q: 'e>(
        self,
        sql: &'q str,
    ) -> BoxFuture<'e, Result<Describe<Self::Database>, Error>>
    where
        'c: 'e,
    {
        self.0.describe(sql)
    }
}

/// Opens the span of one query, or returns a disabled span outside a call, which the
/// executor then skips. It records a short summary of the query, such as
/// `SELECT topic_t`, rather than its text, which can be long for the bulk inserts.
fn query_span(sql: &str) -> Span {
    // A client span outside of a call, such as on a task that lost the span of its call,
    // would start a trace of its own with a single span, so none is opened.
    if Span::current().is_none() {
        return Span::none();
    }

    let summary = Summary::of(sql);

    tracing::info_span!(
        target: SPAN_TARGET,
        "db.query",
        otel.name = %summary,
        otel.kind = "client",
        otel.status_code = Empty,
        db.system.name = DB_SYSTEM,
        db.operation.name = summary.operation,
        db.collection.name = summary.table,
        db.query.summary = %summary,
    )
}

/// Polls `stream` inside `span`, and marks the span as failed on the first error.
fn in_span_stream<'e, T: 'e>(
    mut stream: BoxStream<'e, Result<T, Error>>,
    span: Span,
) -> BoxStream<'e, Result<T, Error>> {
    futures::stream::poll_fn(move |cx| {
        let _entered = span.enter();
        let item = stream.poll_next_unpin(cx);
        if let Poll::Ready(Some(Err(_))) = &item {
            record_error(&span);
        }
        item
    })
    .boxed()
}

fn record_error(span: &Span) {
    span.record("otel.status_code", "ERROR");
}

/// Returns the first word of `sql` when it is an upper-case keyword, such as `SELECT` or
/// `INSERT`. The span is named after it, or after [`DB_SYSTEM`] when the query starts
/// otherwise, like the generated queries that start with a parenthesis.
fn operation(sql: &str) -> Option<&str> {
    sql.split_whitespace()
        .next()
        .filter(|word| !word.is_empty() && word.bytes().all(|b| b.is_ascii_uppercase()))
}

/// The `db.query.summary` of a query: its operation and the first table it names, such as
/// `SELECT topic_t` or `INSERT chunk_t`. Both come from SQL written in the code, so they
/// take few distinct values.
struct Summary<'a> {
    operation: Option<&'a str>,
    table: Option<&'a str>,
}

impl<'a> Summary<'a> {
    fn of(sql: &'a str) -> Self {
        Self {
            operation: operation(sql),
            table: table(sql),
        }
    }
}

impl std::fmt::Display for Summary<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match (self.operation, self.table) {
            (Some(operation), Some(table)) => write!(f, "{operation} {table}"),
            (Some(operation), None) => f.write_str(operation),
            (None, _) => f.write_str(DB_SYSTEM),
        }
    }
}

/// Returns the first table that `sql` names: the name that starts the word after the
/// first `FROM`, `INTO` or `UPDATE`, as in `chunk_t(column_id, ...)`. Returns nothing when
/// that word does not start with a name, such as a subquery.
fn table(sql: &str) -> Option<&str> {
    let mut words = sql.split_whitespace();
    words.find(|word| matches!(*word, "FROM" | "INTO" | "UPDATE"))?;

    let word = words.next()?;
    let end = word
        .find(|c: char| !(c.is_ascii_alphanumeric() || c == '_' || c == '.'))
        .unwrap_or(word.len());
    let name = &word[..end];
    (!name.is_empty()).then_some(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn operation_is_the_first_keyword() {
        assert_eq!(operation("SELECT * FROM topic_t"), Some("SELECT"));
        assert_eq!(operation("\n  INSERT INTO topic_t"), Some("INSERT"));
        assert_eq!(operation("select 1"), None);
        assert_eq!(operation(""), None);
        assert_eq!(operation("(SELECT 1) UNION (SELECT 2)"), None);
    }

    #[test]
    fn summary_names_the_operation_and_the_first_table() {
        let summary = |sql| Summary::of(sql).to_string();

        assert_eq!(
            summary("SELECT * FROM topic_t WHERE id = $1"),
            "SELECT topic_t"
        );
        assert_eq!(
            summary("INSERT INTO chunk_t (a, b) VALUES ($1, $2)"),
            "INSERT chunk_t"
        );
        assert_eq!(
            summary("INSERT INTO chunk_t(a, b) VALUES ($1, $2)"),
            "INSERT chunk_t"
        );
        assert_eq!(summary("UPDATE topic_t SET a = $1"), "UPDATE topic_t");
        assert_eq!(
            summary("DELETE FROM chunk_t WHERE topic_id = $1"),
            "DELETE chunk_t"
        );
        assert_eq!(summary("SELECT 1"), "SELECT");
        assert_eq!(summary("SELECT * FROM (SELECT 1) AS t"), "SELECT");
        assert_eq!(summary("(SELECT 1) UNION (SELECT 2)"), "postgresql");
    }
}
