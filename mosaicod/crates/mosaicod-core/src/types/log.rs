use clap::ValueEnum;

#[derive(Debug, Copy, Clone, PartialEq, Eq, ValueEnum)]
pub enum LogLevel {
    Warning,
    Info,
    Debug,
}

impl LogLevel {
    pub fn as_filter(&self) -> String {
        let level = match self {
            Self::Warning => "warn",
            Self::Info => "info",
            Self::Debug => "trace",
        };

        format!("mosaico={}", level)
    }
}

impl std::fmt::Display for LogLevel {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Warning => write!(f, "warning"),
            Self::Info => write!(f, "info"),
            Self::Debug => write!(f, "debug"),
        }
    }
}

impl std::str::FromStr for LogLevel {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        <Self as ValueEnum>::from_str(s, true)
    }
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, ValueEnum)]
pub enum LogFormat {
    Json,
    Pretty,
    Plain,
}

impl std::fmt::Display for LogFormat {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Json => write!(f, "json"),
            Self::Plain => write!(f, "plain"),
            Self::Pretty => write!(f, "pretty"),
        }
    }
}

impl std::str::FromStr for LogFormat {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        <Self as ValueEnum>::from_str(s, true)
    }
}

/// An additional `tracing` layer installed next to the log output, e.g. the OpenTelemetry
/// layer from `mosaicod-telemetry`.
pub type ExtraLogLayer =
    Box<dyn tracing_subscriber::Layer<tracing_subscriber::Registry> + Send + Sync>;

/// Returns the trace ID of the current request, if there is one. The log line writes it as
/// 32 hex digits.
pub type TraceIdFn = fn() -> Option<u128>;

/// What telemetry adds to the logger. The default adds nothing.
#[derive(Default)]
pub struct LogTelemetry {
    /// Installed with its own filter, independent from the log level, e.g. the layer that
    /// turns spans into OpenTelemetry spans.
    pub tracing: Option<ExtraLogLayer>,
    /// Installed with its own filter, independent from the log level, e.g. the layer that
    /// turns some events into metrics.
    pub metrics: Option<ExtraLogLayer>,
    /// Sends the log lines somewhere else too, e.g. over OTLP. It gets the same filter as
    /// the log output, so it receives exactly the lines that are printed.
    pub export: Option<ExtraLogLayer>,
    /// Adds a `trace_id` field to every JSON log line written inside a request.
    pub trace_id: Option<TraceIdFn>,
}

/// Installs the global `tracing` subscriber.
///
/// The output on stdout always stays, even when `telemetry` exports the lines too, so they
/// survive a crash or an unreachable destination.
pub fn init_logger(format: LogFormat, level: LogLevel, telemetry: LogTelemetry) {
    use tracing_subscriber::util::SubscriberInitExt as _;

    subscriber(format, level, telemetry, std::io::stdout).init();
}

/// Builds the subscriber that [`init_logger`] installs, writing the log output to `writer`.
fn subscriber<W>(
    format: LogFormat,
    level: LogLevel,
    telemetry: LogTelemetry,
    writer: W,
) -> impl tracing::Subscriber + Send + Sync
where
    W: for<'w> tracing_subscriber::fmt::MakeWriter<'w> + Send + Sync + 'static,
{
    use tracing_subscriber::{fmt, prelude::*};

    // The filter only applies to the log output, so the telemetry layers can see spans and
    // events that are not printed.
    let output = match format {
        LogFormat::Json => match telemetry.trace_id {
            Some(trace_id) => fmt::layer()
                .event_format(WithTraceId {
                    inner: fmt::format().json(),
                    trace_id,
                })
                .fmt_fields(fmt::format::JsonFields::new())
                .with_writer(writer)
                .boxed(),
            None => fmt::layer().json().with_writer(writer).boxed(),
        },
        LogFormat::Pretty => fmt::layer()
            .with_target(false)
            .with_ansi(true)
            .with_writer(writer)
            .boxed(),
        LogFormat::Plain => fmt::layer()
            .with_target(false)
            .with_ansi(false)
            .with_writer(writer)
            .boxed(),
    };

    let mut layers: Vec<ExtraLogLayer> = Vec::new();
    layers.extend(telemetry.tracing);
    layers.extend(telemetry.metrics);
    layers.extend(
        telemetry
            .export
            .map(|layer| layer.with_filter(log_filter(level)).boxed()),
    );

    // An empty list of layers is never interested in any event, which would disable the
    // log output too, so no list at all is installed when telemetry adds nothing.
    let layers = (!layers.is_empty()).then_some(layers);

    tracing_subscriber::registry()
        .with(layers)
        .with(output.with_filter(log_filter(level)))
}

/// Wraps the JSON format and adds the `trace_id` field to the lines written inside a
/// request, so the log backend can link each line to its trace.
struct WithTraceId<F> {
    inner: F,
    trace_id: TraceIdFn,
}

impl<S, N, F> tracing_subscriber::fmt::FormatEvent<S, N> for WithTraceId<F>
where
    S: tracing::Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>,
    N: for<'a> tracing_subscriber::fmt::FormatFields<'a> + 'static,
    F: tracing_subscriber::fmt::FormatEvent<S, N>,
{
    fn format_event(
        &self,
        ctx: &tracing_subscriber::fmt::FmtContext<'_, S, N>,
        mut writer: tracing_subscriber::fmt::format::Writer<'_>,
        event: &tracing::Event<'_>,
    ) -> std::fmt::Result {
        use tracing_subscriber::fmt::format::Writer;

        let Some(trace_id) = (self.trace_id)() else {
            return self.inner.format_event(ctx, writer, event);
        };

        let mut line = String::new();
        self.inner
            .format_event(ctx, Writer::new(&mut line), event)?;

        write_with_trace_id(&mut writer, &line, trace_id)
    }
}

/// Writes `line` with a `trace_id` field added at the end of its JSON object, which is how
/// the JSON format writes each event. Writes `line` unchanged if it does not end with an
/// object.
fn write_with_trace_id(
    writer: &mut impl std::fmt::Write,
    line: &str,
    trace_id: u128,
) -> std::fmt::Result {
    let trimmed = line.trim_end();
    match trimmed.strip_suffix('}') {
        // Hex digits need no escaping.
        Some(head) => write!(
            writer,
            "{head},\"trace_id\":\"{trace_id:032x}\"}}{}",
            &line[trimmed.len()..]
        ),
        None => writer.write_str(line),
    }
}

/// Returns the filter of the log output: `RUST_LOG` if set, the given level otherwise.
fn log_filter(level: LogLevel) -> tracing_subscriber::EnvFilter {
    tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(level.as_filter()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn with_trace_id(line: &str, trace_id: u128) -> String {
        let mut out = String::new();
        write_with_trace_id(&mut out, line, trace_id).unwrap();
        out
    }

    #[test]
    fn adds_field_before_closing_brace() {
        assert_eq!(
            with_trace_id("{\"level\":\"INFO\"}\n", 0xabc),
            "{\"level\":\"INFO\",\"trace_id\":\"00000000000000000000000000000abc\"}\n"
        );
    }

    #[test]
    fn json_lines_carry_the_trace_id() {
        use std::sync::{Arc, Mutex};

        use tracing_subscriber::{fmt, prelude::*};

        let out = Arc::new(Mutex::new(Vec::<u8>::new()));
        let writer = out.clone();
        let layer = fmt::layer()
            .event_format(WithTraceId {
                inner: fmt::format().json(),
                trace_id: || Some(0x0af7651916cd43dd8448eb211c80319c),
            })
            .fmt_fields(fmt::format::JsonFields::new())
            .with_writer(move || TestWriter(writer.clone()));

        tracing::subscriber::with_default(tracing_subscriber::registry().with(layer), || {
            tracing::info!("hello");
        });

        let line = String::from_utf8(out.lock().unwrap().clone()).unwrap();
        assert!(line.starts_with('{'), "{line}");
        assert!(
            line.ends_with(",\"trace_id\":\"0af7651916cd43dd8448eb211c80319c\"}\n"),
            "{line}"
        );
    }

    struct TestWriter(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);

    impl std::io::Write for TestWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().write(buf)
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    /// Without telemetry, the subscriber of [`init_logger`] has no telemetry layer, and the
    /// log output must still print every line.
    #[test]
    fn logs_without_telemetry() {
        use std::sync::{Arc, Mutex};

        let out = Arc::new(Mutex::new(Vec::<u8>::new()));
        let writer = out.clone();
        let subscriber = subscriber(
            LogFormat::Plain,
            LogLevel::Info,
            LogTelemetry::default(),
            move || TestWriter(writer.clone()),
        );

        tracing::subscriber::with_default(subscriber, || {
            tracing::warn!(target: "mosaicod_test", "printed");
        });

        let output = String::from_utf8(out.lock().unwrap().clone()).unwrap();
        assert!(output.contains("printed"), "{output:?}");
    }

    #[test]
    fn leaves_other_lines_unchanged() {
        assert_eq!(with_trace_id("not json\n", 0xabc), "not json\n");
    }
}
