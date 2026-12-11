use camino::Utf8PathBuf;

use super::args::LogFormat;
use tracing_subscriber::{
    Registry,
    filter::{EnvFilter, FilterExt, LevelFilter, Targets},
    fmt::MakeWriter,
    layer::Layer,
    prelude::*,
};

/// Upstream OAuth transport targets that embed provider-controlled details in
/// their events: auth logs include token endpoint error bodies, and worker logs
/// include `WWW-Authenticate` challenges. The supported CLI suppresses these
/// exact module subtrees; the MCP library cannot control arbitrary downstream
/// logging.
const SUPPRESSED_RMCP_TARGETS: &[&str] = &["rmcp::transport::auth", "rmcp::transport::worker"];

fn safe_rmcp_targets() -> Targets {
    SUPPRESSED_RMCP_TARGETS.iter().fold(
        Targets::new().with_default(LevelFilter::TRACE),
        |targets, target| targets.with_target(*target, LevelFilter::OFF),
    )
}

fn cli_filter_with_user_filter(
    user_filter: EnvFilter,
) -> impl tracing_subscriber::layer::Filter<Registry> {
    // Use an independent target filter as well as EnvFilter directives. This
    // prevents span-field RUST_LOG selectors from re-enabling unsafe targets.
    user_filter.and(safe_rmcp_targets())
}

fn cli_filter_from_env_or(
    default_filter: &str,
) -> impl tracing_subscriber::layer::Filter<Registry> {
    let user_filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_filter));
    cli_filter_with_user_filter(user_filter)
}

fn filtered_fmt_layer<F, W>(
    filter: F,
    format: LogFormat,
    make_writer: W,
) -> Box<dyn Layer<Registry> + Send + Sync>
where
    F: tracing_subscriber::layer::Filter<Registry> + Send + Sync + 'static,
    W: for<'a> MakeWriter<'a> + Send + Sync + 'static,
{
    match format {
        LogFormat::Text => tracing_subscriber::fmt::layer()
            .compact()
            .with_writer(make_writer)
            .with_filter(filter)
            .boxed(),
        LogFormat::Json => tracing_subscriber::fmt::layer()
            .json()
            .with_writer(make_writer)
            .with_filter(filter)
            .boxed(),
    }
}

/// Read-only generator catalog bundled next to the binary
/// (`<prefix>/share/<product>/generators`). Searched after the user's root so
/// installed packages shadow bundled demos with the same id.
pub(crate) fn bundled_generators_root() -> Option<Utf8PathBuf> {
    let exe = std::env::current_exe().ok()?;
    let bin_dir = exe.parent()?;
    let prefix = bin_dir.parent()?;
    let product = policy::binary_stem()?;
    let root =
        Utf8PathBuf::from_path_buf(prefix.join(format!("share/{product}/generators"))).ok()?;
    root.is_dir().then_some(root)
}

pub(crate) fn init_tracing(verbose: bool, format: LogFormat) {
    let default_filter = if verbose { "debug" } else { "info" };
    let filter = cli_filter_from_env_or(default_filter);
    let layer = filtered_fmt_layer(filter, format, std::io::stderr);
    tracing_subscriber::registry().with(layer).init()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Debug)]
    struct SharedCapture(Arc<Mutex<Vec<u8>>>);

    impl std::io::Write for SharedCapture {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .expect("capture buffer lock")
                .extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for SharedCapture {
        type Writer = Self;

        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }

    const AUTH_PROVIDER_BODY_CANARY: &str = "AUTH_PROVIDER_BODY_CANARY_9f2c4a";
    const WORKER_CHALLENGE_CANARY: &str = "WORKER_CHALLENGE_CANARY_51ad7e";
    const SIBLING_RMCP_CANARY: &str = "SIBLING_RMCP_CANARY_3b8d10";
    const QCG_DIAGNOSTIC_CANARY: &str = "QCG_DIAGNOSTIC_CANARY_6e04fc";

    /// RUST_LOG-style overrides under test: trace-level default, exact-target
    /// enables for both suppressed subtrees, and a span-field selector for the
    /// auth subtree.
    const USER_FILTER_WITH_OVERRIDES: &str = "trace,rmcp::transport::auth=trace,\
        rmcp::transport::worker=trace,\
        rmcp::transport::auth[oauth_request{secret=true}]=trace";

    fn captured_output(format: LogFormat) -> String {
        let buf = Arc::new(Mutex::new(Vec::new()));
        let capture = SharedCapture(buf.clone());
        let user_filter: EnvFilter = USER_FILTER_WITH_OVERRIDES
            .parse()
            .expect("test filter directives must be valid");
        let filter = cli_filter_with_user_filter(user_filter);
        let layer = filtered_fmt_layer(filter, format, capture);
        let subscriber = tracing_subscriber::registry().with(layer);
        tracing::subscriber::with_default(subscriber, || {
            // Emit the auth sentinel from inside the span the span-field
            // selector matches, so the test proves that selector cannot
            // re-enable the suppressed subtree.
            let span = tracing::span!(
                target: "rmcp::transport::auth",
                tracing::Level::TRACE,
                "oauth_request",
                secret = true
            );
            {
                let _entered = span.enter();
                tracing::warn!(
                    target: "rmcp::transport::auth",
                    "{AUTH_PROVIDER_BODY_CANARY} provider body must stay suppressed"
                );
            }
            tracing::error!(
                target: "rmcp::transport::worker",
                "{WORKER_CHALLENGE_CANARY} challenge must stay suppressed"
            );
            tracing::trace!(
                target: "rmcp::transport",
                "{SIBLING_RMCP_CANARY} sibling stays visible at trace"
            );
            tracing::info!(
                target: "qcg::cli",
                "{QCG_DIAGNOSTIC_CANARY} diagnostic stays visible"
            );
        });
        String::from_utf8(buf.lock().expect("capture buffer lock").clone())
            .expect("captured tracing output must be UTF-8")
    }

    #[test]
    fn suppressed_rmcp_targets_emit_nothing_while_siblings_stay_visible() {
        for format in [LogFormat::Text, LogFormat::Json] {
            let output = captured_output(format);
            assert!(
                !output.contains(AUTH_PROVIDER_BODY_CANARY),
                "rmcp::transport::auth WARN provider body leaked in {format:?} output"
            );
            assert!(
                !output.contains(WORKER_CHALLENGE_CANARY),
                "rmcp::transport::worker ERROR challenge leaked in {format:?} output"
            );
            assert!(
                output.contains(SIBLING_RMCP_CANARY),
                "sibling rmcp event missing in {format:?} output"
            );
            assert!(
                output.contains(QCG_DIAGNOSTIC_CANARY),
                "qcg diagnostic missing in {format:?} output"
            );
        }
    }
}
