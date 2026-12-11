use camino::Utf8PathBuf;

use super::args::LogFormat;
use tracing_subscriber::{
    filter::{EnvFilter, FilterExt, LevelFilter, Targets},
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

fn cli_filter_from_env_or(
    default_filter: &str,
) -> impl tracing_subscriber::layer::Filter<tracing_subscriber::Registry> {
    let user_filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_filter));
    // Use an independent target filter as well as EnvFilter directives. This
    // prevents span-field RUST_LOG selectors from re-enabling unsafe targets.
    user_filter.and(safe_rmcp_targets())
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
    match format {
        LogFormat::Text => tracing_subscriber::registry()
            .with(
                tracing_subscriber::fmt::layer()
                    .compact()
                    .with_filter(filter),
            )
            .init(),
        LogFormat::Json => tracing_subscriber::registry()
            .with(tracing_subscriber::fmt::layer().json().with_filter(filter))
            .init(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsafe_rmcp_targets_are_off_even_when_user_filter_enables_them() {
        // EnvFilter supports more-specific span-field directives; combine it
        // with an independent Targets filter so those directives cannot
        // re-enable these dependency targets.
        let user_filter: EnvFilter = "trace,rmcp::transport::auth=trace,\
            rmcp::transport::worker=trace,\
            rmcp::transport::auth[oauth_request{secret=true}]=trace"
            .parse()
            .expect("test filter directives must be valid");
        let safe_targets = safe_rmcp_targets();
        let _subscriber = tracing_subscriber::registry().with(
            tracing_subscriber::fmt::layer().with_filter(user_filter.and(safe_targets.clone())),
        );

        assert_eq!(
            safe_targets.default_level(),
            Some(LevelFilter::TRACE),
            "unrelated targets retain user-requested maximum verbosity"
        );
        for target in SUPPRESSED_RMCP_TARGETS {
            assert_eq!(
                safe_targets
                    .iter()
                    .find(|(configured, _)| configured == target)
                    .map(|(_, level)| level),
                Some(LevelFilter::OFF),
                "{target} must remain disabled regardless of EnvFilter directives"
            );
        }
    }
}
