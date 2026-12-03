use engine::{McpElicitation, StepError};
use mcp::McpInputRequired;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};

pub(crate) fn mcp_elicitation(
    requester: &str,
    required: &McpInputRequired,
) -> Result<McpElicitation, StepError> {
    McpElicitation::new(requester, &stable_mcp_input_requests(required))
}

pub(crate) fn stable_mcp_input_requests(required: &McpInputRequired) -> Vec<(&String, &Value)> {
    let mut requests = required.input_requests.iter().collect::<Vec<_>>();
    // Keep displayed field order deterministic without exposing request
    // content through the opaque question ID.
    requests.sort_by_key(|(request_id, request)| {
        (
            serde_json::to_vec(request)
                .unwrap_or_else(|_| Vec::from(b"{\"sort_key_serialization_failed\":true}")),
            (*request_id).clone(),
        )
    });
    requests
}

/// Summarize approval inputs without copying raw arguments into the form.
/// Destination hosts are the deliberate plaintext audit exception; queries,
/// paths and credentials never become summary fields. The full payload is
/// bound by its digest, not by this display-only list of argument names.
/// A malformed destination cannot produce an approvable query-only summary.
/// Callers must propagate the error (or decline to derive an approval digest)
/// rather than substituting an empty host list for a failed classification.
pub(crate) fn mcp_argument_summary(arguments: &Value) -> Result<Value, &'static str> {
    let mut names = arguments
        .as_object()
        .map(|values| values.keys().cloned().collect::<Vec<_>>())
        .unwrap_or_default();
    names.sort();
    // The approval binds the full argument value through its digest, not
    // just names and size: approving one call must never authorize a
    // regenerated different payload. This summary hash is display-only
    // (unsalted, for stable UI rendering); the binding digest in the
    // operation record is separately salted per operation (E09).
    // Serialization of `Value` is infallible in practice; on theoretical
    // failure the marker below is display-only (never an identity key), so
    // aliasing there cannot complete a foreign question or resume a foreign
    // continuation (E07). Identity paths fail closed via `Result` instead.
    let bytes = serde_json::to_vec(arguments)
        .unwrap_or_else(|_| Vec::from(b"{\"serialization_failed\":true}"));
    // Journaled fetch destinations for the operator allowlist audit and
    // the approval digest below: hosts are not secrets, mirroring HTTP
    // targets journaled in plaintext.
    let destinations: Vec<String> = policy::extract_mcp_destinations(arguments)?
        .into_iter()
        .collect();
    Ok(json!({
        "argument_names": names,
        "encoded_bytes": bytes.len(),
        "arguments_sha256": hex::encode(Sha256::digest(&bytes)),
        "destinations": destinations,
    }))
}
