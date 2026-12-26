//! Emit the live schema for frontend tooling without linking the application.
fn main() -> serde_json::Result<()> {
    let document = api::openapi_document(env!("CARGO_PKG_VERSION"));
    serde_json::to_writer(std::io::stdout().lock(), &document)
}
