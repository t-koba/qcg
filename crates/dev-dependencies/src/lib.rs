//! Dev-only dependency feature unification for workspace test builds.
//!
//! Workspace members depend on this crate as a dev-dependency so that
//! naming different packages in development and test commands selects the
//! same features for the shared third-party dependencies. Cargo can then
//! reuse compiled artifacts across targeted test invocations.
//!
//! This crate intentionally exposes no API and must never be a normal
//! dependency: shipped binary features must not change.
