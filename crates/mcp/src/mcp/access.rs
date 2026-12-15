use std::collections::BTreeSet;

use super::error::McpError;
use super::profile::McpProfile;
use super::transport::McpTransport;

#[derive(Debug, Clone)]
pub struct McpAccess {
    pub network_hosts: BTreeSet<String>,
    pub commands: Vec<McpCommandAccess>,
    pub workspace: std::path::PathBuf,
    /// Run-scoped cgroup-v2 cleanup scope when crash recovery is enabled.
    /// `None` preserves existing live cancellation with no crash claim.
    pub host_cgroup: Option<policy::HostCgroupScope>,
    /// Journals container effect intents; `None` creates unjournaled.
    pub effects: Option<std::sync::Arc<dyn container::EffectLedger>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct McpCommandAccess {
    pub argv: Vec<String>,
    pub isolation: McpCommandIsolation,
    pub image: Option<String>,
    pub runtime: Option<policy::ContainerRuntime>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum McpCommandIsolation {
    Container,
    TrustedHost,
}

impl McpCommandAccess {
    pub fn trusted_host(argv: Vec<String>) -> Self {
        Self {
            argv,
            isolation: McpCommandIsolation::TrustedHost,
            image: None,
            runtime: None,
        }
    }
}

impl McpAccess {
    pub(crate) fn validate(&self, profile: &McpProfile) -> Result<(), McpError> {
        match profile.transport() {
            McpTransport::StreamableHttp => {
                for host in profile.allowed_hosts() {
                    if !self.network_hosts.contains(host) {
                        return Err(McpError::Configuration(format!(
                            "MCP server `{}` requires permissions.network entry `{host}`",
                            profile.id()
                        )));
                    }
                }
            }
            McpTransport::Stdio => {
                if !self
                    .commands
                    .iter()
                    .any(|allowed| allowed.argv == profile.command())
                {
                    return Err(McpError::Configuration(format!(
                        "MCP server `{}` command is not allowed by permissions.commands",
                        profile.id()
                    )));
                }
            }
        }
        Ok(())
    }
}
