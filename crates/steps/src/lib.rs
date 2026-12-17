mod ask_user;
mod await_step;
mod check_command;
mod check_container;
mod check_tool;
mod checks;
mod command;
mod common;
mod container_backend;
mod fail;
mod files;
mod foreach;
mod http;
mod mcp_call;
mod patch;
#[cfg(feature = "test-probe")]
pub mod test_probe;
mod transform;

use ask_user::AskUserStep;
use await_step::AwaitStep;
use check_command::CheckCommandStep;
use check_container::CheckContainerStep;
use check_tool::CheckToolStep;
use checks::{CheckContractStep, CheckFormatStep, CheckSchemaStep};
use command::CommandStep;
use engine::StepRegistry;
use fail::FailStep;
use files::{CopyStep, RenderStep, WriteStep};
use foreach::ForeachStep;
use http::HttpStep;
use mcp::McpRuntime;
use mcp_call::McpCallStep;
use patch::{PatchStep, ReadAnchoredStep};
use policy::OperationalLimits;
use std::sync::Arc;
use transform::TransformStep;

pub fn deterministic_registry() -> StepRegistry {
    deterministic_registry_with_mcp_and_operational_limits(
        Arc::new(McpRuntime::public_defaults()),
        OperationalLimits::default(),
    )
}

pub fn deterministic_registry_with_mcp(mcp: Arc<McpRuntime>) -> StepRegistry {
    deterministic_registry_with_mcp_and_operational_limits(mcp, OperationalLimits::default())
}

pub fn deterministic_registry_with_mcp_and_operational_limits(
    mcp: Arc<McpRuntime>,
    operational_limits: OperationalLimits,
) -> StepRegistry {
    let mut registry = StepRegistry::new();
    registry.register(RenderStep);
    registry.register(WriteStep);
    registry.register(CopyStep);
    registry.register(ReadAnchoredStep { operational_limits });
    registry.register(PatchStep { operational_limits });
    registry.register(TransformStep);
    registry.register(CommandStep);
    registry.register(HttpStep);
    registry.register(McpCallStep { runtime: mcp });
    registry.register(AskUserStep);
    registry.register(CheckSchemaStep);
    registry.register(CheckFormatStep);
    registry.register(CheckCommandStep);
    registry.register(CheckToolStep);
    registry.register(CheckContainerStep);
    registry.register(CheckContractStep);
    registry.register(ForeachStep { operational_limits });
    registry.register(FailStep);
    registry.register(AwaitStep);
    registry
}
