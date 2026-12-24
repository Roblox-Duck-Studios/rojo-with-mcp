use clap::Parser;

use crate::mcp::{self, bridge::DEFAULT_BRIDGE_PORT};

/// Run an MCP server that lets AI agents connect Roblox Studio to Rojo.
///
/// This is meant to be started by an MCP client, such as an AI coding agent,
/// and communicates with it over stdin and stdout. The Rojo plugin must be
/// installed in Studio. Its 'Agent Connections' setting controls what agents are
/// allowed to do.
#[derive(Debug, Parser)]
pub struct McpCommand {
    /// The port used to communicate with the plugin. The plugin always uses the
    /// default, so this is only useful for testing.
    #[clap(long, default_value_t = DEFAULT_BRIDGE_PORT, hide = true)]
    pub bridge_port: u16,
}

impl McpCommand {
    pub fn run(self) -> anyhow::Result<()> {
        mcp::run(self.bridge_port)
    }
}
