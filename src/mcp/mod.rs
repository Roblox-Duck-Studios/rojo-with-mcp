//! A [Model Context Protocol](https://modelcontextprotocol.io) server that lets
//! AI agents connect Roblox Studio to Rojo without a person having to click
//! through the plugin.
//!
//! Agents speak JSON-RPC to this process over stdio, one message per line, so
//! nothing else may be written to stdout. See [`bridge`] for how this process
//! reaches Studio.

pub mod bridge;
mod tools;

use std::{
    io::{self, BufRead, Write},
    sync::Arc,
    thread,
};

use serde::Deserialize;
use serde_json::{json, Value};

use self::tools::Tools;

/// The versions of MCP that we can speak, newest first.
const PROTOCOL_VERSIONS: &[&str] = &["2025-11-25", "2025-06-18", "2025-03-26", "2024-11-05"];

const INSTRUCTIONS: &str = "Connects Roblox Studio to Rojo, which syncs a project on the file \
    system into Studio. Call rojo_connect with the path of the project before relying on changes \
    to its files showing up in Studio. Do not run `rojo serve` or ask the user to connect in the \
    plugin; rojo_connect does both.";

const PARSE_ERROR: i32 = -32700;
const INVALID_REQUEST: i32 = -32600;
const METHOD_NOT_FOUND: i32 = -32601;
const INVALID_PARAMS: i32 = -32602;

#[derive(Debug, Deserialize)]
struct Message {
    /// Absent for notifications, which must not be responded to.
    id: Option<Value>,
    /// Absent for responses, which we don't expect since we send no requests.
    method: Option<String>,
    #[serde(default)]
    params: Value,
}

/// Runs the MCP server until stdin is closed.
pub fn run(bridge_port: u16) -> anyhow::Result<()> {
    bridge::spawn_bridge(bridge_port)?;
    let tools = Arc::new(Tools::new(bridge_port)?);

    for line in io::stdin().lock().lines() {
        let line = line?;
        if line.trim().is_empty() {
            continue;
        }

        let message = match serde_json::from_str::<Value>(&line) {
            Ok(value) => serde_json::from_value::<Message>(value)
                .map_err(|err| (INVALID_REQUEST, err.to_string())),
            Err(err) => Err((PARSE_ERROR, err.to_string())),
        };

        match message {
            Ok(Message {
                id: Some(id),
                method: Some(method),
                params,
            }) => {
                // Connecting can take a while, and clients expect to be able to
                // ping us or call other tools in the meantime.
                let tools = Arc::clone(&tools);
                thread::spawn(move || respond(id, handle_request(&tools, &method, params)));
            }
            Ok(_) => {}
            Err(err) => respond(Value::Null, Err(err)),
        }
    }

    Ok(())
}

fn respond(id: Value, result: Result<Value, (i32, String)>) {
    let response = match result {
        Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
        Err((code, message)) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": code, "message": message },
        }),
    };

    // If this fails, the client is gone and stdin is about to close too.
    let mut stdout = io::stdout().lock();
    let _ = writeln!(stdout, "{response}").and_then(|_| stdout.flush());
}

fn handle_request(tools: &Tools, method: &str, params: Value) -> Result<Value, (i32, String)> {
    match method {
        "initialize" => Ok(initialize(&params)),
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({ "tools": Tools::definitions() })),
        "tools/call" => {
            let name = params["name"].as_str().unwrap_or_default();
            let args = match &params["arguments"] {
                Value::Null => json!({}),
                args => args.clone(),
            };

            let result = tools
                .call(name, args)
                .ok_or_else(|| (INVALID_PARAMS, format!("Unknown tool: {name}")))?;

            // Failures are reported as results so that the agent sees them.
            let (text, is_error) = match result {
                Ok(value) => (value.to_string(), false),
                Err(err) => (format!("{err:#}"), true),
            };
            Ok(json!({
                "content": [{ "type": "text", "text": text }],
                "isError": is_error,
            }))
        }
        _ => Err((METHOD_NOT_FOUND, format!("Unknown method: {method}"))),
    }
}

fn initialize(params: &Value) -> Value {
    let requested = params["protocolVersion"].as_str().unwrap_or_default();
    let version = PROTOCOL_VERSIONS
        .iter()
        .find(|version| **version == requested)
        .unwrap_or(&PROTOCOL_VERSIONS[0]);

    json!({
        "protocolVersion": version,
        "capabilities": { "tools": {} },
        "serverInfo": { "name": "rojo", "version": env!("CARGO_PKG_VERSION") },
        "instructions": INSTRUCTIONS,
    })
}
