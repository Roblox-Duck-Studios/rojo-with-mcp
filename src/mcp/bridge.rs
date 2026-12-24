//! The bridge between `rojo mcp` and the Studio plugin.
//!
//! Studio plugins can make HTTP requests but can't receive them, so the plugin
//! polls this bridge, reporting its status and picking up commands.
//!
//! The plugin only knows one port to look at, but every agent runs its own
//! `rojo mcp` process. Whichever process binds the port first hosts the bridge,
//! and all processes (the host included) use it through [`BridgeClient`]. The
//! others keep trying to bind, so one takes over if the host exits. No state
//! needs to be handed over because plugins report theirs on every poll.

use std::{
    collections::HashMap,
    convert::Infallible,
    net::{Ipv4Addr, SocketAddr},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use anyhow::{bail, Context};
use hyper::{
    body,
    server::Server,
    service::{make_service_fn, service_fn},
    Body, Method, Request, Response, StatusCode,
};
use serde::{Deserialize, Serialize};
use tokio::runtime::Runtime;
use uuid::Uuid;

use crate::web::{
    origin::{allowed_hosts, check_request_origin},
    util::{json, response},
};

/// Must match `BRIDGE_PORT` in `plugin/src/AgentBridge.lua`.
pub const DEFAULT_BRIDGE_PORT: u16 = 34871;

/// Must match `PROTOCOL_VERSION` in `plugin/src/AgentBridge.lua`.
pub const BRIDGE_PROTOCOL_VERSION: u32 = 1;

/// Plugins poll about once a second, so one that has been quiet for this long
/// has most likely been closed.
const STUDIO_TIMEOUT: Duration = Duration::from_secs(10);

/// Commands that aren't picked up in this time are dropped, so that a Studio
/// that was frozen doesn't act on a request the agent has given up on.
const COMMAND_TIMEOUT: Duration = Duration::from_secs(10);

/// How often to check whether the process hosting the bridge has exited.
const TAKEOVER_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StudioStatus {
    NotConnected,
    Connecting,
    /// Studio is waiting for a person to accept the initial sync.
    Confirming,
    Connected,
    Error,
}

/// What the plugin tells us about itself on every poll.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Studio {
    pub studio_id: String,
    pub place_name: String,
    // Luau numbers are doubles, and may be encoded as such.
    #[serde(deserialize_with = "deserialize_luau_id")]
    pub place_id: u64,
    pub status: StudioStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project_name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub address: Option<String>,
    /// The Rojo server's session ID, to tell which server this is connected to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// The last command that the plugin acted on. The status is only a response
    /// to a command once this matches its ID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_command_id: Option<Uuid>,
}

fn deserialize_luau_id<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<u64, D::Error> {
    f64::deserialize(deserializer).map(|id| id as u64)
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PollRequest {
    protocol_version: u32,
    #[serde(flatten)]
    studio: Studio,
}

#[derive(Debug, Serialize)]
struct PollResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    command: Option<QueuedCommand>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(
    tag = "type",
    rename_all = "camelCase",
    rename_all_fields = "camelCase"
)]
pub enum Command {
    /// Only a port is sent, never a host, so that the bridge can't be used to
    /// point Studio at another machine.
    Connect {
        port: u16,
        session_id: String,
    },
    Disconnect,
}

#[derive(Debug, Clone, Serialize)]
struct QueuedCommand {
    id: Uuid,
    #[serde(flatten)]
    command: Command,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CommandRequest {
    studio_id: String,
    command: Command,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CommandResponse {
    command_id: Uuid,
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BridgeState {
    protocol_version: u32,
    uptime_ms: u64,
    pub studios: Vec<Studio>,
}

impl BridgeState {
    /// How long the bridge has been able to hear from plugins.
    pub fn uptime(&self) -> Duration {
        Duration::from_millis(self.uptime_ms)
    }
}

struct StudioEntry {
    studio: Studio,
    last_seen: Instant,
    pending: Option<(QueuedCommand, Instant)>,
}

struct Bridge {
    started: Instant,
    studios: Mutex<HashMap<String, StudioEntry>>,
}

impl Bridge {
    fn new() -> Self {
        Self {
            started: Instant::now(),
            studios: Mutex::new(HashMap::new()),
        }
    }

    fn state(&self) -> BridgeState {
        let mut entries = self.studios.lock().unwrap();
        entries.retain(|_, entry| entry.last_seen.elapsed() < STUDIO_TIMEOUT);

        let mut studios: Vec<_> = entries.values().map(|entry| entry.studio.clone()).collect();
        studios.sort_by(|a, b| a.studio_id.cmp(&b.studio_id));

        BridgeState {
            protocol_version: BRIDGE_PROTOCOL_VERSION,
            uptime_ms: self.started.elapsed().as_millis() as u64,
            studios,
        }
    }

    fn poll(&self, studio: Studio) -> PollResponse {
        let mut entries = self.studios.lock().unwrap();

        let pending = entries
            .remove(&studio.studio_id)
            .and_then(|entry| entry.pending);

        entries.insert(
            studio.studio_id.clone(),
            StudioEntry {
                studio,
                last_seen: Instant::now(),
                pending: None,
            },
        );

        PollResponse {
            command: pending
                .filter(|(_, queued_at)| queued_at.elapsed() < COMMAND_TIMEOUT)
                .map(|(command, _)| command),
        }
    }

    /// Queues a command, returning its ID, or `None` if there's no such Studio.
    fn queue(&self, request: CommandRequest) -> Option<Uuid> {
        let mut entries = self.studios.lock().unwrap();
        let entry = entries.get_mut(&request.studio_id)?;

        let id = Uuid::new_v4();
        let command = QueuedCommand {
            id,
            command: request.command,
        };
        entry.pending = Some((command, Instant::now()));

        Some(id)
    }

    async fn handle(&self, request: Request<Body>) -> Response<Body> {
        let (parts, body) = request.into_parts();
        let body = match body::to_bytes(body).await {
            Ok(body) => body,
            Err(err) => return bad_request(err),
        };

        match (&parts.method, parts.uri.path()) {
            (&Method::GET, "/bridge/state") => json(self.state(), StatusCode::OK),
            (&Method::POST, "/bridge/poll") => match serde_json::from_slice::<PollRequest>(&body) {
                Ok(request) if request.protocol_version != BRIDGE_PROTOCOL_VERSION => {
                    log::warn!(
                        "A Rojo plugin tried to connect, but its version doesn't match this \
                         version of Rojo. Reinstall the plugin and restart Studio."
                    );
                    bad_request("Mismatched protocol version")
                }
                Ok(request) => json(self.poll(request.studio), StatusCode::OK),
                Err(err) => bad_request(err),
            },
            (&Method::POST, "/bridge/command") => match serde_json::from_slice(&body) {
                Ok(request) => match self.queue(request) {
                    Some(command_id) => json(CommandResponse { command_id }, StatusCode::OK),
                    None => response(StatusCode::NOT_FOUND, "text/plain", "No such Studio"),
                },
                Err(err) => bad_request(err),
            },
            _ => response(StatusCode::NOT_FOUND, "text/plain", "Not Found"),
        }
    }
}

fn bad_request(message: impl ToString) -> Response<Body> {
    response(StatusCode::BAD_REQUEST, "text/plain", message.to_string())
}

/// Hosts the bridge from a background thread, waiting for the port to become
/// available if another process has it.
pub fn spawn_bridge(port: u16) -> anyhow::Result<()> {
    let runtime = Runtime::new().context("Failed to start the async runtime for the MCP bridge")?;

    thread::Builder::new()
        .name("mcp-bridge".to_owned())
        .spawn(move || loop {
            if let Err(err) = runtime.block_on(host_bridge(port)) {
                log::trace!("Not hosting the MCP bridge: {err}");
            }
            thread::sleep(TAKEOVER_INTERVAL);
        })
        .context("Failed to start the MCP bridge thread")?;

    Ok(())
}

async fn host_bridge(port: u16) -> hyper::Result<()> {
    let address = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
    let server = Server::try_bind(&address)?;
    log::debug!("Hosting the MCP bridge on {address}");

    let bridge = Arc::new(Bridge::new());
    // Without this, any website could queue commands for Studio.
    let allowed = allowed_hosts(address.ip(), port, &[]);

    let make_service = make_service_fn(move |_| {
        let bridge = Arc::clone(&bridge);
        let allowed = allowed.clone();

        async move {
            Ok::<_, Infallible>(service_fn(move |request| {
                let bridge = Arc::clone(&bridge);
                let allowed = allowed.clone();

                async move {
                    if let Some(rejection) = check_request_origin(&request, allowed.as_ref()) {
                        return Ok::<_, Infallible>(rejection);
                    }
                    Ok(bridge.handle(request).await)
                }
            }))
        }
    });

    server.serve(make_service).await
}

/// Talks to the bridge, whichever process is hosting it.
pub struct BridgeClient {
    http: reqwest::blocking::Client,
    port: u16,
}

impl BridgeClient {
    pub fn new(http: reqwest::blocking::Client, port: u16) -> Self {
        Self { http, port }
    }

    pub fn state(&self) -> anyhow::Result<BridgeState> {
        // Nothing may be listening for a moment at startup, or while another
        // process takes over hosting.
        const ATTEMPTS: u32 = 15;
        let url = format!("http://127.0.0.1:{}/bridge/state", self.port);

        let mut attempt = 1;
        let response = loop {
            match self.http.get(&url).send() {
                Ok(response) => break response,
                Err(err) if attempt == ATTEMPTS => {
                    return Err(err).context("Could not reach the MCP bridge")
                }
                Err(_) => {
                    attempt += 1;
                    thread::sleep(Duration::from_millis(200));
                }
            }
        };

        let state: BridgeState = response
            .error_for_status()
            .and_then(|response| response.json())
            .with_context(|| {
                format!(
                    "Port {} is being used by something other than Rojo's MCP bridge",
                    self.port
                )
            })?;

        if state.protocol_version != BRIDGE_PROTOCOL_VERSION {
            bail!("Another `rojo mcp` process from an incompatible version of Rojo is running");
        }

        Ok(state)
    }

    pub fn send(&self, studio_id: &str, command: Command) -> anyhow::Result<Uuid> {
        let response = self
            .http
            .post(format!("http://127.0.0.1:{}/bridge/command", self.port))
            .json(&CommandRequest {
                studio_id: studio_id.to_owned(),
                command,
            })
            .send()
            .context("Could not reach the MCP bridge")?;

        if response.status() == StatusCode::NOT_FOUND.as_u16() {
            bail!("Studio '{studio_id}' is no longer running");
        }

        let response: CommandResponse = response.error_for_status()?.json()?;
        Ok(response.command_id)
    }
}

#[cfg(test)]
mod test {
    use super::*;

    fn studio(id: &str) -> Studio {
        serde_json::from_value(serde_json::json!({
            "studioId": id,
            "placeName": "Place1",
            "placeId": 1.5e14,
            "status": "NotConnected",
        }))
        .unwrap()
    }

    fn disconnect(id: &str) -> CommandRequest {
        CommandRequest {
            studio_id: id.to_owned(),
            command: Command::Disconnect,
        }
    }

    #[test]
    fn accepts_place_ids_encoded_as_floats() {
        assert_eq!(studio("a").place_id, 150_000_000_000_000);
    }

    #[test]
    fn delivers_a_command_once_to_the_right_studio() {
        let bridge = Bridge::new();
        bridge.poll(studio("a"));
        bridge.poll(studio("b"));

        let id = bridge.queue(disconnect("a")).unwrap();

        assert!(bridge.poll(studio("b")).command.is_none());
        assert_eq!(bridge.poll(studio("a")).command.unwrap().id, id);
        assert!(bridge.poll(studio("a")).command.is_none());
    }

    #[test]
    fn drops_commands_that_were_not_picked_up_in_time() {
        let bridge = Bridge::new();
        bridge.poll(studio("a"));
        bridge.queue(disconnect("a")).unwrap();

        {
            let mut studios = bridge.studios.lock().unwrap();
            let (_, queued_at) = studios.get_mut("a").unwrap().pending.as_mut().unwrap();
            *queued_at = Instant::now().checked_sub(COMMAND_TIMEOUT).unwrap();
        }

        assert!(bridge.poll(studio("a")).command.is_none());
    }

    #[test]
    fn forgets_studios_that_stop_polling() {
        let bridge = Bridge::new();
        bridge.poll(studio("a"));
        assert_eq!(bridge.state().studios.len(), 1);

        bridge
            .studios
            .lock()
            .unwrap()
            .get_mut("a")
            .unwrap()
            .last_seen = Instant::now().checked_sub(STUDIO_TIMEOUT).unwrap();

        assert!(bridge.state().studios.is_empty());
        assert!(bridge.queue(disconnect("a")).is_none());
    }
}
