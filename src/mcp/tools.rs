//! The tools that `rojo mcp` gives to agents.

use std::{
    collections::HashMap,
    net::{Ipv4Addr, TcpListener},
    path::{Path, PathBuf},
    sync::{mpsc, Arc, Mutex},
    thread,
    time::{Duration, Instant},
};

use anyhow::{bail, Context};
use memofs::Vfs;
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use crate::{
    cli::DEFAULT_PORT,
    serve_session::ServeSession,
    web::{interface::ServerInfoResponse, util::deserialize_msgpack, LiveServer},
};

use super::bridge::{BridgeClient, Command, Studio, StudioStatus};

const DEFAULT_TIMEOUT_SECONDS: u64 = 60;
const MAX_TIMEOUT_SECONDS: u64 = 600;

const POLL_INTERVAL: Duration = Duration::from_millis(200);

/// A plugin that can't find a bridge only retries every few seconds. Until a new
/// bridge has been up for longer than that, another Studio may be open that we
/// don't know of yet, so we can't tell whether the choice of Studio is
/// ambiguous. Must be longer than `IDLE_INTERVAL` in
/// `plugin/src/AgentBridge.lua`.
const DISCOVERY_TIME: Duration = Duration::from_secs(5);

const NO_STUDIO_HELP: &str = "No Roblox Studio with the Rojo plugin was found. Make sure that \
    Studio is open with a place loaded, that the Rojo plugin installed in it is from this version \
    of Rojo, that the plugin's 'Agent Connections' setting is not 'Disabled', and that the plugin \
    has been allowed to make HTTP requests to localhost.";

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
struct ConnectArgs {
    project: Option<PathBuf>,
    port: Option<u16>,
    studio_id: Option<String>,
    timeout_seconds: Option<u64>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields, default)]
struct DisconnectArgs {
    studio_id: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct StatusArgs {}

pub struct Tools {
    http: reqwest::blocking::Client,
    bridge: BridgeClient,
    /// Ports of the servers this process is running, by canonical project path.
    servers: Mutex<HashMap<PathBuf, u16>>,
}

impl Tools {
    pub fn new(bridge_port: u16) -> anyhow::Result<Self> {
        let http = reqwest::blocking::Client::builder()
            // Everything we talk to is on this machine.
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .build()?;

        Ok(Self {
            bridge: BridgeClient::new(http.clone(), bridge_port),
            http,
            servers: Mutex::new(HashMap::new()),
        })
    }

    pub fn definitions() -> Value {
        let studio_id = json!({
            "type": "string",
            "description": "Which Studio window to use, from rojo_status. Only needed when more \
                than one is open.",
        });

        json!([
            {
                "name": "rojo_connect",
                "description": "Sync a Rojo project into Roblox Studio. Starts a Rojo server for \
                    the project if needed, tells the Rojo plugin in Studio to connect to it, and \
                    waits until the project is synced. After this, file changes sync to Studio \
                    live. The server runs until this MCP server exits. Instances in Studio that \
                    conflict with the project are overwritten.",
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "project": {
                            "type": "string",
                            "description": "Path to the project file, or a folder containing \
                                default.project.json. Defaults to the current directory, unless \
                                only a port is given.",
                        },
                        "port": {
                            "type": "integer",
                            "minimum": 1,
                            "maximum": 65535,
                            "description": "With a project, the port to serve it on. Without one, \
                                the port of a `rojo serve` that is already running on this \
                                machine, to connect to that instead.",
                        },
                        "studioId": studio_id,
                        "timeoutSeconds": {
                            "type": "integer",
                            "minimum": 1,
                            "maximum": MAX_TIMEOUT_SECONDS,
                            "description": "How long to wait for Studio. Defaults to 60.",
                        },
                    },
                    "additionalProperties": false,
                },
                "annotations": {
                    "title": "Connect Studio to Rojo",
                    "readOnlyHint": false,
                    "destructiveHint": true,
                    "idempotentHint": true,
                    "openWorldHint": false,
                },
            },
            {
                "name": "rojo_disconnect",
                "description": "Disconnect Roblox Studio from its Rojo server. Instances that were \
                    already synced stay in Studio.",
                "inputSchema": {
                    "type": "object",
                    "properties": { "studioId": studio_id },
                    "additionalProperties": false,
                },
                "annotations": {
                    "title": "Disconnect Studio from Rojo",
                    "readOnlyHint": false,
                    "destructiveHint": false,
                    "idempotentHint": true,
                    "openWorldHint": false,
                },
            },
            {
                "name": "rojo_status",
                "description": "List the open Roblox Studio windows that have the Rojo plugin, \
                    whether each is connected to a Rojo server, and the servers that this MCP \
                    server is running.",
                "inputSchema": {
                    "type": "object",
                    "properties": {},
                    "additionalProperties": false,
                },
                "annotations": {
                    "title": "Rojo status",
                    "readOnlyHint": true,
                    "openWorldHint": false,
                },
            },
        ])
    }

    /// Runs a tool. Returns `None` if there's no tool with that name.
    pub fn call(&self, name: &str, args: Value) -> Option<anyhow::Result<Value>> {
        Some(match name {
            "rojo_connect" => parse_args(args).and_then(|args| self.connect(args)),
            "rojo_disconnect" => parse_args(args).and_then(|args| self.disconnect(args)),
            "rojo_status" => parse_args(args).and_then(|StatusArgs {}| self.status()),
            _ => return None,
        })
    }

    fn connect(&self, args: ConnectArgs) -> anyhow::Result<Value> {
        let timeout = args
            .timeout_seconds
            .unwrap_or(DEFAULT_TIMEOUT_SECONDS)
            .clamp(1, MAX_TIMEOUT_SECONDS);

        let port = match (args.project, args.port) {
            (None, Some(port)) => port,
            (project, port) => self.ensure_server(&project.unwrap_or_default(), port)?,
        };
        let server = self.server_info(port)?;

        // Loading a large project can be slow, and shouldn't use up the time
        // that Studio has to respond.
        let deadline = Instant::now() + Duration::from_secs(timeout);

        let studio = self.find_studio(args.studio_id.as_deref(), Some(&server), deadline)?;
        let session_id = server.session_id.to_string();
        let command = Command::Connect {
            port,
            session_id: session_id.clone(),
        };
        let command_id = self.bridge.send(&studio.studio_id, command)?;
        let studio = self.wait_for_command(&studio.studio_id, command_id, deadline)?;

        match studio.status {
            StudioStatus::Connected if studio.session_id.as_ref() == Some(&session_id) => {
                Ok(json!({ "studio": studio, "port": port }))
            }
            // The plugin ignores us if it's in the middle of connecting.
            StudioStatus::Connected => bail!(
                "Studio was busy connecting to another server, and is now connected to that one. \
                 Call rojo_connect again to switch to this project."
            ),
            _ => bail!(
                "Studio did not connect: {}",
                studio.error.as_deref().unwrap_or("the sync was cancelled")
            ),
        }
    }

    fn disconnect(&self, args: DisconnectArgs) -> anyhow::Result<Value> {
        let deadline = Instant::now() + Duration::from_secs(15);

        let studio = self.find_studio(args.studio_id.as_deref(), None, deadline)?;
        let command_id = self.bridge.send(&studio.studio_id, Command::Disconnect)?;
        let studio = self.wait_for_command(&studio.studio_id, command_id, deadline)?;

        if studio.status == StudioStatus::Connected {
            bail!("Studio is still connected");
        }
        Ok(json!({ "studio": studio }))
    }

    fn status(&self) -> anyhow::Result<Value> {
        let state = loop {
            let state = self.bridge.state()?;
            if !state.studios.is_empty() || state.uptime() >= DISCOVERY_TIME {
                break state;
            }
            thread::sleep(POLL_INTERVAL);
        };

        let servers: Vec<_> = self
            .servers
            .lock()
            .unwrap()
            .iter()
            .map(|(project, port)| json!({ "project": project, "port": port }))
            .collect();

        let mut status = json!({ "studios": state.studios, "servers": servers });
        if state.studios.is_empty() {
            status["help"] = NO_STUDIO_HELP.into();
        }
        Ok(status)
    }

    /// Returns the port of this process's server for the given project,
    /// starting one if there isn't one already.
    fn ensure_server(&self, project: &Path, port: Option<u16>) -> anyhow::Result<u16> {
        let project = crate::cli::resolve_path(project)?;
        let project = dunce::canonicalize(&project)
            .with_context(|| format!("Could not find a project at {}", project.display()))?;

        // Held while starting the server so that simultaneous calls share one.
        let mut servers = self.servers.lock().unwrap();

        if let Some(&running) = servers.get(&project) {
            match port {
                Some(port) if port != running => {
                    bail!("This project is already being served on port {running}")
                }
                _ => return Ok(running),
            }
        }

        let port = start_server(project.clone(), port)?;
        servers.insert(project, port);
        Ok(port)
    }

    fn server_info(&self, port: u16) -> anyhow::Result<ServerInfoResponse> {
        let body = self
            .http
            .get(format!("http://localhost:{port}/api/rojo"))
            .send()
            .and_then(|response| response.error_for_status())
            .and_then(|response| response.bytes())
            .with_context(|| format!("There is no Rojo server running on port {port}"))?;

        deserialize_msgpack(&body)
            .with_context(|| format!("The server on port {port} is not a compatible Rojo server"))
    }

    /// Waits for the requested Studio, or for exactly one suitable Studio if
    /// none was requested. Never guesses between several, since syncing
    /// overwrites parts of the place.
    fn find_studio(
        &self,
        studio_id: Option<&str>,
        server: Option<&ServerInfoResponse>,
        deadline: Instant,
    ) -> anyhow::Result<Studio> {
        loop {
            let state = self.bridge.state()?;
            let discovered = state.uptime() >= DISCOVERY_TIME;
            let mut studios = state.studios;

            if let Some(studio_id) = studio_id {
                if let Some(index) = studios.iter().position(|s| s.studio_id == studio_id) {
                    return Ok(studios.swap_remove(index));
                }
                if discovered {
                    bail!("There is no Studio with the ID '{studio_id}'. Use rojo_status to list them.");
                }
            } else if discovered {
                // A lone Studio is kept even if it's unsuitable, since the
                // plugin gives a helpful error about why.
                if studios.len() > 1 {
                    if let Some(server) = server {
                        studios.retain(|studio| serves_place(server, studio.place_id));
                        if studios.is_empty() {
                            bail!("None of the places open in Studio are allowed by the project's place ID settings");
                        }
                    }
                }

                if studios.len() > 1 {
                    bail!(
                        "More than one Studio is open. Pass the studioId of one of these: {}",
                        serde_json::to_string(&studios)?
                    );
                }
                if let Some(studio) = studios.pop() {
                    return Ok(studio);
                }
            }

            if Instant::now() >= deadline {
                bail!(NO_STUDIO_HELP);
            }
            thread::sleep(POLL_INTERVAL);
        }
    }

    /// Waits until the plugin has acted on a command and settled on a status.
    fn wait_for_command(
        &self,
        studio_id: &str,
        command_id: Uuid,
        deadline: Instant,
    ) -> anyhow::Result<Studio> {
        // Studio doesn't poll while it's busy applying a large patch, so it may
        // be missing for a while. That's only a failure once time runs out.
        let mut last_status = None;

        loop {
            let studio = self
                .bridge
                .state()?
                .studios
                .into_iter()
                .find(|studio| studio.studio_id == studio_id);

            if let Some(studio) = studio {
                if studio.last_command_id == Some(command_id) {
                    match studio.status {
                        StudioStatus::Connecting | StudioStatus::Confirming => {
                            last_status = Some(studio.status)
                        }
                        _ => return Ok(studio),
                    }
                }
            }

            if Instant::now() >= deadline {
                match last_status {
                    Some(StudioStatus::Confirming) => bail!(
                        "Studio is waiting for a person to accept the sync in the Rojo plugin. Ask \
                         the user to accept it, or to set the plugin's 'Agent Connections' setting \
                         to 'Automatic'. Use rojo_status to check on it."
                    ),
                    Some(_) => bail!(
                        "Studio is still connecting. Use rojo_status to check on it."
                    ),
                    None => bail!(
                        "Studio did not respond to the request. It may be frozen or have been closed."
                    ),
                }
            }
            thread::sleep(POLL_INTERVAL);
        }
    }
}

fn parse_args<T: serde::de::DeserializeOwned>(args: Value) -> anyhow::Result<T> {
    serde_json::from_value(args).context("Invalid arguments")
}

fn serves_place(server: &ServerInfoResponse, place_id: u64) -> bool {
    let expected = server.expected_place_ids.as_ref();
    let unexpected = server.unexpected_place_ids.as_ref();

    expected.is_none_or(|ids| ids.contains(&place_id))
        && !unexpected.is_some_and(|ids| ids.contains(&place_id))
}

/// Serves a project from a background thread, returning once it's listening.
///
/// This runs inside of this process instead of spawning `rojo serve` so that
/// servers can't outlive the agent that started them, however it exits.
fn start_server(project: PathBuf, requested_port: Option<u16>) -> anyhow::Result<u16> {
    let (sender, receiver) = mpsc::channel();

    thread::Builder::new()
        .name("mcp-serve".to_owned())
        .spawn(move || {
            let result = (|| {
                let session = Arc::new(ServeSession::new(Vfs::new_default()?, project)?);
                let port = choose_port(requested_port, session.project_port())?;

                // The project's address and allowed hosts are for reaching the
                // server from other machines, which an agent never needs.
                let address = (Ipv4Addr::LOCALHOST, port).into();
                LiveServer::new(session).start(address, Vec::new(), || {
                    let _ = sender.send(Ok(port));
                })
            })();

            if let Err(err) = result {
                // If the server had already started, nobody is receiving.
                if let Err(mpsc::SendError(Err(err))) = sender.send(Err(err)) {
                    log::error!("{err:?}");
                }
            }
        })
        .context("Failed to start the server thread")?;

    receiver
        .recv()
        .context("The Rojo server stopped unexpectedly")?
}

/// Another agent or `rojo serve` is often using the default port, so unless a
/// specific one was asked for, any free port will do.
fn choose_port(requested: Option<u16>, project: Option<u16>) -> anyhow::Result<u16> {
    if let Some(port) = requested {
        return Ok(port);
    }

    let preferred = project.unwrap_or(DEFAULT_PORT);
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, preferred))
        .or_else(|_| TcpListener::bind((Ipv4Addr::LOCALHOST, 0)))
        .context("Could not find a free port to serve the project on")?;

    Ok(listener.local_addr()?.port())
}
