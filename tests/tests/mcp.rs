use std::{
    io::{BufRead, BufReader, Write},
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
    sync::atomic::{AtomicU16, Ordering},
    thread,
    time::{Duration, Instant},
};

use serde_json::{json, Value};

use crate::rojo_test::io_util::{KillOnDrop, ROJO_PATH, SERVE_TESTS_PATH};

fn next_bridge_port() -> u16 {
    // Below 32768 for the same reason as `get_port_number` in `serve_util.rs`.
    static NEXT_PORT: AtomicU16 = AtomicU16::new(26103);
    NEXT_PORT.fetch_add(1, Ordering::SeqCst)
}

fn project(name: &str) -> String {
    format!("{SERVE_TESTS_PATH}/{name}")
}

/// An agent running `rojo mcp`.
struct Agent {
    // Closing stdin first lets the process exit by itself.
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
    _process: KillOnDrop,
}

impl Agent {
    fn new(bridge_port: u16) -> Self {
        let mut process: Child = Command::new(ROJO_PATH)
            .args(["mcp", "--bridge-port", &bridge_port.to_string()])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .expect("Couldn't start Rojo");

        Self {
            stdin: process.stdin.take().unwrap(),
            stdout: BufReader::new(process.stdout.take().unwrap()),
            _process: KillOnDrop(process),
        }
    }

    fn send(&mut self, message: Value) {
        writeln!(self.stdin, "{message}").unwrap();
    }

    fn receive(&mut self) -> Value {
        let mut line = String::new();
        self.stdout.read_line(&mut line).unwrap();
        serde_json::from_str(&line).expect("stdout must only contain JSON-RPC messages")
    }

    fn request(&mut self, method: &str, params: Value) -> Value {
        self.send(json!({ "jsonrpc": "2.0", "id": 1, "method": method, "params": params }));
        self.receive()
    }

    fn start_call(&mut self, tool: &str, args: Value) {
        self.send(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": tool, "arguments": args },
        }));
    }

    /// Returns the text of the result, and whether it's an error.
    fn finish_call(&mut self) -> (String, bool) {
        let result = &self.receive()["result"];
        (
            result["content"][0]["text"].as_str().unwrap().to_owned(),
            result["isError"].as_bool().unwrap(),
        )
    }
}

/// Stands in for the plugin.
struct FakeStudio {
    bridge_port: u16,
    status: Value,
}

impl FakeStudio {
    fn new(bridge_port: u16, id: &str, place_id: u64) -> Self {
        Self {
            bridge_port,
            status: json!({
                "protocolVersion": 1,
                "studioId": id,
                "placeName": id,
                "placeId": place_id,
                "status": "NotConnected",
            }),
        }
    }

    fn poll(&self) -> Option<Value> {
        let response: Value = reqwest::blocking::Client::new()
            .post(format!("http://localhost:{}/bridge/poll", self.bridge_port))
            .json(&self.status)
            .send()
            .ok()?
            .error_for_status()
            .unwrap()
            .json()
            .unwrap();
        response.get("command").cloned()
    }

    fn poll_for(&self, duration: Duration) -> Option<Value> {
        let deadline = Instant::now() + duration;
        while Instant::now() < deadline {
            if let Some(command) = self.poll() {
                return Some(command);
            }
            thread::sleep(Duration::from_millis(50));
        }
        None
    }

    fn wait_for_command(&self) -> Value {
        self.poll_for(Duration::from_secs(20))
            .expect("Didn't receive a command")
    }

    /// Acknowledges a connect command as the plugin does once it's connected.
    fn set_connected(&mut self, command: &Value) {
        self.status["status"] = "Connected".into();
        self.status["sessionId"] = command["sessionId"].clone();
        self.status["lastCommandId"] = command["id"].clone();
        self.poll();
    }
}

#[test]
fn negotiates_and_lists_tools() {
    let mut agent = Agent::new(next_bridge_port());

    let response = agent.request("initialize", json!({ "protocolVersion": "2025-06-18" }));
    assert_eq!(response["result"]["protocolVersion"], "2025-06-18");
    assert_eq!(response["result"]["serverInfo"]["name"], "rojo");

    // Must not be responded to, so the next message is the tool list.
    agent.send(json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }));

    let response = agent.request("tools/list", json!({}));
    let names: Vec<_> = response["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .map(|tool| tool["name"].as_str().unwrap())
        .collect();
    assert_eq!(names, ["rojo_connect", "rojo_disconnect", "rojo_status"]);

    let response = agent.request("nonsense", json!({}));
    assert_eq!(response["error"]["code"], -32601);
}

#[test]
fn connects_and_disconnects_studio() {
    let bridge_port = next_bridge_port();
    let mut agent = Agent::new(bridge_port);
    let mut studio = FakeStudio::new(bridge_port, "studio", 0);

    agent.start_call("rojo_connect", json!({ "project": project("empty") }));
    let command = studio.wait_for_command();
    assert_eq!(command["type"], "connect");

    // The server must be reachable by the time Studio is told about it.
    let url = format!("http://localhost:{}/api/rojo", command["port"]);
    assert!(reqwest::blocking::get(url).unwrap().status().is_success());

    studio.set_connected(&command);
    let (text, is_error) = agent.finish_call();
    assert!(!is_error, "{text}");

    agent.start_call("rojo_disconnect", json!({}));
    let command = studio.wait_for_command();
    assert_eq!(command["type"], "disconnect");
    studio.status["status"] = "NotConnected".into();
    studio.status["lastCommandId"] = command["id"].clone();
    studio.poll();
    let (text, is_error) = agent.finish_call();
    assert!(!is_error, "{text}");
}

#[test]
fn reports_errors_from_studio() {
    let bridge_port = next_bridge_port();
    let mut agent = Agent::new(bridge_port);
    let mut studio = FakeStudio::new(bridge_port, "studio", 0);

    agent.start_call("rojo_connect", json!({ "project": project("empty") }));
    let command = studio.wait_for_command();
    studio.status["status"] = "Error".into();
    studio.status["error"] = "Cannot sync a model as a place.".into();
    studio.status["lastCommandId"] = command["id"].clone();
    studio.poll();

    let (text, is_error) = agent.finish_call();
    assert!(is_error);
    assert!(text.contains("Cannot sync a model as a place."), "{text}");
}

#[test]
fn does_not_mistake_another_session_for_success() {
    let bridge_port = next_bridge_port();
    let mut agent = Agent::new(bridge_port);
    let mut studio = FakeStudio::new(bridge_port, "studio", 0);

    agent.start_call("rojo_connect", json!({ "project": project("empty") }));
    let mut command = studio.wait_for_command();
    command["sessionId"] = "some other server".into();
    studio.set_connected(&command);

    let (text, is_error) = agent.finish_call();
    assert!(is_error);
    assert!(text.contains("another server"), "{text}");
}

#[test]
fn does_not_guess_between_studios() {
    let bridge_port = next_bridge_port();
    let mut agent = Agent::new(bridge_port);
    let first = FakeStudio::new(bridge_port, "first", 0);
    let mut second = FakeStudio::new(bridge_port, "second", 0);

    agent.start_call("rojo_connect", json!({ "project": project("empty") }));
    let deadline = Instant::now() + Duration::from_secs(7);
    while Instant::now() < deadline {
        assert!(first.poll().is_none());
        assert!(second.poll().is_none());
        thread::sleep(Duration::from_millis(50));
    }
    let (text, is_error) = agent.finish_call();
    assert!(is_error);
    assert!(text.contains("first") && text.contains("second"), "{text}");

    agent.start_call(
        "rojo_connect",
        json!({ "project": project("empty"), "studioId": "second" }),
    );
    let command = second.wait_for_command();
    second.set_connected(&command);
    let (text, is_error) = agent.finish_call();
    assert!(!is_error, "{text}");
}

#[test]
fn agents_share_a_bridge_and_take_over_hosting() {
    let bridge_port = next_bridge_port();
    let mut host = Agent::new(bridge_port);
    host.request("ping", json!({}));
    let mut studio = FakeStudio::new(bridge_port, "studio", 0);
    studio.wait_until_reachable();

    // This one can't bind the port, so it has to go through the first.
    let mut other = Agent::new(bridge_port);
    other.start_call("rojo_connect", json!({ "project": project("empty") }));
    let command = studio.wait_for_command();
    studio.set_connected(&command);
    let (text, is_error) = other.finish_call();
    assert!(!is_error, "{text}");

    drop(host);
    studio.wait_until_reachable();
    other.start_call("rojo_status", json!({}));
    let (text, is_error) = other.finish_call();
    assert!(!is_error, "{text}");
    assert!(text.contains("\"studioId\":\"studio\""), "{text}");
}

#[test]
fn bridge_rejects_websites() {
    let bridge_port = next_bridge_port();
    let _agent = Agent::new(bridge_port);
    FakeStudio::new(bridge_port, "studio", 0).wait_until_reachable();

    let response = reqwest::blocking::Client::new()
        .post(format!("http://localhost:{bridge_port}/bridge/command"))
        .header("Origin", "https://example.com")
        .json(&json!({ "studioId": "studio", "command": { "type": "disconnect" } }))
        .send()
        .unwrap();
    assert_eq!(response.status(), 404);

    // Make sure that it was the origin that was rejected.
    let response = reqwest::blocking::Client::new()
        .post(format!("http://localhost:{bridge_port}/bridge/command"))
        .json(&json!({ "studioId": "studio", "command": { "type": "disconnect" } }))
        .send()
        .unwrap();
    assert_eq!(response.status(), 200);
}

impl FakeStudio {
    fn wait_until_reachable(&self) {
        let deadline = Instant::now() + Duration::from_secs(10);
        let url = format!("http://localhost:{}/bridge/state", self.bridge_port);
        while reqwest::blocking::get(&url).is_err() {
            assert!(Instant::now() < deadline, "The bridge never came online");
            thread::sleep(Duration::from_millis(50));
        }
        self.poll();
    }
}
