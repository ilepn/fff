use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Write};
use std::path::Path;
use std::process::{Child, ChildStdin, Command, Stdio};
use std::sync::mpsc::{self, Receiver};
use std::time::{Duration, Instant};

const BIN: &str = env!("CARGO_BIN_EXE_fff-mcp");

struct Client {
    child: Child,
    stdin: Option<ChildStdin>,
    responses: Receiver<Value>,
    next_id: u64,
    logs: tempfile::TempDir,
}

impl Client {
    fn start(path: Option<&Path>) -> Self {
        Self::start_with_warmup(path, false)
    }

    fn start_with_warmup(path: Option<&Path>, warmup: bool) -> Self {
        Self::start_protocol(path, warmup, false)
    }

    fn start_protocol(path: Option<&Path>, warmup: bool, modern: bool) -> Self {
        let logs = tempfile::tempdir().unwrap();
        let mut command = Command::new(BIN);
        if let Some(path) = path {
            command.arg(path);
        } else {
            command.arg("--lazy");
        }
        if !warmup {
            command.arg("--no-warmup");
        }
        let mut child = command
            .current_dir(dirs::home_dir().unwrap())
            .args(["--no-update-check", "--log-file"])
            .arg(logs.path().join("session.log"))
            .env_remove("FFF_ENABLE_HOME_SCAN")
            .env_remove("FFF_ENABLE_ROOT_SCAN")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .unwrap();
        let stdin = child.stdin.take();
        let stdout = child.stdout.take().unwrap();
        let (tx, responses) = mpsc::channel();
        std::thread::spawn(move || {
            for line in BufReader::new(stdout).lines() {
                let Ok(line) = line else { break };
                if tx.send(serde_json::from_str(&line).unwrap()).is_err() {
                    break;
                }
            }
        });
        let mut client = Self {
            child,
            stdin,
            responses,
            next_id: 0,
            logs,
        };
        if modern {
            let reply = client.call("server/discover", json!({"_meta":meta("a")}));
            assert!(
                reply["result"]["supportedVersions"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|v| v == "2026-07-28")
            );
            return client;
        }
        let initialized = client.call(
            "initialize",
            json!({
                "protocolVersion": "2024-11-05", "capabilities": {},
                "clientInfo": { "name": "lazy-directory-test", "version": "1" }
            }),
        );
        assert!(initialized["result"]["serverInfo"].is_object());
        client.send(json!({"jsonrpc":"2.0","method":"notifications/initialized"}));
        client
    }

    fn send(&mut self, message: Value) {
        let stdin = self.stdin.as_mut().unwrap();
        writeln!(stdin, "{message}").unwrap();
        stdin.flush().unwrap();
    }

    fn request(&mut self, method: &str, params: Value) -> u64 {
        self.next_id += 1;
        let id = self.next_id;
        self.send(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}));
        id
    }

    fn response(&self) -> Value {
        loop {
            let response = self
                .responses
                .recv_timeout(Duration::from_secs(45))
                .expect("MCP response timed out");
            if response.get("id").is_some() {
                return response;
            }
        }
    }

    fn call(&mut self, method: &str, params: Value) -> Value {
        let id = self.request(method, params);
        let response = self.response();
        assert_eq!(response["id"], id);
        response
    }

    fn tool(&mut self, name: &str, arguments: Value) -> Value {
        self.call("tools/call", json!({"name":name,"arguments":arguments}))
    }

    fn close(&mut self) {
        self.stdin.take();
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if let Some(status) = self.child.try_wait().unwrap() {
                assert!(status.success());
                break;
            }
            assert!(
                Instant::now() < deadline,
                "server did not exit after stdin closed"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }

    fn log_text(&self) -> String {
        std::fs::read_dir(self.logs.path())
            .unwrap()
            .map(|entry| std::fs::read_to_string(entry.unwrap().path()).unwrap())
            .collect()
    }
}

fn meta(owner: &str) -> Value {
    json!({"threadId":owner,"io.modelcontextprotocol/protocolVersion":"2026-07-28",
    "io.modelcontextprotocol/clientInfo":{"name":"sharing-test","version":"1"},
    "io.modelcontextprotocol/clientCapabilities":{}})
}

#[test]
fn shared_threads_isolate_pages_and_concurrent_searches() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    for i in 0..30 {
        for (root, name) in [(&a, "red"), (&b, "blue")] {
            std::fs::write(root.path().join(format!("{name}_{i}.txt")), "hello").unwrap();
        }
    }
    let mut c = Client::start_protocol(None, false, true);
    let page = |owner: &str, root: &Path| json!({"_meta":meta(owner),"name":"find_files","arguments":{"path":root,"query":"*.txt","maxResults":5}});
    let first = text(&c.call("tools/call", page("a", a.path())));
    let cursor = first
        .lines()
        .find_map(|s| s.strip_prefix("cursor: "))
        .unwrap();
    let mut anonymous = page("a", a.path());
    anonymous["_meta"]
        .as_object_mut()
        .unwrap()
        .remove("threadId");
    assert_eq!(c.call("tools/call", anonymous)["error"]["code"], -32602);
    let mut resume = page("b", a.path());
    resume["arguments"]["cursor"] = json!(cursor);
    assert_eq!(
        c.call("tools/call", resume.clone())["error"]["code"],
        -32602
    );
    assert!(text(&c.call("tools/call", page("b", b.path()))).contains("blue_"));
    resume["_meta"] = meta("a");
    let next = text(&c.call("tools/call", resume));
    assert!(next.contains("red_"));
    assert_ne!(first, next);
    let mut pending = std::collections::HashMap::new();
    for _ in 0..10 {
        for (owner, root, name) in [("a", &a, "red_"), ("b", &b, "blue_")] {
            pending.insert(c.request("tools/call", page(owner, root.path())), name);
        }
    }
    while !pending.is_empty() {
        let reply = c.response();
        let expected = pending.remove(&reply["id"].as_u64().unwrap()).unwrap();
        assert!(text(&reply).contains(expected));
        assert!(!text(&reply).contains(if expected == "red_" { "blue_" } else { "red_" }));
    }
    c.close();
}

impl Drop for Client {
    fn drop(&mut self) {
        self.stdin.take();
        if self.child.try_wait().ok().flatten().is_none() {
            self.child.kill().ok();
            self.child.wait().ok();
        }
    }
}

#[test]
fn home_start_exposes_tools_without_indexing_and_rejects_implicit_scope() {
    let mut client = Client::start(None);
    let tools = client.call("tools/list", json!({}));
    for tool in tools["result"]["tools"].as_array().unwrap() {
        assert!(tool["inputSchema"]["properties"].get("path").is_some());
    }
    let home = dirs::home_dir().unwrap();
    for path in [
        None,
        Some("."),
        home.to_str(),
        home.ancestors().last().unwrap().to_str(),
    ] {
        let mut args = json!({"query":"fixture"});
        if let Some(path) = path {
            args["path"] = json!(path);
        }
        let response = client.tool("find_files", args);
        assert_eq!(response["error"]["code"], -32602, "{response}");
    }
    client.close();
    assert!(!client.log_text().contains("Spawning background threads"));
}

#[test]
fn targeted_search_reuse_switching_and_stale_cursors() {
    let repo = tempfile::tempdir().unwrap();
    git2::Repository::init(repo.path()).unwrap();
    let child = repo.path().join("child");
    std::fs::create_dir(&child).unwrap();
    std::fs::write(repo.path().join("outside.txt"), "OUTSIDE_TOKEN").unwrap();
    for i in 0..65 {
        std::fs::write(child.join(format!("inside_{i:02}.txt")), "INSIDE_TOKEN").unwrap();
    }
    let other = tempfile::tempdir().unwrap();
    std::fs::write(other.path().join("other.txt"), "OTHER_TOKEN").unwrap();
    let mut client = Client::start(None);
    let first = client.tool(
        "find_files",
        json!({"path":child,"query":"*.txt","maxResults":5}),
    );
    let first_text = text(&first);
    assert!(!first_text.contains("outside.txt"));
    assert!(first_text.contains("inside_"));
    let cursor = first_text
        .lines()
        .find_map(|line| line.strip_prefix("cursor: "))
        .unwrap()
        .to_owned();
    let next = client.tool(
        "find_files",
        json!({"path":child,"query":"*.txt","cursor":cursor,"maxResults":5}),
    );
    assert!(text(&next).contains("inside_"));
    assert_ne!(text(&next), first_text);
    let grep = client.tool(
        "grep",
        json!({"path":child,"query":"inside_00.txt INSIDE_TOKEN"}),
    );
    assert!(text(&grep).contains("INSIDE_TOKEN"));
    let multi = client.tool(
        "multi_grep",
        json!({"path":other.path(),"patterns":["OTHER_TOKEN"]}),
    );
    assert!(text(&multi).contains("other.txt"));
    assert!(!text(&multi).contains("inside_"));
    let invalid = client.tool(
        "find_files",
        json!({"path":other.path(),"query":"*.txt","cursor":cursor}),
    );
    assert_eq!(invalid["error"]["code"], -32602);
    let back = client.tool(
        "find_files",
        json!({"path":child,"query":"*.txt","cursor":cursor}),
    );
    assert_eq!(back["error"]["code"], -32602);
    let fresh = client.tool("find_files", json!({"path":child,"query":"inside_00.txt"}));
    assert!(text(&fresh).contains("inside_00.txt"));
    client.close();
    assert_eq!(
        client
            .log_text()
            .matches("Spawning background threads")
            .count(),
        3
    );
}

#[test]
fn concurrent_searches_keep_their_requested_directory() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    std::fs::write(a.path().join("alpha.txt"), "ALPHA_UNIQUE").unwrap();
    std::fs::write(b.path().join("beta.txt"), "BETA_UNIQUE").unwrap();
    let mut client = Client::start(None);
    let mut expected = std::collections::HashMap::new();
    for _ in 0..6 {
        for (path, query, filename) in [
            (a.path(), "ALPHA_UNIQUE", "alpha.txt"),
            (b.path(), "BETA_UNIQUE", "beta.txt"),
        ] {
            let id = client.request(
                "tools/call",
                json!({"name":"grep","arguments":{"path":path,"query":query}}),
            );
            expected.insert(id, filename);
        }
    }
    for _ in 0..expected.len() {
        let response = client.response();
        let filename = expected.get(&response["id"].as_u64().unwrap()).unwrap();
        let content = text(&response);
        assert!(content.contains(filename), "{response}");
        assert!(!(content.contains("alpha.txt") && content.contains("beta.txt")));
    }
    client.close();
}

#[test]
fn watcher_tracks_changes_in_the_selected_directory() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("original.txt"), "ORIGINAL_TOKEN").unwrap();
    let mut client = Client::start(None);
    assert!(
        text(&client.tool("grep", json!({"path":dir.path(),"query":"ORIGINAL_TOKEN"})))
            .contains("ORIGINAL_TOKEN")
    );
    let created = dir.path().join("created.txt");
    std::fs::write(&created, "WATCHER_SENTINEL").unwrap();
    eventually(|| {
        text(&client.tool(
            "grep",
            json!({"path":dir.path(),"query":"WATCHER_SENTINEL"}),
        ))
        .contains("created.txt")
    });
    std::fs::remove_file(created).unwrap();
    eventually(|| {
        !text(&client.tool(
            "find_files",
            json!({"path":dir.path(),"query":"created.txt"}),
        ))
        .contains("created.txt")
    });
    client.close();
}

#[test]
fn eager_start_remains_compatible_with_queries_without_path() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("legacy.txt"), "LEGACY_TOKEN").unwrap();
    let mut client = Client::start(Some(dir.path()));
    assert!(text(&client.tool("grep", json!({"query":"LEGACY_TOKEN"}))).contains("legacy.txt"));
    assert!(
        text(&client.tool("grep", json!({"query":"LEGACY_TOKEN", "cursor":"expired"})))
            .contains("legacy.txt")
    );
    assert!(
        text(&client.tool("grep", json!({"path":"legacy.txt","query":"LEGACY_TOKEN"})))
            .contains("legacy.txt")
    );
    assert!(text(&client.tool("grep", json!({"query":"LEGACY_TOKEN"}))).contains("legacy.txt"));
    client.close();
}

#[test]
fn indexed_search_can_switch_while_warmup_is_active() {
    let a = tempfile::tempdir().unwrap();
    let b = tempfile::tempdir().unwrap();
    for i in 0..200 {
        std::fs::write(
            a.path().join(format!("alpha_{i}.rs")),
            "pub fn AlphaToken() {}\n".repeat(100),
        )
        .unwrap();
        std::fs::write(
            b.path().join(format!("beta_{i}.rs")),
            "pub fn BetaToken() {}\n".repeat(100),
        )
        .unwrap();
    }
    let mut client = Client::start_with_warmup(None, true);
    for _ in 0..3 {
        for (path, query, filename) in [
            (a.path(), "AlphaToken", "alpha_"),
            (b.path(), "BetaToken", "beta_"),
        ] {
            let response = client.tool("grep", json!({"path":path,"query":query}));
            assert!(text(&response).contains(filename));
        }
    }
    client.close();
}

fn text(response: &Value) -> String {
    assert!(response.get("error").is_none(), "{response}");
    assert_ne!(response["result"]["isError"], true, "{response}");
    response["result"]["content"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|block| block["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

fn eventually(mut predicate: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while !predicate() {
        assert!(
            Instant::now() < deadline,
            "watcher did not reflect filesystem change"
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}
