//! A world of stand-ins the master's binary is started over, as a process on a free port: the node service,
//! the console answering each node's shell out of files the test writes (the node arbiter's install among
//! them), the arbiter's own tree, and a service's adapter. The master is asked through its own API, as a
//! reader and a person ask it, and taken down with everything it started.

use crate::integration::account::Account;
use crate::support::contract::holds_to_contract;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use bmo_arbiter::install::CARD_FILES;
use bmo_arbiter_client::ArbiterClient;
use bmo_arbiter_client::events::{Event, EventsQuery};
use futures_util::StreamExt;
use reqwest::Method;
use serde_json::{Value, json};

pub const RULES: &str = r#"
nodes:
  - name: compute
    select: { role: model }
    pool: true
    reserve_mib: 0
units:
  - unit: "model/*"
    kind: resident
    priority: 50
    hold: { max_wait_s: 300 }
    load_s: 1
    unload_s: 1
  - unit: "voice/*"
    priority: 60
    hold: { max_wait_s: 300 }
    load_s: 1
    unload_s: 1
    vram_mib: 6000
rules:
  - when: { request: "voice/*" }
    evict: { cheapest: ["model/*"] }
    restore: true
"#;

// The node service, standing in on a port of its own choosing, which it names as it starts: the nodes in the
// list's order, each one's target as a hub node, and a role written the way the node service writes it.
const NODES: &str = r#"
import { appendFileSync, readFileSync, writeFileSync } from "node:fs";
const dir = process.env.STANDIN_DIR;
const read = () => JSON.parse(readFileSync(`${dir}/nodes.json`, "utf8"));
const node = (name, nodes) => ({ name, label: name, kind: "hub", hubId: 1, agentName: name,
  address: `${name} @ http://[::1]:1`, credential: "~/none", ownership: "shared", account: null, monitored: true, role: nodes[name] ?? null,
  callers: [], state: "connected",
  tone: "good", detail: null, checkedAt: null, connectedAt: null, up: true, thisMachine: false });
const answer = (body, status = 200) => Response.json(body, { status });
const server = Bun.serve({ hostname: "127.0.0.1", port: 0, async fetch(request) {
  const parts = new URL(request.url).pathname.split("/").filter(Boolean).map(decodeURIComponent);
  const nodes = read();
  if (request.method === "GET" && parts[0] === "attachments") {
    return answer({ attachments: [{ service: "stand-machines", address: `http://127.0.0.1:${server.port}`, name: {},
      icon: "", fills: [{ slot: "agency/machines" }] }] });
  }
  if (parts[0] !== "nodes") return answer({ code: "no-route", error: "no route answers this method and path" }, 404);
  if (request.method === "GET" && parts.length === 1) {
    return answer({ items: Object.keys(nodes).map((name) => node(name, nodes)), more: false });
  }
  if (!(parts[1] in nodes)) return answer({ code: "not-found", error: `no node ${parts[1]}` }, 404);
  if (request.method === "GET" && parts[2] === "target") {
    return answer({ nodeName: parts[1], kind: "hub", role: nodes[parts[1]] ?? null, host: null, port: null, user: null,
      keyPath: null, shell: null, sshOptions: [], sshArgs: [], hubId: 1, hubAddress: "http://[::1]:1",
      hubTokenFile: "~/none", agentName: parts[1] });
  }
  if (request.method === "PATCH" && parts.length === 2) {
    const role = (await request.json()).role ?? null;
    nodes[parts[1]] = role;
    writeFileSync(`${dir}/nodes.json`, JSON.stringify(nodes));
    appendFileSync(`${dir}/commands.log`, `nodes: --set ${parts[1]} --role ${role ?? "none"}\n`);
    return answer(node(parts[1], nodes));
  }
  return answer({ code: "no-route", error: "no route answers this method and path" }, 404);
} });
console.log(`listening ${server.port}`);
"#;

// The console, standing in: every command written down; a file carried kept under the node's own folder;
// the home, the occupants file and its move answered as a node answers them; the node arbiter's install
// answered as a healthy node answers it; a move of units answered as a slave answers one; and a read of the
// slave answered with the node's slave file, or failed where the node has none.
const CONSOLE: &str = r#"
import { appendFileSync, copyFileSync, existsSync, mkdirSync, readFileSync, renameSync } from "node:fs";
import { basename } from "node:path";
const dir = process.env.STANDIN_DIR;
const args = process.argv.slice(2);
if (args[0] === "upload") {
  const [, local, remote, , agent] = args;
  appendFileSync(`${dir}/commands.log`, `${agent}: upload ${remote}\n`);
  mkdirSync(`${dir}/files/${agent}`, { recursive: true });
  copyFileSync(local, `${dir}/files/${agent}/${basename(remote)}`);
  process.exit(0);
}
const [, , agent, command] = args;
appendFileSync(`${dir}/commands.log`, `${agent}: ${command}\n`);
const kept = (name) => `${dir}/files/${agent}/${name}`;
if (command.startsWith("echo HOME")) {
  process.stdout.write("HOME=/srv/stand\n");
} else if (command.includes("/card-units/")) {
  process.stdout.write('{}\n200');
} else if (command.includes("MACHINE_WSL")) {
  process.stdout.write("MACHINE_WSL=0\nMACHINE_CARD_MIB=11875\nMACHINE_CARD_NAME=RTX 4070\n");
} else if (command.includes("units.store")) {
  process.stdout.write("STORE 1\n");
} else if (command.includes("setup.log")) {
  process.stdout.write("CARD-SETUP-DONE ok\n");
} else if (command.includes("MainPID")) {
  process.stdout.write('ActiveState=active\nSubState=running\nMainPID=4242\nExecMainStatus=0\nCARD-HEALTH {"ready":true}\n');
} else if (command.startsWith("cat ~/.config/bmo-card/occupants")) {
  process.stdout.write(existsSync(kept("occupants")) ? readFileSync(kept("occupants"), "utf8") : "__BMO_NO_OCCUPANTS__\n");
} else if (command.startsWith("mv ~/.config/bmo-card/occupants.partial")) {
  renameSync(kept("occupants.partial"), kept("occupants"));
} else if (command.startsWith("mkdir -p") || command.startsWith("rm -f")) {
  process.exit(0);
} else {
  const file = `${dir}/slaves/${agent}.json`;
  if (!existsSync(file)) process.exit(7);
  process.stdout.write(readFileSync(file, "utf8"));
}
"#;

// A service's adapter, standing in: every verb written down, its own placement kept in a file, and an
// install that fails where the test asks it to.
const ADAPTER: &str = r#"
import { appendFileSync, existsSync, readFileSync, writeFileSync } from "node:fs";
const dir = process.env.STANDIN_DIR;
const [verb, ...rest] = process.argv.slice(2);
const value = (flag) => { const at = rest.indexOf(flag); return at === -1 ? null : rest[at + 1]; };
const node = value("--node");
const placed = (value("--placed") ?? "").split(",").filter((one) => one !== "");
appendFileSync(`${dir}/adapter.log`, `${verb} ${node ?? "-"} ${placed.join(",")}\n`);
const own = `${dir}/demo-placed.json`;
const answer = (said) => { console.log(JSON.stringify(said)); process.exit(said.ok ? 0 : 1); };
if (verb === "placed") answer({ ok: true, node: null, state: null, detail: "", nodes: existsSync(own) ? JSON.parse(readFileSync(own, "utf8")) : [] });
if (verb === "install" && existsSync(`${dir}/fail-install`)) answer({ ok: false, node, state: null, detail: "the stand-in was told to fail" });
// Told to hold, an install stays in hand until whatever stops it.
if (verb === "install" && existsSync(`${dir}/hold-install`)) { appendFileSync(`${dir}/adapter.log`, `holding install ${node}\n`); setInterval(() => {}, 1 << 30); }
else {
console.log(`doing ${verb} on ${node}`);
if (verb === "install") writeFileSync(own, JSON.stringify(placed.includes(node) ? placed : [...placed, node]));
if (verb === "uninstall") writeFileSync(own, JSON.stringify(placed.filter((one) => one !== node)));
answer({ ok: true, node, state: verb === "uninstall" || verb === "stop" ? "stopped" : "running", detail: "" });
}
"#;

/// A unit of the card as its slave answers it.
pub fn unit(name: &str, state: &str, vram_mib: f64, reason: Option<&str>) -> Value {
  let (service, part) = name.split_once('/').unwrap();
  json!({ "name": name, "holderName": service, "part": part, "state": state, "evictable": true, "sinceAt": 1000,
    "vramMiB": vram_mib, "ramMiB": 0, "reason": reason, "buffers": [], "lastUnload": null, "lastLoad": null,
    "lastLower": null, "door": null })
}

/// A slave's card, as `GET /card` answers it, with what the test sets: `free`, `processes`, `store`, `claim`
/// and `queue`.
pub fn slave(over: Value) -> Value {
  let free = over.get("free").and_then(Value::as_f64).unwrap_or(1300.0);
  let store = over
    .get("store")
    .cloned()
    .unwrap_or_else(|| unit("model/store", "resident", 4608.0, None));
  let claim = over.get("claim").and_then(Value::as_str);
  json!({
    "version": "abc123", "desktop": false, "occupants": ["tester", "*"], "ranks": [["tester"], ["*"]],
    "claim": claim.map(|name| json!({ "claimantName": name, "claimedAt": null })),
    "lockHeldBy": [], "busy": false, "queue": over.get("queue").cloned().unwrap_or_else(|| json!([])),
    "typicalHoldMs": {},
    "units": [unit("model/weights", "resident", 4000.0, None), store],
    "device": { "name": "RTX 4070", "totalMiB": 11875, "usedMiB": 11875.0 - free, "freeMiB": free,
      "utilizationPercent": over.get("utilizationPercent").cloned().unwrap_or(json!(0)),
      "processes": over.get("processes").cloned().unwrap_or(Value::Null) },
    "stage": { "waiting": false, "waitingMs": 0, "graphs": 0, "waits": 0, "waitedMs": 0 },
    "store": null,
    "ram": { "dumpsMiB": 0, "availableMiB": null, "maxMiB": null, "floorMiB": null, "dump": "disk" },
    "rules": { "loadedAt": null, "error": null },
  })
}

/// A ticket waiting first in a card's line for a unit, as its slave answers it.
pub fn waiting(id: i64, service: &str, unit: &str) -> Value {
  json!({ "id": id, "serviceName": service, "turn": false, "inUse": false, "resting": false, "giveWay": false,
    "giveWayFor": null, "position": 1, "waitMs": 1000, "claimantName": null, "waitedMs": 1000,
    "need": { "unitName": unit }, "ref": null, "rest": false, "keep": null })
}

pub struct World {
  dir: tempfile::TempDir,
  master: Option<Child>,
  nodes: Child,
  node_port: u16,
  token: Option<String>,
  account: Option<String>,
  drain_ms: Option<u64>,
  pub port: u16,
}

pub fn binary() -> &'static str {
  env!("CARGO_BIN_EXE_bmo-arbiter")
}

/// The port a stand-in names in the first line of its log that `prefix` begins, within a bound.
fn named_port(log: &Path, prefix: &str) -> u16 {
  let ready = Instant::now() + Duration::from_secs(30);
  loop {
    let said = std::fs::read_to_string(log).unwrap_or_default();
    if let Some(port) = said.lines().find_map(|line| line.strip_prefix(prefix)?.trim().parse::<u16>().ok())
    {
      return port;
    }
    assert!(Instant::now() < ready, "{} never named its port; it said {said}", log.display());
    std::thread::sleep(Duration::from_millis(20));
  }
}

impl World {
  pub fn new(nodes: Value, slaves: &[(&str, Value)]) -> World {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    std::fs::create_dir_all(root.join("data/placements/card-units")).unwrap();
    std::fs::create_dir_all(root.join("code/card")).unwrap();
    std::fs::create_dir_all(root.join("slaves")).unwrap();
    std::fs::write(root.join("data/placements/card-rules.yaml"), RULES).unwrap();
    std::fs::write(root.join("nodes.ts"), NODES).unwrap();
    // The arbiter's own tree: the node arbiter's files.
    for name in CARD_FILES {
      std::fs::write(root.join("code/card").join(name), format!("{name} one\n")).unwrap();
    }
    std::fs::write(root.join("console.ts"), CONSOLE).unwrap();
    std::fs::write(root.join("nodes.json"), nodes.to_string()).unwrap();
    std::fs::write(root.join("commands.log"), "").unwrap();
    std::fs::create_dir_all(root.join("data/env/identity")).unwrap();
    std::fs::write(root.join("data/env/identity/arbiter.token"), "key-arbiter\n").unwrap();
    std::fs::write(root.join("account.token"), "account-token\n").unwrap();
    let log = std::fs::File::create(root.join("nodes.log")).unwrap();
    let nodes = Command::new(bmo_arbiter::reach::bun())
      .arg(root.join("nodes.ts"))
      .env("STANDIN_DIR", root)
      .stdin(Stdio::null())
      .stdout(log)
      .stderr(Stdio::null())
      .spawn()
      .expect("the node service stands in");
    let node_port = named_port(&root.join("nodes.log"), "listening ");
    let world = World {
      dir,
      master: None,
      nodes,
      node_port,
      token: None,
      account: None,
      drain_ms: None,
      port: 0,
    };
    for (name, state) in slaves {
      world.set_slave(name, Some(state.clone()));
    }
    world
  }

  /// The rules with a group that chooses every node the first does not, so a card of any role is judged.
  pub fn with_every_node_grouped(self) -> World {
    let rules =
      RULES.replacen("units:", "  - name: other-nodes\n    select: {}\n    reserve_mib: 0\nunits:", 1);
    std::fs::write(self.root().join("data/placements/card-rules.yaml"), rules).unwrap();
    self
  }

  /// A service declared in the scratch tree's git index, its adapter the stand-in, standing on the nodes
  /// given as its own placement says.
  pub fn with_service(self, declaration: &str, placed: &[&str]) -> World {
    let code = self.root().join("code");
    std::fs::create_dir_all(code.join("svc")).unwrap();
    std::fs::write(code.join("svc/demo.card.toml"), declaration).unwrap();
    std::fs::write(code.join("svc/adapter.ts"), ADAPTER).unwrap();
    std::fs::write(self.root().join("demo-placed.json"), serde_json::to_string(placed).unwrap()).unwrap();
    let git = |args: &[&str]| {
      let done = Command::new("git").arg("-C").arg(&code).args(args).output().unwrap();
      assert!(done.status.success(), "{}", String::from_utf8_lossy(&done.stderr));
    };
    git(&["init", "-q"]);
    git(&["add", "svc/demo.card.toml", "svc/adapter.ts"]);
    self
  }

  /// The master's stop drained for the milliseconds given instead of its own default.
  pub fn with_drain_ms(mut self, drain_ms: u64) -> World {
    self.drain_ms = Some(drain_ms);
    self
  }

  /// The master standing behind a token every route takes.
  pub fn with_token(mut self, token: &str) -> World {
    self.token = Some(token.to_owned());
    self
  }

  /// The stand-in account service named instead of the node stand-in, listing its machines.
  pub fn with_account(self, account: &Account, key: &str) -> World {
    account.lists_machines_at(&format!("http://127.0.0.1:{}", self.node_port));
    self.with_account_at(&account.address, key)
  }

  /// An account service at `address` named, the master asking it under `key`.
  pub fn with_account_at(mut self, address: &str, key: &str) -> World {
    std::fs::write(self.root().join("data/env/identity/arbiter.token"), format!("{key}\n")).unwrap();
    self.account = Some(address.to_owned());
    self
  }

  /// The scratch tree made a committed release, and a deploy link naming it the master's code root.
  pub fn behind_link(self) -> World {
    let releases = self.root().join("releases");
    std::fs::create_dir_all(&releases).unwrap();
    std::fs::rename(self.root().join("code"), releases.join("one")).unwrap();
    commit(&releases.join("one"));
    std::os::unix::fs::symlink(releases.join("one"), self.root().join("deploy")).unwrap();
    self
  }

  /// A release copied from the one the deploy link names, changed as given and committed, and the link
  /// moved onto it whole, as a deployment moves it.
  pub fn move_link(&self, release: &str, change: impl FnOnce(&Path)) {
    let link = self.root().join("deploy");
    let new = self.root().join("releases").join(release);
    let copied = Command::new("cp")
      .arg("-a")
      .arg(std::fs::canonicalize(&link).unwrap())
      .arg(&new)
      .output()
      .unwrap();
    assert!(copied.status.success(), "{}", String::from_utf8_lossy(&copied.stderr));
    change(&new);
    commit(&new);
    let next = self.root().join("deploy.next");
    std::os::unix::fs::symlink(&new, &next).unwrap();
    std::fs::rename(next, link).unwrap();
  }

  pub fn root(&self) -> &Path {
    self.dir.path()
  }

  fn environment(&self, command: &mut Command) {
    let root = self.root();
    let link = root.join("deploy");
    let tree = if link.exists() { link } else { root.join("code") };
    command
      .env("BMO_DATA_DIR", root.join("data"))
      .env("BMO_CODE_ROOT", &tree)
      .env("CARD_DECLARATIONS", &tree)
      .env("CARD_MASTER_TOKEN", self.token.as_deref().unwrap_or_default())
      .env("BMO_HUB_CONSOLE", root.join("console.ts"))
      .env("CARD_INSTALL_POLL_MS", "10")
      .env_remove("CARD_RIVAL_UNITS")
      .env("STANDIN_DIR", root)
      .env("CARD_MASTER_PORT", self.port.to_string())
      .env("CARD_MASTER_READ_EVERY_MS", "50")
      .env("CARD_MASTER_DISCOVER_EVERY_MS", "600000");
    // With no account service of its own, the node stand-in answers who lists the machines.
    let account = self.account.clone().unwrap_or_else(|| format!("http://127.0.0.1:{}", self.node_port));
    command
      .env("CARD_ACCOUNT_URL", account)
      .env("CARD_ACCOUNT_TOKEN_FILE", root.join("account.token"));
    match self.drain_ms {
      Some(drain_ms) => command.env("CARD_MASTER_DRAIN_MS", drain_ms.to_string()),
      None => command.env_remove("CARD_MASTER_DRAIN_MS"),
    };
  }

  /// The master started over the world, on a port of its own choosing, which it names as it starts
  /// answering — so no other process can take the port between its choosing and its binding.
  pub fn start(mut self) -> World {
    self.spawn_master();
    self
  }

  /// The master started again over the same world, on the port the last one answered on, as a restart of
  /// its unit starts it.
  pub fn restart_master(&mut self) {
    assert!(self.master.is_none(), "the last master still stands");
    self.spawn_master();
  }

  /// The master spawned in a process group of its own, what it prints in `master.log` and `master.err`.
  fn spawn_master(&mut self) {
    let mut command = Command::new(binary());
    self.environment(&mut command);
    let log = std::fs::File::create(self.root().join("master.log")).unwrap();
    let errors = std::fs::File::create(self.root().join("master.err")).unwrap();
    self.master = Some(
      command
        .stdin(Stdio::null())
        .stdout(log)
        .stderr(errors)
        .process_group(0)
        .spawn()
        .expect("the master starts"),
    );
    self.port = named_port(&self.root().join("master.log"), "bmo-arbiter: answering on 127.0.0.1:");
  }

  /// Whether the master's process has not yet ended.
  pub fn master_running(&mut self) -> bool {
    let master = self.master.as_mut().expect("the master was started");
    master.try_wait().unwrap().is_none()
  }

  /// The binary run once as a person runs it beside the standing master, with what it printed.
  pub fn run(&self, args: &[&str]) -> (i32, String) {
    let mut command = Command::new(binary());
    self.environment(&mut command);
    let done = command.args(args).stdin(Stdio::null()).output().unwrap();
    (
      done.status.code().unwrap_or(-1),
      format!("{}{}", String::from_utf8_lossy(&done.stdout), String::from_utf8_lossy(&done.stderr)),
    )
  }

  /// The master stopped and waited for, so the next call finds no answer at its address.
  pub fn stop_master(&mut self) {
    if let Some(master) = &mut self.master {
      unsafe {
        libc::kill(-(master.id() as i32), libc::SIGKILL);
      }
      let _ = master.wait();
      self.master = None;
    }
  }

  /// The master sent SIGTERM, as a stop of its unit sends it, and nothing else.
  pub fn terminate_master(&self) {
    self.signal_master(libc::SIGTERM);
  }

  /// The master alone sent the signal given.
  pub fn signal_master(&self, signal: i32) {
    let master = self.master.as_ref().expect("the master was started");
    unsafe {
      libc::kill(master.id() as i32, signal);
    }
  }

  /// The master's exit status once it has ended, within a bound, and whatever it started taken down after it.
  pub fn master_ended(&mut self) -> i32 {
    let mut master = self.master.take().expect("the master was started");
    let until = Instant::now() + Duration::from_secs(30);
    let status = loop {
      if let Some(status) = master.try_wait().unwrap() {
        break status;
      }
      if Instant::now() > until {
        self.master = Some(master);
        panic!("the master never ended");
      }
      std::thread::sleep(Duration::from_millis(25));
    };
    unsafe {
      libc::kill(-(master.id() as i32), libc::SIGKILL);
    }
    status.code().unwrap_or(-1)
  }

  /// A node's slave answering as given, or not at all; written whole so no read sees half of it.
  pub fn set_slave(&self, name: &str, state: Option<Value>) {
    let file = self.root().join("slaves").join(format!("{name}.json"));
    match state {
      Some(state) => {
        let partial = file.with_extension("partial");
        std::fs::write(&partial, state.to_string()).unwrap();
        std::fs::rename(partial, file).unwrap();
      }
      None => {
        let _ = std::fs::remove_file(file);
      }
    }
  }

  pub fn read(&self, path: &str) -> String {
    std::fs::read_to_string(self.root().join(path)).unwrap_or_default()
  }

  pub fn commands(&self) -> Vec<String> {
    self.read("commands.log").lines().map(str::to_owned).collect()
  }

  pub fn nodes_file(&self) -> Value {
    serde_json::from_str(&self.read("nodes.json")).unwrap()
  }

  pub fn kept(&self, node: &str, name: &str) -> PathBuf {
    self.root().join("files").join(node).join(name)
  }

  /// The master's base address.
  pub fn base(&self) -> String {
    format!("http://127.0.0.1:{}", self.port)
  }

  fn request(&self, method: Method, path: &str, body: Option<&str>) -> reqwest::RequestBuilder {
    let mut request = reqwest::Client::new().request(method, format!("{}{path}", self.base()));
    if let Some(body) = body {
      request = request.header("content-type", "application/json").body(body.to_owned());
    }
    request
  }

  /// A route asked once, under `bearer` where one is given, its answer held to the document, its status
  /// and its JSON.
  pub async fn asked(
    &self,
    method: Method,
    path: &str,
    bearer: Option<&str>,
    body: Option<&str>,
  ) -> (u16, Value) {
    let mut request = self.request(method.clone(), path, body);
    if let Some(bearer) = bearer {
      request = request.bearer_auth(bearer);
    }
    let answer = request.send().await.expect("the master answers");
    let status = answer.status().as_u16();
    let said = answer.text().await.unwrap();
    let said: Value = if said.is_empty() { Value::Null } else { serde_json::from_str(&said).unwrap() };
    holds_to_contract(method.as_str(), path, status, &said);
    (status, said)
  }

  /// A request sent once, the answer's status and its whole body.
  pub async fn send(&self, method: Method, path: &str, body: Option<&str>) -> Option<(u16, String)> {
    let answer = self.request(method, path, body).send().await.ok()?;
    let status = answer.status().as_u16();
    Some((status, answer.text().await.ok()?))
  }

  /// A path asked once, its status and its whole body.
  pub async fn get(&self, path: &str) -> Option<(u16, String)> {
    self.send(Method::GET, path, None).await
  }

  /// The first event of the stream of the kinds named, as the master's client reads it.
  pub async fn first_event(&self, kinds: &str) -> Event {
    let master = ArbiterClient::new(&self.base(), None).unwrap();
    let query = EventsQuery {
      kinds: Some(kinds.to_owned()),
      ..EventsQuery::default()
    };
    let mut events = Box::pin(master.events(&query).await.expect("the stream answers"));
    tokio::time::timeout(Duration::from_secs(10), events.next())
      .await
      .unwrap()
      .unwrap()
      .unwrap()
  }

  pub async fn state(&self) -> Option<Value> {
    let (status, body) = self.get("/cluster").await?;
    if status != 200 {
      return None;
    }
    serde_json::from_str(&body).ok()
  }

  /// The state once it holds what the test waits for, within a bound.
  pub async fn state_where(&self, what: &str, holds: impl Fn(&Value) -> bool) -> Value {
    let until = Instant::now() + Duration::from_secs(30);
    let mut last = None;
    while Instant::now() < until {
      if let Some(state) = self.state().await {
        if holds(&state) {
          return state;
        }
        last = Some(state);
      }
      tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("the master never came to show {what}; it last showed {last:#?}");
  }

  /// The commands the nodes were sent once one matches, within a bound.
  pub async fn command_where(&self, what: &str, holds: impl Fn(&str) -> bool) -> String {
    let until = Instant::now() + Duration::from_secs(30);
    while Instant::now() < until {
      if let Some(found) = self.commands().into_iter().find(|command| holds(command)) {
        return found;
      }
      tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("no node was ever sent {what}; they were sent {:#?}", self.commands());
  }
}

impl Drop for World {
  fn drop(&mut self) {
    let _ = self.nodes.kill();
    let _ = self.nodes.wait();
    // The master and every console call it started, as one process group.
    if let Some(master) = &mut self.master {
      unsafe {
        libc::kill(-(master.id() as i32), libc::SIGKILL);
      }
      let _ = master.wait();
    }
  }
}

/// Everything in a tree committed, as a release stands committed.
fn commit(tree: &Path) {
  for args in [&["add", "-A"][..], &["commit", "-q", "-m", "release"]] {
    let done = Command::new("git")
      .arg("-C")
      .arg(tree)
      .args([
        "-c",
        "user.name=tester",
        "-c",
        "user.email=tester",
        "-c",
        "commit.gpgsign=false",
        "-c",
        "core.hooksPath=/dev/null",
      ])
      .args(args)
      .output()
      .unwrap();
    assert!(done.status.success(), "{}", String::from_utf8_lossy(&done.stderr));
  }
}

pub fn connected(state: &Value, node: &str) -> bool {
  nodes(state)
    .iter()
    .any(|one| one["name"] == node && one["link"]["state"] == "connected")
}

pub fn nodes(state: &Value) -> Vec<Value> {
  state["nodes"].as_array().cloned().unwrap_or_default()
}

/// The events' codes, newest first.
pub fn codes(state: &Value) -> Vec<String> {
  state["events"]
    .as_array()
    .into_iter()
    .flatten()
    .filter_map(|event| event["code"].as_str().map(str::to_owned))
    .collect()
}

pub fn events(state: &Value) -> Vec<String> {
  state["events"]
    .as_array()
    .into_iter()
    .flatten()
    .filter_map(|event| event["text"].as_str().map(str::to_owned))
    .collect()
}

pub fn card(state: &Value) -> Value {
  nodes(state)[0]["cards"][0].clone()
}
