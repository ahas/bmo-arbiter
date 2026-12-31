//! The master's rounds (docs/placement.md, 「Master and slaves」, 「The engine's turn」) over a world of stand-in
//! slaves: the stand-ins and the helpers its tests share.

use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bmo_arbiter::demands::Demands;
use bmo_arbiter::master::{
  BoxFuture, Master, Reached, Shell, World, asker_of, awaited_ticket, unload_reason,
};
use bmo_arbiter::placement::{AdapterAnswer, Board, Declaration, Placements, Spread, Stood, YieldBy};
use bmo_arbiter::reach::RunResult;
use bmo_arbiter::rules::Num;
use bmo_arbiter_client::cluster::{self as wire, LinkState, PlacedService};
use bmo_arbiter_client::demands::{Demand, DemandAsk, DemandPool, DemandState, DemandWait};
use serde_json::{Value, json};

mod demands;
mod machines;
mod tickets;

const RULES: &str = r#"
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
  - unit: "coder/*"
    kind: on-demand
    priority: 50
    hold: { max_wait_s: 300 }
    load_s: 1
    unload_s: 1
    group: coder/pipeline
    vram_mib: 6000
rules:
  - when: { request: "voice/*" }
    evict: { cheapest: ["model/*"] }
    restore: true
  - when: { request: "coder/*" }
    evict: { cheapest: ["model/*"] }
    restore: true
  - when: { request: "model/*" }
    evict: { cheapest: ["coder/*"] }
    restore: true
"#;

/// A world of nodes whose slaves all answer what the test sets, every command written down. Where `meet` is
/// set, a move of its verb answers only once that many are asked at once, and fails where they never are.
struct Stand {
  answer: Mutex<Value>,
  /// What a node's slave answers in place of `answer`, where the test sets it.
  answers: Mutex<HashMap<String, Value>>,
  /// A node's role in the node service in place of `model`, where the test sets it.
  roles: Mutex<HashMap<String, String>>,
  commands: Mutex<Vec<String>>,
  nodes: Mutex<Vec<String>>,
  /// Why the machine list does not read, and the nodes that cannot be reached, which a test sets.
  list_fault: Mutex<Option<String>>,
  unreached: Mutex<HashSet<String>>,
  /// Whether nothing lists machines, which the test sets.
  vacant: Mutex<bool>,
  meet: Option<(&'static str, tokio::sync::Barrier)>,
  /// Every move refused, as a slave whose owner cannot unload answers it.
  refuse_moves: AtomicBool,
  /// Every command with the node it ran on.
  ran_on: Mutex<Vec<(String, String)>>,
  /// The folder the rules and the placements stand in.
  dir: PathBuf,
  /// The services declared, and every adapter verb run but `health`, as `<service> <verb> <node>`.
  declared: Mutex<Vec<Declaration>>,
  adapted: Mutex<Vec<String>>,
  /// The instances standing, as `<service> <node>`: `start` stands one, `stop` takes it down, and `health`
  /// answers `running` with its address and key file for one that stands.
  running: Mutex<HashSet<String>>,
  /// The verbs the test holds, as `<service> <verb> <node>`: such a verb answers only once its gate opens.
  gates: Mutex<HashMap<String, Arc<tokio::sync::Notify>>>,
  /// The verbs that fail, as `<service> <verb> <node>`.
  refused: Mutex<HashSet<String>>,
  /// The world's clock, in seconds since the epoch, which a test moves.
  clock: Mutex<f64>,
}

struct StandShell(Arc<Stand>, String);

impl Shell for StandShell {
  fn exec<'a>(&'a self, command: &'a str) -> BoxFuture<'a, RunResult> {
    Box::pin(async move {
      self.0.commands.lock().unwrap().push(command.to_owned());
      self.0.ran_on.lock().unwrap().push((self.1.clone(), command.to_owned()));
      if let Some((_, meet)) = self.0.meet.as_ref().filter(|(verb, _)| moves(command, verb))
        && tokio::time::timeout(std::time::Duration::from_secs(2), meet.wait()).await.is_err()
      {
        return RunResult {
          code: 1,
          attempts: 1,
          ..RunResult::default()
        };
      }
      let stdout = if command.contains("/card-units/") && self.0.refuse_moves.load(Ordering::SeqCst) {
        "{\"code\":\"conflict\",\"error\":\"no room\"}\n409".to_owned()
      } else if command.contains("/card-units/") {
        "{}\n200".to_owned()
      } else {
        let own = self.0.answers.lock().unwrap().get(&self.1).cloned();
        own.unwrap_or_else(|| self.0.answer.lock().unwrap().clone()).to_string()
      };
      RunResult {
        code: 0,
        stdout,
        attempts: 1,
        ..RunResult::default()
      }
    })
  }
}

struct StandWorld(Arc<Stand>);

impl World for StandWorld {
  fn list_nodes(&self) -> BoxFuture<'_, Result<Vec<String>, String>> {
    Box::pin(async {
      if let Some(why) = self.0.list_fault.lock().unwrap().clone() {
        return Err(why);
      }
      let vacant = *self.0.vacant.lock().unwrap();
      Ok(if vacant { Vec::new() } else { self.0.nodes.lock().unwrap().clone() })
    })
  }

  fn no_machines(&self) -> BoxFuture<'_, bool> {
    Box::pin(async { *self.0.vacant.lock().unwrap() })
  }

  fn reach<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Reached, String>> {
    let shell: Arc<dyn Shell> = Arc::new(StandShell(self.0.clone(), name.to_owned()));
    let role = self.0.roles.lock().unwrap().get(name).cloned().unwrap_or_else(|| "model".into());
    let unreached = self.0.unreached.lock().unwrap().contains(name);
    Box::pin(async move {
      if unreached {
        return Err("the target was not had".into());
      }
      Ok(Reached {
        role: Some(role),
        shell,
      })
    })
  }

  fn clock(&self) -> f64 {
    *self.0.clock.lock().unwrap()
  }

  fn log(&self, _line: &str) {}

  fn version(&self) -> String {
    "test".into()
  }

  fn declarations(&self) -> Result<Vec<Declaration>, String> {
    Ok(self.0.declared.lock().unwrap().clone())
  }

  fn adapter<'a>(
    &'a self,
    declaration: &'a Declaration,
    verb: &'a str,
    node: &'a str,
    _placed: &'a [String],
  ) -> BoxFuture<'a, AdapterAnswer> {
    let call = format!("{} {verb} {node}", declaration.service);
    if verb != "health" {
      self.0.adapted.lock().unwrap().push(call.clone());
    }
    let gate = self.0.gates.lock().unwrap().get(&call).cloned();
    let refused = self.0.refused.lock().unwrap().contains(&call);
    Box::pin(async move {
      if let Some(gate) = gate {
        gate.notified().await;
      }
      if refused {
        return AdapterAnswer::refused("the helper is missing");
      }
      let instance = format!("{} {node}", declaration.service);
      let mut running = self.0.running.lock().unwrap();
      let state = match verb {
        "start" => {
          running.insert(instance.clone());
          "running"
        }
        "stop" => {
          running.remove(&instance);
          "stopped"
        }
        _ if running.contains(&instance) => "running",
        _ => "stopped",
      };
      let standing = state == "running";
      AdapterAnswer {
        ok: true,
        node: Some(node.to_owned()),
        state: Some(state.to_owned()),
        detail: "done".into(),
        address: standing.then(|| format!("http://{node}.test/{}", declaration.service)),
        key_file: standing.then(|| format!("keys/{node}.key")),
        context_tokens: standing.then_some(32_768),
        ..AdapterAnswer::default()
      }
    })
  }
}

/// A unit of the card as its slave answers it.
fn unit(name: &str, state: &str, vram_mib: f64, reason: Option<&str>) -> Value {
  let (service, part) = name.split_once('/').unwrap();
  json!({ "name": name, "holderName": service, "part": part, "state": state, "evictable": true, "sinceAt": null,
    "vramMiB": vram_mib, "ramMiB": 0, "reason": reason, "buffers": [], "lastUnload": null, "lastLoad": null,
    "lastLower": null, "door": null })
}

/// A ticket in the card's line as its slave answers it, waiting first in line or holding the turn.
fn ticket(id: i64, service: &str, turn: bool, unit: Option<&str>) -> Value {
  json!({ "id": id, "serviceName": service, "turn": turn, "inUse": false, "resting": false, "giveWay": false,
    "giveWayFor": null, "position": if turn { Value::Null } else { json!(1) }, "waitMs": null, "claimantName": null,
    "waitedMs": 1000, "need": unit.map(|unit| json!({ "unitName": unit })), "ref": null, "rest": false, "keep": null })
}

fn slave(free: f64, store: Value, claim: Option<&str>, queue: Value) -> Value {
  json!({
    "version": "abc123", "desktop": false, "occupants": ["tester", "*"], "ranks": [["tester"], ["*"]],
    "claim": claim.map(|name| json!({ "claimantName": name, "claimedAt": null })),
    "lockHeldBy": [], "busy": false, "queue": queue, "typicalHoldMs": {},
    "units": [unit("model/weights", "resident", 4000.0, None), store],
    "device": { "name": "RTX 4070", "totalMiB": 11875, "usedMiB": 11875.0 - free, "freeMiB": free, "processes": null },
    "stage": { "waiting": false, "waitingMs": 0, "graphs": 0, "waits": 0, "waitedMs": 0 },
    "store": null,
    "ram": { "dumpsMiB": 0, "availableMiB": null, "maxMiB": null, "floorMiB": null, "dump": "disk" },
    "rules": { "loadedAt": null, "error": null },
  })
}

fn store_resident() -> Value {
  unit("model/store", "resident", 4608.0, None)
}

fn asking(id: i64) -> Value {
  json!([ticket(id, "voice", false, Some("voice/large"))])
}

fn master_of(
  answer: Value,
  nodes: &[&str],
  meet: Option<(&'static str, tokio::sync::Barrier)>,
) -> (Master, Arc<Stand>) {
  let dir = tempfile::tempdir().unwrap().keep();
  let rules_file = dir.join("card-rules.yaml");
  std::fs::write(&rules_file, RULES).unwrap();
  let stand = Arc::new(Stand {
    answer: Mutex::new(answer),
    answers: Mutex::new(HashMap::new()),
    roles: Mutex::new(HashMap::new()),
    commands: Mutex::new(Vec::new()),
    nodes: Mutex::new(nodes.iter().map(|node| node.to_string()).collect()),
    list_fault: Mutex::default(),
    unreached: Mutex::default(),
    vacant: Mutex::default(),
    meet,
    refuse_moves: AtomicBool::new(false),
    ran_on: Mutex::new(Vec::new()),
    dir: dir.clone(),
    declared: Mutex::new(Vec::new()),
    adapted: Mutex::new(Vec::new()),
    running: Mutex::new(HashSet::new()),
    gates: Mutex::new(HashMap::new()),
    refused: Mutex::new(HashSet::new()),
    clock: Mutex::new(1000.0),
  });
  (Master::new(Arc::new(StandWorld(stand.clone())), rules_file, 2.0), stand)
}

/// Whether a command moves a unit by `verb`: `evict` off the card, `restore` back onto it.
fn moves(command: &str, verb: &str) -> bool {
  let state = if verb == "evict" { "evicted" } else { "resident" };
  command.contains("/card-units/") && command.contains(&format!(r#""state":"{state}""#))
}

/// The rules file written again with its time of change a second past the last one, so the master's next
/// round reads it again even where the file system stamps two writes close together with the same time.
fn rewrite_rules(stand: &Stand, rules: &str) {
  let file = stand.dir.join("card-rules.yaml");
  let before = std::fs::metadata(&file).and_then(|meta| meta.modified()).unwrap();
  std::fs::write(&file, rules).unwrap();
  std::fs::File::options()
    .write(true)
    .open(&file)
    .unwrap()
    .set_modified(before + std::time::Duration::from_secs(1))
    .unwrap();
}

fn sent(stand: &Stand, verb: &str) -> Vec<String> {
  stand
    .commands
    .lock()
    .unwrap()
    .iter()
    .filter(|command| moves(command, verb))
    .cloned()
    .collect()
}

/// A service as it declares itself, at the tier given, yielding by its process where it says so. It needs
/// more card memory than a test's card holds free, so no service fits beside another unless a test says so.
fn declared(service: &str, tier: f64, yield_by: YieldBy) -> Declaration {
  Declaration {
    service: service.into(),
    card_mib: 10000,
    priority: 10,
    tier: Some(Num(tier)),
    yield_by,
    spread: Spread::One,
    alone: false,
    adapter: Some(vec!["true".into()]),
    cards: None,
    dir: PathBuf::from("."),
  }
}

fn placed(stand: &Stand, services: &[(&str, &[&str])]) {
  let placements = Placements {
    services: services
      .iter()
      .map(|(service, nodes)| (service.to_string(), nodes.iter().map(|node| node.to_string()).collect()))
      .collect(),
    unsettled: BTreeMap::new(),
  };
  std::fs::write(stand.dir.join("services.json"), serde_json::to_string(&placements).unwrap()).unwrap();
}

fn waiting(id: i64, service: &str, vram_mib: Option<u64>) -> Value {
  let mut one = ticket(id, service, false, None);
  if let Some(vram) = vram_mib {
    one["need"] = json!({ "vramMiB": vram });
  }
  one
}

/// The text of a file the master keeps once it says what is looked for, which the master writes apart from
/// its rounds. A file not there yet says nothing.
async fn kept_once(stand: &Stand, file: &str, says: impl Fn(&str) -> bool) -> String {
  let until = Instant::now() + Duration::from_secs(10);
  loop {
    let read = std::fs::read_to_string(stand.dir.join(file));
    if let Ok(text) = &read
      && says(text)
    {
      return text.clone();
    }
    assert!(Instant::now() < until, "{file} never came to say it: {read:?}");
    tokio::time::sleep(Duration::from_millis(10)).await;
  }
}

/// Rounds of the master, each letting what it brings up apart from them run between.
async fn rounds(master: &mut Master, count: usize) {
  for _ in 0..count {
    master.poll().await;
    for _ in 0..4 {
      tokio::task::yield_now().await;
    }
  }
}
