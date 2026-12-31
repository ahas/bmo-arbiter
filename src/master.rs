//! The card master (docs/placement.md, 「Master and slaves」). Every round it reads
//! the slaves of the nodes its rules' groups choose, through each node's shell; now and then it reads the
//! machine list again and asks every node whether a slave answers there. A ticket in a slave's queue that
//! names a unit is placed by the rules: what makes room is unloaded on that node, and what was unloaded
//! to come back is loaded back once that ticket is gone, as the slaves say it. It holds no lock and no
//! card.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime};

use bmo_arbiter_client::card::{Card, CardPlace, CardPlaces, CardUnitChanges, UnitMove};
use serde_json::Value;
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::demands::{Demands, Place};

use crate::picture::{
  DESCRIPTIONS_FOLDER, Link, LinkState, NodeView, SlaveRules, UnitDetail, card_from, changes,
  descriptions_mark, read_descriptions,
};
use crate::placement::{AdapterAnswer, Board, Declaration, tiers_of, yields_by_process_of};
pub use crate::reach::BoxFuture;
use crate::reach::{NodeShell, RunResult, SLAVE, SLAVE_UNITS, tail};
use crate::rules::{NodeFacts, Num, Rules, read_rules, selects};

mod cluster;
mod grants;
mod kept;
mod runs;
mod tickets;
mod writer;
mod yields;

pub use kept::{ProcessYields, StopKind, StoppedOccupant, WorkCard, WorkCards};

use grants::Bringing;
use runs::{Answered, RunKey};
use writer::Writer;

const EVENTS_KEPT: usize = 200;

// How the master's own unloads say, to the slave and through it to whoever reads its units, which ticket
// the room is made for and that the unit comes back once that ticket is done.
const REASON_PREFIX: &str = "card-master: ";
const ASKED_FOR: &str = " asked for ";
const BACK_ONCE: &str = " — back once ";
const IS_DONE: &str = " is done";

/// A node's shell, as far as the master uses it: a command run there.
pub trait Shell: Send + Sync {
  fn exec<'a>(&'a self, command: &'a str) -> BoxFuture<'a, RunResult>;
}

impl Shell for NodeShell {
  fn exec<'a>(&'a self, command: &'a str) -> BoxFuture<'a, RunResult> {
    Box::pin(NodeShell::exec(self, command))
  }
}

/// A node reached: its role on the machine list and its shell.
#[derive(Clone)]
pub struct Reached {
  pub role: Option<String>,
  pub shell: Arc<dyn Shell>,
}

/// What the master needs of the world, replaced in tests.
pub trait World: Send + Sync {
  /// Every registered node's name, or why the list was not read.
  fn list_nodes(&self) -> BoxFuture<'_, Result<Vec<String>, String>>;
  /// Whether nothing lists machines at all, so that no card can be had.
  fn no_machines(&self) -> BoxFuture<'_, bool> {
    Box::pin(async { false })
  }
  /// A node's role and shell, or why it cannot be reached.
  fn reach<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Reached, String>>;
  /// Seconds since the epoch.
  fn clock(&self) -> f64;
  fn log(&self, line: &str);
  /// The release of the arbiter's code the master installs now.
  fn version(&self) -> String;
  /// Who states card declarations of their own, read again before the declarations are.
  fn refresh_declarations(&self) -> BoxFuture<'_, ()> {
    Box::pin(async {})
  }
  /// The services' declarations as they stand now; none where the world reads none.
  fn declarations(&self) -> Result<Vec<Declaration>, String> {
    Ok(Vec::new())
  }
  /// A service's adapter run with one verb for one node, its nodes as placed: what it answered.
  fn adapter<'a>(
    &'a self,
    declaration: &'a Declaration,
    verb: &'a str,
    node: &'a str,
    placed: &'a [String],
  ) -> BoxFuture<'a, AdapterAnswer> {
    let _ = (declaration, verb, node, placed);
    Box::pin(async { AdapterAnswer::refused("no adapter is run here") })
  }
}

/// One stop the master keeps: why, and how.
#[derive(Debug, Clone, PartialEq)]
struct Stop {
  reason: String,
  kind: StopKind,
}

/// Where a service stands on a node, as its adapter's `health` says: the address its callers reach it at,
/// the file its key is read from and the context window it opened its model with.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Instance {
  pub address: Option<String>,
  pub key_file: Option<String>,
  pub context_tokens: Option<u64>,
}

/// The instance an adapter's `health` answers standing, or none where it does not answer `running`.
fn instance_of(answer: &AdapterAnswer) -> Option<Instance> {
  (answer.ok && answer.state.as_deref() == Some("running")).then(|| Instance {
    address: answer.address.clone(),
    key_file: answer.key_file.clone(),
    context_tokens: answer.context_tokens,
  })
}

/// One note of the picture: when, in the master's clock's seconds, on which node, the code a reader
/// translates by and the English text a person reads (docs/api.md, 「Messages and codes」).
#[derive(Debug, Clone, PartialEq)]
pub struct Event {
  pub at: Num,
  pub node: Option<String>,
  pub code: &'static str,
  pub text: String,
}

/// Seconds of the master's clock as epoch milliseconds.
pub fn millis(seconds: f64) -> i64 {
  (seconds * 1000.0).round() as i64
}

/// The reason the master hands a slave with an unload, naming where the unit comes back.
pub fn unload_reason(service: &str, unit: &str, rule: Option<&str>, ticket: &str, restore: bool) -> String {
  let rule = rule.map(|name| format!(" ({name})")).unwrap_or_default();
  let base = format!("{REASON_PREFIX}{service}{ASKED_FOR}{unit}{rule}");
  if restore { format!("{base}{BACK_ONCE}{ticket}{IS_DONE}") } else { base }
}

/// The ticket an unload of the master's waits on before its unit comes back, read out of its reason;
/// none for a unit the master did not unload to come back.
pub fn awaited_ticket(reason: &str) -> Option<&str> {
  let (_, tail) = reason.strip_prefix(REASON_PREFIX)?.rsplit_once(BACK_ONCE)?;
  tail.strip_suffix(IS_DONE)
}

/// The service whose ticket an unload of the master's made room for, read out of its reason.
pub fn asker_of(reason: &str) -> Option<&str> {
  reason.strip_prefix(REASON_PREFIX)?.split_once(ASKED_FOR).map(|(service, _)| service)
}

fn bare(name: &str) -> &str {
  name.split('@').next().unwrap_or(name)
}

pub struct Master {
  world: Arc<dyn World>,
  writer: Writer,
  rules_file: PathBuf,
  read_every_s: f64,
  started_at: f64,
  nodes: HashMap<String, NodeView>,
  reached: HashMap<String, Reached>,
  known: Vec<String>,
  // When the machine list was last read, and why it does not read now.
  machines_read_at: Option<f64>,
  machines_error: Option<String>,
  no_machines: bool,
  answering: HashSet<String>,
  rules: Option<Rules>,
  // The services' declarations as last read, whose tiers stand beside the rules' and whose adapters a
  // yield by the process runs.
  declared: Vec<Declaration>,
  // The occupants stopped to yield their card, by service and node, with why and how; and why a stop or
  // start that failed did, said once.
  stopped: BTreeMap<(String, String), Stop>,
  yields_failed: HashMap<(String, String, &'static str), String>,
  // The demands the routes and the rounds share, and the book's version the picture last took in.
  demands: Option<Arc<Demands>>,
  demands_seen: u64,
  // Why the placements did not read, said once.
  placements_fault: Option<String>,
  // Where each service stands now, by service and node, as its adapter's health last said; and what moved
  // since a health read of it began, which that read's answer leaves alone.
  instances: BTreeMap<(String, String), Instance>,
  touched: HashSet<(String, String)>,
  // The adapter verbs running beside the rounds, by service, node and verb, and the way their answers come
  // back to the rounds.
  runs: HashSet<RunKey>,
  answers_out: mpsc::UnboundedSender<Answered>,
  answers_in: mpsc::UnboundedReceiver<Answered>,
  // A service being brought up for a demand, by node; the node each work key was last granted on, with the
  // count of the grant that last named it; and the node and why of a demand's last bring that failed, until
  // another begins.
  bringing: HashMap<String, Bringing>,
  work_cards: HashMap<String, (String, u64)>,
  work_grants: u64,
  start_failed: HashMap<i64, (String, String)>,
  // The yields a bring under way brings a service back from, by service and node: kept again where it fails.
  returns: HashMap<(String, String), Stop>,
  rules_error: Option<String>,
  rules_loaded_at: Option<f64>,
  rules_mtime: Option<Option<SystemTime>>,
  details: BTreeMap<String, UnitDetail>,
  details_mark: Option<String>,
  // The tickets already placed, by node, left unplanned while what was unloaded for them stays out; a ticket on
  // hold is not among them and is planned again.
  placed: HashSet<(String, String)>,
  // Why each ticket on hold waits, said once and again only where it changes.
  held: HashMap<(String, String), String>,
  // The restores that failed, said once until one goes through.
  unrestored: HashSet<(String, String)>,
  // The restores waiting for the asker's own units to leave the card, said once.
  restore_waits: HashSet<(String, String)>,
  // Why each unload that failed did, said once and again only where it changes.
  unloads_failed: HashMap<(String, String), String>,
  events: VecDeque<Event>,
  revision: u64,
  board: Option<Arc<Mutex<Board>>>,
  // The places each card is handed for the demands at its next read, by node, and the nodes handed some at
  // their last read, which are handed again, empty, once they have none.
  places: BTreeMap<String, Vec<Place>>,
  places_handed: HashSet<String>,
}

impl Master {
  /// The placement's board, whose services and request the picture carries and whose words it says.
  pub fn attach(&mut self, board: Arc<Mutex<Board>>) {
    self.board = Some(board);
  }

  /// What the placement had to say since the last round, said among the events, and every service it
  /// stood taken as standing there.
  fn take_board_words(&mut self) {
    let (said, stood) = match &self.board {
      Some(board) => {
        let mut board = board.lock().unwrap();
        (std::mem::take(&mut board.said), std::mem::take(&mut board.stood))
      }
      None => return,
    };
    for one in said {
      self.say(one.node.as_deref(), one.code, one.text);
    }
    for one in stood {
      let key = (one.service, one.node);
      self.touched.insert(key.clone());
      if let Some(instance) = instance_of(&one.health) {
        self.standing_again(key, instance, "a placement stood it");
      }
    }
  }

  /// A service standing on the node, its instance kept; a stop the master kept of it there let go, as it
  /// stands again whatever brought it up (docs/placement.md, 「Yielding by the process」).
  fn standing_again(&mut self, key: (String, String), instance: Instance, how: &str) {
    self.yields_failed.remove(&(key.0.clone(), key.1.clone(), "start"));
    if self.stopped.remove(&key).is_some() {
      self.save_yields();
      self.say(
        Some(&key.1),
        "occupant-standing",
        format!("{} stands again, {how}: its stop is let go", key.0),
      );
    }
    self.instances.insert(key, instance);
  }

  pub fn new(world: Arc<dyn World>, rules_file: PathBuf, read_every_s: f64) -> Self {
    let started_at = world.clock();
    let (answers_out, answers_in) = mpsc::unbounded_channel();
    let mut master = Master {
      writer: Writer::new(world.clone()),
      world,
      rules_file,
      read_every_s,
      started_at,
      nodes: HashMap::new(),
      reached: HashMap::new(),
      known: Vec::new(),
      machines_read_at: None,
      machines_error: None,
      no_machines: false,
      answering: HashSet::new(),
      rules: None,
      declared: Vec::new(),
      stopped: BTreeMap::new(),
      yields_failed: HashMap::new(),
      demands: None,
      demands_seen: 0,
      placements_fault: None,
      instances: BTreeMap::new(),
      touched: HashSet::new(),
      runs: HashSet::new(),
      answers_out,
      answers_in,
      bringing: HashMap::new(),
      work_cards: HashMap::new(),
      work_grants: 0,
      start_failed: HashMap::new(),
      returns: HashMap::new(),
      rules_error: None,
      rules_loaded_at: None,
      rules_mtime: None,
      details: BTreeMap::new(),
      details_mark: None,
      placed: HashSet::new(),
      held: HashMap::new(),
      unrestored: HashSet::new(),
      restore_waits: HashSet::new(),
      unloads_failed: HashMap::new(),
      events: VecDeque::new(),
      revision: 0,
      board: None,
      places: BTreeMap::new(),
      places_handed: HashSet::new(),
    };
    master.read_yields();
    master.read_work_cards();
    master
  }

  /// The rules as the file stands, with every occupant's tier the declarations add (docs/placement.md,
  /// 「Tiers」).
  fn rules_now(&self) -> Rules {
    let rules = self.rules.clone().unwrap_or_default();
    Rules {
      tiers: tiers_of(&rules.tiers, &self.declared),
      yields_by_process: yields_by_process_of(&self.declared),
      ..rules
    }
  }

  /// How many times the picture has changed: the event stream sends a picture whenever it moves.
  pub fn revision(&self) -> u64 {
    self.revision
  }

  fn say(&mut self, node: Option<&str>, code: &'static str, text: String) {
    self.world.log(&format!("{}: {text}", node.unwrap_or("master")));
    self.events.push_front(Event {
      at: Num(self.world.clock()),
      node: node.map(str::to_owned),
      code,
      text,
    });
    self.events.truncate(EVENTS_KEPT);
    self.revision += 1;
  }

  /// The rules read again where the file changed, the change kept in the log beside it.
  pub fn read_rules_if_changed(&mut self) {
    let mtime = std::fs::metadata(&self.rules_file).and_then(|meta| meta.modified()).ok();
    if self.rules_mtime == Some(mtime) && self.rules_loaded_at.is_some() {
      return;
    }
    self.rules_mtime = Some(mtime);
    self.rules_loaded_at = Some(self.world.clock());
    match read_rules(&self.rules_file) {
      Err(fault) => {
        self.rules_error = Some(fault.0.clone());
        self.say(
          None,
          "rules-unreadable",
          format!("the rules file does not read, so the rules read before stand: {}", fault.0),
        );
      }
      Ok(read) => {
        self.rules_error = None;
        let (code, said) = match &read {
          None => ("rules-absent", "no rules file stands, so the default places the units".to_owned()),
          Some(rules) => (
            "rules-read",
            format!(
              "the rules are read again ({} groups, {} units, {} rules)",
              rules.groups.len(),
              rules.units.len(),
              rules.rules.len()
            ),
          ),
        };
        self.rules = read;
        self.say(None, code, said);
      }
    }
    let stamp = chrono::DateTime::from_timestamp_millis((self.world.clock() * 1000.0) as i64)
      .map(|at| at.to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
      .unwrap_or_default();
    let said = match &self.rules_error {
      None => "master read".to_owned(),
      Some(error) => format!("master not read: {error}"),
    };
    if let Some(folder) = self.rules_file.parent() {
      self.writer.log_rules(folder.to_owned(), stamp, said);
    }
  }

  /// The master's store of the units' descriptions, beside the rules file.
  pub fn descriptions_folder(&self) -> Result<PathBuf, String> {
    Ok(self.folder()?.join(DESCRIPTIONS_FOLDER))
  }

  /// What the services say of their units read again where a file of theirs changed; a file that cannot
  /// be taken is said once and leaves the rest as read.
  pub fn read_descriptions_if_changed(&mut self) {
    let folder = match self.descriptions_folder() {
      Ok(folder) => folder,
      Err(fault) => {
        if self.details_mark.as_deref() != Some(fault.as_str()) {
          self.details_mark = Some(fault.clone());
          self.say(
            None,
            "description-unreadable",
            format!("the unit descriptions cannot be read: {fault}"),
          );
        }
        return;
      }
    };
    let mark = descriptions_mark(&folder);
    if self.details_mark.as_deref() == Some(mark.as_str()) {
      return;
    }
    self.details_mark = Some(mark);
    let (details, faults) = read_descriptions(&folder);
    self.details = details;
    for fault in faults {
      self.say(None, "description-unreadable", format!("a unit description does not read: {fault}"));
    }
    self.revision += 1;
  }

  /// Which nodes are read every round: every node whose slave answered at the last discovery, and every
  /// node a group of the rules chooses by its role, so one whose slave stopped answering shows as lost.
  pub fn members(&self) -> Vec<String> {
    let groups = self.rules.as_ref().map(|rules| rules.groups.as_slice()).unwrap_or_default();
    self
      .known
      .iter()
      .filter(|name| {
        if self.answering.contains(*name) {
          return true;
        }
        let facts = NodeFacts {
          name: (*name).clone(),
          role: self.reached.get(*name).and_then(|reached| reached.role.clone()),
          desktop: self.nodes.get(*name).is_some_and(|node| node.desktop),
        };
        groups
          .iter()
          .any(|group| group.select.role.is_some() && selects(Some(&group.select), &facts))
      })
      .cloned()
      .collect()
  }

  /// The machine list read again, and whether it was. One that does not read leaves the machines read before
  /// standing, said once until it reads again.
  async fn read_machines(&mut self) -> bool {
    match self.world.list_nodes().await {
      Ok(names) => {
        self.answering.retain(|name| names.contains(name));
        self.known = names;
        self.machines_read_at = Some(self.world.clock());
        self.revision += 1;
        if self.machines_error.take().is_some() {
          self.say(None, "machines-read", "the machine list is read again".into());
        }
        true
      }
      Err(why) => {
        if self.machines_error.is_none() {
          self.say(
            None,
            "machines-unreadable",
            format!("the machine list does not read, so the machines read before stand: {why}"),
          );
        } else if self.machines_error.as_ref() != Some(&why) {
          self.revision += 1;
        }
        self.machines_error = Some(why);
        false
      }
    }
  }

  /// The node list read again and every node asked whether its slave answers.
  pub async fn discover(&mut self) {
    self.world.refresh_declarations().await;
    match self.world.declarations() {
      Ok(read) => {
        if read != self.declared {
          self.revision += 1;
        }
        self.declared = read;
      }
      Err(fault) => self.world.log(&format!("master: the declarations were not read: {fault}")),
    }
    let listed = self.read_machines().await;
    let no_machines = self.world.no_machines().await;
    if no_machines != self.no_machines {
      self.no_machines = no_machines;
      self.tell_machines();
    }
    // The nodes are reached through the same service, so a list that does not read leaves them as reached.
    let mut asking = JoinSet::new();
    for name in if listed { self.known.clone() } else { Vec::new() } {
      let world = self.world.clone();
      asking.spawn(async move {
        let reached = world.reach(&name).await;
        let asked = match &reached {
          Ok(reached) => Some(reached.shell.exec(SLAVE_UNITS).await),
          Err(_) => None,
        };
        (name, reached, asked)
      });
    }
    while let Some(Ok((name, reached, asked))) = asking.join_next().await {
      // A node not reached now keeps the shell had before, whose next read says whether it is lost.
      let Ok(reached) = reached else { continue };
      self.reached.insert(name.clone(), reached);
      match asked.and_then(|asked| card_of(&asked).ok()) {
        None => {
          self.answering.remove(&name);
        }
        Some(answer) => {
          self.answering.insert(name.clone());
          self.take(&name, Some(answer), 0.0, None);
        }
      }
    }
    self.sweep_health();
  }

  /// One slave's answer taken into the picture, or the node marked lost where it gave none.
  fn take(&mut self, name: &str, answer: Option<Card>, read_ms: f64, error: Option<String>) {
    let before = self.nodes.get(name).cloned();
    let now = Num(self.world.clock());
    let role = self.reached.get(name).and_then(|reached| reached.role.clone());
    let view = match answer {
      None => match &before {
        None => NodeView {
          name: name.to_owned(),
          role,
          desktop: false,
          version: None,
          rules: None,
          occupants: Vec::new(),
          cards: Vec::new(),
          link: Link {
            state: LinkState::Lost,
            since: Some(now),
            read_at: None,
            last_read_ms: None,
            error,
          },
        },
        Some(before) => NodeView {
          role,
          link: Link {
            state: LinkState::Lost,
            since: if before.link.state == LinkState::Lost { before.link.since } else { Some(now) },
            error,
            ..before.link.clone()
          },
          ..before.clone()
        },
      },
      Some(said) => {
        let rules = SlaveRules {
          loaded_at: said.rules.loaded_at,
          error: said.rules.error.clone(),
        };
        NodeView {
          name: name.to_owned(),
          role,
          desktop: said.desktop,
          version: Some(said.version.clone()),
          rules: Some(rules),
          occupants: said.occupants.clone(),
          cards: vec![card_from(&said, name)],
          link: Link {
            state: LinkState::Connected,
            since: match &before {
              Some(before) if before.link.state == LinkState::Connected => before.link.since,
              _ => Some(now),
            },
            read_at: Some(now),
            last_read_ms: Some(Num(read_ms.round())),
            error: None,
          },
        }
      }
    };
    for change in changes(before.as_ref(), &view) {
      self.say(Some(name), change.code, change.text);
    }
    if before.as_ref() != Some(&view) {
      self.revision += 1;
    }
    self.nodes.insert(name.to_owned(), view);
  }

  /// Every member's slave read once, then what the reads call for done.
  pub async fn poll(&mut self) {
    self.take_board_words();
    self.read_rules_if_changed();
    self.read_descriptions_if_changed();
    let mut asking = JoinSet::new();
    for name in self.members() {
      let Some(reached) = self.reached.get(&name).cloned() else { continue };
      let read = self.read_command(&name);
      asking.spawn(async move {
        let began = Instant::now();
        let asked = reached.shell.exec(&read).await;
        (name, asked, began.elapsed().as_secs_f64() * 1000.0)
      });
    }
    while let Some(Ok((name, asked, read_ms))) = asking.join_next().await {
      match card_of(&asked) {
        Ok(answer) => self.take(&name, Some(answer), read_ms, None),
        Err(error) => self.take(&name, None, read_ms, Some(error)),
      }
    }
    self.act().await;
  }

  /// The command that reads the node's slave, handing it its card's places first wherever there are any or
  /// were at the read before (docs/placement.md, 「A demand's place in a card's line」); each place says how
  /// long its demand has waited by the master's clock now, so the slave counts its arrival by its own.
  fn read_command(&mut self, node: &str) -> String {
    let read = SLAVE_UNITS.to_owned();
    let places = self.places.get(node).cloned().unwrap_or_default();
    if places.is_empty() && !self.places_handed.remove(node) {
      return read;
    }
    if !places.is_empty() {
      self.places_handed.insert(node.to_owned());
    }
    let now = millis(self.world.clock());
    let handed = CardPlaces {
      places: places
        .into_iter()
        .map(|place| CardPlace {
          service_name: place.service,
          demand_id: place.demand,
          waited_ms: (now - place.asked_at).max(0),
          granted: place.granted,
        })
        .collect(),
    };
    let body = serde_json::to_string(&handed).expect("places serialize").replace('\'', "'\\''");
    format!(
      "curl -s -o /dev/null -X PUT -H 'content-type: application/json' -d '{body}' {SLAVE}/card/places; {read}"
    )
  }

  /// The units named moved on the node, one `PATCH /card-units/{unitName}` each, in order: whether every one
  /// moved, and the last status, or the first refusal with its status and why.
  async fn move_units(&self, node: &str, to: UnitMove, units: &[&str], reason: &str) -> (bool, String) {
    let Some(reached) = self.reached.get(node) else {
      return (false, "unreachable".into());
    };
    let mut status = String::new();
    for (at, unit) in units.iter().enumerate() {
      // A hold unloaded for a ticket keeps its lock and turn until the last of its units asked for is out.
      let holder = |name: &str| bare(name).split_once('/').map(|(service, _)| service.to_owned());
      let more = to == UnitMove::Evicted && units[at + 1..].iter().any(|next| holder(next) == holder(unit));
      let body = serde_json::to_string(&CardUnitChanges {
        state: to,
        reason: Some(reason.to_owned()),
        keeps_turn: more.then_some(true),
      })
      .expect("a move serializes")
      .replace('\'', "'\\''");
      let path = bare(unit).replace('/', "%2F");
      let ran = reached
        .shell
        .exec(&format!(
          "curl -s -o /dev/stdout -w '\\n%{{http_code}}' -X PATCH -H 'content-type: application/json' -d '{body}' {SLAVE}/card-units/{path}"
        ))
        .await;
      let (said, code) = ran.stdout.trim().rsplit_once('\n').unwrap_or(("", ran.stdout.trim()));
      if ran.code != 0 || code != "200" {
        let why = serde_json::from_str::<Value>(said)
          .ok()
          .and_then(|answer| answer.get("error").and_then(Value::as_str).map(str::to_owned));
        return match why {
          Some(why) => (false, format!("{code}: {why}")),
          None => (false, code.to_owned()),
        };
      }
      status = code.to_owned();
    }
    (true, status)
  }

  /// The answers of the verbs run beside the rounds that have come taken in, what the master unloaded to
  /// come back loaded back once its ticket is gone, every ticket naming a unit placed by the rules, the
  /// demands' cards granted and their services brought up, and only then the occupants that yield by their
  /// process stopped and started beside the rounds, so a demand waiting for a service is served before a
  /// ticket that came later can make it yield (docs/placement.md, 「Master and slaves」).
  pub async fn act(&mut self) {
    self.take_answers();
    self.restore_what_is_done().await;
    self.place_tickets().await;
    self.serve_demands();
    self.yield_processes();
  }
}

/// The card a slave answered, or why the read gave none: the shell's error where the command failed, else
/// what the slave said where that is no card, as an arbiter of another release answers a route it does not
/// serve.
fn card_of(asked: &RunResult) -> Result<Card, String> {
  if asked.code != 0 {
    let said = asked.stderr.trim();
    let said = if said.is_empty() { format!("exit {}", asked.code) } else { said.to_owned() };
    return Err(tail(&said, 200).to_owned());
  }
  let said = asked.stdout.trim();
  if said.is_empty() {
    return Err("the slave answered nothing".into());
  }
  serde_json::from_str::<Card>(said)
    .map_err(|fault| format!("the slave's answer is no card ({fault}): {}", tail(said, 200)))
}
