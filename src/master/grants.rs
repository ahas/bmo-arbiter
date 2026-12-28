//! Each demand's cards granted round by round, and what a demand waits on (docs/placement.md,
//! 「Demands」).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::Arc;

use bmo_arbiter_client::demands::{DemandCard, DemandPool, DemandReason, DemandWait};
use futures_util::FutureExt;
use tokio::task::JoinHandle;

use super::kept::{StopKind, WORK_CARDS_KEPT};
use super::runs::Purpose;
use super::{Instance, Master, Stop, instance_of, millis};
use crate::demands::{Book, Demands, Held, Place, Seat};
use crate::picture::LinkState;
use crate::placement::{AdapterAnswer, Declaration, Placements, SERVICES_FILE, YieldBy, read_whole};
use crate::rules::Rules;

/// Each card of a service's placement by node, with what it is to a demand of it.
type Openings = Vec<(String, Opening)>;

/// A service being brought up on a node for a demand, the occupants it takes the card from handed over
/// first.
pub(super) struct Bringing {
  pub(super) service: String,
  demand: i64,
  handle: JoinHandle<Brought>,
}

/// What bringing a service up came to: each occupant stopped and what its adapter answered, and the
/// instance standing or why it does not.
struct Brought {
  stopped: Vec<(String, AdapterAnswer)>,
  started: Result<Instance, String>,
}

/// What one card of a service's placement is to a demand of it (docs/placement.md, 「Demands」).
#[derive(Debug, Clone)]
enum Opening {
  /// The service stands there with no demand on it.
  Stands(Instance),
  /// Free, or its standing occupants of the service's tier idle: they are handed over and the service
  /// brought up.
  Bring(Vec<Declaration>),
  /// In use by the services named.
  InUse(String),
  /// The service's own `start` runs there beside the rounds.
  Starting,
  /// Held by a claim or a ticket of a lower tier, named.
  Held(String),
  /// Not judged: no declaration gives the node its reserve, said.
  Undeclared(String),
  /// Open, but a card the service does not use while it uses as many as its ceiling lets it.
  Ceiling,
  /// Open, but a card the demand's pool does not use while it uses as many as its limit lets it.
  Pool,
  /// Not a card the service can be had on now.
  Closed,
}

/// What holds a demand back from a card it does not use yet: the cards its service uses and, where it stands
/// in a pool, that pool with the cards it uses of the service.
struct Limits {
  used: BTreeSet<String>,
  pool: Option<(DemandPool, BTreeSet<String>)>,
}

impl Limits {
  /// Whether the card on the node would put the demand's pool above its limit.
  fn above_pool(&self, node: &str) -> bool {
    self
      .pool
      .as_ref()
      .is_some_and(|(pool, using)| !using.contains(node) && using.len() >= pool.cards as usize)
  }
}

/// What a demand's cards are judged against: the demand, what declares and places its service, and what
/// holds it back.
struct Asking<'a> {
  held: &'a Held,
  rules: &'a Rules,
  declaration: &'a Declaration,
  placements: &'a Placements,
  limits: &'a Limits,
}

impl Master {
  /// Each service's nodes as the master's placement keeps them.
  fn placements(&self) -> Result<Placements, String> {
    Ok(read_whole(&self.folder()?.join(SERVICES_FILE))?.unwrap_or_default())
  }

  /// The placements, or none after saying once why they cannot be read.
  pub(super) fn placements_said(&mut self) -> Option<Placements> {
    match self.placements() {
      Ok(placements) => {
        self.placements_fault = None;
        Some(placements)
      }
      Err(fault) => {
        if self.placements_fault.as_ref() != Some(&fault) {
          self.say(None, "placements-unreadable", format!("the placements do not read: {fault}"));
          self.placements_fault = Some(fault);
        }
        None
      }
    }
  }

  pub(super) fn declaration(&self, service: &str) -> Option<&Declaration> {
    self.declared.iter().find(|one| one.service == service)
  }

  /// How many demands keep the service's turn on the node in use.
  pub(super) fn demands_on(&self, service: &str, node: &str) -> usize {
    self
      .demands
      .as_ref()
      .map_or(0, |demands| demands.book.lock().unwrap().on(service, node))
  }

  /// The nodes whose card the service uses now (docs/placement.md, 「A service's ceiling」): each card one of
  /// its demands holds, a card lent counting for the demand it is lent to, and each card of a node the master
  /// reaches where its turn is in use. The demand `own` names is counted by the seats given for it rather than
  /// by the book's.
  pub(super) fn cards_used(
    &self,
    service: &str,
    book: Option<&Book>,
    own: Option<(i64, &[Seat])>,
  ) -> BTreeSet<String> {
    let mut used: BTreeSet<String> = self
      .nodes
      .values()
      .filter(|view| view.link.state == LinkState::Connected)
      .filter(|view| {
        view
          .cards
          .first()
          .and_then(|card| card.turn.as_ref())
          .is_some_and(|turn| turn.service == service && turn.in_use == Some(true))
      })
      .map(|view| view.name.clone())
      .collect();
    let others = book
      .into_iter()
      .flat_map(|book| book.held.values())
      .filter(|held| held.service == service && own.is_none_or(|(id, _)| held.id != id))
      .flat_map(|held| held.seats.iter());
    let mine = own.into_iter().flat_map(|(_, seats)| seats.iter());
    used.extend(others.chain(mine).filter_map(Seat::uses).map(str::to_owned));
    used
  }

  /// What holds the demand back: its service's cards and its pool's, the demand's own counted by `seats`.
  fn limits(&self, held: &Held, book: &Book, seats: &[Seat]) -> Limits {
    let used = self.cards_used(&held.service, Some(book), Some((held.id, seats)));
    let pool = held.pool.clone().map(|pool| {
      let using = book
        .held
        .values()
        .filter(|one| one.id != held.id && one.service == held.service)
        .filter(|one| one.pool.as_ref().is_some_and(|theirs| theirs.key == pool.key))
        .flat_map(|one| one.seats.iter())
        .chain(seats.iter())
        .filter_map(Seat::uses)
        .map(str::to_owned)
        .collect();
      (pool, using)
    });
    Limits { used, pool }
  }

  /// Whether the card on the node is one the service may not take: one it does not use while it uses as many
  /// as its declaration's ceiling lets it.
  fn above_ceiling(declaration: &Declaration, used: &BTreeSet<String>, node: &str) -> bool {
    declaration
      .cards
      .is_some_and(|ceiling| !used.contains(node) && used.len() >= ceiling as usize)
  }

  /// What a ticket of the service on the node is held for where the service is at its ceiling and does not
  /// use that card; none where it is below its ceiling, uses the card already, or declares none.
  pub(super) fn ceiling_holds(&self, service: &str, node: &str) -> Option<String> {
    let declaration = self.declaration(service)?;
    declaration.cards?;
    let book = self.demands.as_ref().map(|demands| demands.book.lock().unwrap());
    let used = self.cards_used(service, book.as_deref(), None);
    Self::above_ceiling(declaration, &used, node).then(|| ceiling_text(declaration, &used))
  }

  /// The demands the routes ask and the rounds grant (docs/placement.md, 「Demands」).
  pub fn attach_demands(&mut self, demands: Arc<Demands>) {
    if let Some(placements) = self.placements_said() {
      demands.book.lock().unwrap().placed = placements.services;
    }
    self.demands = Some(demands);
    self.tell_machines();
  }

  /// Whether there are machines at all said to the book, and every held call woken to read it.
  pub(super) fn tell_machines(&self) {
    let Some(demands) = &self.demands else { return };
    {
      let mut book = demands.book.lock().unwrap();
      book.no_machines = self.no_machines;
      book.version += 1;
    }
    demands.tell();
  }

  /// Where the service stands on the node now: on every node it is placed on for a service with no
  /// adapter, else where its health last answered running and the master has neither stopped it nor is
  /// stopping it.
  pub(super) fn stands(&self, declaration: &Declaration, node: &str) -> Option<Instance> {
    if declaration.adapter.is_none() {
      return Some(Instance::default());
    }
    let key = (declaration.service.clone(), node.to_owned());
    if self.stopped.contains_key(&key) || self.runs.contains(&(key.0.clone(), key.1.clone(), "stop")) {
      return None;
    }
    self.instances.get(&key).cloned()
  }

  /// The claim or the ticket of an occupant of a lower tier than `tier` that holds the node's card from
  /// `service`, named: a ticket the slave holds behind a demand of that service holds nothing from it, nor
  /// does a background one, which gives way to it.
  fn held_by(&self, rules: &Rules, service: &str, tier: f64, node: &str) -> Option<String> {
    let card = self.nodes.get(node)?.cards.first()?;
    card
      .claim
      .as_ref()
      .filter(|claim| rules.tier_of(&claim.claimant_name) < tier)
      .map(|claim| claim.claimant_name.clone())
      .or_else(|| {
        card
          .turn
          .as_ref()
          .filter(|turn| !turn.background && rules.tier_of(&turn.service) < tier)
          .map(|turn| turn.service.clone())
      })
      .or_else(|| {
        card
          .queue
          .iter()
          .filter(|ticket| !ticket.waits_for.iter().any(|one| one == service))
          .find(|ticket| !ticket.rest && !ticket.background && rules.tier_of(&ticket.service) < tier)
          .map(|ticket| ticket.service.clone())
      })
  }

  /// Whether the service fits on the node's card beside what stands there (docs/placement.md, 「Services that
  /// fit share a card」): the card's free memory as last read, less its group's reserve, its own processes'
  /// memory counted free, and less the declared memory of every other service standing there whose process
  /// that reading does not show yet, holds what it declares. A card with no free memory read fits nothing.
  fn fits(&self, rules: &Rules, declaration: &Declaration, node: &str) -> Result<bool, String> {
    let Some(view) = self.nodes.get(node) else { return Ok(false) };
    let Some(card) = view.cards.first() else { return Ok(false) };
    let Some(free) = card.free_mib else { return Ok(false) };
    let service = declaration.service.as_str();
    let reserve = rules.reserve_mib(&view.facts())?;
    let processes = card.processes.as_deref().unwrap_or_default();
    let shown = |name: &str| processes.iter().any(|one| one.service_name.as_deref() == Some(name));
    let own: f64 = processes
      .iter()
      .filter(|one| one.service_name.as_deref() == Some(service))
      .map(|one| one.used_mib)
      .sum();
    let unshown: f64 = self
      .instances
      .keys()
      .filter(|(other, at)| at == node && other != service && !shown(other))
      .filter(|(other, at)| !self.stopped.contains_key(&(other.clone(), at.clone())))
      .filter_map(|(other, _)| self.declaration(other))
      .map(|other| other.card_mib as f64)
      .sum();
    Ok(free.0 + own - reserve - unshown >= declaration.card_mib as f64)
  }

  /// What a card of the service's placement is to a demand of it, `seated` being the services each node's
  /// demands hold it for.
  fn opening(
    &self,
    rules: &Rules,
    declaration: &Declaration,
    node: &str,
    seated: &HashMap<String, Vec<String>>,
  ) -> Opening {
    let service = declaration.service.as_str();
    let tier = rules.tier_of(service);
    let Some(card) = self
      .nodes
      .get(node)
      .filter(|view| view.link.state == LinkState::Connected)
      .and_then(|view| view.cards.first())
    else {
      return Opening::Closed;
    };
    if let Some(by) = self.held_by(rules, service, tier, node) {
      return Opening::Held(by);
    }
    // a card holds one demand of a service. Demands of others keep it from a service that yields by its
    // process only where theirs do not stand there yielding by their process too, as on a card lent or coming
    // back, or where it neither stands nor fits there; from any other service always.
    let using = seated.get(node).filter(|using| !using.is_empty());
    let beside = |one: &String| {
      one != service
        && self
          .declaration(one)
          .is_some_and(|other| other.yield_by == YieldBy::Process && self.stands(other, node).is_some())
    };
    if let Some(using) =
      using.filter(|using| declaration.yield_by != YieldBy::Process || !using.iter().all(beside))
    {
      return Opening::InUse(using.join(", "));
    }
    if let Some(bring) = self.bringing.get(node) {
      return Opening::InUse(bring.service.clone());
    }
    // a start or a stop running there: its own start has the service starting, another's keeps the card
    let moving: Vec<(&str, &str)> = self.moving_on(node).collect();
    if moving.contains(&(service, "start")) {
      return Opening::Starting;
    }
    if let Some((other, _)) = moving.iter().find(|(one, _)| *one != service) {
      return Opening::InUse((*other).to_owned());
    }
    if !moving.is_empty() {
      return Opening::Closed;
    }
    // a turn of its tier or a lower one in use; an occupant yielding by its process is in use by its demands
    if let Some(turn) =
      card.turn.as_ref().filter(|turn| turn.service != service && turn.in_use == Some(true))
      && rules.tier_of(&turn.service) <= tier
      && self.declaration(&turn.service).is_none_or(|one| one.yield_by != YieldBy::Process)
    {
      return Opening::InUse(turn.service.clone());
    }
    if let Some(instance) = self.stands(declaration, node) {
      return Opening::Stands(instance);
    }
    if declaration.yield_by != YieldBy::Process {
      return Opening::Closed;
    }
    match self.fits(rules, declaration, node) {
      Ok(true) => return Opening::Bring(Vec::new()),
      Ok(false) => {}
      Err(why) => return Opening::Undeclared(why),
    }
    if let Some(using) = using {
      return Opening::InUse(using.join(", "));
    }
    let mut handover = Vec::new();
    for (other, at) in self.instances.keys() {
      if at != node || other == service || self.stopped.contains_key(&(other.clone(), at.clone())) {
        continue;
      }
      let Some(standing) = self.declaration(other).filter(|one| one.yield_by == YieldBy::Process) else {
        continue;
      };
      let theirs = rules.tier_of(other);
      if theirs < tier {
        return Opening::InUse(other.clone());
      }
      if theirs == tier {
        handover.push(standing.clone());
      }
    }
    Opening::Bring(handover)
  }

  /// The card a demand of the service is granted next by the one rule — the card its work key was last
  /// granted on wherever it stands idle there or can be brought up there, else where it stands idle, else
  /// where it can be brought up, then the placement's order, never a card that would put it above its
  /// ceiling or its pool above its limit — with every card's opening, which says what it waits on where none
  /// is open.
  fn choose(
    &self,
    asking: &Asking,
    seated: &HashMap<String, Vec<String>>,
  ) -> (Option<(String, Opening)>, Openings) {
    let Asking {
      held,
      rules,
      declaration,
      placements,
      limits,
    } = *asking;
    let last = self.last_card(held);
    let openings: Openings = placements
      .nodes_of(&declaration.service)
      .iter()
      .map(|node| {
        let opening = match self.opening(rules, declaration, node, seated) {
          Opening::Stands(_) | Opening::Bring(_) if limits.above_pool(node) => Opening::Pool,
          Opening::Stands(_) | Opening::Bring(_)
            if Self::above_ceiling(declaration, &limits.used, node) =>
          {
            Opening::Ceiling
          }
          opening => opening,
        };
        (node.clone(), opening)
      })
      .collect();
    let chosen = openings
      .iter()
      .filter_map(|(node, opening)| {
        let open = match opening {
          Opening::Stands(_) => 0,
          Opening::Bring(_) => 1,
          _ => return None,
        };
        Some(((u8::from(Some(node.as_str()) != last), open), (node, opening)))
      })
      .min_by_key(|(rank, _)| *rank)
      .map(|(_, (node, opening))| (node.clone(), opening.clone()));
    (chosen, openings)
  }

  /// A card taken for a demand: granted where the service stands, else the service brought up there.
  fn take_card(
    &mut self,
    held: &Held,
    declaration: &Declaration,
    node: &str,
    opening: Opening,
    placements: &Placements,
    seated: &mut HashMap<String, Vec<String>>,
  ) -> Seat {
    seated.entry(node.to_owned()).or_default().push(held.service.clone());
    match opening {
      Opening::Bring(handover) => {
        self.bring(held.id, declaration, node, handover, placements);
        Seat::Starting(node.to_owned())
      }
      Opening::Stands(instance) => self.grant(held, node, &instance),
      Opening::InUse(_)
      | Opening::Starting
      | Opening::Held(_)
      | Opening::Undeclared(_)
      | Opening::Ceiling
      | Opening::Pool
      | Opening::Closed => Seat::Waiting,
    }
  }

  /// The card a waiting demand takes from demands of a worse rank (docs/placement.md, 「A demand's rank」), where
  /// one may be taken: every demand on it at a worse rank and holding it plainly, within the demand's limits,
  /// and the service to be had there were those demands gone. Their worst rank first; then a card where the
  /// service stands, so no engine stops; then its work key's; then the one whose demand was asked last.
  fn outrank(
    &self,
    asking: &Asking,
    book: &Book,
    seated: &HashMap<String, Vec<String>>,
  ) -> Option<(String, Opening)> {
    let Asking {
      held,
      rules,
      declaration,
      placements,
      limits,
    } = *asking;
    let last = self.last_card(held);
    placements
      .nodes_of(&declaration.service)
      .iter()
      .filter(|node| !limits.above_pool(node) && !Self::above_ceiling(declaration, &limits.used, node))
      .filter_map(|node| {
        let on: Vec<&Held> = book
          .held
          .values()
          .filter(|one| one.seats.iter().any(|seat| seat.node() == Some(node.as_str())))
          .collect();
        let plain = |seat: &Seat| {
          seat.node() != Some(node.as_str()) || matches!(seat, Seat::Granted(_) | Seat::Lent(_))
        };
        if on.is_empty() || !on.iter().all(|one| one.rank > held.rank && one.seats.iter().all(plain)) {
          return None;
        }
        let mut gone = seated.clone();
        gone.remove(node);
        let opening = self.opening(rules, declaration, node, &gone);
        let stands = match opening {
          Opening::Stands(_) => 0,
          Opening::Bring(_) => 1,
          _ => return None,
        };
        let worst = on.iter().map(|one| one.rank).max()?;
        let latest = on.iter().map(|one| one.id).max()?;
        let rank = (
          std::cmp::Reverse(worst),
          stands,
          u8::from(Some(node.as_str()) != last),
          std::cmp::Reverse(latest),
        );
        Some((rank, (node.clone(), opening)))
      })
      .min_by_key(|(rank, _)| *rank)
      .map(|(_, chosen)| chosen)
  }

  /// Every demand on the node put back in the line, its seat there given up to the demand of a better rank
  /// that takes the card; each said, so how often a card is taken can be read.
  fn take_seats(&mut self, book: &mut Book, node: &str, taker: &Held) {
    let by = taker.reference.clone().unwrap_or_else(|| format!("a demand of rank {}", taker.rank));
    let losing: Vec<Held> = book
      .held
      .values()
      .filter(|one| one.seats.iter().any(|seat| seat.node() == Some(node)))
      .cloned()
      .collect();
    for one in losing {
      let seats = one
        .seats
        .iter()
        .map(|seat| {
          if seat.node() == Some(node) {
            Seat::Outranked { by: by.clone() }
          } else {
            seat.clone()
          }
        })
        .collect();
      book.seat(one.id, seats, one.reason.clone());
      let named = one.reference.as_deref().unwrap_or("a demand");
      self.say(
        Some(node),
        "card-outranked",
        format!(
          "{named} of {} (rank {}) gave its card to {by} (rank {})",
          one.service, one.rank, taker.rank
        ),
      );
    }
  }

  /// A card granted, the node kept as the one its work key was last granted on.
  fn grant(&mut self, held: &Held, node: &str, instance: &Instance) -> Seat {
    if let Some(key) = &held.work_key {
      self.work_grants += 1;
      let moved = self.work_cards.get(key).is_none_or(|(at, _)| at != node);
      self.work_cards.insert(key.clone(), (node.to_owned(), self.work_grants));
      if self.work_cards.len() > WORK_CARDS_KEPT
        && let Some(oldest) = self
          .work_cards
          .iter()
          .min_by_key(|(_, (_, granted))| *granted)
          .map(|(key, _)| key.clone())
      {
        self.work_cards.remove(&oldest);
      }
      if moved {
        self.save_work_cards();
      }
    }
    Seat::Granted(card_at(node, instance))
  }

  /// The card the demand goes back to first: the one its work key was last granted on, where the demand's own
  /// last bring did not fail there and its service's start does not keep failing there.
  fn last_card(&self, held: &Held) -> Option<&str> {
    let (node, _) = self.work_cards.get(held.work_key.as_deref()?)?;
    let failed_here = self.start_failed.get(&held.id).is_some_and(|(at, _)| at == node)
      || self.yields_failed.contains_key(&(held.service.clone(), node.clone(), "start"));
    (!failed_here).then_some(node.as_str())
  }

  /// The service brought up on the node for a demand, apart from the rounds: the occupants of its tier
  /// standing there handed over first, then its adapter's `start` where it yields by its process, then its
  /// `health`, which says where it answers.
  fn bring(
    &mut self,
    demand: i64,
    declaration: &Declaration,
    node: &str,
    handover: Vec<Declaration>,
    placements: &Placements,
  ) {
    for one in &handover {
      let key = (one.service.clone(), node.to_owned());
      self.instances.remove(&key);
      self.touched.insert(key.clone());
      let stop = Stop {
        reason: format!("{} takes the card for a demand", declaration.service),
        kind: StopKind::Handover,
      };
      self.stopped.insert(key, stop);
    }
    let key = (declaration.service.clone(), node.to_owned());
    self.touched.insert(key.clone());
    // a yield it is brought back from is kept again should the bring fail, so the service still comes back
    let returning = self.stopped.remove(&key);
    if returning.is_some() || !handover.is_empty() {
      self.save_yields();
    }
    if let Some(stop) = returning.filter(|stop| stop.kind == StopKind::Yield) {
      self.returns.insert(key.clone(), stop);
    }
    let stops: Vec<(Declaration, Vec<String>)> = handover
      .into_iter()
      .map(|one| {
        let placed = placements.nodes_of(&one.service).to_vec();
        (one, placed)
      })
      .collect();
    let placed = placements.nodes_of(&declaration.service).to_vec();
    let world = self.world.clone();
    let service = declaration.clone();
    let at = node.to_owned();
    let wake = self.demands.clone();
    let bring = async move {
      let mut stopped = Vec::new();
      for (one, placed) in &stops {
        let answer = world.adapter(one, "stop", &at, placed).await;
        let ok = answer.ok;
        stopped.push((one.service.clone(), answer));
        if !ok {
          let started = Err(format!("{} was not stopped", one.service));
          return Brought { stopped, started };
        }
      }
      if service.yield_by == YieldBy::Process {
        let answer = world.adapter(&service, "start", &at, &placed).await;
        if !answer.ok {
          return Brought {
            stopped,
            started: Err(answer.detail),
          };
        }
      }
      let health = world.adapter(&service, "health", &at, &placed).await;
      let started = instance_of(&health).ok_or_else(|| {
        format!(
          "its health answered {} ({})",
          health.state.as_deref().unwrap_or("nothing"),
          health.detail
        )
      });
      Brought { stopped, started }
    };
    // The bring's end has the next round come at once, so its grant waits on no round's rest.
    let handle = tokio::spawn(async move {
      let brought = bring.await;
      if let Some(demands) = wake {
        demands.wake.notify_one();
      }
      brought
    });
    let bringing = Bringing {
      service: declaration.service.clone(),
      demand,
      handle,
    };
    self.bringing.insert(node.to_owned(), bringing);
  }

  /// Every bring that has ended, taken off the nodes it held.
  fn collect_brought(&mut self) -> Vec<(String, String, i64, Brought)> {
    let ended: Vec<String> = self
      .bringing
      .iter()
      .filter(|(_, bring)| bring.handle.is_finished())
      .map(|(node, _)| node.clone())
      .collect();
    ended
      .into_iter()
      .filter_map(|node| {
        let bring = self.bringing.remove(&node)?;
        let brought = bring.handle.now_or_never()?.unwrap_or_else(|fault| Brought {
          stopped: Vec::new(),
          started: Err(fault.to_string()),
        });
        Some((node, bring.service, bring.demand, brought))
      })
      .collect()
  }

  /// What a bring came to, said, and written into its demand's seats: granted where the service stands, back
  /// in the line where it does not, the card it was lent from owed back where nothing else holds it.
  fn settle(&mut self, book: &mut Book, node: String, service: String, demand: i64, brought: Brought) {
    let mut kept_changed = false;
    for (other, answer) in brought.stopped {
      if answer.ok {
        self.say(
          Some(&node),
          "occupant-stopped",
          format!("{other} stopped to hand the card over: {service} takes it for a demand"),
        );
      } else {
        self.stopped.remove(&(other.clone(), node.clone()));
        kept_changed = true;
        self.say(
          Some(&node),
          "occupant-stop-failed",
          format!("{other} was not stopped ({}); {service} is not brought up there", answer.detail),
        );
      }
    }
    let key = (service.clone(), node.clone());
    self.touched.insert(key.clone());
    let started = match brought.started {
      Ok(instance) => {
        self.say(Some(&node), "occupant-started", format!("{service} started for a demand"));
        self.yields_failed.remove(&(service.clone(), node.clone(), "start"));
        self.start_failed.remove(&demand);
        self.returns.remove(&key);
        self.instances.insert(key, instance.clone());
        Ok(instance)
      }
      Err(why) => {
        self.say(
          Some(&node),
          "occupant-start-failed",
          format!("{service} was not started ({why}); trying again"),
        );
        self.instances.remove(&key);
        if let Some(stop) = self.returns.remove(&key) {
          self.stopped.insert(key, stop);
          kept_changed = true;
        }
        Err(why)
      }
    };
    if kept_changed {
      self.save_yields();
    }
    if let Some(held) = book.held.get(&demand).cloned() {
      let mut seats = held.seats.clone();
      for seat in seats.iter_mut() {
        let here = matches!(seat, Seat::Starting(at) | Seat::Returning(at) if *at == node);
        match (&started, here) {
          (Ok(instance), true) => *seat = self.grant(&held, &node, instance),
          (Err(_), true) if matches!(seat, Seat::Starting(_)) => *seat = Seat::Waiting,
          _ => {}
        }
      }
      if let Err(why) = &started {
        self.start_failed.insert(demand, (node.clone(), why.clone()));
      }
      book.seat(demand, seats, held.reason.clone());
    }
    // a card lent for a bring that failed, or for a demand given back meanwhile, held by nothing else now
    let holds: usize = book
      .held
      .values()
      .flat_map(|held| &held.seats)
      .filter(|seat| matches!(seat, Seat::Starting(at) | Seat::Granted(DemandCard { node_name: at, .. }) if *at == node))
      .count();
    if holds == 0 {
      let owed: Vec<(i64, Vec<Seat>, Option<DemandReason>)> = book
        .held
        .values()
        .filter(|held| held.seats.iter().any(|seat| matches!(seat, Seat::Lent(at) if *at == node)))
        .map(|held| {
          let seats = held
            .seats
            .iter()
            .map(|seat| match seat {
              Seat::Lent(at) if *at == node => Seat::Returning(at.clone()),
              other => other.clone(),
            })
            .collect();
          (held.id, seats, held.reason.clone())
        })
        .collect();
      for (id, seats, reason) in owed {
        book.seat(id, seats, reason);
      }
    }
  }

  /// Every placed instance's health read beside the rounds, one read at a time for each service and node,
  /// none where the service is being brought up, started or stopped there; each answer is taken by the
  /// round after it comes.
  pub(super) fn sweep_health(&mut self) {
    let Some(placements) = self.placements_said() else { return };
    let mut asks: Vec<(Declaration, String, Vec<String>)> = Vec::new();
    for one in self.declared.iter().filter(|one| one.adapter.is_some()) {
      let placed = placements.nodes_of(&one.service).to_vec();
      for node in &placed {
        let reading = self.runs.contains(&(one.service.clone(), node.clone(), "health"));
        if !reading && !self.bringing.contains_key(node) && !self.moving(&one.service, node) {
          asks.push((one.clone(), node.clone(), placed.clone()));
        }
      }
    }
    for (one, node, placed) in asks {
      self.touched.remove(&(one.service.clone(), node.clone()));
      self.run(&one, &node, placed, Purpose::Health);
    }
  }

  /// Each demand's cards granted by the one rule (docs/placement.md, 「Demands」), in the line's order:
  /// a card where the service stands idle, else one it can be brought up on, else the line; a demand asked
  /// within another granted beside it on its card for the same service, and lent that card for another
  /// where no other is open; a card a lower tier took granted again once the service stands there again or
  /// another opens. A demand whose lease ran out is given back first; nothing else here waits on time.
  pub(super) fn serve_demands(&mut self) {
    let Some(demands) = self.demands.clone() else { return };
    let rules = self.rules_now();
    let Some(placements) = self.placements_said() else { return };
    let brought = self.collect_brought();
    let mut book = demands.book.lock().unwrap();
    book.placed = placements.services.clone();
    for lapsed in book.lapse(millis(self.world.clock())) {
      let named = lapsed.reference.as_deref().unwrap_or("no reference");
      self.say(
        None,
        "demand-lapsed",
        format!(
          "{}: demand {} ({named}) given back, its lease run out with no call on it",
          lapsed.service, lapsed.id
        ),
      );
    }
    let mut failed_now: HashSet<i64> = HashSet::new();
    for (node, service, demand, brought) in brought {
      if brought.started.is_err() {
        failed_now.insert(demand);
      }
      self.settle(&mut book, node, service, demand, brought);
    }
    self.start_failed.retain(|demand, _| book.held.contains_key(demand));
    let mut seated: HashMap<String, Vec<String>> = HashMap::new();
    for held in book.held.values() {
      for node in held.seats.iter().filter_map(Seat::node) {
        seated.entry(node.to_owned()).or_default().push(held.service.clone());
      }
    }
    // the places each card is handed at its next read (docs/placement.md, 「A demand's place in a card's line」)
    let mut lines: BTreeMap<String, Vec<Place>> = BTreeMap::new();
    // the line: by rank, then by the order demands were asked in
    let mut line: Vec<(u32, i64)> = book.held.values().map(|held| (held.rank, held.id)).collect();
    line.sort_unstable();
    for (_, id) in line {
      let Some(held) = book.held.get(&id).cloned() else { continue };
      let Some(declaration) = self.declaration(&held.service).cloned() else {
        let reason = DemandReason {
          code: DemandWait::InUse,
          text: format!("{} is declared nowhere", held.service),
        };
        book.seat(id, held.seats.clone(), Some(reason));
        continue;
      };
      let tier = rules.tier_of(&held.service);
      let outer = held.within.and_then(|outer| book.held.get(&outer)).cloned();
      let mut seats = held.seats.clone();
      let mut openings: Option<Openings> = None;
      for at in 0..seats.len() {
        // the cards its service uses but for this seat's, which is what is being decided
        let others: Vec<Seat> = seats
          .iter()
          .enumerate()
          .filter(|(one, _)| *one != at)
          .map(|(_, seat)| seat.clone())
          .collect();
        let limits = self.limits(&held, &book, &others);
        let asking = Asking {
          held: &held,
          rules: &rules,
          declaration: &declaration,
          placements: &placements,
          limits: &limits,
        };
        match seats[at].clone() {
          Seat::Granted(card) => {
            if let Some(by) = self.held_by(&rules, &held.service, tier, &card.node_name) {
              seats[at] = Seat::Taken {
                node: card.node_name,
                by,
              };
            } else if let Some(instance) = self.stands(&declaration, &card.node_name) {
              seats[at] = Seat::Granted(card_at(&card.node_name, &instance));
            }
          }
          Seat::Taken { node, by } => {
            let holder = self.held_by(&rules, &held.service, tier, &node);
            if holder.is_none()
              && let Some(instance) = self.stands(&declaration, &node)
            {
              seats[at] = self.grant(&held, &node, &instance);
              continue;
            }
            let (chosen, seen) = self.choose(&asking, &seated);
            openings = Some(seen);
            if let Some((to, opening)) = chosen {
              if let Some(using) = seated.get_mut(&node)
                && let Some(mine) = using.iter().position(|one| *one == held.service)
              {
                using.remove(mine);
              }
              seats[at] = self.take_card(&held, &declaration, &to, opening, &placements, &mut seated);
            } else if let Some(holder) = holder.filter(|holder| *holder != by) {
              seats[at] = Seat::Taken { node, by: holder };
            }
          }
          Seat::Waiting | Seat::Outranked { .. } if !failed_now.contains(&id) => {
            let outer_card = outer.as_ref().and_then(|outer| {
              outer.seats.iter().find_map(|seat| match seat {
                Seat::Granted(card) => Some(card.clone()),
                _ => None,
              })
            });
            // asked within a demand on the service it stands on: beside it, on its own card
            if let (Some(outer), Some(card)) = (&outer, &outer_card)
              && outer.service == held.service
              && !seats.iter().any(|seat| seat.node() == Some(card.node_name.as_str()))
            {
              seated.entry(card.node_name.clone()).or_default().push(held.service.clone());
              let instance = Instance {
                address: card.address.clone(),
                key_file: card.key_file.clone(),
                context_tokens: card.context_tokens,
              };
              seats[at] = self.grant(&held, &card.node_name, &instance);
              continue;
            }
            let (chosen, seen) = self.choose(&asking, &seated);
            openings = Some(seen);
            if let Some((to, opening)) = chosen {
              seats[at] = self.take_card(&held, &declaration, &to, opening, &placements, &mut seated);
              continue;
            }
            // no other card open: the caller's own card lent to it, where only the caller's demand holds it
            if let (Some(outer), Some(card)) = (&outer, &outer_card)
              && outer.service != held.service
              && seated.get(&card.node_name).is_some_and(|using| using.len() == 1)
              && !self.bringing.contains_key(&card.node_name)
              && self.moving_on(&card.node_name).next().is_none()
              && self.held_by(&rules, &held.service, tier, &card.node_name).is_none()
              && !Self::above_ceiling(&declaration, &limits.used, &card.node_name)
              && !limits.above_pool(&card.node_name)
              && (declaration.yield_by == YieldBy::Process
                || self.stands(&declaration, &card.node_name).is_some())
            {
              let node = card.node_name.clone();
              let mut lent = outer.seats.clone();
              if let Some(seat) = lent
                .iter_mut()
                .find(|seat| matches!(seat, Seat::Granted(mine) if mine.node_name == node))
              {
                *seat = Seat::Lent(node.clone());
              }
              book.seat(outer.id, lent, None);
              let handover: Vec<Declaration> = self
                .declaration(&outer.service)
                .filter(|one| one.yield_by == YieldBy::Process)
                .cloned()
                .into_iter()
                .collect();
              seated.entry(node.clone()).or_default().push(held.service.clone());
              self.bring(id, &declaration, &node, handover, &placements);
              seats[at] = Seat::Starting(node);
              continue;
            }
            // no card open and none to lend: one taken from demands of a worse rank
            if let Some((to, opening)) = self.outrank(&asking, &book, &seated) {
              self.take_seats(&mut book, &to, &held);
              seated.remove(&to);
              seats[at] = self.take_card(&held, &declaration, &to, opening, &placements, &mut seated);
            }
          }
          // its card back from the demand it was lent to, once its service is below its ceiling
          Seat::Returning(node)
            if !self.bringing.contains_key(&node)
              && self.moving_on(&node).next().is_none()
              && !limits.above_pool(&node)
              && !Self::above_ceiling(&declaration, &limits.used, &node) =>
          {
            let handover: Vec<Declaration> = self
              .instances
              .keys()
              .filter(|(other, on)| *on == node && *other != held.service)
              .filter_map(|(other, _)| self.declaration(other))
              .filter(|one| one.yield_by == YieldBy::Process)
              .cloned()
              .collect();
            self.bring(id, &declaration, &node, handover, &placements);
          }
          _ => {}
        }
      }
      let limits = self.limits(&held, &book, &seats);
      let asking = Asking {
        held: &held,
        rules: &rules,
        declaration: &declaration,
        placements: &placements,
        limits: &limits,
      };
      let (openings, lined) = self.lined(&asking, &seats, openings, &seated);
      let reason = self.reason(&asking, &seats, openings, &seated);
      // a demand waiting on its ceiling, its pool's limit or a failed start waits on no card freeing
      let on_the_card = reason.as_ref().is_none_or(|reason| {
        !matches!(reason.code, DemandWait::Pool | DemandWait::Ceiling | DemandWait::StartFailed)
      });
      if on_the_card {
        for node in lined {
          let place = Place {
            demand: id,
            service: held.service.clone(),
            asked_at: held.asked_at,
            granted: false,
          };
          lines.entry(node).or_default().push(place);
        }
      }
      book.seat(id, seats, reason);
    }
    for (node, mut held) in book.places() {
      lines.entry(node).or_default().append(&mut held);
    }
    self.places = lines;
    let version = book.version;
    drop(book);
    if version != self.demands_seen {
      self.demands_seen = version;
      self.revision += 1;
      demands.tell();
    }
  }

  /// The nodes in whose card's line the demand waits, and every card's opening where it was judged: a card
  /// still to be granted waits in the line of each card whose own state is what it waits on.
  fn lined(
    &self,
    asking: &Asking,
    seats: &[Seat],
    openings: Option<Openings>,
    seated: &HashMap<String, Vec<String>>,
  ) -> (Option<Openings>, Vec<String>) {
    let waits = seats
      .iter()
      .any(|seat| matches!(seat, Seat::Waiting | Seat::Outranked { .. } | Seat::Taken { .. }));
    let openings = match openings {
      None if waits => Some(self.choose(asking, seated).1),
      seen => seen,
    };
    let lined = openings
      .iter()
      .flatten()
      .filter(|(node, opening)| {
        waits
          && !seats
            .iter()
            .any(|seat| seat.node() == Some(node.as_str()) && !matches!(seat, Seat::Taken { .. }))
          && !matches!(opening, Opening::Ceiling | Opening::Pool | Opening::Closed | Opening::Undeclared(_))
      })
      .map(|(node, _)| node.clone())
      .collect();
    (openings, lined)
  }

  /// What a demand's cards wait on, one reason at a time; none where every card is granted or lent.
  fn reason(
    &self,
    asking: &Asking,
    seats: &[Seat],
    openings: Option<Openings>,
    seated: &HashMap<String, Vec<String>>,
  ) -> Option<DemandReason> {
    let Asking {
      held,
      declaration,
      placements,
      limits,
      ..
    } = *asking;
    let service = &held.service;
    if seats.iter().all(|seat| matches!(seat, Seat::Granted(_) | Seat::Lent(_))) {
      return None;
    }
    if let Some((_, why)) = self.start_failed.get(&held.id) {
      return Some(DemandReason {
        code: DemandWait::StartFailed,
        text: format!("{service} did not start ({why}); it is tried again at the next round"),
      });
    }
    let used = &limits.used;
    let ceiling = || DemandReason {
      code: DemandWait::Ceiling,
      text: ceiling_text(declaration, used),
    };
    // a card coming back that no bring took up this round waits on its service's ceiling
    if seats
      .iter()
      .any(|seat| matches!(seat, Seat::Returning(node) if !self.bringing.contains_key(node)))
    {
      return Some(ceiling());
    }
    if let Some(node) = seats.iter().find_map(|seat| match seat {
      Seat::Starting(node) | Seat::Returning(node) => Some(node),
      _ => None,
    }) {
      return Some(DemandReason {
        code: DemandWait::Starting,
        text: format!("{service} is starting on {node}"),
      });
    }
    if let Some((node, by)) = seats.iter().find_map(|seat| match seat {
      Seat::Taken { node, by } => Some((node, by)),
      _ => None,
    }) {
      return Some(DemandReason {
        code: DemandWait::Held,
        text: format!("{by} holds the card {service} was granted on {node}"),
      });
    }
    // a start that keeps failing on a node of its placement, which a demand would otherwise read as starting
    let failing = placements.nodes_of(service).iter().find_map(|node| {
      let reached = self.nodes.get(node).is_some_and(|view| view.link.state == LinkState::Connected);
      let why = self.yields_failed.get(&(service.clone(), node.clone(), "start")).filter(|_| reached)?;
      Some((node, why))
    });
    if let Some((node, why)) = failing {
      return Some(DemandReason {
        code: DemandWait::StartFailed,
        text: format!("{service} did not start on {node} ({why}); it is tried again at the next round"),
      });
    }
    let openings = openings.unwrap_or_else(|| self.choose(asking, seated).1);
    let named = |pick: fn(&Opening) -> Option<&String>| -> Vec<String> {
      openings
        .iter()
        .filter_map(|(node, opening)| pick(opening).map(|who| format!("{node} by {who}")))
        .collect()
    };
    let in_use = named(|opening| match opening {
      Opening::InUse(who) => Some(who),
      _ => None,
    });
    let held_by = named(|opening| match opening {
      Opening::Held(who) => Some(who),
      _ => None,
    });
    let undeclared = named(|opening| match opening {
      Opening::Undeclared(why) => Some(why),
      _ => None,
    });
    let starting = openings
      .iter()
      .find(|(_, opening)| matches!(opening, Opening::Starting))
      .map(|(node, _)| node);
    // at its ceiling, no card it does not use is open to it, whatever else holds them
    let capped = declaration.cards.is_some_and(|ceiling| used.len() >= ceiling as usize)
      || openings.iter().any(|(_, opening)| matches!(opening, Opening::Ceiling));
    let pooled = limits.pool.as_ref().filter(|(pool, using)| {
      using.len() >= pool.cards as usize
        || openings.iter().any(|(_, opening)| matches!(opening, Opening::Pool))
    });
    Some(if let Some((pool, using)) = pooled {
      let names: Vec<&str> = using.iter().map(String::as_str).collect();
      DemandReason {
        code: DemandWait::Pool,
        text: format!(
          "the pool {} uses {} cards of {service} and its limit is {}: {}",
          pool.key,
          using.len(),
          pool.cards,
          names.join(", ")
        ),
      }
    } else if capped {
      ceiling()
    } else if let Some(node) = starting {
      DemandReason {
        code: DemandWait::Starting,
        text: format!("{service} is starting on {node}"),
      }
    } else if !in_use.is_empty() {
      DemandReason {
        code: DemandWait::InUse,
        text: format!("every card {service} may have is in use: {}", in_use.join(", ")),
      }
    } else if !held_by.is_empty() {
      DemandReason {
        code: DemandWait::Held,
        text: format!("every card {service} may have is held by a lower tier: {}", held_by.join(", ")),
      }
    } else if !undeclared.is_empty() {
      DemandReason {
        code: DemandWait::InUse,
        text: format!("no card {service} may have is judged: {}", undeclared.join("; ")),
      }
    } else {
      DemandReason {
        code: DemandWait::InUse,
        text: format!("no card {service} may have answers now"),
      }
    })
  }
}

/// A card of a demand granted on a node, where the instance standing there answers.
fn card_at(node: &str, instance: &Instance) -> DemandCard {
  DemandCard {
    node_name: node.to_owned(),
    address: instance.address.clone(),
    key_file: instance.key_file.clone(),
    context_tokens: instance.context_tokens,
  }
}

/// What a demand or a ticket waits on where its service is at its ceiling: the cards it uses.
fn ceiling_text(declaration: &Declaration, used: &BTreeSet<String>) -> String {
  let names: Vec<&str> = used.iter().map(String::as_str).collect();
  format!(
    "{} uses {} cards and its ceiling is {}: {}",
    declaration.service,
    used.len(),
    declaration.cards.unwrap_or_default(),
    names.join(", ")
  )
}
