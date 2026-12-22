//! The tickets in the slaves' queues: each placed by the rules, and what was unloaded for one loaded back
//! once it is done.

use std::collections::{BTreeMap, HashMap, HashSet};

use bmo_arbiter_client::card::UnitMove;
use futures_util::future::join_all;

use super::{Master, asker_of, awaited_ticket, unload_reason};
use crate::picture::{LinkState, NodeView, TicketView, Turn, UnitPlace, UnitView, plannable};
use crate::plan::{Decision, Request};
use crate::rules::Rules;

impl Master {
  pub(super) async fn restore_what_is_done(&mut self) {
    let mut due: Vec<(String, String, Vec<String>)> = Vec::new();
    // (node, the ticket, its units, the asker whose units still fill the card)
    let mut waiting: Vec<(String, String, Vec<String>, String)> = Vec::new();
    for view in self.nodes.values() {
      let Some(card) = view.cards.first() else { continue };
      if view.link.state != LinkState::Connected || card.claim.is_some() {
        continue;
      }
      let standing: HashSet<&str> = card
        .queue
        .iter()
        .map(|ticket| ticket.ticket.as_str())
        .chain(card.turn.as_ref().map(|turn| turn.ticket.as_str()))
        .collect();
      // a service standing in the card's line has its own turn bring its units back
      let in_line: HashSet<&str> = card
        .queue
        .iter()
        .map(|ticket| ticket.service.as_str())
        .chain(card.turn.as_ref().map(|turn| turn.service.as_str()))
        .collect();
      let on_card = |service: &str| {
        card.units.iter().any(|unit| {
          unit.service == service && matches!(unit.state, UnitPlace::Resident | UnitPlace::Mixed)
        })
      };
      let mut by_ticket: BTreeMap<&str, Vec<String>> = BTreeMap::new();
      let mut held: BTreeMap<(&str, &str), Vec<String>> = BTreeMap::new();
      for unit in card.units.iter().filter(|unit| unit.state != UnitPlace::Resident) {
        let Some(reason) = unit.reason.as_deref() else { continue };
        let Some(ticket) = awaited_ticket(reason).filter(|ticket| !standing.contains(ticket)) else {
          continue;
        };
        if in_line.contains(unit.service.as_str()) {
          continue;
        }
        // a holder that let its ticket go before its own units left the card is waited for
        match asker_of(reason).filter(|asker| on_card(asker)) {
          Some(asker) => held.entry((ticket, asker)).or_default().push(unit.name.clone()),
          None => by_ticket.entry(ticket).or_default().push(unit.name.clone()),
        }
      }
      due.extend(
        by_ticket
          .into_iter()
          .map(|(ticket, units)| (view.name.clone(), ticket.to_owned(), units)),
      );
      waiting.extend(
        held
          .into_iter()
          .map(|((ticket, asker), units)| (view.name.clone(), ticket.to_owned(), units, asker.to_owned())),
      );
    }
    for (node, ticket, units, asker) in waiting {
      if self.restore_waits.insert((node.clone(), ticket)) {
        self.say(
          Some(&node),
          "restore-waiting",
          format!("{}: back once {asker}'s units leave the card", units.join(", ")),
        );
      }
    }
    // every node's loads at once, so a group spread over several nodes has its last card back with its first
    let master = &*self;
    let moved = join_all(due.iter().map(|(node, _, units)| async move {
      let names: Vec<&str> = units.iter().map(String::as_str).collect();
      master.move_units(node, UnitMove::Resident, &names, "the asker is done").await
    }))
    .await;
    for ((node, ticket, units), (ok, status)) in due.into_iter().zip(moved) {
      let key = (node.clone(), ticket);
      if ok {
        self.unrestored.remove(&key);
        self.restore_waits.remove(&key);
        self.say(Some(&node), "units-restored", format!("{} loaded back", units.join(", ")));
      } else if self.unrestored.insert(key) {
        self.say(
          Some(&node),
          "restore-failed",
          format!("{} not loaded back yet ({status}); trying again", units.join(", ")),
        );
      }
    }
  }

  pub(super) async fn place_tickets(&mut self) {
    let rules = self.rules_now();
    let mut asked = Vec::new();
    let mut standing: HashSet<(String, String)> = HashSet::new();
    let mut replanned: Vec<(String, String)> = Vec::new();
    for view in self.nodes.values() {
      let Some(card) = view.cards.first() else { continue };
      if view.link.state != LinkState::Connected {
        // A node not read this round keeps what the master knows of its tickets.
        standing.extend(
          self
            .placed
            .iter()
            .chain(self.held.keys())
            .filter(|(node, _)| *node == view.name)
            .cloned(),
        );
        continue;
      }
      for ticket in card
        .queue
        .iter()
        .map(|one| &one.ticket)
        .chain(card.turn.as_ref().map(|turn| &turn.ticket))
      {
        standing.insert((view.name.clone(), ticket.clone()));
      }
      let Some(node) = plannable(view) else { continue };
      for ticket in &card.queue {
        let Some(unit) = &ticket.unit else { continue };
        let key = (view.name.clone(), ticket.ticket.clone());
        if self.placed.contains(&key) {
          // a placement is done only while what it unloaded stays out for it; one that unloaded nothing, or
          // whose units came back while its ticket stands, is planned again (docs/placement.md,
          // 「Master and slaves」)
          if awaits(Some(view), &ticket.ticket) {
            continue;
          }
          replanned.push(key);
        }
        let request = Request {
          unit: unit.clone(),
          vram_mib: ticket.vram_mib.map(|n| n.0),
          on: None,
        };
        // no room made for a ticket that would put its service above its ceiling (docs/placement.md,
        // 「A service's ceiling」)
        let decision = match self.ceiling_holds(&ticket.service, &view.name) {
          Some(reason) => Decision::Hold { reason, rule: None },
          None => turn_gate(
            card.turn.as_ref(),
            &ticket.service,
            rules.plan(std::slice::from_ref(&node), &request),
          ),
        };
        asked.push((view.name.clone(), ticket.clone(), decision));
      }
    }
    for key in &replanned {
      self.placed.remove(key);
    }
    let asked = group_gate(&rules, &self.nodes, &self.placed, asked);
    self.placed.retain(|key| standing.contains(key));
    self.held.retain(|key, _| standing.contains(key));
    self.unloads_failed.retain(|key, _| standing.contains(key));
    let nodes = &self.nodes;
    self.unrestored.retain(|(node, ticket)| awaits(nodes.get(node), ticket));
    self.restore_waits.retain(|(node, ticket)| awaits(nodes.get(node), ticket));

    // (node, the unit asked for, what goes, why, its cost, the ticket)
    let mut unloads: Vec<(String, String, Vec<String>, String, f64, String)> = Vec::new();
    for (node, ticket, decision) in asked {
      let key = (node.clone(), ticket.ticket.clone());
      let unit = ticket.unit.clone().unwrap_or_default();
      match decision {
        Decision::Hold { reason, .. } => {
          // Held, and planned again at the next read: only a new reason is said.
          if self.held.get(&key) != Some(&reason) {
            self.say(Some(&node), "ticket-held", format!("{unit} held: {reason}"));
            self.held.insert(key, reason);
          }
        }
        Decision::Place {
          evict,
          restore,
          cost_s,
          rule,
          ..
        } => {
          self.held.remove(&key);
          self.placed.insert(key);
          if evict.is_empty() {
            continue;
          }
          let reason = unload_reason(&ticket.service, &unit, rule.as_deref(), &ticket.ticket, restore);
          unloads.push((node, unit, evict, reason, cost_s, ticket.ticket.clone()));
        }
      }
    }
    // every node's unloads at once, so a group asking on several nodes has its last card free with its first;
    // one node's own, where it has more than one, in turn
    let mut by_node: BTreeMap<&str, Vec<usize>> = BTreeMap::new();
    for (at, (node, ..)) in unloads.iter().enumerate() {
      by_node.entry(node.as_str()).or_default().push(at);
    }
    let master = &*self;
    let unloads_ref = &unloads;
    let per_node = join_all(by_node.into_values().map(|ats| async move {
      let mut moved = Vec::new();
      for at in ats {
        let (node, _, evict, reason, _, _) = &unloads_ref[at];
        let names: Vec<&str> = evict.iter().map(String::as_str).collect();
        moved.push((at, master.move_units(node, UnitMove::Evicted, &names, reason).await));
      }
      moved
    }))
    .await;
    let mut moved: Vec<(usize, (bool, String))> = per_node.into_iter().flatten().collect();
    moved.sort_by_key(|(at, _)| *at);
    for ((node, unit, evict, _, cost_s, ticket), (_, (ok, status))) in unloads.into_iter().zip(moved) {
      let key = (node.clone(), ticket);
      if ok {
        self.unloads_failed.remove(&key);
        self.say(
          Some(&node),
          "units-unloaded",
          format!(
            "{} unloaded to load {unit} (cost {} s)",
            evict.join(", "),
            crate::yaml::js_number(cost_s)
          ),
        );
        continue;
      }
      // an unload that failed leaves its ticket on hold, planned again at the next read; its reason is said once
      // and again only where it changes
      self.placed.remove(&key);
      if self.unloads_failed.get(&key) != Some(&status) {
        self.say(
          Some(&node),
          "unload-failed",
          format!("no room was made to load {unit} ({status}); trying again"),
        );
        self.unloads_failed.insert(key, status);
      }
    }
  }
}

/// A ticket's plan that unloads another occupant's units held while the card's turn may not pass to it
/// (docs/placement.md, 「The engine's turn」).
fn turn_gate(turn: Option<&Turn>, service: &str, decision: Decision) -> Decision {
  match (turn, &decision) {
    (Some(turn), Decision::Place { evict, rule, .. }) if !evict.is_empty() && !turn.passes_to(service) => {
      Decision::Hold {
        reason: format!("{}'s turn is in use", turn.service),
        rule: rule.clone(),
      }
    }
    _ => decision,
  }
}

/// A group's tickets planned together (docs/placement.md, 「The engine's turn」): a ticket naming a unit of a
/// group is held until every node where a unit of that group stands has such a ticket planned now or placed
/// already, or has that unit on its card.
fn group_gate(
  rules: &Rules,
  nodes: &HashMap<String, NodeView>,
  placed: &HashSet<(String, String)>,
  asked: Vec<(String, TicketView, Decision)>,
) -> Vec<(String, TicketView, Decision)> {
  let group_of = |unit: &str| {
    rules
      .spec_of(unit)
      .and_then(|spec| spec.group.clone())
      .filter(|group| !group.is_empty())
  };
  let mut ready: HashSet<(String, String)> = HashSet::new();
  for (node, ticket, decision) in &asked {
    if let (Some(group), Decision::Place { .. }) = (ticket.unit.as_deref().and_then(group_of), decision) {
      ready.insert((group, node.clone()));
    }
  }
  for view in nodes.values() {
    let Some(card) = view.cards.first() else { continue };
    for ticket in &card.queue {
      if let Some(group) = ticket.unit.as_deref().and_then(group_of)
        && placed.contains(&(view.name.clone(), ticket.ticket.clone()))
      {
        ready.insert((group, view.name.clone()));
      }
    }
  }
  let waiting_on = |group: &str| -> Vec<String> {
    let mut waiting: Vec<String> = nodes
      .values()
      // a node whose slave was not read this round counts as it was last read, so the group never moves on part
      // of its nodes
      .filter_map(|view| {
        let card = view.cards.first()?;
        let stands: Vec<&UnitView> = card
          .units
          .iter()
          .filter(|unit| group_of(&unit.name).as_deref() == Some(group))
          .collect();
        let on_card = stands.iter().all(|unit| unit.state == UnitPlace::Resident);
        let asked = ready.contains(&(group.to_owned(), view.name.clone()));
        (!stands.is_empty() && !on_card && !asked).then(|| view.name.clone())
      })
      .collect();
    waiting.sort();
    waiting
  };
  asked
    .into_iter()
    .map(|(node, ticket, decision)| {
      let group = ticket.unit.as_deref().and_then(group_of);
      let (Some(group), Decision::Place { rule, .. }) = (group, &decision) else {
        return (node, ticket, decision);
      };
      let waiting = waiting_on(&group);
      if waiting.is_empty() {
        return (node, ticket, decision);
      }
      let held = Decision::Hold {
        reason: format!("its group {group} waits for {}", waiting.join(", ")),
        rule: rule.clone(),
      };
      (node, ticket, held)
    })
    .collect()
}

/// Whether a unit on the node still out waits on the ticket to come back: one back on the card, by the
/// master's restore or its slave's own, waits on nothing.
fn awaits(view: Option<&NodeView>, ticket: &str) -> bool {
  view.and_then(|view| view.cards.first()).is_some_and(|card| {
    card.units.iter().any(|unit| {
      unit.state != UnitPlace::Resident && unit.reason.as_deref().and_then(awaited_ticket) == Some(ticket)
    })
  })
}
