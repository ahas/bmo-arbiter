//! The occupants that yield by their process, stopped and started as the card is wanted
//! (docs/placement.md, 「Yielding by the process」).

use super::kept::StopKind;
use super::runs::Purpose;
use super::{Master, Stop};
use crate::picture::LinkState;
use crate::placement::{Declaration, YieldBy};

impl Master {
  /// Every occupant that yields by its process stopped on a node where something of a lower tier, or a
  /// request of its own tier while no demand keeps its turn in use, wants the card, and started again once
  /// nothing does; one stopped for an occupant of its tier that yields by its process too hands the card
  /// over and is not brought back (docs/placement.md, 「Yielding by the process」). Each stop and start runs
  /// beside the rounds, none of a service on a node while one of it runs there.
  pub(super) fn yield_processes(&mut self) {
    let rules = self.rules_now();
    let Some(placements) = self.placements_said() else { return };
    let yields_by_process = |service: &str| {
      self
        .declared
        .iter()
        .any(|one| one.service == service && one.yield_by == YieldBy::Process)
    };
    let mut down: Vec<(Declaration, String, Stop)> = Vec::new();
    let mut up: Vec<(Declaration, String)> = Vec::new();
    let mut undeclared: Vec<(String, String, String)> = Vec::new();
    for declaration in self.declared.iter().filter(|one| one.yield_by == YieldBy::Process) {
      let service = declaration.service.as_str();
      let tier = rules.tier_of(service);
      for node in placements.nodes_of(service) {
        let Some(view) = self.nodes.get(node).filter(|view| view.link.state == LinkState::Connected) else {
          continue;
        };
        let Some(card) = view.cards.first() else { continue };
        let kept = self.stopped.get(&(service.to_owned(), node.clone()));
        let stopped = kept.is_some();
        // A service being brought up there for a demand is the bring's to settle.
        if self.bringing.get(node).is_some_and(|bring| bring.service == service) {
          continue;
        }
        let in_use = self.demands_on(service, node) > 0;
        let reserve = match rules.reserve_mib(&view.facts()) {
          Ok(reserve) => reserve,
          Err(fault) => {
            undeclared.push((service.to_owned(), node.clone(), fault));
            continue;
          }
        };
        let room = card.free_mib.map_or(0.0, |free| free.0) - reserve;
        // How it goes down for another occupant that wants the card: a hand-over to one of its own tier that
        // yields by its process as well, a yield to be brought back from to any other. One of its own tier
        // makes it go down only while no demand keeps its turn in use.
        let stop_for = |other: &str| -> Option<StopKind> {
          let theirs = rules.tier_of(other);
          if theirs < tier {
            Some(StopKind::Yield)
          } else if theirs == tier && !in_use {
            Some(if yields_by_process(other) { StopKind::Handover } else { StopKind::Yield })
          } else {
            None
          }
        };
        // what makes it go down: a claim of a lower tier, a turn of a lower or the same tier in use, and a
        // request of either waiting that the card's free memory does not hold; kept down while any stands.
        // A background ticket gives way to whatever wants the card, so nothing goes down for one.
        // A rest is not a use: the process it was stopped for comes back and waits for the lock, which a
        // rest gives up as `docs/node-arbiter.md`, 「Resting」 says.
        let mut why: Option<Stop> = card
          .claim
          .as_ref()
          .filter(|claim| rules.tier_of(&claim.claimant_name) < tier)
          .map(|claim| Stop {
            reason: format!("{} claims the card", claim.claimant_name),
            kind: StopKind::Yield,
          });
        if why.is_none()
          && let Some(turn) = card.turn.as_ref().filter(|turn| turn.service != service && !turn.background)
          && turn.in_use == Some(true)
          && let Some(kind) = stop_for(&turn.service)
        {
          why = Some(Stop {
            reason: format!("{}'s turn holds the card", turn.service),
            kind,
          });
        }
        if why.is_none() {
          why = card
            .queue
            .iter()
            .filter(|ticket| ticket.service != service && !ticket.rest && !ticket.background)
            // a ticket the slave holds behind a demand of this service waits for it, never the other way
            .filter(|ticket| !ticket.waits_for.iter().any(|one| one == service))
            // free memory gives no turn to a ticket behind a service the slave says stands on the card
            .filter(|ticket| {
              stopped || card.standing.as_deref() == Some(service) || ticket.vram_mib.is_none_or(|need| need.0 > room)
            })
            .filter(|ticket| self.ceiling_holds(&ticket.service, node).is_none())
            .find_map(|ticket| {
              stop_for(&ticket.service).map(|kind| Stop {
                reason: format!("{} asks for the card", ticket.service),
                kind,
              })
            });
        }
        match (why, kept.map(|stop| stop.kind)) {
          (Some(why), None) => down.push((declaration.clone(), node.clone(), why)),
          (None, Some(StopKind::Yield)) => up.push((declaration.clone(), node.clone())),
          _ => {}
        }
      }
    }
    self.yields_failed.retain(|key, _| {
      key.2 != "reserve" || undeclared.iter().any(|(service, node, _)| *service == key.0 && *node == key.1)
    });
    for (service, node, why) in undeclared {
      let key = (service, node.clone(), "reserve");
      if self.yields_failed.get(&key) != Some(&why) {
        self.say(Some(&node), "reserve-undeclared", format!("{} is left as it stands: {why}", key.0));
        self.yields_failed.insert(key, why);
      }
    }
    // a stop kept for a service no longer declared to yield by its process, or no longer placed there, is
    // started all the same where it was a yield, and forgotten where it was a hand-over
    let mut forgotten = Vec::new();
    for ((service, node), stop) in &self.stopped {
      let yields = self
        .declared
        .iter()
        .find(|one| &one.service == service && one.yield_by == YieldBy::Process);
      if let Some(declaration) = yields
        && !placements.nodes_of(service).contains(node)
      {
        match stop.kind {
          StopKind::Yield => up.push((declaration.clone(), node.clone())),
          StopKind::Handover => forgotten.push((service.clone(), node.clone())),
        }
      }
    }
    if !forgotten.is_empty() {
      for key in forgotten {
        self.stopped.remove(&key);
      }
      self.save_yields();
    }
    for (declaration, node, why) in down {
      if self.moving(&declaration.service, &node) {
        continue;
      }
      let placed = placements.nodes_of(&declaration.service).to_vec();
      self.touched.insert((declaration.service.clone(), node.clone()));
      self.run(&declaration, &node, placed, Purpose::Down(why));
    }
    for (declaration, node) in up {
      if self.moving(&declaration.service, &node) {
        continue;
      }
      let placed = placements.nodes_of(&declaration.service).to_vec();
      self.touched.insert((declaration.service.clone(), node.clone()));
      self.run(&declaration, &node, placed, Purpose::Back);
    }
  }
}
