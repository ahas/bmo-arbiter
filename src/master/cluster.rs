//! The picture `GET /cluster` answers.

use std::collections::BTreeMap;

use bmo_arbiter_client::cluster::{
  CardStage, CardTurn, Cluster, ClusterCard, ClusterNode, ClusterUnit, DeclaredUnit, Group, MasterInfo,
  NodeLink, Note, OccupantTier, QueuedTicket, ServiceInstance,
};

use super::{Master, millis};
use crate::picture::{CardView, NodeView, UnitDetail};
use crate::rules::Num;

impl Master {
  /// The whole picture `GET /cluster` answers.
  pub fn state(&self) -> Cluster {
    let nodes: Vec<&NodeView> = self.known.iter().filter_map(|name| self.nodes.get(name)).collect();
    let rules = self.rules.as_ref();
    let groups = rules
      .map(|rules| rules.groups.as_slice())
      .unwrap_or_default()
      .iter()
      .map(|group| {
        let chosen: Vec<&&NodeView> = nodes
          .iter()
          .filter(|node| {
            rules
              .and_then(|rules| rules.group_of(&node.facts()))
              .is_some_and(|first| std::ptr::eq(first, group))
          })
          .collect();
        let sum = |pick: fn(&CardView) -> Option<Num>| {
          chosen.iter().map(|node| node.cards.first().and_then(pick).map_or(0.0, |n| n.0)).sum()
        };
        Group {
          name: group.name.clone(),
          pool: group.pool,
          node_names: chosen.iter().map(|node| node.name.clone()).collect(),
          total_mib: sum(|card| card.total_mib),
          free_mib: sum(|card| card.free_mib),
        }
      })
      .collect();
    let kind_of = |name: &str| rules.and_then(|rules| rules.spec_of(name)).map(|spec| spec.kind.into());
    let mut tiers: Vec<OccupantTier> = self
      .rules_now()
      .tiers
      .into_iter()
      .map(|(name, tier)| OccupantTier { name, tier: tier.0 })
      .collect();
    tiers.sort_by(|a, b| a.tier.total_cmp(&b.tier).then(a.name.cmp(&b.name)));
    let board = self.board.as_ref().map(|board| board.lock().unwrap());
    let book = self.demands.as_ref().map(|demands| demands.book.lock().unwrap());
    let services = board
      .as_ref()
      .map(|board| board.services.clone())
      .unwrap_or_default()
      .into_iter()
      .map(|mut placed| {
        placed.cards_in_use =
          self.cards_used(&placed.service_name, book.as_deref(), None).into_iter().collect();
        if let Some(declaration) = self.declaration(&placed.service_name) {
          placed.instances = placed
            .node_names
            .iter()
            .filter_map(|node| {
              let instance = self.stands(declaration, node)?;
              Some(ServiceInstance {
                node_name: node.clone(),
                address: instance.address,
                key_file: instance.key_file,
                context_tokens: instance.context_tokens,
                demands: book.as_ref().map_or(0, |book| book.granted_on(&placed.service_name, node)) as u32,
              })
            })
            .collect();
        }
        placed
      })
      .collect();
    Cluster {
      master: MasterInfo {
        version: self.world.version(),
        started_at: millis(self.started_at),
        rules_file: self.rules_file.display().to_string(),
        rules_loaded_at: self.rules_loaded_at.map(millis),
        rules_error: self.rules_error.clone(),
        read_every_ms: millis(self.read_every_s),
        machines_read_at: self.machines_read_at.map(millis),
        machines_error: self.machines_error.clone(),
      },
      groups,
      nodes: nodes
        .into_iter()
        .map(|node| ClusterNode {
          name: node.name.clone(),
          role: node.role.clone(),
          desktop: node.desktop,
          version: node.version.clone(),
          rules: node.rules.as_ref().map(|rules| bmo_arbiter_client::cluster::SlaveRules {
            loaded_at: rules.loaded_at,
            error: rules.error.clone(),
          }),
          occupants: node.occupants.clone(),
          cards: node.cards.iter().map(|card| cluster_card(card, &kind_of, &self.details)).collect(),
          link: NodeLink {
            state: node.link.state,
            since_at: node.link.since.map(|at| millis(at.0)),
            read_at: node.link.read_at.map(|at| millis(at.0)),
            last_read_ms: node.link.last_read_ms.map(|ms| ms.0.round() as i64),
            error: node.link.error.clone(),
          },
        })
        .collect(),
      declared: rules
        .map(|rules| rules.units.as_slice())
        .unwrap_or_default()
        .iter()
        .map(|spec| DeclaredUnit {
          unit: spec.unit.clone(),
          service_name: spec.service.clone(),
          kind: spec.kind.into(),
          vram_mib: spec.vram_mib.map(|mib| mib.0),
        })
        .collect(),
      tiers,
      services,
      placement: board.as_ref().and_then(|board| board.request.clone()),
      demands: book.as_ref().map(|book| book.answers(millis(self.world.clock()))).unwrap_or_default(),
      events: self
        .events
        .iter()
        .map(|event| Note {
          at: millis(event.at.0),
          node_name: event.node.clone(),
          code: event.code.to_owned(),
          text: event.text.clone(),
        })
        .collect(),
    }
  }
}

/// One card as `GET /cluster` answers it: its units with the kind the rules give each and what its service
/// says it holds.
fn cluster_card(
  card: &CardView,
  kind_of: &dyn Fn(&str) -> Option<bmo_arbiter_client::cluster::UnitKind>,
  details: &BTreeMap<String, UnitDetail>,
) -> ClusterCard {
  ClusterCard {
    index: card.index,
    name: card.name.clone(),
    total_mib: card.total_mib.map(|mib| mib.0),
    used_mib: card.used_mib.map(|mib| mib.0),
    free_mib: card.free_mib.map(|mib| mib.0),
    utilization_percent: card.utilization_percent,
    units: card
      .units
      .iter()
      .map(|unit| ClusterUnit {
        name: unit.name.clone(),
        service_name: unit.service.clone(),
        part: unit.part.clone(),
        vram_mib: unit.vram_mib.0,
        state: unit.state,
        ram_mib: unit.ram_mib.0,
        since_at: unit.since_at,
        evictable: unit.evictable,
        reason: unit.reason.clone(),
        load_ms: unit.load_ms,
        unload_ms: unit.unload_ms,
        kind: kind_of(&unit.name),
        detail: details.get(&unit.name).cloned(),
      })
      .collect(),
    turn: card.turn.as_ref().map(|turn| CardTurn {
      service_name: turn.service.clone(),
      ticket_id: turn.id,
      waited_ms: turn.waited_ms,
      in_use: turn.in_use,
    }),
    queue: card
      .queue
      .iter()
      .map(|ticket| QueuedTicket {
        ticket_id: ticket.id,
        service_name: ticket.service.clone(),
        position: ticket.position,
        waited_ms: ticket.waited_ms,
        wait_ms: ticket.wait_ms,
        unit_name: ticket.unit.clone(),
        vram_mib: ticket.vram_mib.map(|mib| mib.0),
      })
      .collect(),
    claim: card.claim.clone(),
    ram: card.ram.clone(),
    stage: CardStage {
      waiting: card.stage.waiting,
      waiting_ms: card.stage.waiting_ms,
    },
    store: card.store.clone(),
    processes: card.processes.clone(),
  }
}
