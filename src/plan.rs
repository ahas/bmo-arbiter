//! The planner (docs/placement.md, 「The rules」): given the picture the slaves gave and a
//! request, where the asked unit goes, what goes to make room, whether that comes back, or why the
//! request waits. It reads nothing and touches nothing.

use std::collections::BTreeSet;

use bmo_arbiter_client::card::UnitState;

use crate::rules::{Eviction, NodeFacts, Rule, Rules, Selector, UnitKind, UnitSpec, matches, selects};

// The most units a card's search weighs at once; a card holds a few.
const SEARCHED: usize = 16;

/// Whether a unit in that state holds room on its card.
fn on_card(state: UnitState) -> bool {
  matches!(state, UnitState::Resident | UnitState::Mixed)
}

/// A unit as the master gathers it from its slave.
#[derive(Debug, Clone, PartialEq)]
pub struct PictureUnit {
  /// With its node: `model/store@node-b`.
  pub name: String,
  pub service: String,
  pub vram_mib: f64,
  pub state: UnitState,
  pub evictable: bool,
  /// What its slave last measured moving it took, where it has.
  pub load_s: Option<f64>,
  pub unload_s: Option<f64>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct PictureNode {
  pub facts: NodeFacts,
  pub free_mib: f64,
  pub total_mib: f64,
  /// The occupant whose claim on the card stands, or none.
  pub claimed_by: Option<String>,
  pub units: Vec<PictureUnit>,
}

#[derive(Debug, Clone, Default, PartialEq)]
pub struct Request {
  /// The unit asked for, without its node.
  pub unit: String,
  pub vram_mib: Option<f64>,
  /// Where it may go; the rules' `on` and the unit's `where` narrow it further.
  pub on: Option<Selector>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum Decision {
  Place {
    node: String,
    evict: Vec<String>,
    restore: bool,
    cost_s: f64,
    rule: Option<String>,
  },
  Hold {
    reason: String,
    rule: Option<String>,
  },
}

impl Rules {
  /// Unloading and loading a unit back: as its slave measured, else as the rules say; the fault names the
  /// unit and what no declaration gives it.
  fn move_of(&self, unit: &PictureUnit) -> Result<f64, String> {
    let spec = self.spec_of(&unit.name);
    let given = |measured: Option<f64>, declared: fn(&crate::rules::UnitSpec) -> f64, key: &str| {
      measured
        .or(spec.map(declared))
        .ok_or_else(|| format!("no declaration gives {} its {key}", unit.name))
    };
    let unload = given(unit.unload_s, |one| one.unload_s.0, "unload_s")?;
    let load = given(unit.load_s, |one| one.load_s.0, "load_s")?;
    Ok(unload + load)
  }

  /// What a set of units costs to move: each one's move, and for every group among them the asker's hold,
  /// since the rest of that group waits at its stage for as long as the asker keeps the room.
  fn set_cost(&self, units: &[&PictureUnit], wait_s: f64) -> Result<f64, String> {
    let groups: BTreeSet<&str> = units
      .iter()
      .filter_map(|unit| self.spec_of(&unit.name)?.group.as_deref())
      .filter(|g| !g.is_empty())
      .collect();
    let moves = units.iter().map(|unit| self.move_of(unit)).sum::<Result<f64, String>>()?;
    Ok(moves + groups.len() as f64 * wait_s)
  }

  /// The units on the card that may give way to the asked one: those the rule names, else those the default
  /// lets go; one whose move no declaration costs is left out and said in `undeclared`.
  fn candidates<'a>(
    &self,
    node: &'a PictureNode,
    rule: Option<&Rule>,
    spec: &UnitSpec,
    asked: &str,
    undeclared: &mut BTreeSet<String>,
  ) -> Vec<&'a PictureUnit> {
    let asker = spec.service.as_str();
    let asker_tier = self.tier_of(asker);
    let priority = spec.priority.0;
    let resident: Vec<&PictureUnit> =
      node.units.iter().filter(|unit| on_card(unit.state) && unit.evictable).collect();
    let named = |patterns: &[String]| -> Vec<&PictureUnit> {
      resident
        .iter()
        .copied()
        .filter(|unit| patterns.iter().any(|pattern| matches(pattern, &unit.name)))
        .collect()
    };
    let candidates: Vec<&PictureUnit> = match rule.and_then(|one| one.evict.as_ref()) {
      Some(Eviction::Node) => resident.clone(),
      Some(Eviction::List(patterns)) | Some(Eviction::Cheapest(patterns)) => named(patterns),
      // A request rule never says `below` (the rules refuse it as they are read); the default stands: a
      // resident or on-demand unit that stands on the card gives way to a request of its own class, even
      // its own service at its own priority (docs/placement.md, 「The rules」); besides those, the units of a
      // later tier, of another occupant of the asker's own tier, which the turn gate unloads only once that
      // turn gives way, and of the asker's own service at a lower priority.
      Some(Eviction::Below(_)) | None => resident
        .iter()
        .copied()
        .filter(|unit| without_node(&unit.name) != without_node(asked))
        .filter(|unit| {
          let tier = self.tier_of(&unit.service);
          if tier != asker_tier {
            return tier > asker_tier;
          }
          let spec = self.spec_of(&unit.name);
          let yields_when_wanted =
            spec.is_some_and(|one| matches!(one.kind, UnitKind::Resident | UnitKind::OnDemand));
          if unit.service != asker || yields_when_wanted {
            return true;
          }
          match spec {
            Some(one) => one.priority.0 < priority,
            None => {
              undeclared.insert(format!("no declaration gives {} its priority", unit.name));
              false
            }
          }
        })
        .collect(),
    };
    candidates
      .into_iter()
      .filter(|unit| match self.move_of(unit) {
        Ok(_) => true,
        Err(unknown) => {
          undeclared.insert(unknown);
          false
        }
      })
      .collect()
  }

  /// Where an asked unit goes and what goes to make room, by the first rule its request matches, or by
  /// tier, priority and size where none does; a hold where nothing fits.
  pub fn plan(&self, picture: &[PictureNode], request: &Request) -> Decision {
    let rule = self
      .rules
      .iter()
      .find(|one| one.when.request.as_deref().is_some_and(|asked| matches(asked, &request.unit)));
    let rule_name = rule.map(|one| one.name.clone());
    let Some(spec) = self.spec_of(&request.unit) else {
      return Decision::Hold {
        reason: format!("no declaration gives {} its priority", request.unit),
        rule: rule_name,
      };
    };
    let Some(vram) = request.vram_mib.or(spec.vram_mib.map(|n| n.0)) else {
      return Decision::Hold {
        reason: format!("neither the rules nor the request give the card memory {} needs", request.unit),
        rule: rule_name,
      };
    };
    let wait_s = spec.hold.max_wait_s.0;
    let places: Vec<&PictureNode> = picture
      .iter()
      .filter(|node| {
        node.claimed_by.is_none()
          && selects(request.on.as_ref(), &node.facts)
          && selects(spec.place.as_ref(), &node.facts)
          && selects(rule.and_then(|one| one.when.on.as_ref()), &node.facts)
          && selects(rule.and_then(|one| one.place.as_ref()), &node.facts)
      })
      .collect();

    let mut best: Option<(String, Vec<String>, f64, f64)> = None;
    let mut undeclared: BTreeSet<String> = BTreeSet::new();
    for node in &places {
      let reserve = match self.reserve_mib(&node.facts) {
        Ok(reserve) => reserve,
        Err(fault) => {
          undeclared.insert(fault);
          continue;
        }
      };
      let need = vram + reserve - node.free_mib;
      let candidates = self.candidates(node, rule, spec, &request.unit, &mut undeclared);
      let apart = spec.apart.as_slice();
      let must_go: Vec<&PictureUnit> = node
        .units
        .iter()
        .filter(|unit| on_card(unit.state) && apart.iter().any(|pattern| matches(pattern, &unit.name)))
        .collect();
      if must_go.iter().any(|unit| !unit.evictable) {
        continue;
      }
      if let Some(unknown) = must_go.iter().find_map(|unit| self.move_of(unit).err()) {
        undeclared.insert(unknown);
        continue;
      }
      let freed_first: f64 = must_go.iter().map(|unit| unit.vram_mib).sum();
      let rest: Vec<&PictureUnit> = candidates
        .into_iter()
        .filter(|unit| !must_go.iter().any(|gone| std::ptr::eq(*gone, *unit)))
        .collect();
      let found = cheapest_set(&rest, need - freed_first, |chosen| {
        let together: Vec<&PictureUnit> = must_go.iter().copied().chain(chosen.iter().copied()).collect();
        self.set_cost(&together, wait_s)
      });
      let found = match found {
        Ok(Some(found)) => found,
        Ok(None) => continue,
        Err(unknown) => {
          undeclared.insert(unknown);
          continue;
        }
      };
      let evict: Vec<&PictureUnit> = must_go.iter().copied().chain(found).collect();
      let cost_s = match self.set_cost(&evict, wait_s) {
        Ok(cost) => (cost * 100.0).round() / 100.0,
        Err(unknown) => {
          undeclared.insert(unknown);
          continue;
        }
      };
      let freed: f64 = evict.iter().map(|unit| unit.vram_mib).sum();
      // Of two that cost the same, the one that unloads less.
      let better = match &best {
        None => true,
        Some((_, _, best_cost, best_freed)) => {
          cost_s < *best_cost || (cost_s == *best_cost && freed < *best_freed)
        }
      };
      if better {
        best = Some((
          node.facts.name.clone(),
          evict.iter().map(|unit| unit.name.clone()).collect(),
          cost_s,
          freed,
        ));
      }
    }

    if let Some((node, evict, cost_s, _)) = best {
      let restore = !evict.is_empty() && rule.is_none_or(|one| one.restore);
      return Decision::Place {
        node,
        evict,
        restore,
        cost_s,
        rule: rule_name,
      };
    }
    Decision::Hold {
      reason: refusal(&places, &request.unit, vram, undeclared),
      rule: rule_name,
    }
  }
}

/// Why no node takes the asked unit, with what no declaration gives said after it.
fn refusal(places: &[&PictureNode], asked: &str, vram: f64, undeclared: BTreeSet<String>) -> String {
  let reason = if places.is_empty() {
    format!("no node may hold {} now", asked)
  } else {
    let mut stuck: Vec<String> = places
      .iter()
      .flat_map(|node| {
        node
          .units
          .iter()
          .filter(|unit| on_card(unit.state) && !unit.evictable)
          .map(|unit| unit.name.clone())
      })
      .collect();
    stuck.sort();
    stuck.dedup();
    if stuck.is_empty() {
      format!("no card can be emptied enough to hold {} ({} MiB)", asked, crate::yaml::js_number(vram))
    } else {
      format!(
        "no card can be emptied enough to hold {} ({} MiB); no owner can unload {}",
        asked,
        crate::yaml::js_number(vram),
        stuck.join(", ")
      )
    }
  };
  if undeclared.is_empty() {
    reason
  } else {
    format!("{reason}; {}", undeclared.into_iter().collect::<Vec<_>>().join("; "))
  }
}

/// A unit's name without the node it stands on: `model/store@node-b` and `model/store` name one unit.
fn without_node(name: &str) -> &str {
  name.split('@').next().unwrap_or(name)
}

/// The cheapest set of the candidates that frees at least `need` MiB, by exhaustive search over the few a
/// card holds; none where all of them together are not enough, a fault where a cost is not known. Of two
/// that cost the same, the smaller.
fn cheapest_set<'a>(
  candidates: &[&'a PictureUnit],
  need: f64,
  cost: impl Fn(&[&'a PictureUnit]) -> Result<f64, String>,
) -> Result<Option<Vec<&'a PictureUnit>>, String> {
  if need <= 0.0 {
    return Ok(Some(Vec::new()));
  }
  let count = candidates.len().min(SEARCHED);
  let mut best: Option<(Vec<&PictureUnit>, f64)> = None;
  for mask in 1u32..(1u32 << count) {
    let chosen: Vec<&PictureUnit> = candidates
      .iter()
      .take(count)
      .enumerate()
      .filter(|(at, _)| mask & (1 << at) != 0)
      .map(|(_, unit)| *unit)
      .collect();
    let freed: f64 = chosen.iter().map(|unit| unit.vram_mib).sum();
    if freed < need {
      continue;
    }
    let total = cost(&chosen)?;
    let better = match &best {
      None => true,
      Some((units, cost_s)) => total < *cost_s || (total == *cost_s && chosen.len() < units.len()),
    };
    if better {
      best = Some((chosen, total));
    }
  }
  Ok(best.map(|(units, _)| units))
}
