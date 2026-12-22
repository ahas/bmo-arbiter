//! What the master keeps beside the rules and reads back at its start: the occupants it stopped, and each
//! work key's card.

use std::path::{Path, PathBuf};

use super::{Master, Stop};
use crate::placement::{read_whole, write_whole};

// The master's record of the occupants it stopped to yield their card, beside the rules
// (docs/placement.md, 「Yielding by the process」).
const PROCESS_YIELDS: &str = "process-yields.json";

// The master's record of the card each work key was last granted on, beside the rules, so a restarted master
// still sends work back to the card holding its state (docs/placement.md, 「Demands」).
const WORK_CARDS: &str = "work-cards.json";

// How many work keys that record keeps, the least recently granted dropped first.
pub(super) const WORK_CARDS_KEPT: usize = 4096;

/// What the master stopped to yield a card, kept beside the rules so a master restarted meanwhile still
/// brings back what is to come back: each service and node, with why it went down and how.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct ProcessYields {
  pub stopped: Vec<StoppedOccupant>,
}

/// The card each work key was last granted on, kept beside the rules so a master restarted meanwhile still
/// prefers it, the least recently granted first.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct WorkCards {
  pub cards: Vec<WorkCard>,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkCard {
  pub work_key: String,
  pub node_name: String,
}

#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct StoppedOccupant {
  pub service_name: String,
  pub node_name: String,
  pub reason: String,
  #[serde(default)]
  pub kind: StopKind,
}

/// How an occupant that yields by its process went down (docs/placement.md, 「Yielding by the process」).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StopKind {
  /// To yield, brought back once nothing that made it yield stands.
  #[default]
  Yield,
  /// Handed over to another occupant of its tier, never brought back by that one going.
  Handover,
}

impl Master {
  /// The folder the master keeps its own files in, beside the rules file; the fault names the rules file where
  /// it stands in none.
  pub(super) fn folder(&self) -> Result<&Path, String> {
    self.rules_file.parent().ok_or_else(|| {
      format!(
        "{}: the rules file stands in no folder, so the master has nowhere to keep its files",
        self.rules_file.display()
      )
    })
  }

  fn yields_file(&self) -> Result<PathBuf, String> {
    Ok(self.folder()?.join(PROCESS_YIELDS))
  }

  /// The occupants a master before this one stopped, read back at its start so it brings them back.
  pub fn read_yields(&mut self) {
    let file = match self.yields_file() {
      Ok(file) => file,
      Err(fault) => return self.world.log(&format!("master: {fault}")),
    };
    match read_whole::<ProcessYields>(&file) {
      Ok(Some(read)) => {
        self.stopped = read
          .stopped
          .into_iter()
          .map(|one| {
            let stop = Stop {
              reason: one.reason,
              kind: one.kind,
            };
            ((one.service_name, one.node_name), stop)
          })
          .collect();
      }
      Ok(None) => {}
      Err(fault) => self.world.log(&format!("master: {fault}")),
    }
  }

  pub(super) fn save_yields(&self) {
    let kept = ProcessYields {
      stopped: self
        .stopped
        .iter()
        .map(|((service, node), stop)| StoppedOccupant {
          service_name: service.clone(),
          node_name: node.clone(),
          reason: stop.reason.clone(),
          kind: stop.kind,
        })
        .collect(),
    };
    let text = serde_json::to_string_pretty(&kept).expect("process yields serialize");
    let written = self.yields_file().and_then(|file| write_whole(&file, &text));
    if let Err(fault) = written {
      self.world.log(&format!("master: {PROCESS_YIELDS} was not written: {fault}"));
    }
  }

  fn work_cards_file(&self) -> Result<PathBuf, String> {
    Ok(self.folder()?.join(WORK_CARDS))
  }

  /// The card each work key was last granted on, as a master before this one kept it, read back at its start
  /// so work still goes back to the card holding its state.
  pub fn read_work_cards(&mut self) {
    let file = match self.work_cards_file() {
      Ok(file) => file,
      Err(fault) => return self.world.log(&format!("master: {fault}")),
    };
    match read_whole::<WorkCards>(&file) {
      Ok(Some(read)) => {
        let kept = read.cards.len().saturating_sub(WORK_CARDS_KEPT);
        for one in read.cards.into_iter().skip(kept) {
          self.work_grants += 1;
          self.work_cards.insert(one.work_key, (one.node_name, self.work_grants));
        }
      }
      Ok(None) => {}
      Err(fault) => self.world.log(&format!("master: {fault}")),
    }
  }

  pub(super) fn save_work_cards(&self) {
    let mut cards: Vec<(&String, &(String, u64))> = self.work_cards.iter().collect();
    cards.sort_by_key(|(_, (_, granted))| *granted);
    let kept = WorkCards {
      cards: cards
        .into_iter()
        .map(|(key, (node, _))| WorkCard {
          work_key: key.clone(),
          node_name: node.clone(),
        })
        .collect(),
    };
    let text = serde_json::to_string(&kept).expect("work cards serialize");
    let written = self.work_cards_file().and_then(|file| write_whole(&file, &text));
    if let Err(fault) = written {
      self.world.log(&format!("master: {WORK_CARDS} was not written: {fault}"));
    }
  }
}
