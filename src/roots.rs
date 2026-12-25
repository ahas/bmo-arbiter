//! The declaration roots (docs/api.md, 「Declarations」): the directories `CARD_DECLARATIONS` names, and one for
//! each service that names its own under `agency/card-declarations`, of which its own declaration alone is read.

use std::path::{Path, PathBuf};
use std::sync::{PoisonError, RwLock};
use std::time::Duration;

use bmo_app_attach::Slots;

use crate::placement::{DECLARATIONS, Declaration, root_declarations, unique_declarations};

/// The slot a service names its own card declarations under.
pub const SLOT: &str = "agency/card-declarations";

#[derive(Debug, Clone, PartialEq)]
struct Stated {
  service: String,
  root: PathBuf,
}

pub struct DeclarationRoots {
  named: Vec<PathBuf>,
  // None where no account service is named: nothing then fills the slot.
  slots: Option<Slots>,
  // As the list last read stated them.
  stated: RwLock<Vec<Stated>>,
}

impl DeclarationRoots {
  pub fn new(named: Vec<PathBuf>, slots: Option<Slots>) -> Self {
    DeclarationRoots {
      named,
      slots: slots.map(|slots| slots.reusing(Duration::ZERO)),
      stated: RwLock::default(),
    }
  }

  /// The slot read again; a list that could not be read is said and leaves what was last stated.
  pub async fn refresh(&self) {
    let Some(slots) = &self.slots else { return };
    match slots.all(SLOT).await {
      Ok(filling) => {
        let stated = filling
          .into_iter()
          .filter_map(|one| {
            let fill = one.fills.iter().find(|fill| fill.slot == SLOT)?;
            let root = PathBuf::from(fill.settings.get("root")?.as_str()?);
            root.is_absolute().then_some(Stated {
              service: one.service,
              root,
            })
          })
          .collect();
        *self.stated.write().unwrap_or_else(PoisonError::into_inner) = stated;
      }
      Err(why) => eprintln!("bmo-arbiter: who fills {SLOT} could not be read: {why}"),
    }
  }

  fn stated(&self) -> Vec<Stated> {
    self.stated.read().unwrap_or_else(PoisonError::into_inner).clone()
  }

  /// Every declaration of the roots. A stated root that does not read leaves out its own service alone, and one
  /// `CARD_DECLARATIONS` names too is read once, as named.
  pub fn declarations(&self) -> Result<Vec<Declaration>, String> {
    let mut read = Vec::new();
    for root in &self.named {
      read.extend(root_declarations(root)?);
    }
    let named: Vec<PathBuf> = self.named.iter().filter_map(|root| root.canonicalize().ok()).collect();
    for one in self.stated() {
      if one.root.canonicalize().is_ok_and(|root| !named.contains(&root)) {
        read.extend(own_declarations(&one));
      }
    }
    unique_declarations(read)
  }

  /// Takes out of the settings file's `CARD_DECLARATIONS` each root a service now states for itself, and
  /// answers those taken out.
  pub fn retire(&self, settings: &Path) -> Result<Vec<PathBuf>, String> {
    let covered: Vec<PathBuf> = self
      .stated()
      .iter()
      .filter(|one| !own_declarations(one).is_empty())
      .filter_map(|one| one.root.canonicalize().ok())
      .collect();
    let file = settings.canonicalize().map_err(|fault| format!("{}: {fault}", settings.display()))?;
    let fault = |fault: std::io::Error| format!("{}: {fault}", file.display());
    let text = std::fs::read_to_string(&file).map_err(fault)?;
    let prefix = format!("{DECLARATIONS}=");
    let mut taken = Vec::new();
    let mut kept = String::new();
    for line in text.split_inclusive('\n') {
      let Some(value) = line.strip_prefix(&prefix) else {
        kept.push_str(line);
        continue;
      };
      let (gone, stay): (Vec<PathBuf>, Vec<PathBuf>) = std::env::split_paths(value.trim_end_matches('\n'))
        .partition(|root| root.canonicalize().is_ok_and(|root| covered.contains(&root)));
      if gone.is_empty() {
        kept.push_str(line);
        continue;
      }
      taken.extend(gone);
      if !stay.is_empty() {
        let joined = std::env::join_paths(stay).map_err(|fault| fault.to_string())?;
        kept.push_str(&format!("{prefix}{}\n", joined.to_string_lossy()));
      }
    }
    if taken.is_empty() {
      return Ok(taken);
    }
    let writing = file.with_extension("writing");
    std::fs::copy(&file, &writing).map_err(fault)?;
    std::fs::write(&writing, kept).map_err(fault)?;
    std::fs::rename(&writing, &file).map_err(fault)?;
    Ok(taken)
  }
}

fn own_declarations(one: &Stated) -> Vec<Declaration> {
  match root_declarations(&one.root) {
    Ok(read) => read.into_iter().filter(|declaration| declaration.service == one.service).collect(),
    Err(why) => {
      eprintln!("bmo-arbiter: {}'s card declaration is not read: {why}", one.service);
      Vec::new()
    }
  }
}
