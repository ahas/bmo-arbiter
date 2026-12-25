//! The declaration roots: those `CARD_DECLARATIONS` names and those services state for themselves, and the named
//! ones a statement makes needless taken out of the settings file.

use std::path::Path;

use axum::{Json, Router, routing::get};
use bmo_app_attach::{Account, Slots};
use bmo_arbiter::roots::DeclarationRoots;
use serde_json::json;

fn declare(root: &Path, service: &str) {
  std::fs::create_dir_all(root).unwrap();
  let text = format!(
    "service = \"{service}\"\ncard_mib = 1\npriority = 40\nspread = \"many\"\nalone = false\n"
  );
  std::fs::write(root.join(format!("{service}.card.toml")), text).unwrap();
}

// An account service whose list has `service` stating `root` for its declarations.
async fn stating(service: &str, root: &Path) -> Slots {
  let list = json!({ "attachments": [{ "service": service, "address": "http://127.0.0.1:9", "name": {},
    "icon": "", "fills": [{ "slot": "agency/card-declarations", "settings": { "root": root } }] }] });
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let address = format!("http://{}", listener.local_addr().unwrap());
  let router = Router::new().route("/attachments", get(move || async move { Json(list) }));
  tokio::spawn(async move { axum::serve(listener, router).await });
  Slots::new(Account::new(&address, "token", "key"))
}

fn services(roots: &DeclarationRoots) -> Vec<String> {
  roots.declarations().unwrap().into_iter().map(|one| one.service).collect()
}

#[tokio::test]
async fn a_service_states_its_own_declaration_and_no_other() {
  let folder = tempfile::tempdir().unwrap();
  let own = folder.path().join("speaker");
  declare(&own, "speaker");
  declare(&own, "other");
  let roots = DeclarationRoots::new(Vec::new(), Some(stating("speaker", &own).await));

  assert!(services(&roots).is_empty());
  roots.refresh().await;

  assert_eq!(services(&roots), ["speaker"]);
}

#[tokio::test]
async fn a_root_named_and_stated_is_read_once_and_leaves_the_settings_file() {
  let folder = tempfile::tempdir().unwrap();
  let (own, kept) = (folder.path().join("speaker"), folder.path().join("painter"));
  declare(&own, "speaker");
  declare(&kept, "painter");
  let link = folder.path().join("deploy");
  std::os::unix::fs::symlink(&own, &link).unwrap();
  let roots = DeclarationRoots::new(vec![link.clone(), kept.clone()], Some(stating("speaker", &own).await));
  roots.refresh().await;
  assert_eq!(services(&roots), ["painter", "speaker"]);

  let settings = folder.path().join("env");
  let line = format!("CARD_DECLARATIONS={}:{}\n", link.display(), kept.display());
  std::fs::write(&settings, format!("BMO_DATA_DIR=/data\n{line}")).unwrap();

  assert_eq!(roots.retire(&settings).unwrap(), [link]);
  let written = std::fs::read_to_string(&settings).unwrap();
  assert_eq!(written, format!("BMO_DATA_DIR=/data\nCARD_DECLARATIONS={}\n", kept.display()));
  assert!(roots.retire(&settings).unwrap().is_empty());
}

#[tokio::test]
async fn a_list_never_read_leaves_the_named_roots_and_the_settings_file() {
  let folder = tempfile::tempdir().unwrap();
  let own = folder.path().join("speaker");
  declare(&own, "speaker");
  let slots = Slots::new(Account::new("http://127.0.0.1:1", "token", "key"));
  let roots = DeclarationRoots::new(vec![own.clone()], Some(slots));
  let settings = folder.path().join("env");
  let line = format!("CARD_DECLARATIONS={}\n", own.display());
  std::fs::write(&settings, &line).unwrap();
  roots.refresh().await;

  assert_eq!(services(&roots), ["speaker"]);
  assert!(roots.retire(&settings).unwrap().is_empty());
  assert_eq!(std::fs::read_to_string(&settings).unwrap(), line);
}
