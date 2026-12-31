//! The hosted tool that reads the card master for a supervisor (docs/api.md, 「Usage」): its manifest, the key and
//! token it asks under, and its answer when the master is up or down.

use crate::integration::account::Account;
use crate::integration::common::{World, connected, slave};

use std::path::Path;

use bmo_arbiter_client::usage::Usage;
use gpu_tool::{ENTRY, Handed, answer_with, lines, master_in, usage_at};
use serde_json::{Value, json};

fn manifest() -> toml::Table {
  let text = std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("tools/gpu/tool.toml"))
    .expect("the manifest reads");
  text.parse().expect("the manifest is TOML")
}

fn asking() -> Handed {
  Handed {
    entry: ENTRY.to_owned(),
    arguments: json!({}),
  }
}

#[test]
fn the_manifest_declares_the_entry_the_executable_answers() {
  let manifest = manifest();
  let entries = manifest["entry"].as_array().expect("one entry");

  assert_eq!(entries.len(), 1);
  assert_eq!(
    (
      entries[0]["namespace"].as_str(),
      entries[0]["name"].as_str(),
      entries[0]["hints"]["read_only"].as_bool()
    ),
    (Some("bmo"), Some("gpu"), Some(true))
  );
  assert_eq!(
    format!("{}/{}", entries[0]["namespace"].as_str().unwrap(), entries[0]["name"].as_str().unwrap()),
    ENTRY
  );
}

#[tokio::test]
async fn the_tool_answers_the_masters_cards_when_it_is_up() {
  let holding = json!({ "id": 7, "serviceName": "model", "turn": true, "inUse": true, "resting": false,
    "giveWay": false, "giveWayFor": null, "position": null, "waitMs": null, "claimantName": null, "waitedMs": 0,
    "need": null, "ref": null, "rest": false, "keep": null });
  let world = World::new(
    json!({ "a": "model" }),
    &[("a", slave(json!({ "free": 500.0, "utilizationPercent": 42, "queue": [holding] })))],
  )
  .start();
  world.state_where("node a read", |state| connected(state, "a")).await;

  let usage = usage_at(&world.base(), None, None).await.expect("the master answers");
  assert_eq!(usage.nodes[0].cards[0].utilization_percent, Some(42));

  let answer = answer_with(&world.base(), None, None, &asking()).await;
  assert!(!answer.is_error, "{}", answer.text());
  assert!(answer.text().contains("42% used"), "{}", answer.text());
  assert!(answer.text().contains("turn model"), "{}", answer.text());
  assert_eq!(answer.structured.as_ref().unwrap()["nodes"][0]["cards"][0]["utilizationPercent"], 42);
}

#[tokio::test]
async fn the_tool_says_the_master_does_not_answer_when_it_is_down() {
  let mut world = World::new(json!({ "a": "model" }), &[("a", slave(json!({})))]).start();
  world.stop_master();

  let answer = answer_with(&world.base(), None, None, &asking()).await;

  assert!(answer.is_error, "{}", answer.text());
  assert!(answer.structured.is_none(), "{answer:?}");
  assert!(answer.text().contains("does not answer"), "{}", answer.text());
}

// A master holding a token and naming the account service, which knows one key, agency's.
async fn keyed() -> (Account, crate::integration::common::World) {
  let account = Account::stand(&[("key-agency", "agency")]).await;
  let world = World::new(json!({ "a": "model" }), &[("a", slave(json!({})))])
    .with_token("secret")
    .with_account(&account, "key-arbiter")
    .start();
  account.declaration().await;
  (account, world)
}

fn keys_checked(account: &Account) -> Vec<Value> {
  account.checks().into_iter().map(|check| check["key"].clone()).collect()
}

#[tokio::test]
async fn the_tool_asks_under_agencys_key_and_makes_no_second_call_where_it_is_taken() {
  let (account, world) = keyed().await;

  usage_at(&world.base(), Some("key-agency".to_owned()), Some("stale".to_owned()))
    .await
    .expect("the key is taken");

  assert_eq!(keys_checked(&account), [json!("key-agency")]);
}

#[tokio::test]
async fn the_tool_asks_once_more_under_the_token_where_the_key_is_refused() {
  let (account, world) = keyed().await;

  usage_at(&world.base(), Some("key-unknown".to_owned()), Some("secret".to_owned()))
    .await
    .expect("the token is taken");
  assert_eq!(keys_checked(&account), [json!("key-unknown")]);

  let refused = usage_at(&world.base(), Some("key-unknown".to_owned()), Some("stale".to_owned()))
    .await
    .unwrap_err();

  assert!(refused.contains("403"), "{refused}");
  assert_eq!(keys_checked(&account), [json!("key-unknown"), json!("key-unknown"), json!("stale")]);
}

#[tokio::test]
async fn a_refused_key_stays_refused_where_there_is_no_token_to_ask_under() {
  let account = Account::stand(&[("key-agency", "agency")]).await;
  let world = World::new(json!({ "a": "model" }), &[("a", slave(json!({})))])
    .with_account(&account, "key-arbiter")
    .start();
  account.declaration().await;

  usage_at(&world.base(), None, None)
    .await
    .expect("a master with no password takes a bare call");

  let refused = usage_at(&world.base(), Some("key-unknown".to_owned()), None).await.unwrap_err();

  assert!(refused.contains("403"), "{refused}");
}

#[test]
fn the_tool_says_why_the_machine_list_is_not_read_and_how_old_the_nodes_are() {
  let mut usage = Usage {
    at: 100_000,
    machines_read_at: Some(40_000),
    machines_error: Some("agency/machines did not answer".into()),
    nodes: Vec::new(),
  };

  assert_eq!(
    lines(&usage)[1],
    "The machine list is not read, and the machines are those of the list read 60 s ago: agency/machines did not answer"
  );

  usage.machines_read_at = None;
  assert!(lines(&usage)[1].contains("has not been read since the master started"));
}

#[test]
fn a_settings_file_without_the_masters_address_names_it() {
  let dir = tempfile::tempdir().unwrap();
  let file = dir.path().join("env");

  let missing = master_in(&file).unwrap_err();
  assert!(missing.contains(&file.display().to_string()), "{missing}");

  std::fs::write(&file, "CARD_MASTER_TOKEN=secret\n").unwrap();
  let fault = master_in(&file).unwrap_err();
  assert!(fault.contains("CARD_MASTER_URL is not set") && fault.contains("env"), "{fault}");

  std::fs::write(&file, "CARD_MASTER_URL=http://127.0.0.1:7440\n").unwrap();
  assert_eq!(master_in(&file), Ok(("http://127.0.0.1:7440".to_owned(), None)));
  std::fs::write(&file, "CARD_MASTER_URL=http://127.0.0.1:7441\nCARD_MASTER_TOKEN=secret\n").unwrap();
  assert_eq!(master_in(&file), Ok(("http://127.0.0.1:7441".to_owned(), Some("secret".to_owned()))));
}
