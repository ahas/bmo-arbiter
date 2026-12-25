//! Who may call the master: its relations declared to the account service as it starts, a key admitted by the
//! relation its unit holds, the master's own token still taken, and no call let through where the account
//! service cannot be asked.

use crate::integration::account::Account;
use crate::integration::common::{World, slave};

use reqwest::Method;
use serde_json::{Value, json};

fn world() -> World {
  World::new(json!({ "a": "model" }), &[("a", slave(json!({})))])
}

#[tokio::test]
async fn the_master_declares_its_relations_under_its_key_as_it_starts() {
  let account = Account::stand(&[]).await;
  let _world = world().with_account(&account, "key-arbiter").start();
  let declared = account.declaration().await;
  assert_eq!(declared.key, "key-arbiter");
  assert_eq!(declared.bearer, "Bearer account-token");
  let own: Vec<Value> = bmo_arbiter::admission::designed()
    .unwrap()
    .into_iter()
    .map(|line| json!({ "subject": line.subject, "relation": line.relation, "object": line.object, "why": line.why }))
    .collect();
  assert_eq!(declared.lines, own);
}

#[tokio::test]
async fn a_key_is_admitted_by_the_relation_its_unit_declared_and_refused_without_it() {
  let account = Account::stand(&[
    ("key-web", "web"),
    ("key-other", "other"),
    ("key-agency", "agency"),
    ("key-arbiter", "arbiter"),
  ])
  .await;
  let world = world().with_account(&account, "key-arbiter").start();
  account.declaration().await;

  let (status, _) = world.asked(Method::GET, "/cluster", Some("key-web"), None).await;
  assert_eq!(status, 200, "a unit holding viewer on the cluster reads it");
  let (status, said) = world.asked(Method::GET, "/cluster", Some("key-unknown"), None).await;
  assert_eq!((status, said["code"].as_str()), (403, Some("forbidden")), "a key no unit owns");
  let (status, said) = world.asked(Method::GET, "/cluster", Some("key-other"), None).await;
  assert_eq!(
    (status, said["code"].as_str()),
    (403, Some("forbidden")),
    "a unit holding no relation to the cluster"
  );
  let ask = r#"{"kind":"place","serviceName":"demo","nodeName":"a"}"#;
  let (status, said) = world.asked(Method::POST, "/placements", Some("key-web"), Some(ask)).await;
  assert_eq!((status, said["code"].as_str()), (403, Some("forbidden")), "a viewer writes nothing");
  let (status, said) = world
    .asked(Method::POST, "/demands", Some("key-agency"), Some(r#"{"serviceName":"absent"}"#))
    .await;
  assert_eq!(
    (status, said["code"].as_str()),
    (422, Some("no-place")),
    "an editor of demands is let in"
  );

  let (status, _) = world.asked(Method::GET, "/cluster", None, None).await;
  assert_eq!(status, 200, "a master with no token takes a call with no credential");
  let (status, said) = world.asked(Method::GET, "/health", None, None).await;
  assert_eq!(
    (status, said["ready"].as_bool()),
    (200, Some(true)),
    "the health the master's own line opens"
  );

  assert!(
    account.checks().iter().all(|check| check["askedUnder"] == "key-arbiter"),
    "every check names the unit asking under its key"
  );

  let asked_of: Vec<(Value, Value, Value)> = account
    .checks()
    .into_iter()
    .map(|check| (check["key"].clone(), check["relation"].clone(), check["object"].clone()))
    .collect();
  assert_eq!(
    asked_of,
    [
      (json!("key-web"), json!("viewer"), json!("arbiter/cluster:all")),
      (json!("key-unknown"), json!("viewer"), json!("arbiter/cluster:all")),
      (json!("key-other"), json!("viewer"), json!("arbiter/cluster:all")),
      (json!("key-web"), json!("editor"), json!("arbiter/placement:all")),
      (json!("key-agency"), json!("editor"), json!("arbiter/demand:all")),
    ]
  );
}

#[tokio::test]
async fn the_masters_own_token_is_taken_without_asking_the_account_service_and_no_credential_is_refused() {
  let account = Account::stand(&[]).await;
  let world = world().with_token("secret").with_account(&account, "key-arbiter").start();
  let (status, _) = world.asked(Method::GET, "/cluster", Some("secret"), None).await;
  assert_eq!(status, 200);
  assert_eq!(account.checks(), Vec::<Value>::new());
  let (status, said) = world.asked(Method::GET, "/cluster", None, None).await;
  assert_eq!((status, said["code"].as_str()), (401, Some("unauthorized")));
}

#[tokio::test]
async fn no_key_is_let_through_where_the_account_service_does_not_answer() {
  let world = world()
    .with_token("secret")
    .with_account_at("http://127.0.0.1:1", "key-arbiter")
    .start();
  let (status, said) = world.asked(Method::GET, "/cluster", Some("key-web"), None).await;
  assert_eq!((status, said["code"].as_str()), (503, Some("not-ready")));
  let (status, said) = world.asked(Method::GET, "/cluster", None, None).await;
  assert_eq!((status, said["code"].as_str()), (401, Some("unauthorized")));
}
