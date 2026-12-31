//! How the master reaches a node (docs/api.md, 「The machines」, 「Node shells」): the connection out of the
//! list's target, the list asked of whoever fills its slot, and an ssh command's quoting.

use std::path::Path;

use std::sync::{Arc, Mutex};

use axum::Router;
use axum::extract::{Request, State};
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use bmo_app_attach::{Account, Slots};
use bmo_arbiter::reach::{
  Connection, LoginShell, NodeKind, NodeRegistry, NodeShell, Target, Way, connection_of,
};
use serde_json::json;

use crate::integration::account::{Account as StandAccount, machines_attached};
use crate::integration::common::World;

fn target(kind: NodeKind) -> Target {
  Target {
    node_name: "node-a".into(),
    kind,
    role: None,
    host: None,
    port: None,
    user: None,
    key_path: None,
    shell: None,
    ssh_options: Vec::new(),
    ssh_args: Vec::new(),
    agent_name: None,
  }
}

#[test]
fn a_connection_is_read_from_the_node_services_target() {
  let hub = Target {
    role: Some("voice".into()),
    agent_name: Some("node-a".into()),
    ..target(NodeKind::Hub)
  };
  assert_eq!(
    connection_of(&hub),
    Ok(Connection {
      way: Way::Hub {
        agent: "node-a".into()
      },
      role: Some("voice".into())
    })
  );
  let ssh = Target {
    host: Some("h".into()),
    port: Some(22),
    user: Some("u".into()),
    shell: Some(LoginShell::Powershell),
    ssh_options: vec!["BatchMode=yes".into()],
    ssh_args: vec!["-o".into(), "BatchMode=yes".into(), "-p".into(), "22".into(), "u@h".into()],
    role: Some(String::new()),
    ..target(NodeKind::Ssh)
  };
  let read = connection_of(&ssh).unwrap();
  assert_eq!(
    read.way,
    Way::Ssh {
      host: "h".into(),
      port: 22,
      user: "u".into(),
      key_path: None,
      ssh_args: ssh.ssh_args.clone(),
      ssh_options: ssh.ssh_options.clone(),
      powershell: true
    }
  );
  assert_eq!(read.role, None);
  assert!(connection_of(&target(NodeKind::Hub)).unwrap_err().contains("agentName"));
  assert!(connection_of(&target(NodeKind::Ssh)).unwrap_err().contains("host"));
}

#[test]
fn an_ssh_command_runs_in_bash_with_its_quotes_kept_over_the_targets_login() {
  let shell = NodeShell {
    connection: Connection {
      way: Way::Ssh {
        host: "h".into(),
        port: 2222,
        user: "u".into(),
        key_path: Some("/k".into()),
        ssh_args: ["-o", "BatchMode=yes", "-i", "/k", "-p", "2222", "u@h"].map(String::from).to_vec(),
        ssh_options: vec!["BatchMode=yes".into()],
        powershell: false,
      },
      role: None,
    },
  };
  let argv = shell.exec_argv("echo 'a b'").unwrap();
  assert_eq!(argv[..8], ["ssh", "-o", "BatchMode=yes", "-i", "/k", "-p", "2222", "u@h"]);
  assert_eq!(argv.last().unwrap(), "bash -c 'echo '\\''a b'\\'''");
  let upload = shell.upload_argv(Path::new("/l"), "/r").unwrap();
  assert_eq!(upload, ["scp", "-q", "-o", "BatchMode=yes", "-i", "/k", "-P", "2222", "/l", "u@h:/r"]);
}

const KEY: &str = "the-master-key";

/// One stand-in answering both the list of attachments, the machine list's address being its own where it is
/// filled, and the machine list, which refuses every bearer but the master's key.
#[derive(Clone)]
struct Stand {
  address: String,
  filled: bool,
  asked: Arc<Mutex<Vec<String>>>,
}

async fn answer(State(stand): State<Stand>, request: Request) -> Response {
  let path = request.uri().path().to_owned();
  if path == "/attachments" {
    return axum::Json(machines_attached(stand.filled.then_some(stand.address.as_str()))).into_response();
  }
  let bearer = request.headers().get(header::AUTHORIZATION).and_then(|value| value.to_str().ok());
  let admitted = bearer == Some(&format!("Bearer {KEY}"));
  stand.asked.lock().unwrap().push(format!("{} {path}", request.method()));
  if !admitted {
    return (StatusCode::FORBIDDEN, axum::Json(json!({ "error": "refused" }))).into_response();
  }
  // The list's first page names one node and says there are more; the page after it is refused.
  if path == "/nodes" {
    if request.uri().query().is_some() {
      return (StatusCode::BAD_GATEWAY, axum::Json(json!({ "error": "restarting" }))).into_response();
    }
    return axum::Json(json!({ "items": [{ "name": "node-a" }], "more": true })).into_response();
  }
  axum::Json(json!({
    "nodeName": "node-a", "kind": "hub", "role": null, "host": null, "port": null, "user": null,
    "keyPath": null, "shell": null, "agentName": "node-a"
  }))
  .into_response()
}

// The machine list of a stand-in that fills the slot or not, asked under `key`.
async fn registry(filled: bool, key: &str) -> (NodeRegistry, Stand, tempfile::TempDir) {
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let stand = Stand {
    address: format!("http://{}", listener.local_addr().unwrap()),
    filled,
    asked: Arc::default(),
  };
  let router = Router::new().fallback(answer).with_state(stand.clone());
  tokio::spawn(async move { axum::serve(listener, router).await });
  let data = tempfile::tempdir().unwrap();
  std::fs::create_dir_all(data.path().join("env/identity")).unwrap();
  std::fs::write(data.path().join("env/identity/arbiter.token"), format!("{key}\n")).unwrap();
  let slots = Slots::new(Account::new(&stand.address, "account-token", key));
  (NodeRegistry::on(Some(slots), data.path()), stand, data)
}

#[tokio::test]
async fn an_empty_slot_is_vacant_and_nothing_is_called() {
  let (registry, stand, _data) = registry(false, KEY).await;

  assert!(registry.vacant().await);
  assert_eq!(registry.listed_nodes().await, Ok(Vec::new()));
  assert!(registry.listed_connection("node-a").await.unwrap_err().contains("agency/machines"));
  assert!(stand.asked.lock().unwrap().is_empty());
}

#[tokio::test]
async fn the_list_is_asked_under_the_masters_key_and_its_refusal_is_reported() {
  let (taken, stand, _data) = registry(true, KEY).await;
  taken.listed_connection("node-a").await.unwrap();
  assert!(!taken.vacant().await);
  assert_eq!(*stand.asked.lock().unwrap(), ["GET /nodes/node-a/target"]);

  let (refused, _stand, _data) = registry(true, "another-key").await;
  let why = refused.listed_connection("node-a").await.unwrap_err();
  assert!(why.contains("403") && !why.contains("another-key"), "{why}");
}

#[tokio::test]
async fn a_list_that_does_not_read_whole_is_an_error_and_no_shorter_list() {
  let (refused, _stand, _data) = registry(true, "another-key").await;
  assert!(refused.listed_nodes().await.unwrap_err().contains("403"));

  let (cut, stand, _data) = registry(true, KEY).await;
  assert!(cut.listed_nodes().await.unwrap_err().contains("502"));
  assert_eq!(*stand.asked.lock().unwrap(), ["GET /nodes", "GET /nodes"]);
}

#[tokio::test]
async fn a_list_never_read_does_not_say_the_slot_is_empty() {
  let data = tempfile::tempdir().unwrap();
  let slots = Slots::new(Account::new("http://127.0.0.1:1", "account-token", KEY));

  let registry = NodeRegistry::on(Some(slots), data.path());

  assert!(!registry.vacant().await);
  assert!(registry.listed_nodes().await.is_err());
}

#[tokio::test]
async fn with_the_slot_empty_the_master_starts_and_a_demand_is_refused_at_once() {
  let account = StandAccount::stand(&[]).await;
  let world = World::new(json!({ "a": "model" }), &[]).with_account_at(&account.address, KEY).start();

  let ask = r#"{"serviceName":"demo","waitMs":60000}"#;
  let (status, said) = world.asked(reqwest::Method::POST, "/demands", None, Some(ask)).await;

  assert_eq!((status, said["code"].as_str()), (422, Some("no-place")), "{said}");
  assert!(said["error"].as_str().unwrap().contains("no machine"), "{said}");
}
