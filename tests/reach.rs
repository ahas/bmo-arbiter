//! How the master reaches a node (docs/api.md, 「The node service」, 「Node shells」): the connection out of the
//! node service's target, the node service named by its settings, and an ssh command's quoting.

use std::path::Path;

use bmo_arbiter::reach::{Connection, NodeRegistry, NodeShell, Way, connection_of};
use bmo_node_client::nodes::{LoginShell, NodeKind, Target};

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
    hub_id: None,
    hub_address: None,
    hub_token_file: None,
    agent_name: None,
  }
}

#[test]
fn a_connection_is_read_from_the_node_services_target() {
  let hub = Target {
    role: Some("voice".into()),
    hub_id: Some(1),
    hub_address: Some("http://[::1]:1".into()),
    hub_token_file: Some("~/t".into()),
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
fn the_node_service_is_named_by_its_address() {
  assert!(NodeRegistry::at("http://127.0.0.1:8790", "token").is_ok());
  assert!(NodeRegistry::at("no address", "token").unwrap_err().contains("CARD_NODE_URL"));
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

/// A stand-in node service on the loopback: it answers 200 to a bearer it admits and the refusal it is given to any
/// other, and writes down the bearer of every request.
mod stand_in {
  use std::sync::{Arc, Mutex};

  use axum::Router;
  use axum::extract::{Request, State};
  use axum::http::{StatusCode, header};
  use axum::response::{IntoResponse, Response};
  use serde_json::json;

  #[derive(Clone)]
  struct Shared {
    admitted: String,
    refusal: StatusCode,
    bearers: Arc<Mutex<Vec<Option<String>>>>,
  }

  pub struct NodeService {
    pub address: String,
    bearers: Arc<Mutex<Vec<Option<String>>>>,
  }

  impl NodeService {
    /// The bearers the requests came with, in order.
    pub fn bearers(&self) -> Vec<String> {
      self
        .bearers
        .lock()
        .unwrap()
        .iter()
        .map(|bearer| bearer.clone().unwrap_or_default())
        .collect()
    }
  }

  async fn answer(State(shared): State<Shared>, request: Request) -> Response {
    let bearer = request
      .headers()
      .get(header::AUTHORIZATION)
      .and_then(|value| value.to_str().ok())
      .and_then(|value| value.strip_prefix("Bearer "))
      .map(str::to_owned);
    let admitted = bearer.as_deref() == Some(shared.admitted.as_str());

    shared.bearers.lock().unwrap().push(bearer);
    if !admitted {
      return (shared.refusal, axum::Json(json!({ "code": "forbidden", "error": "refused" })))
        .into_response();
    }
    if request.method() == axum::http::Method::PATCH {
      return axum::Json(json!({
        "name": "node-a", "label": "node-a", "kind": "hub", "hubId": 1, "agentName": "node-a",
        "address": "node-a @ http://[::1]:1", "credential": "~/none", "ownership": "shared", "account": null,
        "monitored": true, "role": "voice", "callers": [], "state": "connected", "tone": "good", "detail": null,
        "checkedAt": null, "connectedAt": null, "up": true, "thisMachine": false
      }))
      .into_response();
    }
    axum::Json(json!({
      "nodeName": "node-a", "kind": "hub", "role": null, "host": null, "port": null, "user": null,
      "keyPath": null, "shell": null, "sshOptions": [], "sshArgs": [], "hubId": 1,
      "hubAddress": "http://[::1]:1", "hubTokenFile": "~/none", "agentName": "node-a"
    }))
    .into_response()
  }

  /// A node service that takes only `admitted` and answers `refusal` to any other bearer.
  pub async fn node_service(admitted: &str, refusal: u16) -> NodeService {
    let bearers = Arc::new(Mutex::new(Vec::new()));
    let shared = Shared {
      admitted: admitted.to_owned(),
      refusal: StatusCode::from_u16(refusal).unwrap(),
      bearers: bearers.clone(),
    };
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());

    tokio::spawn(async move {
      axum::serve(listener, Router::new().fallback(answer).with_state(shared)).await.unwrap();
    });
    NodeService { address, bearers }
  }
}

const KEY: &str = "the-master-key";
const OLD: &str = "the-old-token";

#[tokio::test]
async fn a_node_service_on_its_old_release_is_asked_again_under_the_old_token_for_a_read_and_a_write() {
  for refusal in [401, 403] {
    let service = stand_in::node_service(OLD, refusal).await;
    let registry = NodeRegistry::under_key(&service.address, KEY, Some(OLD)).unwrap();

    registry.listed_connection("node-a").await.unwrap();
    registry.set_role("node-a", Some("voice")).await.unwrap();

    assert_eq!(
      service.bearers(),
      [KEY, OLD, KEY, OLD],
      "each call: the key once, then the old token once"
    );
  }
}

#[tokio::test]
async fn a_node_service_that_takes_the_key_is_asked_once_and_never_under_the_old_token() {
  let service = stand_in::node_service(KEY, 403).await;
  let registry = NodeRegistry::under_key(&service.address, KEY, Some(OLD)).unwrap();

  registry.listed_connection("node-a").await.unwrap();

  assert_eq!(service.bearers(), [KEY]);
}

#[tokio::test]
async fn a_node_service_refusing_both_is_asked_twice_at_most_and_the_refusal_is_reported() {
  let service = stand_in::node_service("another-token", 401).await;
  let registry = NodeRegistry::under_key(&service.address, KEY, Some(OLD)).unwrap();
  let why = registry.listed_connection("node-a").await.unwrap_err();

  assert!(why.contains("401"), "{why}");
  assert_eq!(service.bearers(), [KEY, OLD]);
  assert!(!why.contains(KEY) && !why.contains(OLD), "{why}");
  assert!(!format!("{registry:?}").contains(KEY));
}

#[tokio::test]
async fn with_no_old_token_the_key_is_asked_once_and_the_refusal_is_reported() {
  let service = stand_in::node_service(OLD, 403).await;

  for old in [None, Some("")] {
    let registry = NodeRegistry::under_key(&service.address, KEY, old).unwrap();
    let why = registry.listed_connection("node-a").await.unwrap_err();

    assert!(why.contains("403"), "{why}");
  }
  assert_eq!(service.bearers(), [KEY, KEY]);
}
