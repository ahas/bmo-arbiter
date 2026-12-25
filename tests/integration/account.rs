//! A stand-in for the account service: the keys it knows and the units they belong to, the relations a unit
//! declares to it, and its answer to who may do what, which it reads off those relations as the real one does.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::HeaderMap;
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde_json::{Value, json};
use tokio::sync::watch;

/// What a unit declared and the key it declared under.
#[derive(Clone, Debug, PartialEq)]
pub struct Declaration {
  pub key: String,
  pub bearer: String,
  pub lines: Vec<Value>,
}

struct Standing {
  keys: HashMap<String, String>,
  declared: watch::Sender<Option<Declaration>>,
  checks: Mutex<Vec<Value>>,
  // Where the machine list stands, once a world names it.
  machines: Mutex<Option<String>>,
}

pub struct Account {
  pub address: String,
  standing: Arc<Standing>,
}

fn rank(relation: &str) -> u8 {
  match relation {
    "owner" | "admin" => 3,
    "editor" => 2,
    "viewer" => 1,
    _ => 0,
  }
}

async fn declare(
  State(standing): State<Arc<Standing>>,
  headers: HeaderMap,
  Json(body): Json<Value>,
) -> Json<Value> {
  let text =
    |name: &str| headers.get(name).and_then(|value| value.to_str().ok()).unwrap_or_default().to_owned();
  standing.declared.send_replace(Some(Declaration {
    key: text("caller-key"),
    bearer: text("authorization"),
    lines: body["relations"].as_array().cloned().unwrap_or_default(),
  }));
  Json(json!({}))
}

async fn check(
  State(standing): State<Arc<Standing>>,
  headers: HeaderMap,
  Json(body): Json<Value>,
) -> Json<Value> {
  let mut noted = body.clone();
  noted["askedUnder"] = json!(headers.get("caller-key").and_then(|value| value.to_str().ok()));
  standing.checks.lock().unwrap().push(noted);
  let text = |name: &str| body[name].as_str().unwrap_or_default().to_owned();
  let Some(caller) = standing.keys.get(&text("key")) else {
    return Json(json!({ "caller": null, "holds": false }));
  };
  let (relation, object) = (text("relation"), text("object"));
  let kind = object.rsplit_once(':').map(|(kind, _)| format!("{kind}:*")).unwrap_or_default();
  let declared = standing.declared.borrow().clone();
  let holds = declared.is_some_and(|declared| {
    declared.lines.iter().any(|line| {
      line["subject"] == format!("service:{caller}")
        && rank(line["relation"].as_str().unwrap_or_default()) >= rank(&relation)
        && (line["object"] == object || line["object"] == kind)
    })
  });
  Json(json!({ "caller": caller, "holds": holds }))
}

/// The list of attachments with one service filling `agency/machines` at `address`, or none.
pub fn machines_attached(address: Option<&str>) -> Value {
  let filler = address.map(|address| {
    json!({ "service": "stand-machines", "address": address, "name": {}, "icon": "",
      "fills": [{ "slot": "agency/machines" }] })
  });
  json!({ "attachments": filler.into_iter().collect::<Vec<_>>() })
}

async fn attachments(State(standing): State<Arc<Standing>>) -> Json<Value> {
  Json(machines_attached(standing.machines.lock().unwrap().as_deref()))
}

impl Account {
  /// Names where the machine list stands.
  pub fn lists_machines_at(&self, address: &str) {
    *self.standing.machines.lock().unwrap() = Some(address.to_owned());
  }

  /// The stand-in answering on a free loopback port, knowing each key as the unit it is given with.
  pub async fn stand(keys: &[(&str, &str)]) -> Account {
    let standing = Arc::new(Standing {
      keys: keys.iter().map(|(key, unit)| ((*key).to_owned(), (*unit).to_owned())).collect(),
      declared: watch::channel(None).0,
      checks: Mutex::default(),
      machines: Mutex::default(),
    });
    let router = Router::new()
      .route("/relations/designed", put(declare))
      .route("/callers/check", post(check))
      .route("/attachments", get(attachments))
      .with_state(standing.clone());
    // Served on a thread of its own: a test waits for the master to start without yielding, while the master
    // reads this list before it answers.
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    std::thread::spawn(move || {
      let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
      runtime.block_on(async move {
        axum::serve(tokio::net::TcpListener::from_std(listener).unwrap(), router).await
      })
    });
    Account { address, standing }
  }

  /// What the master declared, once it has.
  pub async fn declaration(&self) -> Declaration {
    let mut told = self.standing.declared.subscribe();
    let declared = told.wait_for(Option::is_some).await.unwrap();
    declared.clone().unwrap()
  }

  /// Every question the master asked of who a key belongs to, in order.
  pub fn checks(&self) -> Vec<Value> {
    self.standing.checks.lock().unwrap().clone()
  }
}
