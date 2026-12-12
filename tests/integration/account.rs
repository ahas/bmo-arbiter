//! A stand-in for the account service: the keys it knows and the units they belong to, the relations a unit
//! declares to it, and its answer to who may do what, which it reads off those relations as the real one does.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::HeaderMap;
use axum::routing::{post, put};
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

impl Account {
  /// The stand-in answering on a free loopback port, knowing each key as the unit it is given with.
  pub async fn stand(keys: &[(&str, &str)]) -> Account {
    let standing = Arc::new(Standing {
      keys: keys.iter().map(|(key, unit)| ((*key).to_owned(), (*unit).to_owned())).collect(),
      declared: watch::channel(None).0,
      checks: Mutex::default(),
    });
    let router = Router::new()
      .route("/relations/designed", put(declare))
      .route("/callers/check", post(check))
      .with_state(standing.clone());
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    tokio::spawn(async move { axum::serve(listener, router).await });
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
