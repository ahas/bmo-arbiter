//! The master's `relations.toml`: it reads, it stays inside the master's own namespace and names only subjects
//! and relations the account service takes, and every route asks an object a line of it gives.

use crate::integration::common::World;

use axum::http::Method;
use bmo_arbiter::admission::{designed, need_of};
use bmo_chain::opens_to_anyone;
use serde_json::json;

const OBJECT_RELATIONS: [&str; 6] = ["owner", "editor", "viewer", "member", "admin", "act_for"];
const KIND_RELATIONS: [&str; 4] = ["viewer", "editor", "member", "act_for"];

#[test]
fn every_line_stands_inside_the_masters_namespace_with_a_subject_the_account_service_takes() {
  let lines = designed().expect("the relations read");
  assert!(!lines.is_empty());
  for line in &lines {
    // What it asks on another's object the account service judges (bmo-app-sdk's docs/attach.md).
    if !line.object.starts_with("arbiter/") {
      assert_eq!(line.subject, "service:arbiter", "{}", line.object);
      continue;
    }
    // A line opened to a slot names the slot's facet as its subject.
    if ["common/", "agency/", "receiver/", "approved:"]
      .iter()
      .any(|slot| line.subject.starts_with(slot))
    {
      continue;
    }
    assert!(line.object.starts_with("arbiter/"), "{} is outside the namespace", line.object);
    assert!(!line.why.trim().is_empty(), "{} has no why", line.object);
    assert!(OBJECT_RELATIONS.contains(&line.relation.as_str()), "{} is no relation", line.relation);
    let subject = line.subject.as_str();
    let allowed = subject.starts_with("service:")
      || subject.starts_with("arbiter/")
      || ["public:anyone", "user:*", "system:root"].contains(&subject);
    assert!(allowed, "{subject} is no subject a unit may declare");
    if line.object.ends_with(":*") {
      assert!(KIND_RELATIONS.contains(&line.relation.as_str()), "{} on a whole kind", line.relation);
    }
  }
}

#[test]
fn every_route_asks_an_object_the_lines_give_to_someone() {
  let lines = designed().unwrap();
  let routes = [
    (Method::GET, "/health"),
    (Method::GET, "/events"),
    (Method::GET, "/cluster"),
    (Method::GET, "/usage"),
    (Method::POST, "/placements"),
    (Method::GET, "/placements/7"),
    (Method::POST, "/demands"),
    (Method::GET, "/demands"),
    (Method::GET, "/demands/7"),
    (Method::DELETE, "/demands/7"),
    (Method::PUT, "/descriptions/demo"),
  ];
  for (method, path) in routes {
    let need = need_of(&method, path);
    let kind = need.object.rsplit_once(':').map(|(kind, _)| format!("{kind}:*")).unwrap();
    // A write is given by an editor line of the kind, a read by a viewer or editor one.
    let given = lines.iter().any(|line| {
      (line.object == kind || line.object == need.object)
        && (line.relation == need.relation || (need.relation == "viewer" && line.relation == "editor"))
    });
    // `descriptions` has no caller yet: the services that hand a description in call under no key today.
    let unwritten = need.object.starts_with("arbiter/description:");
    assert!(
      given || unwritten,
      "{method} {path} asks {} on {}, which no line gives",
      need.relation,
      need.object
    );
  }
}

#[test]
fn research_is_given_what_it_asks_of_its_demands() {
  let lines = designed().unwrap();
  for (method, path) in
    [(Method::POST, "/demands"), (Method::GET, "/demands/7"), (Method::DELETE, "/demands/7")]
  {
    let need = need_of(&method, path);
    let given = lines.iter().any(|line| {
      line.subject == "service:research"
        && line.object == "arbiter/demand:*"
        && (line.relation == need.relation || line.relation == "editor")
    });
    assert!(given, "{method} {path} asks {} and research holds no line for it", need.relation);
  }
}

#[test]
fn voice_is_given_what_its_install_step_asks() {
  let lines = designed().unwrap();
  let holds = |relation: &str, object: &str| {
    lines
      .iter()
      .any(|line| line.subject == "service:voice" && line.relation == relation && line.object == object)
  };
  for (relation, object) in [
    ("viewer", "arbiter/placement:*"),
    ("editor", "arbiter/placement:*"),
    ("viewer", "arbiter/cluster:*"),
  ] {
    assert!(holds(relation, object), "voice holds no {relation} line on {object}");
  }
  for (method, path) in
    [(Method::POST, "/placements"), (Method::GET, "/placements/7"), (Method::GET, "/cluster")]
  {
    let need = need_of(&method, path);
    let kind = need.object.replace(":all", ":*");
    assert!(
      holds(need.relation, &kind),
      "{method} {path} asks {} and voice holds no line for it",
      need.relation
    );
  }
}

#[test]
fn only_the_health_is_given_to_everyone() {
  let lines = designed().unwrap();
  assert!(opens_to_anyone(&lines, "viewer", need_of(&Method::GET, "/health").object));
  for path in ["/cluster", "/usage", "/events", "/placements/1", "/demands", "/descriptions/demo"] {
    let need = need_of(&Method::GET, path);
    assert!(!opens_to_anyone(&lines, need.relation, need.object), "{path} is open to everyone");
  }
}

#[tokio::test]
async fn a_call_made_for_a_screen_reaches_the_cluster_and_the_events_alone() {
  let world = World::new(json!({}), &[]).with_token("secret").start();
  let screen = |method: reqwest::Method, path: &str| {
    reqwest::Client::new()
      .request(method, format!("http://127.0.0.1:{}{path}", world.port))
      .bearer_auth("secret")
      .header("owner-role", "administrator")
      .send()
  };

  assert_eq!(screen(reqwest::Method::GET, "/cluster").await.unwrap().status(), 200);
  assert_eq!(screen(reqwest::Method::GET, "/events").await.unwrap().status(), 200);
  let picture: serde_json::Value =
    screen(reqwest::Method::GET, "/cluster").await.unwrap().json().await.unwrap();
  assert!(picture.get("demands").is_none() && picture.get("placement").is_none(), "{picture}");
  let past = reqwest::Client::new()
    .get(format!("http://127.0.0.1:{}/events", world.port))
    .bearer_auth("secret")
    .header("owner-role", "administrator")
    .header("accept", "application/json");
  let page: serde_json::Value = past.send().await.unwrap().json().await.unwrap();
  let events = page["items"].as_array().unwrap();
  assert!(!events.is_empty(), "{page}");
  for event in events {
    assert_eq!(event["kind"], "cluster.changed", "{event}");
    assert!(event["data"].get("demands").is_none(), "{event}");
  }
  for (method, path) in [
    (reqwest::Method::GET, "/usage"),
    (reqwest::Method::GET, "/demands"),
    (reqwest::Method::POST, "/placements"),
  ] {
    assert_eq!(screen(method, path).await.unwrap().status(), 403, "{path}");
  }
}
