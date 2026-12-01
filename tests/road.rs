//! The road a call on another unit takes, and the road a unit is answered on: the unit's socket
//! where one answers beside its port on this machine, its address everywhere else
//! (`docs/api.md`, bmo-app-sdk's `docs/transport.md`).

use axum::Router;
use axum::routing::get;
use bmo_arbiter_client::ArbiterClient;
use serde_json::Value;

/// A program answering the roads' health route, saying which road answered it.
fn road(said: &'static str) -> Router {
  Router::new().route(
    "/health",
    get(move || async move {
      axum::Json(serde_json::json!({ "ready": true, "reason": said, "version": "road" }))
    }),
  )
}

/// What the base's own client for this address is answered with.
async fn base_client_says(base: &str) -> String {
  let client = bmo_app_transport::client(base).expect("a client for one address always builds");
  let answered = client.get(format!("{base}/health")).send().await.expect("the unit answered");
  let answered: Value = answered.json().await.expect("the answer is JSON");

  answered["reason"].as_str().expect("the answer named its road").to_owned()
}

/// What the published client of the arbiter on this address is answered with.
async fn arbiter_client_says(base: &str) -> String {
  let client = ArbiterClient::new(base, Some("road-token".to_owned())).expect("the address reads");
  let health = client.health().await.expect("the arbiter answered");

  health.reason.expect("the answer named its road")
}

#[tokio::test]
async fn a_call_to_a_unit_with_a_socket_beside_its_port_is_answered_on_that_socket() {
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let base = format!("http://{}", listener.local_addr().unwrap());
  let sockets = bmo_app_transport::beside(&listener);
  let held = sockets.into_iter().next().expect("the socket beside the port");
  // The road is answered by the listener, the path kept by its standing: the test serves on the
  // one and clears the other when its own assertions have run.
  let (on_socket, standing) = held.into_parts();
  let over_address = tokio::spawn(async move { axum::serve(listener, road("address")).await });
  let over_socket = tokio::spawn(async move { axum::serve(on_socket, road("socket")).await });

  assert_eq!(
    base_client_says(&base).await,
    "socket",
    "the base's client reached the unit by its socket"
  );
  assert_eq!(
    arbiter_client_says(&base).await,
    "socket",
    "the published client reached the arbiter by its socket"
  );

  over_address.abort();
  over_socket.abort();
  drop(standing);
}

#[tokio::test]
async fn a_call_to_a_unit_with_no_socket_beside_its_port_is_answered_on_its_address() {
  let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
  let base = format!("http://{}", listener.local_addr().unwrap());
  if let Some(standing) = bmo_app_transport::path_for(&base) {
    let _ = std::fs::remove_file(standing);
  }
  let over_address = tokio::spawn(async move { axum::serve(listener, road("address")).await });

  assert_eq!(base_client_says(&base).await, "address", "with no socket the address carries the call");
  assert_eq!(
    arbiter_client_says(&base).await,
    "address",
    "with no socket the address carries the published client"
  );

  over_address.abort();
}
