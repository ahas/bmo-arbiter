//! A call for every route of either program (docs/api.md, 「What the master serves」 and 「What the node
//! arbiter serves」), each sending the route's body and reading its answer as the route's type, and the
//! master's event stream read as events. One client reaches one program, at the base address it is given.

use std::fmt;

use futures_util::{Stream, StreamExt};
use reqwest::header::ACCEPT;
use reqwest::{Method, RequestBuilder, Response, StatusCode, Url};
use serde::Serialize;
use serde::de::DeserializeOwned;
use sse_stream::SseStream;

use crate::card::{
  Card, CardPlaces, CardUnit, CardUnitChanges, CardUnitPage, Ticket, TicketAsk, TicketChanges, TicketQuery,
};
use crate::cluster::Cluster;
use crate::demands::{Demand, DemandAsk, DemandPage, DemandQuery};
use crate::descriptions::Description;
use crate::error::WireError;
use crate::events::{Event, EventPage, EventsQuery, Health};
use crate::placements::{Placement, PlacementAsk};
use crate::usage::Usage;

/// Why a call did not come back with its route's answer.
#[derive(Debug)]
pub enum CallError {
  /// The program answered in the error shape.
  Answered { status: u16, error: WireError },
  /// The program answered something that is neither the route's answer nor the error shape.
  Unreadable { status: u16, body: String },
  /// The request did not reach the program, or its answer did not arrive whole.
  Transport(reqwest::Error),
}

impl CallError {
  /// A status other than success, with the body it came with: the error shape, or what was said instead.
  fn not_answered(status: u16, body: String) -> Self {
    match serde_json::from_str::<WireError>(&body) {
      Ok(error) => Self::Answered { status, error },
      Err(_) => Self::Unreadable { status, body },
    }
  }

  /// The error the program answered, where it answered one.
  pub fn wire(&self) -> Option<&WireError> {
    match self {
      Self::Answered { error, .. } => Some(error),
      _ => None,
    }
  }
}

impl fmt::Display for CallError {
  fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      Self::Answered { status, error } => write!(out, "the arbiter answered {status}: {error}"),
      Self::Unreadable { status, body } => write!(out, "the arbiter answered {status} unreadably: {body}"),
      Self::Transport(why) => write!(out, "the arbiter could not be asked: {why}"),
    }
  }
}

impl std::error::Error for CallError {}

impl From<reqwest::Error> for CallError {
  fn from(why: reqwest::Error) -> Self {
    Self::Transport(why)
  }
}

pub type CallResult<T> = Result<T, CallError>;

/// One program of the arbiter at one base address, asked with a token where it is given one.
#[derive(Clone)]
pub struct ArbiterClient {
  base: Url,
  token: Option<String>,
  // Presented once more where the program refuses `token`, a unit's key.
  old_token: Option<String>,
  http: reqwest::Client,
}

impl ArbiterClient {
  /// A client of the program at `base`, an absolute HTTP address, with a client of its own. The
  /// road is the base's (bmo-app-sdk's `docs/transport.md`): the program's socket where one answers
  /// beside the port of `base` on this machine, the address itself everywhere else.
  pub fn new(base: &str, token: Option<String>) -> Result<Self, String> {
    let http = bmo_app_transport::apply(reqwest::Client::builder(), base)
      .build()
      .map_err(|why| format!("no client can be made: {why}"))?;

    Self::with_http(base, token, http)
  }

  /// A client of the program at `base` asked under `key`, a unit's own, and once more under `old_token` where
  /// the program refuses the key 401 or 403; with no key it is asked under `old_token` alone.
  pub fn under_key(base: &str, key: Option<String>, old_token: Option<String>) -> Result<Self, String> {
    let Some(key) = key.filter(|key| !key.is_empty()) else {
      return Self::new(base, old_token);
    };
    let mut client = Self::new(base, Some(key))?;

    client.old_token = old_token.filter(|token| !token.is_empty());
    Ok(client)
  }

  /// A client of the program at `base` over the HTTP client given, which sets how it connects.
  pub fn with_http(base: &str, token: Option<String>, http: reqwest::Client) -> Result<Self, String> {
    let base = Url::parse(base).map_err(|why| format!("{base} is not an address: {why}"))?;

    if base.cannot_be_a_base() {
      return Err(format!("{base} cannot carry a path"));
    }

    Ok(Self {
      base,
      token: token.filter(|token| !token.is_empty()),
      old_token: None,
      http,
    })
  }

  /// The address of a path, its segments given apart so each is escaped as one.
  fn url(&self, segments: &[&str]) -> Url {
    let mut url = self.base.clone();

    if let Ok(mut path) = url.path_segments_mut() {
      path.pop_if_empty().extend(segments);
    }

    url
  }

  fn request(&self, method: Method, segments: &[&str]) -> RequestBuilder {
    self.http.request(method, self.url(segments))
  }

  /// The request sent under the client's credential, and once more under the old token where that is refused.
  async fn sent(&self, request: RequestBuilder) -> Result<Response, reqwest::Error> {
    let again = self
      .old_token
      .as_ref()
      .and_then(|old| request.try_clone().map(|request| request.bearer_auth(old)));
    let request = match &self.token {
      Some(token) => request.bearer_auth(token),
      None => request,
    };
    let answer = request.send().await?;
    let refused = matches!(answer.status(), StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN);

    match again {
      Some(again) if refused => again.send().await,
      _ => Ok(answer),
    }
  }

  async fn answer<T: DeserializeOwned>(&self, request: RequestBuilder) -> CallResult<T> {
    let answer = self.sent(request).await?;
    let status = answer.status();
    let body = answer.text().await?;

    if status.is_success() {
      return serde_json::from_str(&body).map_err(|_| CallError::Unreadable {
        status: status.as_u16(),
        body,
      });
    }

    Err(CallError::not_answered(status.as_u16(), body))
  }

  async fn get<T: DeserializeOwned>(&self, segments: &[&str]) -> CallResult<T> {
    self.answer(self.request(Method::GET, segments)).await
  }

  async fn send<T: DeserializeOwned>(
    &self,
    method: Method,
    segments: &[&str],
    body: &impl Serialize,
  ) -> CallResult<T> {
    self.answer(self.request(method, segments).json(body)).await
  }

  /// A request answered with no body, as a removal is.
  async fn remove(&self, segments: &[&str]) -> CallResult<()> {
    let answer = self.sent(self.request(Method::DELETE, segments)).await?;
    let status = answer.status();

    if status.is_success() {
      return Ok(());
    }

    Err(CallError::not_answered(status.as_u16(), answer.text().await?))
  }

  /// `GET /health`, of either program.
  pub async fn health(&self) -> CallResult<Health> {
    self.get(&["health"]).await
  }

  /// `GET /cluster`, of the master.
  pub async fn cluster(&self) -> CallResult<Cluster> {
    self.get(&["cluster"]).await
  }

  /// `GET /usage`, of the master: what every card was doing at its last reading.
  pub async fn usage(&self) -> CallResult<Usage> {
    self.get(&["usage"]).await
  }

  /// `POST /placements`, of the master.
  pub async fn create_placement(&self, ask: &PlacementAsk) -> CallResult<Placement> {
    self.send(Method::POST, &["placements"], ask).await
  }

  /// `GET /placements/{placementId}`, of the master.
  pub async fn placement(&self, placement_id: i64) -> CallResult<Placement> {
    self.get(&["placements", &placement_id.to_string()]).await
  }

  /// `POST /demands`, of the master: the demand with every card it asks granted, or waiting for any.
  pub async fn create_demand(&self, ask: &DemandAsk) -> CallResult<Demand> {
    self.send(Method::POST, &["demands"], ask).await
  }

  /// `GET /demands`, of the master.
  pub async fn demands(&self) -> CallResult<DemandPage> {
    self.get(&["demands"]).await
  }

  /// `GET /demands/{demandId}`, of the master.
  pub async fn demand(&self, demand_id: i64, query: &DemandQuery) -> CallResult<Demand> {
    self
      .answer(self.request(Method::GET, &["demands", &demand_id.to_string()]).query(query))
      .await
  }

  /// `DELETE /demands/{demandId}`, of the master: the demand given back.
  pub async fn delete_demand(&self, demand_id: i64) -> CallResult<()> {
    self.remove(&["demands", &demand_id.to_string()]).await
  }

  /// `PUT /descriptions/{serviceName}`, of the master.
  pub async fn put_description(
    &self,
    service_name: &str,
    description: &Description,
  ) -> CallResult<Description> {
    self.send(Method::PUT, &["descriptions", service_name], description).await
  }

  /// `GET /events` of the master, asked as a page, for a caller that polls.
  pub async fn event_page(&self, query: &EventsQuery) -> CallResult<EventPage> {
    let request = self.request(Method::GET, &["events"]).query(query).header(ACCEPT, "application/json");

    self.answer(request).await
  }

  /// `GET /events` of the master as the stream of server-sent events, from the event `query.after` names or
  /// from now.
  pub async fn events(
    &self,
    query: &EventsQuery,
  ) -> CallResult<impl Stream<Item = CallResult<Event>> + use<>> {
    let answer = self.sent(self.request(Method::GET, &["events"]).query(query)).await?;
    let status = answer.status();

    if !status.is_success() {
      return Err(CallError::not_answered(status.as_u16(), answer.text().await?));
    }

    let events = SseStream::from_bytes_stream(answer.bytes_stream()).filter_map(|event| async move {
      let event = match event {
        Ok(event) => event,
        Err(why) => {
          return Some(Err(CallError::Unreadable {
            status: 200,
            body: why.to_string(),
          }));
        }
      };
      // A comment line carries no data.
      let data = event.data?;

      Some(serde_json::from_str::<Event>(&data).map_err(|_| CallError::Unreadable {
        status: 200,
        body: data,
      }))
    });

    Ok(events)
  }

  /// `GET /card`, of the node arbiter.
  pub async fn card(&self) -> CallResult<Card> {
    self.get(&["card"]).await
  }

  /// `PUT /card/places`, of the node arbiter: every place of the master's demands replaced, as kept.
  pub async fn put_card_places(&self, places: &CardPlaces) -> CallResult<CardPlaces> {
    self.send(Method::PUT, &["card", "places"], places).await
  }

  /// `POST /tickets`, of the node arbiter: the ticket with its turn given, or with its place in line.
  pub async fn create_ticket(&self, ask: &TicketAsk) -> CallResult<Ticket> {
    self.send(Method::POST, &["tickets"], ask).await
  }

  /// `GET /tickets/{ticketId}`, of the node arbiter.
  pub async fn ticket(&self, ticket_id: i64, query: &TicketQuery) -> CallResult<Ticket> {
    self
      .answer(self.request(Method::GET, &["tickets", &ticket_id.to_string()]).query(query))
      .await
  }

  /// `PATCH /tickets/{ticketId}`, of the node arbiter.
  pub async fn change_ticket(&self, ticket_id: i64, changes: &TicketChanges) -> CallResult<Ticket> {
    self.send(Method::PATCH, &["tickets", &ticket_id.to_string()], changes).await
  }

  /// `DELETE /tickets/{ticketId}`, of the node arbiter.
  pub async fn delete_ticket(&self, ticket_id: i64) -> CallResult<()> {
    self.remove(&["tickets", &ticket_id.to_string()]).await
  }

  /// `GET /card-units`, of the node arbiter.
  pub async fn card_units(&self) -> CallResult<CardUnitPage> {
    self.get(&["card-units"]).await
  }

  /// `PATCH /card-units/{unitName}`, of the node arbiter.
  pub async fn change_card_unit(&self, unit_name: &str, changes: &CardUnitChanges) -> CallResult<CardUnit> {
    self.send(Method::PATCH, &["card-units", unit_name], changes).await
  }
}
