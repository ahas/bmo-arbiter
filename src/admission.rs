//! Who may call the master's routes (docs/api.md, 「Who may call」): the master's own token where one is set, and
//! the key of a unit, whose relation the account service answers. Where the master's own lines give a route to
//! everyone, or where no token is set and a call presents no credential, it is admitted with no one asked.

use std::collections::HashSet;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use axum::http::{HeaderMap, Method, header};
use bmo_app_attach::Slots;
use bmo_chain::{Chain, Designed, identity_key, opens_to_anyone, read_designed};

use crate::attach;

/// The namespace of the master's objects and of its key.
pub const NAMESPACE: &str = "arbiter";

/// The relations the master's design holds, compiled in.
const RELATIONS: &str = include_str!("../relations.toml");

/// The account service's address, and the file its token stands in.
pub const ACCOUNT_URL: &str = "CARD_ACCOUNT_URL";
pub const ACCOUNT_TOKEN_FILE: &str = "CARD_ACCOUNT_TOKEN_FILE";

// How long one call to the account service waits, and how long a declaration waits before it asks again.
const ASK_WAIT: Duration = Duration::from_secs(10);
const DECLARE_PAUSE: Duration = Duration::from_secs(5);

/// The relations of the master's `relations.toml`.
pub fn designed() -> Result<Vec<Designed>, String> {
  read_designed(RELATIONS)
}

/// The account service the master declares to and asks, or none where none is named.
#[derive(Clone)]
pub struct Account {
  chain: Chain,
  address: String,
  token: String,
}

impl Account {
  pub fn new(address: &str, token: &str) -> Self {
    let chain = Chain::new(address, token, NAMESPACE, ASK_WAIT).with_road(bmo_app_transport::apply);
    Self {
      chain,
      address: address.to_owned(),
      token: token.to_owned(),
    }
  }

  /// The same account service, each call naming the master under its key of `data_root`, where one stands there.
  pub fn keyed_from(self, data_root: &Path) -> Self {
    Self {
      chain: self.chain.keyed(identity_key(data_root, NAMESPACE).ok()),
      ..self
    }
  }

  /// The account service `CARD_ACCOUNT_URL` names, asked with the token the file `CARD_ACCOUNT_TOKEN_FILE`
  /// holds; none where no address is named, and an error where one is and its token cannot be read.
  pub fn from_env() -> Result<Option<Self>, String> {
    let address = std::env::var(ACCOUNT_URL).unwrap_or_default();
    if address.trim().is_empty() {
      return Ok(None);
    }
    let file = std::env::var(ACCOUNT_TOKEN_FILE).unwrap_or_default();
    if file.trim().is_empty() {
      return Err(format!("{ACCOUNT_URL} is set and {ACCOUNT_TOKEN_FILE} names no token file"));
    }
    let token = std::fs::read_to_string(file.trim())
      .map_err(|fault| format!("the account service's token {} is not read: {fault}", file.trim()))?;
    if token.trim().is_empty() {
      return Err(format!("the account service's token {} is empty", file.trim()));
    }
    Ok(Some(Self::new(address.trim(), token.trim())))
  }

  /// The reads of who fills a slot, under the master's key of `data_root`.
  pub fn slots(&self, data_root: &Path) -> Result<Slots, String> {
    let key = identity_key(data_root, NAMESPACE)?;
    Ok(Slots::new(bmo_app_attach::Account::new(&self.address, &self.token, &key)))
  }

  /// The attachment of a master answering on `port` of this machine, stated in the background; a failure is said
  /// once.
  pub fn attach_in_background(&self, data_root: &Path, port: u16) {
    let account = self.clone();
    let key = identity_key(data_root, NAMESPACE);
    tokio::spawn(async move {
      let listening = SocketAddr::from((Ipv4Addr::LOCALHOST, port));
      let stated = match key {
        Ok(key) => attach::announce(&account.address, &account.token, &key, listening, DECLARE_PAUSE).await,
        Err(fault) => Err(fault),
      };
      if let Err(fault) = stated {
        eprintln!("bmo-arbiter: the attachment was not stated: {fault}");
      }
    });
  }

  /// The master's declaration made in the background: its key read from the data root, the relations sent
  /// as soon as the account service answers, and a refusal said once, after which it is not asked again.
  /// The master's start waits for none of it.
  pub fn declare_in_background(&self, data_root: PathBuf) {
    let chain = self.chain.clone();
    tokio::spawn(async move {
      let relations = match designed() {
        Ok(relations) => relations,
        Err(fault) => return eprintln!("bmo-arbiter: {fault}; no relation is declared"),
      };
      let key = match identity_key(&data_root, NAMESPACE) {
        Ok(key) => key,
        Err(fault) => return eprintln!("bmo-arbiter: {fault}; no relation is declared"),
      };
      match chain.declare_when_answered(&key, &relations, DECLARE_PAUSE).await {
        Ok(()) => println!("bmo-arbiter: {} relations declared to the account service", relations.len()),
        Err(fault) => eprintln!("bmo-arbiter: the relations were not declared: {fault}"),
      }
    });
  }
}

/// What a route asks of the caller: a relation on an object of the master's namespace.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Need {
  pub relation: &'static str,
  pub object: &'static str,
}

/// What a route needs: a read the `viewer` relation and any other method `editor`, on the object of the
/// kind the path names. A path no route answers asks as a read of the cluster does.
pub fn need_of(method: &Method, path: &str) -> Need {
  let relation = if method == Method::GET || method == Method::HEAD { "viewer" } else { "editor" };
  let object = match path.trim_start_matches('/').split('/').next().unwrap_or_default() {
    "health" => "arbiter/health:root",
    "placements" => "arbiter/placement:all",
    "demands" => "arbiter/demand:all",
    "descriptions" => "arbiter/description:all",
    _ => "arbiter/cluster:all",
  };
  Need { relation, object }
}

/// What the console holds to be answered the console face.
pub const CONSOLE: Need = Need {
  relation: "editor",
  object: "arbiter/console:root",
};

/// The header a console says the signed-in login's role in, on every call it relays for a screen.
const OWNER_ROLE: &str = "owner-role";

/// Whether a console makes this call for a signed-in login, under its key or the master's token alike.
pub fn from_screen(headers: &HeaderMap) -> bool {
  headers.contains_key(OWNER_ROLE)
}

/// Whether the screen calls this route. The board only reads, so a call from it reaches these reads alone.
pub fn screen_route(method: &Method, path: &str) -> bool {
  (method == Method::GET || method == Method::HEAD) && matches!(path, "/cluster" | "/events" | "/machines")
}

/// Why a call is not admitted.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Denial {
  /// No credential, or one the master's own token or no account service can account for: 401.
  Unauthorized,
  /// A key the account service does not know, or one that does not hold the relation: 403.
  Forbidden,
  /// The account service did not answer, so nothing is allowed: 503.
  Unchecked(String),
}

// The bare calls already said: the relation, the object and the caller's program.
type BareCallers = HashSet<(&'static str, &'static str, String)>;

/// Who may call: the master's token where one is set, an account service where one is named, and the master's
/// own lines.
#[derive(Clone)]
pub struct Admission {
  token: Option<Arc<str>>,
  account: Option<Account>,
  designed: Arc<Vec<Designed>>,
  bare: Arc<Mutex<BareCallers>>,
}

impl Admission {
  pub fn new(token: Option<&str>, account: Option<Account>, designed: Vec<Designed>) -> Self {
    Self {
      token: token.map(Arc::from),
      account,
      designed: Arc::new(designed),
      bare: Arc::default(),
    }
  }

  /// Whether the call is admitted. A master with no token takes a call that presents no credential, as it does
  /// where it stands on its loopback alone, and names it in the log; with no account service either, it takes
  /// every call.
  pub async fn admit(&self, headers: &HeaderMap, need: Need) -> Result<(), Denial> {
    if opens_to_anyone(&self.designed, need.relation, need.object) {
      return Ok(());
    }
    if self.token.is_none() && self.account.is_none() {
      return Ok(());
    }
    let Some(presented) = headers.get(header::AUTHORIZATION) else {
      if self.token.is_some() {
        return Err(Denial::Unauthorized);
      }
      self.note_bare(headers, need);
      return Ok(());
    };
    let given = presented
      .to_str()
      .ok()
      .and_then(|value| value.strip_prefix("Bearer "))
      .ok_or(Denial::Unauthorized)?;
    if self.token.as_deref() == Some(given) {
      return Ok(());
    }
    let Some(account) = &self.account else {
      return Err(Denial::Unauthorized);
    };
    match account.chain.check_caller(given, need.relation, need.object, None).await {
      Ok(verdict) if verdict.holds => Ok(()),
      Ok(_) => Err(Denial::Forbidden),
      Err(fault) => Err(Denial::Unchecked(fault)),
    }
  }

  /// Whether the account service answers that the unit owning `key` holds what `need` asks.
  pub async fn admit_key(&self, key: &str, need: Need) -> bool {
    let Some(account) = &self.account else {
      return false;
    };
    let verdict = account.chain.check_caller(key, need.relation, need.object, None).await;
    verdict.is_ok_and(|verdict| verdict.holds)
  }

  // Said once for each relation and caller's program, so a polling caller does not fill the log.
  fn note_bare(&self, headers: &HeaderMap, need: Need) {
    let program = headers
      .get(header::USER_AGENT)
      .and_then(|value| value.to_str().ok())
      .unwrap_or_default();
    let said = (need.relation, need.object, program.to_owned());
    if self.bare.lock().unwrap_or_else(PoisonError::into_inner).insert(said) {
      eprintln!(
        "bmo-arbiter: a call with no credential was admitted as {} on {} (user agent {program:?})",
        need.relation, need.object
      );
    }
  }
}
