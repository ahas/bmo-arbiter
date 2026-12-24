//! What the service tells the account service it offers (bmo-app-sdk's `docs/attach.md`), stated as it serves.

use std::collections::BTreeMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::time::Duration;

use bmo_app_attach::{Account, Fill, Offer, Section, SectionDefault};

/// The attachment, whole.
pub fn offer() -> Offer {
  Offer {
    name: BTreeMap::from([("en".to_owned(), "Cards".to_owned())]),
    icon: "i-material-symbols-memory-outline".to_owned(),
    links: Vec::new(),
    fills: vec![Fill {
      slot: "agency/cards".to_owned(),
      settings: Default::default(),
    }],
    // The console asks this section of whoever opens the card board.
    section: Some(Section {
      id: "monitor".to_owned(),
      default: SectionDefault::None,
      writes: false,
      open: Vec::new(),
    }),
    removal: None,
    words: BTreeMap::new(),
  }
}

/// States the attachment of a service listening at `listening`, asking again after `pause` while the account
/// service does not answer.
pub async fn announce(
  address: &str,
  token: &str,
  key: &str,
  mut listening: SocketAddr,
  pause: Duration,
) -> Result<(), String> {
  if listening.ip().is_unspecified() {
    listening.set_ip(Ipv4Addr::LOCALHOST.into());
  }

  Account::new(address, token, key)
    .announce_when_answered(&format!("http://{listening}"), &offer(), pause)
    .await
    .map_err(|why| why.to_string())
}
