//! The MCP server: the harness tools over the master and the node arbiter, each call made through the
//! arbiter client.

use bmo_app_mcp::{About, Server};
use schemars::generate::Contract;

use crate::tools::{ArbiterTool, Clients, tools};

/// What a harness does first with the server, as the OpenAPI document's `x-harness` states it.
pub const ENTRY: &str = "A harness about to use a GPU takes a turn with arbiter_ticket_take, waits on \
  arbiter_ticket, and gives it back with arbiter_ticket_return.";

/// What the server tells a harness of itself when it starts.
const INSTRUCTIONS: &str = "Shares the GPU card of this machine with every other process that uses it, and \
  reads the cluster the arbiter's master places services on. Before putting anything on the card, take a \
  turn with arbiter_ticket_take; while its turn is not given, ask arbiter_ticket with waitMs until it is; use \
  the card only while the turn stands, let go once giveWay is true, and give the ticket back with \
  arbiter_ticket_return as soon as the card is empty again. arbiter_card shows the card's queue, claim and \
  units. arbiter_cluster shows every node, and arbiter_placement_request with arbiter_placement put a service \
  on a node or take it off. A refusal comes back as a tool error carrying the status, code and sentence.";

/// The server over the service the client reaches.
pub fn server(clients: Clients) -> Server<ArbiterTool> {
  let about = About {
    name: "bmo-arbiter",
    version: crate::VERSION,
    instructions: INSTRUCTIONS,
    input: || Contract::Serialize,
    output: || Contract::Serialize,
    missing: |name| format!("there is no tool {name}"),
  };

  Server::new(about, clients, tools())
}
