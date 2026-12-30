---
name: bmo-arbiter
description: How the bmo-arbiter MCP tools take a turn on a GPU card and give it back, read the card's queue and units, and read or change the cluster's nodes and placements, with the arguments each takes.
---

# bmo-arbiter

On a machine whose GPU card several services share, a node arbiter keeps one lock on the card and a queue
of tickets for it: whoever is to put anything on the card asks for a turn first, waits its place in line,
uses the card while the turn lasts and gives the ticket back once the card is empty again. A master, one
for the cluster, pictures every node's card and places services on nodes. The `bmo-arbiter` MCP server
reaches both, one tool for each route, so a harness can take its turn on a card with nothing else running.

## Taking a turn on the card

1. `arbiter_ticket_take` with `{ "body": { "serviceName": "<your service>", "waitMs": 20000 } }`. The
   service name must have a place among the node's occupants; `arbiter_card` lists them in `occupants`.
   Add `waitedMs` where the work has already waited, `givesWayMs` where you can let go of the card in the
   middle of your work and how long that takes, and `need` (`gpus`, `vramMiB`, `unitName`) to show what
   you will use.
2. The answer is the ticket. `turn: true` means the card is yours now. Otherwise `position` and `waitMs` say
   your place in line and how long the wait is counted at: ask `arbiter_ticket` with
   `{ "ticketId": <id>, "waitMs": 20000 }` again and again, each answer held open until your turn comes or
   the time passes. A ticket is kept, however long you stay silent, until you give it back. Leave `pid` out
   of a ticket you take by this tool: it has to outlive the call, so always give it back yourself.
   A ticket with `blockedBy` will never have its turn: give it back (「Measuring and testing」).
3. Use the card only while your turn lasts. Where you asked with `givesWayMs`, keep asking
   `arbiter_ticket` with `waitMs` while you hold the card: once `giveWay` is true, let go at your next safe
   point; `giveWayFor` names who asked.
4. Before your next piece of work, `arbiter_ticket` with `nextWaitedMs`, how long it has waited: `keep`
   true means carry on with the card, false means let go and ask for a new ticket.
5. Once everything of yours is off the card, `arbiter_ticket_return` with `{ "ticketId": <id> }`. The next
   in line has the card at once.

A process that puts something on the card also takes the card lock the node names (`~/.gpu.lock` unless
the node says otherwise) once its turn is given, and names its service in `BMO_CARD_SERVICE`; the
arbiter's `docs/node-arbiter.md` states the whole contract.

## Measuring and testing

Work nobody waits for, a measurement or a test, is always asked first as background work, under a name the
node's card lists in `occupants`. It goes behind every request and gives the card up to one. Cut it into short
pieces that can each be run again, and run each on the node as
`python3 ~/bmo-card/turn.py --service <name> --background -- <command>`.

- Exit code `4`: the piece was ended to give the card up. Run the same command again.
- Exit code `5`: a service stands on the card, so this turn can never come. The command was not started, and
  standard error holds the command that gets the card: run it as it is. Where it prints none, run the piece on
  another node.

By the tools, add `background: true` and `givesWayMs` to `arbiter_ticket_take`, and let go as soon as
`giveWay` is true. Where the ticket has `blockedBy`, give it back and ask again without `background`, under a
name in its `askAs`; where `askAs` is empty, use another node.

A turn asked that way takes the standing service down for real. Keep each piece to a few minutes, work one
node at a time, and check that the service answers again once you are done.

## Reading the card and the cluster

- `arbiter_card`: the card's occupants, ranks and tiers, the current claim, who holds the lock, every ticket in
  line, how long each service typically holds the card, its units and where each one is (`resident` on the
  card, `ram` or `evicted` out of it), the driver's memory figures and the dump store.
- `arbiter_cluster`: every node the master reads, each card with its units, turn and queue, the groups the
  rules choose, the services the master places with the nodes each runs on now, the demands the master
  holds and its last notes.

## Placing a service

`arbiter_placement_request` with `{ "body": { "kind": "place", "serviceName": "<service>", "nodeName":
"<node>" } }` (or `"kind": "remove"`) asks the master; the answer is the placement, `queued`. Follow it with
`arbiter_placement` and its `placementId` until `state` is `done` or `failed`: `lines` say what the master
did, and `failure` why it stopped.

## When a tool answers an error

An answer with `isError: true` is a refusal, and its text says why: JSON of `status`, `code` and `error`, the
arbiter's English sentence. Match on `code`.

| Refusal | What to do |
|---|---|
| `no-place` | The service has no place among the node's occupants and cannot take a turn there; read `arbiter_card`'s `occupants` and ask under a service listed, or tell the asker. |
| `not-found` | The ticket is no longer held: ask for a new one with `arbiter_ticket_take`. For a placement, no placement of that id is kept: read `arbiter_cluster` and request it again if it is still wanted. |
| `conflict` | The change is not allowed in the member's current state; the sentence says why. Read the state again and act on it. |
| `unauthorized` | The master's token or a unit's key is missing or wrong; tell the owner. Do not retry. |
| `forbidden` | The key is no unit's, or its unit holds no relation to the route; tell the owner. Do not retry. |
| `bad-request` | The arguments are not the shape the tool takes; fix what the sentence names and call again. |
| an error with no `code` | The program could not be reached. On a machine with no node arbiter nobody shares the card through it: use the card as it comes. |

The routes behind each tool are stated in the arbiter's `docs/api.md` and `docs/openapi.json`, whose
`x-tools` lists every tool's input and output.
