# GPU cards

Reads what every GPU node's card is doing, as the card master last read it: its use, the service or turn holding
it, the engine on it with its memory, and the waiters in its queue. It names services and units only, never a
process, pid or person.

## Arguments

None.

```
bmo use bmo/gpu --json '{}'
```

## Answer

The text opens with a count line, then one line per card, with the engine and the waiters under it:

```
4 cards on 4 nodes: 1 in use, 3 idle, 2 waiting.
<node> card 0 (<card name>): 87% used, 21000 of 24564 MiB, 3564 free; turn <service> (ticket <id>) in use
  engine: <service>/<part>@<node> 18000 MiB resident; <service>/<part>@<node> 4608 MiB in the store
  waiting: <service> ticket <id>, position 1, waited 1000 ms, <unit> 6000 MiB
<node> — not reached: <why>
```

- `use unread` / `memory unread`: the driver gave no rate or memory.
- The holder is `turn <service> (ticket <id>) in use` or `not in use`, `claim <claimant>` for a card taken
  outright, or `no turn`.
- A unit's place is `resident` (on the card), `in host memory`, `in the store` or `partly out`.

While the master cannot read the machine list, a line under the count says so, with why and how long ago it was
last read; the nodes under it are those read before.

`structuredContent` has the same data: `at` (epoch ms), `machinesReadAt` (epoch ms, or null), `machinesError`
(or null) and `nodes`, each `nodeName`, `connected`, `readAt`,
`error`, `cards`. A card is `index`, `name`, `totalMiB`, `usedMiB`, `freeMiB`, `utilizationPercent`, `turn`
(`serviceName`, `ticketId`, `waitedMs`, `inUse`, or null), `claim` (`claimantName`, `claimedAt`, or null), `units`
(each `name`, `serviceName`, `part`, `vramMiB`, `ramMiB`, `state`: `resident`, `ram`, `evicted`, `mixed`) and
`waiters` (each `ticketId`, `serviceName`, `position`, `waitedMs`, `unitName`, `vramMiB`).

## Refusals

An answer with `isError: true` is a refusal; its text says why.

| Refusal | What to do |
|---|---|
| `the call does not read: <why>` | The tool host handed the tool a call it could not parse; call again with `--json '{}'`, and report the reason if it repeats. |
| `the card master does not answer at <address>: ...` | The card master is down; say so and stop. |
| `the card master answered <status> <code>: ...` | Report the status and code; do not retry in a loop. |
| `HOME is not set ...` / `<file>: ...` / `<file>: CARD_MASTER_URL is not set` | The tool reads the master's address and token from `~/.config/bmo-arbiter/env` alone; the file or its `CARD_MASTER_URL` line is missing, so report it. |
| `the card master's address does not read` / `... it is not the usage this tool reads` | The deployment's card master setting is wrong; report it. |

A node the master could not reach is no refusal: it appears as `not reached` with why, and the other nodes are
answered.
