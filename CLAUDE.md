# Working in bmo-arbiter

These rules hold every change to this repository.

## The documents come first

- **A document is optional.** Where one is written, it states concise structural facts and goals only, as
  "feature A works through B"; an existing one that says far more may be cut down to that.
- A document states what is true now: no change history, no rationale told through an earlier design,
  no pasted source, signature or config fragment, and no file-and-line pins.

## Boundaries

- **The arbiter knows no service.** Services declare themselves, name themselves in
  `BMO_CARD_SERVICE` and answer the adapter verbs; anything that differs per service stands in that
  service's declaration, its rules entry or its own settings, never in a table or a branch here.
- **The arbiter is an upstream** (bmo-chat's `docs/conventions.md`): its API, code, documents and tool
  schemas name no caller and no concept only one caller uses, and it publishes its own clients and its
  harness plugin, `bmo-arbiter mcp` and the `bmo-arbiter` skill, every tool a thin call through its own
  client.
- **Other units are reached only as `docs/api.md` states:** the node service through its published client,
  nodes through their shells, services through their adapters and declarations. Nothing here imports
  another unit's code beyond that client, reads its files or database, or serves again what it serves.
- **Dependencies:** crates from the registry pinned in the manifest, and of other repositories only the
  base libraries `bmo-app-attach`, `bmo-app-transport`, `bmo-app-client`, `bmo-app-mcp`, `bmo-app-openapi`, `bmo-app-testing`, `bmo-chat`, `bmo-chat-client`, `bmo-console-face` and `bmo-ui`, the account service's
  client `bmo-chain` and the published client of the unit the arbiter calls, `bmo-node-client`, at the
  version `docs/api.md` names. The testbed's `dependencies` check holds this.
- **No lookup table standing in for polymorphism,** and no hand-written parser for a general format:
  TOML, YAML, JSON, markdown, command lines and their kin are read by a maintained library.

## Language

- Everything in this repository is English: code, comments, strings, tests, documents, commit messages
  and branch names, except the README's translations beside it at the root (`README.ko.md`,
  `README.ja.md`, `README.zh-CN.md`) and the console bundle's word packs under `client/i18n`. No Korean in code or tests; the testbed's `korean` check holds code
  files to `korean-ledger.json`, which allows none.
- What the arbiter says is an English sentence for a person, or a status, a protocol word and a
  kebab-case code for a machine. Words a person reads in another language are a console's language pack.
- No personal data: no user names, home directories, machine names, addresses or names of any agent.
  `docs/PERSONAL-DATA.md` states the rule, and the testbed's `personal-data` check holds every tracked
  file to it.
  Names the arbiter needs at runtime come from its settings, the node service and the services'
  declarations, never from the code. Tests use neutral names.

## Layout

- One Cargo workspace: the master as the package at the root, and the crates it publishes under
  `crates/`, the client and the harness plugin; no other build tool's manifest at the root. The
  TypeScript client is the package in `packages/arbiter-client`, generated from `docs/openapi.json`. The
  console bundle the master serves, the card board, is the project in `client/`. The
  node arbiter is the Python package in `card/` with its own `pyproject.toml`, uploaded to every node as it
  stands.
- No directory named after its parent; the testbed's `layout` check holds the README's folder table to the top-level folders.
- Tests live in `tests/`, never beside the code they test: the master's as Cargo tests, the node
  arbiter's under `tests/card/`, run by a Cargo test of their own so one `cargo test` runs them all.

## The stages of a change

1. **Writing:** the only check is `cargo check --workspace --all-targets`, and `python3 -m py_compile` on
   a changed Python file. A change to a body or a route writes `docs/openapi.json` again
   (`cargo run -p bmo-arbiter-plugin --example openapi`) and the TypeScript types with it
   (`bun run generate` in `packages/arbiter-client`).
2. **Review:** read the whole diff against the document governing it, then `cargo fmt --all --check`,
   `cargo clippy --workspace --all-targets -- -D warnings` and `bun run check` in the TypeScript package.
3. **Verification:** the test targets touched, then `cargo test` once, output written to a file and the
   file read.

A change is not done before stage 3 has passed.
