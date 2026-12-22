//! The contract: the committed `docs/openapi.json` is what the code generates.

use std::path::Path;

#[test]
fn the_committed_document_is_what_the_code_generates() {
  let committed =
    std::fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/openapi.json")).unwrap();
  assert!(
    committed == bmo_arbiter_plugin::openapi_json(),
    "docs/openapi.json differs from the code; run cargo run -p bmo-arbiter-plugin --example openapi > docs/openapi.json"
  );
}
