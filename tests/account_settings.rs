//! The deployment's `account-settings` step run against settings an earlier release left (testbed.toml).

use std::fs;
use std::path::Path;
use std::process::Command;

use toml::Table;

fn step() -> String {
  let declaration: Table = fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("testbed.toml"))
    .unwrap()
    .parse()
    .unwrap();
  let steps = declaration["deploy"]["step"].as_array().unwrap();
  let step = steps.iter().find(|step| step["id"].as_str() == Some("account-settings")).unwrap();

  step["command"].as_str().unwrap().to_owned()
}

fn run(home: &Path) {
  let ran = Command::new("sh")
    .args(["-c", &step()])
    .env("HOME", home)
    .env_remove("BMO_DATA_DIR")
    .output()
    .unwrap();
  assert!(ran.status.success(), "{}", String::from_utf8_lossy(&ran.stderr));
}

/// A home holding the master's settings as `settings`, and the console's address and token.
fn home(settings: &str) -> tempfile::TempDir {
  let home = tempfile::tempdir().unwrap();
  let env = home.path().join(".local/share/bmo/data/env");
  fs::create_dir_all(&env).unwrap();
  fs::create_dir_all(home.path().join(".config/bmo-arbiter")).unwrap();
  fs::write(env.join("web.env"), "WEB_ADDRESS=http://127.0.0.1:4300\n").unwrap();
  fs::write(env.join("web.token"), "token-a").unwrap();
  fs::write(home.path().join(".config/bmo-arbiter/env"), settings).unwrap();
  home
}

fn settings(home: &Path) -> String {
  fs::read_to_string(home.join(".config/bmo-arbiter/env")).unwrap()
}

#[test]
fn settings_without_the_account_service_are_given_it_once() {
  let home = home("CARD_NODE_TOKEN=node");
  let token = home.path().join(".local/share/bmo/data/env/web.token");

  run(home.path());
  let filled = format!(
    "CARD_NODE_TOKEN=node\nCARD_ACCOUNT_URL=http://127.0.0.1:4300\nCARD_ACCOUNT_TOKEN_FILE={}\n",
    token.display()
  );
  assert_eq!(settings(home.path()), filled);

  run(home.path());
  assert_eq!(settings(home.path()), filled);
}

#[test]
fn an_account_service_already_named_is_left_as_it_is() {
  let held = "CARD_ACCOUNT_URL=http://127.0.0.1:9\nCARD_ACCOUNT_TOKEN_FILE=/kept\n";
  let home = home(held);

  run(home.path());
  assert_eq!(settings(home.path()), held);
}

#[test]
fn settings_stand_as_they_were_where_the_console_names_no_address_or_token() {
  for missing in ["web.env", "web.token"] {
    let home = home("CARD_NODE_TOKEN=node\n");
    fs::remove_file(home.path().join(".local/share/bmo/data/env").join(missing)).unwrap();

    run(home.path());
    assert_eq!(settings(home.path()), "CARD_NODE_TOKEN=node\n", "{missing}");
  }
}
