//! The verbs apart from the standing master (docs/api.md, 「The command line」): `check`'s misfits, what
//! a slave says of its card and its machine, and the tree the binary reads.

use crate::fixtures;

use std::path::Path;

use bmo_arbiter::rules::{NodeFacts, RULES_FILE, parse_rules};
use bmo_arbiter::verbs::{code_root, misfits, slave_card_mib, slave_desktop};
use fixtures::RULES;

#[test]
fn a_check_refuses_a_unit_no_card_it_may_stand_on_holds() {
  let rules = parse_rules(RULES, RULES_FILE).unwrap();
  let pooled = NodeFacts {
    name: "node-b".into(),
    role: Some("coder+model".into()),
    desktop: false,
  };
  let desk = NodeFacts {
    name: "desktop-pc".into(),
    role: None,
    desktop: true,
  };
  let cards = [(pooled, 12282.0), (desk, 8192.0)];
  assert!(misfits(&rules, &cards).is_empty());

  let near_full = format!(
    "{}  - unit: \"coder/stage\"\n    priority: 50\n    hold: {{ max_wait_s: 300 }}\n    load_s: 1\n    unload_s: 1\n    where: {{ role: coder }}\n    vram_mib: 11982\n",
    RULES.split("rules:\n").next().unwrap()
  );
  assert!(misfits(&parse_rules(&near_full, RULES_FILE).unwrap(), &cards).is_empty());

  let over = near_full.replace("vram_mib: 11982", "vram_mib: 11983");
  let faults = misfits(&parse_rules(&over, RULES_FILE).unwrap(), &cards);
  assert_eq!(
    faults,
    [
      "unit coder/stage's 11983 MiB fits no card it may stand on; the widest, its reserve kept back, is node-b's 11982 MiB"
    ]
  );
  // A node whose slave gave no card is not counted, so a unit only it may hold is not judged.
  assert!(misfits(&parse_rules(&over, RULES_FILE).unwrap(), &cards[1..]).is_empty());
}

#[test]
fn a_slave_gives_its_cards_memory() {
  assert_eq!(slave_card_mib(r#"{"device": {"totalMiB": 12282}}"#), Some(12282.0));
  assert_eq!(slave_card_mib(r#"{"device": null}"#), None);
  assert_eq!(slave_card_mib(""), None);
}

#[test]
fn a_slave_says_whether_its_machine_is_a_desktop() {
  assert_eq!(slave_desktop(r#"{"desktop": true, "cards": []}"#), Some(true));
  assert_eq!(slave_desktop(r#"{"cards": []}"#), Some(false));
  assert_eq!(slave_desktop(""), None);
}

#[test]
fn a_check_names_a_node_no_group_chooses_and_leaves_it_out_of_the_widest() {
  let rules = parse_rules(RULES, RULES_FILE).unwrap();
  let outside = NodeFacts {
    name: "node-x".into(),
    role: Some("other".into()),
    desktop: false,
  };
  let pooled = NodeFacts {
    name: "node-b".into(),
    role: Some("model".into()),
    desktop: false,
  };
  let faults = misfits(&rules, &[(outside, 20000.0), (pooled, 12282.0)]);
  assert_eq!(faults, ["no declaration gives node-x its reserve_mib"]);
}

#[test]
fn a_binary_in_a_release_reads_the_deploy_link_and_any_other_reads_its_own_tree() {
  let top = tempfile::tempdir().unwrap();
  let releases = top.path().join("deploy-releases");
  for tree in ["old", "live"] {
    std::fs::create_dir_all(releases.join(tree).join("bin")).unwrap();
  }
  let link = top.path().join("deploy");
  std::os::unix::fs::symlink(releases.join("live"), &link).unwrap();
  let dev = top.path().join("checkout");
  std::fs::create_dir_all(dev.join("bin")).unwrap();
  std::fs::create_dir_all(dev.join("card")).unwrap();
  std::fs::write(dev.join("card").join("card.py"), "").unwrap();
  let foreign = top.path().join("other-unit");
  std::fs::create_dir_all(&foreign).unwrap();
  let empty = top.path().join("empty-named");
  let blank = std::path::PathBuf::new();
  let exe_in = |tree: &Path| tree.join("bin").join("bmo-arbiter");
  let root = |deploy: Option<std::path::PathBuf>, exe: Option<&Path>, link: &Path| {
    code_root(deploy, exe, link).unwrap()
  };

  assert_eq!(root(None, Some(&exe_in(&releases.join("old"))), &link), link);
  assert_eq!(root(None, Some(&exe_in(&releases.join("live"))), &link), link);
  assert_eq!(root(None, Some(&exe_in(&dev)), &link), dev);
  assert_eq!(root(Some(dev.clone()), Some(&exe_in(&releases.join("old"))), &link), dev);
  assert_eq!(
    root(None, Some(&exe_in(&releases.join("old"))), &top.path().join("no-link")),
    releases.join("old")
  );
  // A deploy dir naming another unit's release, or nothing at all, is passed by.
  assert_eq!(
    root(Some(foreign), Some(&exe_in(&releases.join("old"))), &link),
    link,
    "a tree holding no card package gives its place to the deploy link"
  );
  assert_eq!(
    root(Some(empty), Some(&exe_in(&releases.join("old"))), &link),
    link,
    "a deploy dir that does not stand is passed by too"
  );
  assert_eq!(
    root(Some(blank), Some(&exe_in(&releases.join("old"))), &link),
    link,
    "a deploy dir named empty is passed by"
  );
}

#[test]
fn a_binary_whose_place_is_not_known_stops_the_verb_naming_the_code_root_flag() {
  let top = tempfile::tempdir().unwrap();
  let fault = code_root(None, None, &top.path().join("deploy")).unwrap_err();
  assert!(fault.contains("--code-root"), "{fault}");
}
