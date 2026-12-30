//! The slaves' tickets: planned by the rules, held and said once, their units unloaded and restored,
//! groups planned together, and the occupants that yield to a ticket by their tier, turn or process.

use super::*;

fn master(answer: Value) -> (Master, Arc<Stand>) {
  master_of(answer, &["a"], None)
}

#[tokio::test]
async fn a_ticket_held_is_planned_again_once_room_can_be_made() {
  // A claim stands on the only card: the ticket is held.
  let (mut master, stand) = master(slave(1500.0, store_resident(), Some("tester"), asking(1)));
  master.discover().await;
  master.poll().await;
  assert!(sent(&stand, "evict").is_empty());
  assert!(master.state().events.iter().any(|event| event.text.starts_with("voice/large held")));

  // The claim is gone and the same ticket still waits: it is planned again and room is made.
  *stand.answer.lock().unwrap() = slave(1500.0, store_resident(), None, asking(1));
  master.poll().await;
  let evicted = sent(&stand, "evict");
  assert_eq!(evicted.len(), 1);
  assert!(evicted[0].contains("/card-units/model%2Fstore"), "{evicted:?}");
  assert!(evicted[0].contains("back once 1 is done"), "{evicted:?}");
}

#[tokio::test]
async fn a_rules_file_that_leaves_a_unit_its_priority_out_is_refused_and_the_rules_read_before_stand() {
  let (mut master, stand) = master(slave(1500.0, store_resident(), None, asking(1)));
  master.discover().await;
  master.poll().await;
  assert_eq!(master.state().master.rules_error, None);
  assert!(!sent(&stand, "evict").is_empty());

  rewrite_rules(&stand, "units:\n  - unit: \"voice/*\"\n    vram_mib: 6000\n");
  master.poll().await;

  let state = master.state();
  let fault = state.master.rules_error.expect("the file is refused");
  assert!(fault.contains("units[0].priority must be given for unit voice/*"), "{fault}");
  assert_eq!(state.declared.len(), 3);
  assert!(state.events.iter().any(|event| event.code == "rules-unreadable"));
}

#[tokio::test]
async fn a_hold_is_said_once_while_its_reason_stands() {
  let (mut master, _stand) = master(slave(1500.0, store_resident(), Some("tester"), asking(1)));
  master.discover().await;
  master.poll().await;
  master.poll().await;
  let holds = master
    .state()
    .events
    .iter()
    .filter(|event| event.text.starts_with("voice/large held"))
    .count();
  assert_eq!(holds, 1);
}

#[tokio::test]
async fn a_master_started_after_the_unload_restores_once_the_ticket_is_gone() {
  let reason = unload_reason("voice", "voice/large", Some("rule-1"), "1", true);
  let evicted = unit("model/store", "evicted", 4608.0, Some(&reason));
  // A master that never saw the unload, while the ticket still holds the room: nothing comes back.
  let (mut master, stand) = master(slave(6100.0, evicted.clone(), None, asking(1)));
  master.discover().await;
  master.poll().await;
  assert!(sent(&stand, "restore").is_empty());

  // The ticket is gone: what was unloaded for it comes back, read off the slave alone.
  *stand.answer.lock().unwrap() = slave(6100.0, evicted, None, json!([]));
  master.poll().await;
  let restored = sent(&stand, "restore");
  assert_eq!(restored.len(), 1);
  assert!(restored[0].contains("/card-units/model%2Fstore"), "{restored:?}");
  assert!(master.state().events.iter().any(|event| event.text == "model/store@a loaded back"));
}

#[tokio::test]
async fn every_nodes_restore_is_asked_at_once() {
  let reason = unload_reason("coder", "coder/stage", Some("rule-1"), "1", true);
  let evicted = unit("model/store", "evicted", 4608.0, Some(&reason));
  // each restore answers only once the other node's is asked too: one node after another would fail both
  let (mut master, stand) = master_of(
    slave(6100.0, evicted, None, json!([])),
    &["a", "b"],
    Some(("restore", tokio::sync::Barrier::new(2))),
  );
  master.discover().await;
  master.poll().await;
  assert_eq!(sent(&stand, "restore").len(), 2);
  let events = master.state().events;
  for node in ["a", "b"] {
    let said = format!("model/store@{node} loaded back");
    assert!(events.iter().any(|event| event.text == said), "{said}");
  }
}

#[tokio::test]
async fn every_nodes_unload_for_its_ticket_is_asked_at_once() {
  // each unload answers only once the other node's is asked too: one node after another would fail both
  let (mut master, stand) = master_of(
    slave(1500.0, store_resident(), None, asking(1)),
    &["a", "b"],
    Some(("evict", tokio::sync::Barrier::new(2))),
  );
  master.discover().await;
  master.poll().await;
  assert_eq!(sent(&stand, "evict").len(), 2);
  let events = master.state().events;
  for node in ["a", "b"] {
    let said = events
      .iter()
      .find(|event| event.node_name.as_deref() == Some(node) && event.text.contains("unloaded to load"));
    assert!(
      said.is_some(),
      "{node}: {:?}",
      events.iter().map(|event| &event.text).collect::<Vec<_>>()
    );
  }
}

#[tokio::test]
async fn a_unit_a_claim_unloaded_is_left_where_the_claim_put_it() {
  let evicted = unit("model/store", "evicted", 4608.0, Some("tester"));
  let (mut master, stand) = master(slave(6100.0, evicted, None, json!([])));
  master.discover().await;
  master.poll().await;
  assert!(sent(&stand, "restore").is_empty());
}

/// A queue with the text model's turn on the card, in use or not and giving way to `gives_way_to`, and `waiting` behind it.
fn behind_model(in_use: bool, gives_way_to: Option<&str>, waiting: Value) -> Value {
  let mut turn = ticket(11, "model", true, None);
  turn["inUse"] = json!(in_use);
  if let Some(service) = gives_way_to {
    turn["giveWay"] = json!(true);
    turn["giveWayFor"] = json!(service);
  }
  let mut queue = vec![turn];
  queue.extend(waiting.as_array().unwrap().iter().cloned());
  Value::Array(queue)
}

#[tokio::test]
async fn nothing_is_unloaded_for_a_ticket_while_the_turn_on_its_card_is_in_use_and_does_not_give_way_to_it()
{
  let (mut master, stand) =
    master(slave(1500.0, store_resident(), None, behind_model(true, None, asking(1))));
  master.discover().await;
  master.poll().await;
  assert!(sent(&stand, "evict").is_empty());
  let events = master.state().events;
  assert!(
    events.iter().any(
      |event| event.text.starts_with("voice/large") && event.text.ends_with(": model's turn is in use")
    ),
    "{events:?}"
  );

  // the turn gives way to the voice, which stands above it: room is made at once
  *stand.answer.lock().unwrap() =
    slave(1500.0, store_resident(), None, behind_model(true, Some("voice"), asking(1)));
  master.poll().await;
  assert_eq!(sent(&stand, "evict").len(), 1);
}

/// A node where the text model's units stand on the card and coder's stage is dumped, with `queue`.
fn shared_node(queue: Value) -> Value {
  let mut answer = slave(1500.0, store_resident(), None, queue);
  answer["units"].as_array_mut().unwrap().push(unit("coder/stage", "ram", 6000.0, None));
  answer
}

fn stage_asking(id: i64) -> Value {
  json!([ticket(id, "coder", false, Some("coder/stage"))])
}

#[tokio::test]
async fn a_groups_tickets_are_planned_together_once_every_node_it_stands_on_has_one() {
  let (mut master, stand) =
    master_of(shared_node(behind_model(false, Some("coder"), stage_asking(21))), &["a", "b"], None);
  stand
    .answers
    .lock()
    .unwrap()
    .insert("b".into(), shared_node(behind_model(false, None, json!([]))));
  master.discover().await;
  master.poll().await;
  assert!(sent(&stand, "evict").is_empty());
  let events = master.state().events;
  let said = ": its group coder/pipeline waits for b";
  assert!(events.iter().any(|event| event.text.ends_with(said)), "{events:?}");

  // b asks too, but the text model's turn there is in use: nothing goes on either node
  let in_use_on_b = shared_node(behind_model(true, None, stage_asking(22)));
  stand.answers.lock().unwrap().insert("b".into(), in_use_on_b);
  master.poll().await;
  assert!(sent(&stand, "evict").is_empty());

  // the text model rests on b as well: both nodes' text-model units go in the same read
  let resting_on_b = shared_node(behind_model(false, Some("coder"), stage_asking(22)));
  stand.answers.lock().unwrap().insert("b".into(), resting_on_b);
  master.poll().await;
  let evicted = sent(&stand, "evict");
  assert_eq!(evicted.len(), 2, "{evicted:?}");
}

/// A ticket the lending engine's `WANT` raises waiting behind the coder's turn on a card the coder fills.
fn lending_engine_waiting(gives_way_to: Option<&str>) -> Value {
  let mut turn = ticket(31, "coder", true, None);
  turn["inUse"] = json!(true);
  if let Some(service) = gives_way_to {
    turn["giveWay"] = json!(true);
    turn["giveWayFor"] = json!(service);
  }
  let mut waiting = ticket(41, "model", false, Some("model/weights"));
  waiting["need"] = json!({ "unitName": "model/weights", "vramMiB": 4608 });
  let mut answer = slave(1500.0, store_resident(), None, json!([turn, waiting]));
  answer["units"]
    .as_array_mut()
    .unwrap()
    .push(unit("coder/stage", "resident", 6000.0, None));
  answer
}

#[tokio::test]
async fn a_lending_engines_waiting_ticket_is_unloaded_for_by_a_rule_only_once_the_turn_passes_to_it() {
  // the coder's turn is in use and does not give way: the engine's ticket is held with that reason
  let (mut master, stand) = master(lending_engine_waiting(None));
  master.discover().await;
  master.poll().await;
  assert!(sent(&stand, "evict").is_empty());
  let held = master
    .state()
    .events
    .iter()
    .filter(|event| {
      event.text.starts_with("model/weights ") && event.text.ends_with(": coder's turn is in use")
    })
    .count();
  assert_eq!(held, 1);

  // the coder gives way to the engine: the pipeline's unit is unloaded for the engine's ticket
  *stand.answer.lock().unwrap() = lending_engine_waiting(Some("model"));
  master.poll().await;
  let evicted = sent(&stand, "evict");
  assert_eq!(evicted.len(), 1, "{evicted:?}");
  assert!(evicted[0].contains("/card-units/coder%2Fstage"), "{evicted:?}");
  assert!(evicted[0].contains("back once 41 is done"), "{evicted:?}");
}

#[tokio::test]
async fn a_group_waits_for_a_node_its_master_could_not_read_as_that_node_was_last_read() {
  let (mut master, stand) = master_of(shared_node(behind_model(false, None, json!([]))), &["a", "b"], None);
  master.discover().await;
  master.poll().await;
  // b's slave stops answering; a asks with the text model resting: nothing goes on a alone
  stand.answers.lock().unwrap().insert("b".into(), Value::Null);
  *stand.answer.lock().unwrap() = shared_node(behind_model(false, Some("coder"), stage_asking(21)));
  master.poll().await;
  assert!(sent(&stand, "evict").is_empty());
  let said = ": its group coder/pipeline waits for b";
  assert!(master.state().events.iter().any(|event| event.text.ends_with(said)));
}

#[tokio::test]
async fn an_unload_that_fails_leaves_its_ticket_to_be_planned_again_its_reason_said_once() {
  let (mut master, stand) = master(slave(1500.0, store_resident(), None, asking(1)));
  stand.refuse_moves.store(true, Ordering::SeqCst);
  master.discover().await;
  master.poll().await;
  master.poll().await;
  assert_eq!(sent(&stand, "evict").len(), 2);
  let failed = master
    .state()
    .events
    .iter()
    .filter(|event| event.text.contains("(409: no room)"))
    .count();
  assert_eq!(failed, 1);
  stand.refuse_moves.store(false, Ordering::SeqCst);
  master.poll().await;
  assert_eq!(sent(&stand, "evict").len(), 3);
}

#[test]
fn an_unload_reason_names_the_ticket_it_waits_on_only_where_it_comes_back() {
  assert_eq!(awaited_ticket(&unload_reason("voice", "voice/large", None, "t-9", true)), Some("t-9"));
  assert_eq!(awaited_ticket(&unload_reason("voice", "voice/large", None, "t-9", false)), None);
  assert_eq!(awaited_ticket("tester"), None);
  assert_eq!(
    asker_of(&unload_reason("voice", "voice/large", Some("rule-1"), "t-9", true)),
    Some("voice")
  );
  assert_eq!(asker_of("tester"), None);
}

/// A node where the text model's store went out for coder's ticket `t1`, with coder's stage `stage` and `queue`.
fn out_for_the_stage(stage: &str, queue: Value) -> Value {
  let reason = unload_reason("coder", "coder/stage", Some("rule-2"), "1", true);
  let evicted = unit("model/store", "evicted", 4608.0, Some(&reason));
  let mut answer = slave(6100.0, evicted, None, queue);
  answer["units"].as_array_mut().unwrap().push(unit("coder/stage", stage, 6000.0, None));
  answer
}

#[tokio::test]
async fn a_restore_waits_for_the_askers_own_unit_to_leave_the_card_once_its_ticket_is_gone() {
  // the ticket is gone while the stage still fills the card: a restore now would be answered 409
  let (mut master, stand) = master(out_for_the_stage("resident", json!([])));
  master.discover().await;
  master.poll().await;
  master.poll().await;
  assert!(sent(&stand, "restore").is_empty());
  let said = "model/store@a: back once coder's units leave the card";
  let waits = master.state().events.iter().filter(|event| event.text == said).count();
  assert_eq!(waits, 1);

  // part of the stage has left: still waited for
  *stand.answer.lock().unwrap() = out_for_the_stage("mixed", json!([]));
  master.poll().await;
  assert!(sent(&stand, "restore").is_empty());

  // the stage is out: the text model's store comes back
  *stand.answer.lock().unwrap() = out_for_the_stage("ram", json!([]));
  master.poll().await;
  let restored = sent(&stand, "restore");
  assert_eq!(restored.len(), 1);
  assert!(restored[0].contains("/card-units/model%2Fstore"), "{restored:?}");
}

#[tokio::test]
async fn a_unit_its_slave_brings_back_on_its_own_turn_is_never_restored_by_the_master() {
  // the text model's hold stands in the line on its own WANT while coder's ticket is gone: its own turn loads it
  let model_in_line = json!([ticket(12, "model", false, None)]);
  let (mut master, stand) = master(out_for_the_stage("ram", model_in_line.clone()));
  master.discover().await;
  master.poll().await;
  assert!(sent(&stand, "restore").is_empty());

  // its turn came and the slave brought the store back, while coder's next ticket stands: it is back
  let mut back = out_for_the_stage("ram", stage_asking(2));
  back["units"][1] = store_resident();
  *stand.answer.lock().unwrap() = back.clone();
  master.poll().await;
  assert!(sent(&stand, "restore").is_empty());

  // and stays back once that ticket ends too: nothing waits on any ticket
  back["queue"] = json!([]);
  *stand.answer.lock().unwrap() = back;
  master.poll().await;
  assert!(sent(&stand, "restore").is_empty());
}

#[tokio::test]
async fn a_target_whose_turn_is_in_use_is_never_unloaded_for_one_of_its_rank_whatever_a_rule_names() {
  // the coder stands at the text model's rank and a rule names the text model's units for it: the text model's turn in use holds it
  let (mut master, stand) = master(shared_node(behind_model(true, None, stage_asking(21))));
  master.discover().await;
  master.poll().await;
  master.poll().await;
  assert!(sent(&stand, "evict").is_empty());
  let held = master
    .state()
    .events
    .iter()
    .filter(|event| {
      event.text.starts_with("coder/stage ") && event.text.ends_with(": model's turn is in use")
    })
    .count();
  assert_eq!(held, 1);

  // the text model's turn rests, at its PASS and QUIET or after its last computation: room is made
  *stand.answer.lock().unwrap() = shared_node(behind_model(false, Some("coder"), stage_asking(21)));
  master.poll().await;
  let evicted = sent(&stand, "evict");
  assert_eq!(evicted.len(), 1);
  assert!(evicted[0].contains("back once 21 is done"), "{evicted:?}");
}

/// A shared node whose card stands empty for one read: the text model's store out with no ticket of the master's,
/// coder's stage dumped, room for the stage, and `queue`.
fn emptied(queue: Value) -> Value {
  let out = unit("model/store", "evicted", 4608.0, None);
  let mut answer = slave(6100.0, out, None, queue);
  answer["units"].as_array_mut().unwrap().push(unit("coder/stage", "ram", 6000.0, None));
  answer
}

#[tokio::test]
async fn a_ticket_placed_on_an_empty_card_is_planned_again_once_the_other_engine_comes_back_resting() {
  let (mut master, stand) = master(emptied(stage_asking(21)));
  master.discover().await;
  master.poll().await;
  assert!(sent(&stand, "evict").is_empty());

  // the text model's units came back before the stage's turn did, and its turn rests: they go for the ticket
  *stand.answer.lock().unwrap() = shared_node(behind_model(false, Some("coder"), stage_asking(21)));
  master.poll().await;
  let evicted = sent(&stand, "evict");
  assert_eq!(evicted.len(), 1);
  assert!(evicted[0].contains("back once 21 is done"), "{evicted:?}");

  // what went out stays out for the ticket: nothing is unloaded twice for it
  let mut out = shared_node(behind_model(false, Some("coder"), stage_asking(21)));
  out["units"][1]["state"] = json!("evicted");
  out["units"][1]["reason"] = json!(unload_reason("coder", "coder/stage", None, "21", true));
  out["device"]["freeMiB"] = json!(6108.0);
  *stand.answer.lock().unwrap() = out;
  master.poll().await;
  master.poll().await;
  assert_eq!(sent(&stand, "evict").len(), 1);
}

#[tokio::test]
async fn a_ticket_placed_on_an_empty_card_is_held_while_the_other_engine_comes_back_in_use() {
  let (mut master, stand) = master(emptied(stage_asking(21)));
  master.discover().await;
  master.poll().await;

  *stand.answer.lock().unwrap() = shared_node(behind_model(true, None, stage_asking(21)));
  master.poll().await;
  master.poll().await;
  assert!(sent(&stand, "evict").is_empty());
  let held = master
    .state()
    .events
    .iter()
    .filter(|event| {
      event.text.starts_with("coder/stage ") && event.text.ends_with(": model's turn is in use")
    })
    .count();
  assert_eq!(held, 1);

  // the text model's turn rests: room is made for the ticket that stood all along
  *stand.answer.lock().unwrap() = shared_node(behind_model(false, Some("coder"), stage_asking(21)));
  master.poll().await;
  assert_eq!(sent(&stand, "evict").len(), 1);
}

#[tokio::test]
async fn a_group_placed_on_empty_cards_unloads_every_node_at_once_once_the_other_engine_rests_on_all() {
  let nodes = ["node-a", "node-b", "node-c", "node-d"];
  let (mut master, stand) = master_of(emptied(json!([])), &nodes, None);
  let ticket = |node: &str| 100 + nodes.iter().position(|one| *one == node).unwrap() as i64;
  for node in nodes {
    stand.answers.lock().unwrap().insert(node.into(), emptied(stage_asking(ticket(node))));
  }
  master.discover().await;
  master.poll().await;
  assert!(sent(&stand, "evict").is_empty());

  // the text model comes back on every node, its turn still in use on node-d: nothing goes on any node
  for node in nodes {
    let in_use = node == "node-d";
    let gives_way = (!in_use).then_some("coder");
    let answer = shared_node(behind_model(in_use, gives_way, stage_asking(ticket(node))));
    stand.answers.lock().unwrap().insert(node.into(), answer);
  }
  master.poll().await;
  assert!(sent(&stand, "evict").is_empty());

  // it rests on node-d too: all four nodes' text-model units go in the same read
  let resting = shared_node(behind_model(false, Some("coder"), stage_asking(ticket("node-d"))));
  stand.answers.lock().unwrap().insert("node-d".into(), resting);
  master.poll().await;
  let evicted = sent(&stand, "evict");
  assert_eq!(evicted.len(), 4, "{evicted:?}");
}

#[tokio::test]
async fn a_slave_answering_no_card_is_lost_with_its_answer_and_shows_the_role_read_last() {
  // An arbiter of another release answers the probe with a route it does not serve.
  let (mut master, stand) = master(json!({ "error": "no such path" }));
  master.discover().await;
  master.poll().await;
  let node = |master: &Master| master.state().nodes.into_iter().find(|node| node.name == "a").unwrap();
  let lost = node(&master);
  assert_eq!(lost.link.state, LinkState::Lost);
  let error = lost.link.error.unwrap();
  assert!(error.contains("is no card") && error.contains("no such path"), "{error}");
  let said = master.state().events;
  assert!(
    said
      .iter()
      .any(|event| event.code == "node-lost" && event.node_name.as_deref() == Some("a")),
    "a node never reached is said lost: {said:?}"
  );

  // The node service gives the node another role while its slave still gives no card.
  stand.roles.lock().unwrap().insert("a".into(), "model+train".into());
  master.discover().await;
  master.poll().await;
  assert_eq!(node(&master).role.as_deref(), Some("model+train"));

  // A slave of this release stands there: the next read connects it.
  *stand.answer.lock().unwrap() = slave(1500.0, store_resident(), None, json!([]));
  master.poll().await;
  let connected = node(&master);
  assert_eq!(connected.link.state, LinkState::Connected);
  assert_eq!(connected.role.as_deref(), Some("model+train"));
  assert!(connected.link.error.is_none());
}

#[tokio::test]
async fn a_two_card_occupant_yields_only_the_card_a_one_card_request_asks_for_and_keeps_the_other() {
  let (mut master, stand) = master_of(slave(1500.0, store_resident(), None, json!([])), &["a", "b"], None);
  stand
    .answers
    .lock()
    .unwrap()
    .insert("a".into(), slave(1500.0, store_resident(), None, asking(1)));
  master.discover().await;
  master.poll().await;
  let ran_on = stand.ran_on.lock().unwrap().clone();
  let unloads: Vec<&(String, String)> =
    ran_on.iter().filter(|(_, command)| moves(command, "evict")).collect();
  assert_eq!(unloads.len(), 1, "{unloads:?}");
  assert_eq!(unloads[0].0, "a");
  assert!(unloads[0].1.contains("/card-units/model%2Fstore"), "{unloads:?}");
}

#[tokio::test]
async fn an_occupant_of_a_later_tier_is_unloaded_by_default_and_one_of_an_earlier_tier_never() {
  let (mut master, stand) = master(slave(
    1500.0,
    store_resident(),
    None,
    json!([ticket(1, "voice", false, Some("voice/large"))]),
  ));
  std::fs::write(
    stand.dir.join("card-rules.yaml"),
    "occupants:\n  - { name: model, claims: false, tier: 0.5 }\n  - { name: voice, claims: false, tier: 1 }\nnodes:\n  - name: every\n    select: {}\n    reserve_mib: 0\nunits:\n  - unit: \"model/*\"\n    priority: 50\n    hold: { max_wait_s: 300 }\n    load_s: 1\n    unload_s: 1\n  - unit: \"voice/*\"\n    priority: 50\n    hold: { max_wait_s: 300 }\n    load_s: 1\n    unload_s: 1\n    vram_mib: 6000\n",
  )
  .unwrap();
  master.discover().await;
  master.poll().await;
  // The model stands at a lower tier than the voice: the voice's request waits, nothing of the model goes.
  assert!(sent(&stand, "evict").is_empty());
  let tiers: Vec<(String, f64)> =
    master.state().tiers.into_iter().map(|one| (one.name, one.tier)).collect();
  assert_eq!(tiers, [("model".to_owned(), 0.5), ("voice".to_owned(), 1.0)]);

  rewrite_rules(
    &stand,
    "occupants:\n  - { name: model, claims: false, tier: 2 }\n  - { name: voice, claims: false, tier: 1 }\nnodes:\n  - name: every\n    select: {}\n    reserve_mib: 0\nunits:\n  - unit: \"model/*\"\n    priority: 50\n    hold: { max_wait_s: 300 }\n    load_s: 1\n    unload_s: 1\n  - unit: \"voice/*\"\n    priority: 50\n    hold: { max_wait_s: 300 }\n    load_s: 1\n    unload_s: 1\n    vram_mib: 6000\n",
  );
  master.poll().await;
  let evicted = sent(&stand, "evict");
  assert_eq!(evicted.len(), 1, "{evicted:?}");
  assert!(evicted[0].contains("/card-units/model%2Fstore"), "{evicted:?}");
}

#[tokio::test]
async fn an_occupant_that_yields_by_its_process_goes_down_for_an_earlier_tier_and_comes_back_after() {
  let (mut master, stand) =
    master(slave(1500.0, store_resident(), None, json!([waiting(1, "trainer", None)])));
  *stand.declared.lock().unwrap() = vec![
    declared("translator", 1.0, YieldBy::Process),
    declared("trainer", 0.5, YieldBy::Turn),
    declared("song", 2.0, YieldBy::Turn),
  ];
  placed(&stand, &[("translator", &["a"]), ("trainer", &["a"]), ("song", &["a"])]);
  master.discover().await;
  // The stop runs beside the rounds; the round after its answer comes takes it.
  rounds(&mut master, 2).await;
  assert_eq!(*stand.adapted.lock().unwrap(), ["translator stop a"]);
  assert!(master.state().events.iter().any(|event| event.code == "occupant-stopped"));
  kept_once(&stand, "process-yields.json", |kept| kept.contains("\"serviceName\": \"translator\"")).await;
  drop(master);

  // A master started meanwhile reads the stop back, and brings it back once the trainer's ticket is gone.
  let mut again = Master::new(Arc::new(StandWorld(stand.clone())), stand.dir.join("card-rules.yaml"), 2.0);
  *stand.answer.lock().unwrap() = slave(9000.0, store_resident(), None, json!([]));
  again.discover().await;
  rounds(&mut again, 2).await;
  assert_eq!(*stand.adapted.lock().unwrap(), ["translator stop a", "translator start a"]);
  assert!(again.state().events.iter().any(|event| event.code == "occupant-started"));
  kept_once(&stand, "process-yields.json", |kept| !kept.contains("translator")).await;
}

#[tokio::test]
async fn a_background_ticket_or_turn_of_any_tier_stops_no_process_yield_occupant() {
  for tier in [1.0, 0.5] {
    let mut queued = waiting(1, "trainer", None);
    queued["background"] = json!(true);
    let mut using = ticket(2, "trainer", true, None);
    using["inUse"] = json!(true);
    using["background"] = json!(true);
    for queue in [json!([queued]), json!([using])] {
      let (mut master, stand) = master(slave(1500.0, store_resident(), None, queue));
      *stand.declared.lock().unwrap() =
        vec![declared("translator", 1.0, YieldBy::Process), declared("trainer", tier, YieldBy::Turn)];
      placed(&stand, &[("translator", &["a"]), ("trainer", &["a"])]);
      master.discover().await;
      rounds(&mut master, 2).await;
      assert!(stand.adapted.lock().unwrap().is_empty());
    }
  }
}

#[tokio::test]
async fn a_resting_turn_does_not_keep_a_process_yield_occupant_down() {
  let (mut master, stand) =
    master(slave(1500.0, store_resident(), None, json!([waiting(1, "voice", None)])));
  *stand.declared.lock().unwrap() =
    vec![declared("translator", 1.0, YieldBy::Process), declared("voice", 1.0, YieldBy::Turn)];
  placed(&stand, &[("translator", &["a"]), ("voice", &["a"])]);
  master.discover().await;
  rounds(&mut master, 1).await;
  assert_eq!(*stand.adapted.lock().unwrap(), ["translator stop a"]);
  // The voice has spoken and rests on the card with its turn kept: the translator comes back and waits for
  // the lock, and the node's rest gives way to it (docs/node-arbiter.md, 「Resting」).
  let mut resting = ticket(1, "voice", true, None);
  resting["resting"] = json!(true);
  *stand.answer.lock().unwrap() = slave(9000.0, store_resident(), None, json!([resting]));
  rounds(&mut master, 2).await;
  assert_eq!(*stand.adapted.lock().unwrap(), ["translator stop a", "translator start a"]);
  kept_once(&stand, "process-yields.json", |kept| !kept.contains("translator")).await;
}

#[tokio::test]
async fn an_occupant_that_yields_by_its_process_stays_for_a_later_tier_and_a_request_the_card_holds() {
  let (mut master, stand) = master(slave(
    7000.0,
    store_resident(),
    None,
    json!([waiting(1, "song", None), waiting(2, "voice", Some(6000))]),
  ));
  *stand.declared.lock().unwrap() = vec![
    declared("translator", 1.0, YieldBy::Process),
    declared("voice", 1.0, YieldBy::Turn),
    declared("song", 2.0, YieldBy::Turn),
  ];
  placed(&stand, &[("translator", &["a"])]);
  master.discover().await;
  rounds(&mut master, 1).await;
  assert_eq!(master.state().nodes[0].link.state, LinkState::Connected);
  // The song stands at a later tier; the voice's request of its own tier fits in the free memory.
  assert!(stand.adapted.lock().unwrap().is_empty());
  // The same request that the free memory does not hold makes it yield.
  *stand.answer.lock().unwrap() =
    slave(5000.0, store_resident(), None, json!([waiting(2, "voice", Some(6000))]));
  rounds(&mut master, 1).await;
  assert_eq!(*stand.adapted.lock().unwrap(), ["translator stop a"]);
}

#[tokio::test]
async fn a_request_the_free_memory_holds_takes_down_an_occupant_that_stands_on_the_card() {
  let mut answer = slave(7000.0, store_resident(), None, json!([waiting(1, "voice", Some(6000))]));
  answer["standing"] = json!("translator");
  let (mut master, stand) = master(answer);
  *stand.declared.lock().unwrap() =
    vec![declared("translator", 1.0, YieldBy::Process), declared("voice", 1.0, YieldBy::Turn)];
  placed(&stand, &[("translator", &["a"])]);
  master.discover().await;
  rounds(&mut master, 1).await;
  assert_eq!(*stand.adapted.lock().unwrap(), ["translator stop a"]);
}

#[tokio::test]
async fn a_process_yield_is_left_alone_on_a_node_no_group_chooses_and_the_node_is_named_once() {
  let (mut master, stand) =
    master(slave(1500.0, store_resident(), None, json!([waiting(1, "voice", None)])));
  *stand.declared.lock().unwrap() =
    vec![declared("translator", 1.0, YieldBy::Process), declared("voice", 1.0, YieldBy::Turn)];
  placed(&stand, &[("translator", &["a"]), ("voice", &["a"])]);
  stand.roles.lock().unwrap().insert("a".into(), "other".into());
  master.discover().await;
  rounds(&mut master, 3).await;

  assert!(stand.adapted.lock().unwrap().is_empty());
  let said: Vec<String> = master
    .state()
    .events
    .into_iter()
    .filter(|event| event.code == "reserve-undeclared")
    .map(|event| event.text)
    .collect();
  assert_eq!(said.len(), 1, "{said:?}");
  assert!(said[0].contains("no declaration gives a its reserve_mib"), "{said:?}");
}
