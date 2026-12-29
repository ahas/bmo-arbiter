//! Demands on the cards: granted where the service stands or comes up, else waiting in line, ranked, held
//! to ceilings and pools, lent within another and given back.

use std::time::Duration;

use crate::support::HeldWrite;

use super::*;

/// Whether the master said the code of the service.
fn said(master: &Master, code: &str, service: &str) -> bool {
  master
    .state()
    .events
    .iter()
    .any(|event| event.code == code && event.text.starts_with(service))
}

fn adapted(stand: &Stand) -> Vec<String> {
  stand.adapted.lock().unwrap().clone()
}

/// A master over the nodes given, with the services declared and placed as given, the instances standing
/// that `running` names, and the demands its rounds grant.
async fn demanding(
  nodes: &[&str],
  services: Vec<Declaration>,
  placements: &[(&str, &[&str])],
  running: &[&str],
) -> (Master, Arc<Stand>, Arc<Demands>) {
  let (mut master, stand) = master_of(slave(9000.0, store_resident(), None, json!([])), nodes, None);
  *stand.declared.lock().unwrap() = services;
  placed(&stand, placements);
  stand.running.lock().unwrap().extend(running.iter().map(|one| one.to_string()));
  let demands = Arc::new(Demands::default());
  master.attach_demands(demands.clone());
  master.discover().await;
  rounds(&mut master, 2).await;
  (master, stand, demands)
}

/// A demand asked at a rank, in a pool where one is named, its reference naming it.
fn ask_ranked(
  demands: &Demands,
  service: &str,
  rank: u32,
  pool: Option<(&str, u32)>,
  reference: &str,
) -> i64 {
  let ask = DemandAsk {
    service_name: service.into(),
    count: None,
    within: None,
    work_key: None,
    reference: Some(reference.into()),
    rank: Some(rank),
    pool: pool.map(|(key, cards)| DemandPool {
      key: key.into(),
      cards,
    }),
    lease_ms: None,
    wait_ms: None,
  };
  demands.book.lock().unwrap().ask(&ask, 1000).unwrap().id
}

fn granted_on(demands: &Demands, id: i64) -> Vec<String> {
  demand(demands, id).cards.into_iter().map(|card| card.node_name).collect()
}

/// Two engines of one tier that yield by their process, placed on both nodes.
fn two_engines() -> Vec<Declaration> {
  vec![declared("vision", 2.0, YieldBy::Process), declared("coder", 2.0, YieldBy::Process)]
}

fn ask(demands: &Demands, service: &str, within: Option<i64>, work_key: Option<&str>) -> i64 {
  let ask = DemandAsk {
    service_name: service.into(),
    count: None,
    within,
    work_key: work_key.map(str::to_owned),
    reference: None,
    rank: None,
    pool: None,
    lease_ms: None,
    wait_ms: None,
  };
  demands.book.lock().unwrap().ask(&ask, 1000).unwrap().id
}

fn demand(demands: &Demands, id: i64) -> Demand {
  demands.book.lock().unwrap().held[&id].answer(1000)
}

#[tokio::test]
async fn a_demand_is_granted_where_its_service_stands_idle_else_where_it_comes_up_else_waits_in_line() {
  let both: &[&str] = &["a", "b"];
  let (mut master, stand, demands) =
    demanding(both, two_engines(), &[("vision", both), ("coder", both)], &["vision a", "coder b"]).await;

  // Standing idle on a: granted there, nothing started or stopped, the adapter's address handed on.
  let first = ask(&demands, "vision", None, None);
  rounds(&mut master, 1).await;
  let answered = demand(&demands, first);
  assert_eq!(answered.state, DemandState::Granted);
  assert_eq!(answered.cards[0].node_name, "a");
  assert_eq!(answered.cards[0].address.as_deref(), Some("http://a.test/vision"));
  assert_eq!(answered.cards[0].key_file.as_deref(), Some("keys/a.key"));
  assert_eq!(
    answered.cards[0].context_tokens,
    Some(32_768),
    "the window the instance opened is handed on"
  );
  assert!(adapted(&stand).is_empty());

  // No idle instance left: b, whose coder of the same tier stands idle, hands the card over to it.
  let second = ask(&demands, "vision", None, None);
  rounds(&mut master, 1).await;
  assert_eq!(demand(&demands, second).reason.unwrap().code, DemandWait::Starting);
  rounds(&mut master, 2).await;
  assert_eq!(granted_on(&demands, second), ["b"]);
  assert_eq!(adapted(&stand), ["coder stop b", "vision start b"]);
  kept_once(&stand, "process-yields.json", |kept| kept.contains("\"kind\": \"handover\"")).await;

  // Every card in use: the next demand waits in line however many rounds pass, takes nothing, and the
  // engine that handed its card over is never brought back for it.
  let third = ask(&demands, "coder", None, None);
  rounds(&mut master, 20).await;
  let waiting = demand(&demands, third);
  assert_eq!(waiting.state, DemandState::Waiting);
  assert_eq!(waiting.reason.unwrap().code, DemandWait::InUse);
  assert_eq!(adapted(&stand), ["coder stop b", "vision start b"]);
  let cluster = master.state();
  assert_eq!(cluster.demands.len(), 3);

  // The first is given back at its caller's boundary: its card goes to the one waiting, handed over.
  assert!(demands.book.lock().unwrap().give_back(first));
  rounds(&mut master, 3).await;
  assert_eq!(granted_on(&demands, third), ["a"]);
  assert_eq!(adapted(&stand), ["coder stop b", "vision start b", "vision stop a", "coder start a"]);
}

#[tokio::test]
async fn the_end_of_a_bring_has_the_next_round_come_at_once() {
  let both: &[&str] = &["a", "b"];
  let (mut master, stand, demands) =
    demanding(both, two_engines(), &[("vision", both), ("coder", both)], &["coder a", "coder b"]).await;
  let asked = ask(&demands, "vision", None, None);
  master.poll().await;
  // The bring runs apart from the rounds; its end wakes the round loop rather than waiting out its rest.
  tokio::time::timeout(std::time::Duration::from_secs(5), demands.wake.notified())
    .await
    .expect("the bring's end woke the rounds");
  master.poll().await;
  assert_eq!(demand(&demands, asked).state, DemandState::Granted);
  assert_eq!(adapted(&stand), ["coder stop a", "vision start a"]);
}

#[tokio::test]
async fn a_demand_within_another_runs_beside_it_elsewhere_or_on_its_lent_card_which_comes_back() {
  let both: &[&str] = &["a", "b"];
  let (mut master, stand, demands) =
    demanding(both, two_engines(), &[("vision", both), ("coder", both)], &["vision a"]).await;
  let outer = ask(&demands, "vision", None, Some("session-1"));
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, outer), ["a"]);

  // Work on its own engine runs on its own card, beside it.
  let beside = ask(&demands, "vision", Some(outer), None);
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, beside), ["a"]);
  demands.book.lock().unwrap().give_back(beside);

  // Work on the other engine goes to another card while one is open: b is free.
  let elsewhere = ask(&demands, "coder", Some(outer), None);
  rounds(&mut master, 3).await;
  assert_eq!(granted_on(&demands, elsewhere), ["b"]);
  assert_eq!(demand(&demands, outer).state, DemandState::Granted);
  demands.book.lock().unwrap().give_back(elsewhere);
  let other = ask(&demands, "vision", None, None);
  rounds(&mut master, 3).await;
  assert_eq!(granted_on(&demands, other), ["b"]);

  // No other card open: the caller's own card is lent, its engine handed over.
  stand.adapted.lock().unwrap().clear();
  let lent = ask(&demands, "coder", Some(outer), None);
  rounds(&mut master, 3).await;
  assert_eq!(granted_on(&demands, lent), ["a"]);
  assert_eq!(demand(&demands, outer).state, DemandState::Lent);
  assert_eq!(adapted(&stand), ["vision stop a", "coder start a"]);

  // Given back: the lent engine yields and the caller's own comes back on the same card.
  demands.book.lock().unwrap().give_back(lent);
  rounds(&mut master, 3).await;
  assert_eq!(adapted(&stand), ["vision stop a", "coder start a", "coder stop a", "vision start a"]);
  let back = demand(&demands, outer);
  assert_eq!((back.state, granted_on(&demands, outer)), (DemandState::Granted, vec!["a".to_owned()]));
}

#[tokio::test]
async fn the_work_key_prefers_the_card_that_last_served_it() {
  let both: &[&str] = &["a", "b"];
  let (mut master, _stand, demands) =
    demanding(both, two_engines(), &[("vision", both)], &["vision a", "vision b"]).await;
  let holding = ask(&demands, "vision", None, None);
  let keyed = ask(&demands, "vision", None, Some("session-7"));
  rounds(&mut master, 1).await;
  assert_eq!(
    (granted_on(&demands, holding), granted_on(&demands, keyed)),
    (vec!["a".to_owned()], vec!["b".to_owned()])
  );
  demands.book.lock().unwrap().give_back(holding);
  demands.book.lock().unwrap().give_back(keyed);
  rounds(&mut master, 1).await;
  // Both cards stand idle, a first in the placement's order: the key goes back to b.
  let again = ask(&demands, "vision", None, Some("session-7"));
  let plain = ask(&demands, "vision", None, None);
  rounds(&mut master, 1).await;
  assert_eq!(
    (granted_on(&demands, again), granted_on(&demands, plain)),
    (vec!["b".to_owned()], vec!["a".to_owned()])
  );
}

#[tokio::test]
async fn the_work_key_leaves_its_card_only_while_that_card_is_in_use() {
  let both: &[&str] = &["a", "b"];
  let (mut master, _stand, demands) =
    demanding(both, two_engines(), &[("vision", both)], &["vision a", "vision b"]).await;
  let keyed = ask(&demands, "vision", None, Some("session-7"));
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, keyed), ["a"]);
  demands.book.lock().unwrap().give_back(keyed);
  rounds(&mut master, 1).await;

  // Another demand takes a first: the key's next demand goes to b rather than wait.
  let other = ask(&demands, "vision", None, None);
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, other), ["a"]);
  let again = ask(&demands, "vision", None, Some("session-7"));
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, again), ["b"]);
}

/// A master over two nodes with the vision engine standing on a alone, started from a record that says the
/// work key `session-7` was last granted on b, as a master restarted after that grant finds it.
async fn restarted_with_session_on_b() -> (Master, Arc<Stand>, Arc<Demands>) {
  let both: &[&str] = &["a", "b"];
  let (_, stand) = master_of(slave(9000.0, store_resident(), None, json!([])), both, None);
  *stand.declared.lock().unwrap() = two_engines();
  placed(&stand, &[("vision", both)]);
  stand.running.lock().unwrap().insert("vision a".into());
  let kept = json!({ "cards": [{ "workKey": "session-7", "nodeName": "b" }] });
  std::fs::write(stand.dir.join("work-cards.json"), kept.to_string()).unwrap();
  let mut master = Master::new(Arc::new(StandWorld(stand.clone())), stand.dir.join("card-rules.yaml"), 2.0);
  let demands = Arc::new(Demands::default());
  master.attach_demands(demands.clone());
  master.discover().await;
  rounds(&mut master, 2).await;
  (master, stand, demands)
}

#[tokio::test]
async fn a_restarted_master_brings_the_engine_up_again_on_the_card_its_work_key_was_last_granted_on() {
  let (mut master, stand, demands) = restarted_with_session_on_b().await;

  // The engine stands idle on a, and b is free: the key goes back to b and the engine is brought up there.
  let keyed = ask(&demands, "vision", None, Some("session-7"));
  let plain = ask(&demands, "vision", None, None);
  rounds(&mut master, 3).await;
  assert_eq!(
    (granted_on(&demands, keyed), granted_on(&demands, plain)),
    (vec!["b".to_owned()], vec!["a".to_owned()])
  );
  assert_eq!(adapted(&stand), ["vision start b"]);
}

#[tokio::test]
async fn a_work_key_whose_card_fails_to_start_its_engine_goes_where_the_engine_stands() {
  let (mut master, stand, demands) = restarted_with_session_on_b().await;
  stand.refused.lock().unwrap().insert("vision start b".into());

  let keyed = ask(&demands, "vision", None, Some("session-7"));
  rounds(&mut master, 4).await;
  assert_eq!(granted_on(&demands, keyed), ["a"]);
  assert_eq!(adapted(&stand), ["vision start b"]);

  // The grant on a is kept as the key's card from then on.
  let on_a = json!({ "cards": [{ "workKey": "session-7", "nodeName": "a" }] });
  kept_once(&stand, "work-cards.json", |kept| serde_json::from_str::<Value>(kept).unwrap() == on_a).await;
}

#[tokio::test]
async fn an_engine_in_use_is_never_stopped_for_its_own_tier_and_a_lower_tier_takes_its_card_and_gives_it_back()
 {
  let services = vec![
    declared("vision", 2.0, YieldBy::Process),
    declared("voice", 2.0, YieldBy::Turn),
    declared("bench", 1.0, YieldBy::Turn),
  ];
  let (mut master, stand, demands) =
    demanding(&["a"], services, &[("vision", &["a"])], &["vision a"]).await;
  let held = ask(&demands, "vision", None, None);
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, held), ["a"]);

  // A request of its own tier waits on the card for as long as the demand stands.
  *stand.answer.lock().unwrap() = slave(9000.0, store_resident(), None, json!([waiting(1, "voice", None)]));
  rounds(&mut master, 10).await;
  assert!(adapted(&stand).is_empty());
  assert_eq!(demand(&demands, held).state, DemandState::Granted);

  // The bench's background work, waiting or on the card, takes nothing from the demand.
  let mut queued = waiting(2, "bench", None);
  queued["background"] = json!(true);
  let mut using = ticket(3, "bench", true, None);
  using["inUse"] = json!(true);
  using["background"] = json!(true);
  for queue in [json!([queued]), json!([using])] {
    *stand.answer.lock().unwrap() = slave(9000.0, store_resident(), None, queue);
    rounds(&mut master, 2).await;
    assert!(adapted(&stand).is_empty());
    assert_eq!(demand(&demands, held).state, DemandState::Granted);
  }

  // The bench's ticket, a lower tier, stops it; the demand is told who took its card.
  *stand.answer.lock().unwrap() = slave(9000.0, store_resident(), None, json!([waiting(2, "bench", None)]));
  rounds(&mut master, 1).await;
  assert_eq!(adapted(&stand), ["vision stop a"]);
  let taken = demand(&demands, held);
  assert_eq!((taken.state, taken.taken.as_deref()), (DemandState::Waiting, Some("bench")));
  assert_eq!(taken.reason.unwrap().code, DemandWait::Held);

  // The bench gone, what it stopped comes back and the demand is granted there again: the round that takes
  // the stop's answer runs the start, and the round after takes the start's.
  *stand.answer.lock().unwrap() = slave(9000.0, store_resident(), None, json!([]));
  rounds(&mut master, 2).await;
  assert_eq!(adapted(&stand), ["vision stop a", "vision start a"]);
  let back = demand(&demands, held);
  assert_eq!((back.state, back.taken), (DemandState::Granted, None));
  assert_eq!(granted_on(&demands, held), ["a"]);
}

#[tokio::test]
async fn a_service_that_yields_by_its_turn_is_granted_where_it_stands_idle_and_never_started() {
  let both: &[&str] = &["a", "b"];
  let services = vec![declared("voice", 2.0, YieldBy::Turn)];
  let (mut master, stand, demands) =
    demanding(both, services, &[("voice", both)], &["voice a", "voice b"]).await;
  let first = ask(&demands, "voice", None, None);
  let second = ask(&demands, "voice", None, None);
  let third = ask(&demands, "voice", None, None);
  rounds(&mut master, 3).await;
  assert_eq!(
    (granted_on(&demands, first), granted_on(&demands, second)),
    (vec!["a".to_owned()], vec!["b".to_owned()])
  );
  assert_eq!(demand(&demands, third).state, DemandState::Waiting);
  assert!(adapted(&stand).is_empty());
  let instances = &master.state().services;
  assert!(instances.is_empty(), "no placement board is attached here: {instances:?}");
  demands.book.lock().unwrap().give_back(second);
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, third), ["b"]);
}

#[tokio::test]
async fn a_hand_over_is_not_given_back_and_a_lower_tier_brings_back_only_what_it_stopped() {
  let mut services = two_engines();
  services.push(declared("bench", 1.0, YieldBy::Turn));
  let (mut master, stand, demands) =
    demanding(&["a"], services, &[("vision", &["a"]), ("coder", &["a"])], &["vision a"]).await;
  // The coder comes up on a, as a placement starts it, and asks the card: the idle vision hands it over.
  *stand.answer.lock().unwrap() = slave(9000.0, store_resident(), None, json!([waiting(1, "coder", None)]));
  rounds(&mut master, 1).await;
  assert_eq!(adapted(&stand), ["vision stop a"]);
  stand.running.lock().unwrap().insert("coder a".into());
  let coder = ask(&demands, "coder", None, None);
  *stand.answer.lock().unwrap() = slave(9000.0, store_resident(), None, json!([]));
  master.discover().await;
  rounds(&mut master, 2).await;
  assert_eq!(granted_on(&demands, coder), ["a"]);
  // The coder's ticket gone, the vision stays down.
  assert_eq!(adapted(&stand), ["vision stop a"]);
  // The bench stops the coder in use, and once gone brings back the coder alone.
  *stand.answer.lock().unwrap() = slave(9000.0, store_resident(), None, json!([waiting(2, "bench", None)]));
  rounds(&mut master, 1).await;
  *stand.answer.lock().unwrap() = slave(9000.0, store_resident(), None, json!([]));
  rounds(&mut master, 2).await;
  assert_eq!(adapted(&stand), ["vision stop a", "coder stop a", "coder start a"]);
  assert_eq!(granted_on(&demands, coder), ["a"]);
}

#[tokio::test]
async fn a_stop_is_let_go_once_its_service_stands_again_by_its_health_or_by_a_placement() {
  let both: &[&str] = &["a", "b"];
  let (mut master, stand, demands) =
    demanding(both, two_engines(), &[("vision", both), ("coder", both)], &["vision a", "vision b"]).await;
  let board = Arc::new(Mutex::new(Board::default()));
  master.attach(board.clone());
  // The coder asks both cards: each idle vision hands its card over, and the hand-overs are kept once the
  // round after the stops answer takes them.
  *stand.answer.lock().unwrap() = slave(9000.0, store_resident(), None, json!([waiting(1, "coder", None)]));
  rounds(&mut master, 2).await;
  assert_eq!(adapted(&stand), ["vision stop a", "vision stop b"]);
  *stand.answer.lock().unwrap() = slave(9000.0, store_resident(), None, json!([]));
  let yields = "process-yields.json";
  kept_once(&stand, yields, |kept| kept.matches("\"kind\": \"handover\"").count() == 2).await;

  // Brought up on a by something else, its health answers running there: the stop is let go and it stands.
  stand.running.lock().unwrap().insert("vision a".into());
  master.discover().await;
  rounds(&mut master, 2).await;
  kept_once(&stand, yields, |kept| {
    !kept.contains("\"nodeName\": \"a\"") && kept.contains("\"nodeName\": \"b\"")
  })
  .await;
  assert!(master.state().events.iter().any(|event| event.code == "occupant-standing"));
  let first = ask(&demands, "vision", None, None);
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, first), ["a"]);

  // A placement stands it on b: its stop there is let go, and a demand is granted on it as it stands.
  stand.running.lock().unwrap().insert("vision b".into());
  board.lock().unwrap().stood.push(Stood {
    service: "vision".into(),
    node: "b".into(),
    health: AdapterAnswer {
      ok: true,
      node: Some("b".into()),
      state: Some("running".into()),
      address: Some("http://b.test/vision".into()),
      ..AdapterAnswer::default()
    },
  });
  let second = ask(&demands, "vision", None, None);
  rounds(&mut master, 1).await;
  kept_once(&stand, yields, |kept| !kept.contains("vision")).await;
  assert_eq!(granted_on(&demands, second), ["b"]);
  assert_eq!(demand(&demands, second).cards[0].address.as_deref(), Some("http://b.test/vision"));
  assert_eq!(adapted(&stand), ["vision stop a", "vision stop b"]);
}

/// A large engine and a small one of one tier, each yielding by its process and needing the card memory given.
fn sharing(engine_mib: u64, small_mib: u64) -> Vec<Declaration> {
  vec![
    Declaration {
      card_mib: engine_mib,
      ..declared("engine", 2.0, YieldBy::Process)
    },
    Declaration {
      card_mib: small_mib,
      ..declared("small", 2.0, YieldBy::Process)
    },
  ]
}

/// The card with the free memory given and the processes using it, each as its service and its memory.
fn using_card(free: f64, processes: &[(&str, f64)]) -> Value {
  let mut answer = slave(free, store_resident(), None, json!([]));
  answer["device"]["processes"] = processes
    .iter()
    .enumerate()
    .map(|(at, (service, used))| {
      json!({ "pid": at + 1, "name": "server", "serviceName": service, "usedMiB": used })
    })
    .collect();
  answer
}

#[tokio::test]
async fn a_service_that_fits_beside_what_stands_comes_up_beside_it_and_hands_nothing_over() {
  let (mut master, stand, demands) =
    demanding(&["a"], sharing(8600, 1200), &[("engine", &["a"]), ("small", &["a"])], &["engine a"]).await;
  *stand.answer.lock().unwrap() = using_card(1500.0, &[("engine", 8500.0)]);
  rounds(&mut master, 1).await;
  let engine = ask(&demands, "engine", None, None);
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, engine), ["a"]);

  // The small one fits in the card's free memory: brought up beside the engine, whose demand holds the card,
  // and granted there, nothing handed over.
  let small = ask(&demands, "small", None, None);
  rounds(&mut master, 3).await;
  assert_eq!(adapted(&stand), ["small start a"]);
  assert_eq!(granted_on(&demands, small), ["a"]);
  assert_eq!(granted_on(&demands, engine), ["a"]);

  // A third the reading would still hold does not fit: the small one stands before its memory shows.
  let mut services = sharing(8600, 1200);
  services.push(Declaration {
    card_mib: 1000,
    ..declared("third", 2.0, YieldBy::Process)
  });
  *stand.declared.lock().unwrap() = services;
  placed(&stand, &[("engine", &["a"]), ("small", &["a"]), ("third", &["a"])]);
  rounds(&mut master, 1).await;
  let third = ask(&demands, "third", None, None);
  rounds(&mut master, 3).await;
  assert_eq!(adapted(&stand), ["small start a"]);
  assert_eq!(demand(&demands, third).reason.unwrap().code, DemandWait::InUse);
}

#[tokio::test]
async fn an_engine_brought_back_beside_a_small_service_that_fits_leaves_it_standing() {
  let (mut master, stand, demands) =
    demanding(&["a"], sharing(8600, 1200), &[("engine", &["a"]), ("small", &["a"])], &["small a"]).await;
  // The engine's own process is still loading as it comes back: its memory counts free for it.
  *stand.answer.lock().unwrap() = using_card(5000.0, &[("small", 1200.0), ("engine", 4000.0)]);
  rounds(&mut master, 1).await;
  let engine = ask(&demands, "engine", None, None);
  rounds(&mut master, 3).await;
  assert_eq!(adapted(&stand), ["engine start a"]);
  assert_eq!(granted_on(&demands, engine), ["a"]);
  assert!(!said(&master, "occupant-stopped", "small"));
}

#[tokio::test]
async fn a_service_that_does_not_fit_waits_on_another_demand_and_takes_the_card_once_it_is_given_back() {
  let (mut master, stand, demands) =
    demanding(&["a"], sharing(8600, 1200), &[("engine", &["a"]), ("small", &["a"])], &["engine a"]).await;
  *stand.answer.lock().unwrap() = using_card(1000.0, &[("engine", 8500.0)]);
  rounds(&mut master, 1).await;
  let engine = ask(&demands, "engine", None, None);
  rounds(&mut master, 1).await;
  let small = ask(&demands, "small", None, None);
  rounds(&mut master, 2).await;
  assert!(adapted(&stand).is_empty());
  assert_eq!(demand(&demands, small).reason.unwrap().code, DemandWait::InUse);

  demands.book.lock().unwrap().give_back(engine);
  rounds(&mut master, 3).await;
  assert_eq!(adapted(&stand), ["engine stop a", "small start a"]);
  assert_eq!(granted_on(&demands, small), ["a"]);
}

/// A service as it declares itself, with the ceiling given.
fn capped(service: &str, yield_by: YieldBy, cards: u32) -> Declaration {
  Declaration {
    cards: Some(cards),
    ..declared(service, 2.0, yield_by)
  }
}

/// The service as the cluster shows it, its placement board standing in for the placer's.
fn shown(board: &Mutex<Board>, master: &Master, service: &str) -> PlacedService {
  if board.lock().unwrap().services.iter().all(|one| one.service_name != service) {
    board.lock().unwrap().services.push(PlacedService {
      service_name: service.into(),
      card_mib: 1000.0,
      priority: 10.0,
      tier: Some(2.0),
      yield_by: wire::YieldBy::Process,
      spread: wire::Spread::Many,
      alone: false,
      cards: None,
      cards_in_use: Vec::new(),
      node_names: Vec::new(),
      instances: Vec::new(),
      unsettled: None,
    });
  }
  master.state().services.into_iter().find(|one| one.service_name == service).unwrap()
}

#[tokio::test]
async fn a_service_at_its_ceiling_takes_no_other_card_and_its_demands_wait_in_line_until_one_of_its_own_frees()
 {
  let all: &[&str] = &["a", "b", "c"];
  let services = vec![capped("vision", YieldBy::Process, 2), declared("coder", 2.0, YieldBy::Process)];
  let (mut master, stand, demands) =
    demanding(all, services, &[("vision", all), ("coder", all)], &["vision a", "vision b", "vision c"])
      .await;
  let board = Arc::new(Mutex::new(Board::default()));
  master.attach(board.clone());
  let first = ask(&demands, "vision", None, None);
  let second = ask(&demands, "vision", None, None);
  rounds(&mut master, 1).await;
  assert_eq!(
    (granted_on(&demands, first), granted_on(&demands, second)),
    (vec!["a".to_owned()], vec!["b".to_owned()])
  );

  // Two cards in use, its ceiling: c, where it stands idle, is not granted it, and the line keeps its order.
  let third = ask(&demands, "vision", None, None);
  let fourth = ask(&demands, "vision", None, None);
  rounds(&mut master, 10).await;
  for id in [third, fourth] {
    let waiting = demand(&demands, id);
    assert_eq!(waiting.state, DemandState::Waiting);
    let reason = waiting.reason.unwrap();
    assert_eq!(reason.code, DemandWait::Ceiling);
    assert!(reason.text.contains("ceiling is 2: a, b"), "{}", reason.text);
  }
  assert!(adapted(&stand).is_empty());
  assert_eq!(shown(&board, &master, "vision").cards_in_use, ["a", "b"]);

  // The card it leaves is the other engine's to take, its idle vision handed over.
  let coder = ask(&demands, "coder", None, None);
  rounds(&mut master, 3).await;
  assert_eq!(granted_on(&demands, coder), ["c"]);
  assert_eq!(adapted(&stand), ["vision stop c", "coder start c"]);
  assert_eq!(shown(&board, &master, "coder").cards_in_use, ["c"]);

  // One of its own given back: the next in line takes that card, the one after it still waits.
  assert!(demands.book.lock().unwrap().give_back(first));
  rounds(&mut master, 2).await;
  assert_eq!(granted_on(&demands, third), ["a"]);
  assert_eq!(demand(&demands, fourth).reason.unwrap().code, DemandWait::Ceiling);
  assert_eq!(adapted(&stand), ["vision stop c", "coder start c"]);
}

#[tokio::test]
async fn a_better_rank_takes_a_card_of_its_own_engine_with_no_engine_stopped_and_the_loser_comes_back() {
  let (mut master, stand, demands) = demanding(
    &["a"],
    vec![capped("vision", YieldBy::Process, 3)],
    &[("vision", &["a"])],
    &["vision a"],
  )
  .await;
  let low = ask_ranked(&demands, "vision", 1, None, "low");
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, low), ["a"]);

  let high = ask_ranked(&demands, "vision", 0, None, "high");
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, high), ["a"]);
  let lost = demand(&demands, low);
  assert_eq!(
    (lost.state, lost.taken.as_deref(), lost.outranked),
    (DemandState::Waiting, Some("high"), true)
  );
  assert!(adapted(&stand).is_empty(), "the engine stays up: {:?}", adapted(&stand));
  let said = master.state().events;
  assert!(
    said.iter().any(|note| note.code == "card-outranked" && note.text.contains("low")),
    "{said:?}"
  );

  // Nothing more moves while the better rank holds it.
  rounds(&mut master, 5).await;
  assert_eq!(granted_on(&demands, high), ["a"]);
  assert_eq!(demand(&demands, low).reason.unwrap().code, DemandWait::InUse);

  assert!(demands.book.lock().unwrap().give_back(high));
  rounds(&mut master, 1).await;
  let back = demand(&demands, low);
  assert_eq!((back.state, back.taken, back.outranked), (DemandState::Granted, None, false));
  assert!(adapted(&stand).is_empty());
}

#[tokio::test]
async fn a_better_rank_for_the_other_engine_stops_the_one_standing_as_a_hand_over() {
  let (mut master, stand, demands) =
    demanding(&["a"], two_engines(), &[("vision", &["a"]), ("coder", &["a"])], &["vision a"]).await;
  let low = ask_ranked(&demands, "vision", 1, None, "low");
  rounds(&mut master, 1).await;
  let high = ask_ranked(&demands, "coder", 0, None, "high");
  rounds(&mut master, 3).await;
  assert_eq!(adapted(&stand), ["vision stop a", "coder start a"]);
  assert_eq!(granted_on(&demands, high), ["a"]);
  assert_eq!(demand(&demands, low).taken.as_deref(), Some("high"));

  // Once it is given back the loser's engine is brought up again for it, its seat in the line kept.
  assert!(demands.book.lock().unwrap().give_back(high));
  rounds(&mut master, 3).await;
  assert_eq!(adapted(&stand), ["vision stop a", "coder start a", "coder stop a", "vision start a"]);
  assert_eq!(granted_on(&demands, low), ["a"]);
}

#[tokio::test]
async fn a_hand_over_goes_on_while_the_write_of_its_record_is_stuck() {
  let (mut master, stand, demands) =
    demanding(&["a"], two_engines(), &[("vision", &["a"]), ("coder", &["a"])], &["vision a"]).await;
  ask_ranked(&demands, "vision", 1, None, "low");
  rounds(&mut master, 1).await;
  // Declared after the master, so a failing assertion frees the write before the master's drop waits on it.
  let held = HeldWrite::at(&stand.dir.join("process-yields.partial"), Duration::from_secs(20));
  ask_ranked(&demands, "coder", 0, None, "high");
  rounds(&mut master, 3).await;
  assert_eq!(adapted(&stand), ["vision stop a", "coder start a"]);
  let (still_held, kept) = held.release();
  assert!(still_held, "the rounds waited on the stuck write");
  assert!(kept.contains("\"kind\": \"handover\""), "{kept}");
}

#[tokio::test]
async fn demands_of_one_rank_wait_in_the_order_asked_and_nothing_is_taken_between_them() {
  let (mut master, stand, demands) = demanding(
    &["a"],
    vec![declared("vision", 2.0, YieldBy::Process)],
    &[("vision", &["a"])],
    &["vision a"],
  )
  .await;
  let first = ask_ranked(&demands, "vision", 1, None, "first");
  rounds(&mut master, 1).await;
  let second = ask(&demands, "vision", None, None);
  rounds(&mut master, 3).await;
  assert_eq!(granted_on(&demands, first), ["a"]);
  assert_eq!(demand(&demands, first).taken, None);
  assert_eq!(demand(&demands, second).reason.unwrap().code, DemandWait::InUse);
  assert_eq!(demand(&demands, second).rank, 1, "a demand naming no rank stands at one");
  assert!(adapted(&stand).is_empty());
}

#[tokio::test]
async fn no_rank_takes_a_card_a_claim_or_the_bench_holds_and_a_claim_takes_a_card_from_any_rank() {
  let services = vec![declared("vision", 2.0, YieldBy::Process), declared("bench", 1.0, YieldBy::Turn)];
  let both: &[&str] = &["a", "b"];
  let (mut master, stand, demands) =
    demanding(both, services, &[("vision", both)], &["vision a", "vision b"]).await;
  let on_a = ask_ranked(&demands, "vision", 0, None, "best-on-a");
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, on_a), ["a"]);

  // A claim stops the engine under a demand of the best rank, as ever; so does the bench's ticket.
  stand
    .answers
    .lock()
    .unwrap()
    .insert("a".into(), slave(9000.0, store_resident(), Some("trainer"), json!([])));
  rewrite_rules(
    &stand,
    &format!(
      "{RULES}\noccupants:\n  - {{ name: trainer, claims: true, first: true, tier: 0, seen_by: {{ tickets: true }}, ram_free: 0 }}\n"
    ),
  );
  rounds(&mut master, 1).await;
  assert_eq!(adapted(&stand), ["vision stop a"]);
  assert_eq!(demand(&demands, on_a).taken.as_deref(), Some("trainer"));
  assert!(!demand(&demands, on_a).outranked, "a claim is no rank's");

  // b is held by the bench's ticket: a demand of the best rank is granted neither card.
  stand
    .answers
    .lock()
    .unwrap()
    .insert("b".into(), slave(9000.0, store_resident(), None, json!([waiting(2, "bench", None)])));
  let best = ask_ranked(&demands, "vision", 0, None, "best");
  rounds(&mut master, 2).await;
  assert!(granted_on(&demands, best).is_empty());
  assert_eq!(demand(&demands, best).reason.unwrap().code, DemandWait::Held);
  assert_eq!(demand(&demands, on_a).taken.as_deref(), Some("trainer"));
}

#[tokio::test]
async fn a_better_rank_at_its_ceiling_takes_a_card_its_service_uses_and_never_a_further_one() {
  let all: &[&str] = &["a", "b", "c"];
  let services = vec![capped("vision", YieldBy::Process, 2)];
  let (mut master, stand, demands) =
    demanding(all, services, &[("vision", all)], &["vision a", "vision b", "vision c"]).await;
  let first = ask_ranked(&demands, "vision", 1, None, "first");
  let second = ask_ranked(&demands, "vision", 2, None, "second");
  rounds(&mut master, 1).await;
  let high = ask_ranked(&demands, "vision", 0, None, "high");
  rounds(&mut master, 1).await;
  // the worst rank loses, on a card its service uses, and c stays above the ceiling
  assert_eq!(granted_on(&demands, high), ["b"]);
  assert_eq!(granted_on(&demands, first), ["a"]);
  assert_eq!(demand(&demands, second).taken.as_deref(), Some("high"));
  assert!(adapted(&stand).is_empty());
}

#[tokio::test]
async fn a_pool_holds_its_demands_to_its_limit_of_each_service_and_no_other_demand_waits_for_it() {
  let all: &[&str] = &["a", "b", "c"];
  let services = vec![declared("vision", 2.0, YieldBy::Process), declared("coder", 2.0, YieldBy::Process)];
  let (mut master, stand, demands) =
    demanding(all, services, &[("vision", all), ("coder", all)], &["vision a", "vision b", "vision c"])
      .await;
  let first = ask_ranked(&demands, "vision", 1, Some(("mine", 1)), "first");
  let second = ask_ranked(&demands, "vision", 1, Some(("mine", 1)), "second");
  let other = ask_ranked(&demands, "vision", 1, None, "other");
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, first), ["a"]);
  assert!(granted_on(&demands, second).is_empty());
  let reason = demand(&demands, second).reason.unwrap();
  assert_eq!(reason.code, DemandWait::Pool);
  assert!(
    reason.text.contains("the pool mine uses 1 cards of vision and its limit is 1: a"),
    "{}",
    reason.text
  );
  assert_eq!(granted_on(&demands, other), ["b"], "a demand of no pool is not held back");

  // The limit is of each service: the other engine's demand of the pool has a card of its own.
  let on_coder = ask_ranked(&demands, "coder", 1, Some(("mine", 1)), "on-coder");
  rounds(&mut master, 2).await;
  assert_eq!(granted_on(&demands, on_coder), ["c"]);
  assert_eq!(adapted(&stand), ["vision stop c", "coder start c"]);

  // A card of the pool given back opens the limit to the next of it.
  assert!(demands.book.lock().unwrap().give_back(first));
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, second), ["a"]);
}

#[tokio::test]
async fn a_demand_asked_within_takes_its_outers_rank_and_pool_and_loses_its_shared_card_with_it() {
  let (mut master, stand, demands) = demanding(
    &["a"],
    vec![declared("vision", 2.0, YieldBy::Process)],
    &[("vision", &["a"])],
    &["vision a"],
  )
  .await;
  let outer = ask_ranked(&demands, "vision", 2, Some(("mine", 1)), "outer");
  rounds(&mut master, 1).await;
  let beside = ask(&demands, "vision", Some(outer), None);
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, beside), ["a"]);
  let told = demand(&demands, beside);
  assert_eq!((told.rank, told.pool.map(|pool| pool.key)), (2, Some("mine".to_owned())));

  // Both lose the card to a better rank, the card holding every demand on it to the same rank.
  let high = ask_ranked(&demands, "vision", 1, None, "high");
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, high), ["a"]);
  assert_eq!(demand(&demands, outer).taken.as_deref(), Some("high"));
  assert_eq!(demand(&demands, beside).taken.as_deref(), Some("high"));
  assert!(adapted(&stand).is_empty());
}

#[tokio::test]
async fn a_demand_outranked_uses_no_card_of_its_pool_or_its_ceiling() {
  let (mut master, _stand, demands) = demanding(
    &["a", "b"],
    vec![capped("vision", YieldBy::Process, 1)],
    &[("vision", &["a", "b"])],
    &["vision a", "vision b"],
  )
  .await;
  let board = Arc::new(Mutex::new(Board::default()));
  master.attach(board.clone());
  let low = ask_ranked(&demands, "vision", 2, Some(("mine", 1)), "low");
  rounds(&mut master, 1).await;
  let high = ask_ranked(&demands, "vision", 1, None, "high");
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, high), ["a"]);
  assert_eq!(shown(&board, &master, "vision").cards_in_use, ["a"]);
  // The next of its pool may have the card its pool no longer holds; the ceiling keeps it waiting on it.
  let next = ask_ranked(&demands, "vision", 2, Some(("mine", 1)), "next");
  rounds(&mut master, 1).await;
  assert_eq!(demand(&demands, next).reason.unwrap().code, DemandWait::Ceiling);
  assert_eq!(demand(&demands, low).reason.unwrap().code, DemandWait::Ceiling);
}

#[tokio::test]
async fn a_return_start_that_keeps_failing_is_the_reason_a_demand_reads_rather_than_starting() {
  let (mut master, stand, demands) = demanding(
    &["a"],
    vec![declared("vision", 2.0, YieldBy::Process)],
    &[("vision", &["a"])],
    &["vision a"],
  )
  .await;
  // the bench's ticket stops it, and once it is gone the start back fails
  *stand.answer.lock().unwrap() = slave(9000.0, store_resident(), None, json!([waiting(2, "bench", None)]));
  *stand.declared.lock().unwrap() =
    vec![declared("vision", 2.0, YieldBy::Process), declared("bench", 1.0, YieldBy::Turn)];
  rounds(&mut master, 2).await;
  assert_eq!(adapted(&stand), ["vision stop a"]);
  stand.refused.lock().unwrap().insert("vision start a".into());
  *stand.answer.lock().unwrap() = slave(9000.0, store_resident(), None, json!([]));
  rounds(&mut master, 3).await;
  let waiting_one = ask(&demands, "vision", None, None);
  rounds(&mut master, 3).await;
  let reason = demand(&demands, waiting_one).reason.unwrap();
  assert_eq!(reason.code, DemandWait::StartFailed);
  assert!(reason.text.contains("the helper is missing"), "{}", reason.text);

  // Once it starts the demand is granted and the failure is forgotten.
  stand.refused.lock().unwrap().clear();
  rounds(&mut master, 3).await;
  assert_eq!(granted_on(&demands, waiting_one), ["a"]);
}

#[tokio::test]
async fn a_lost_nodes_last_reading_counts_toward_no_ceiling_and_the_node_counts_again_once_it_is_read() {
  let all: &[&str] = &["a", "b", "c"];
  let services = vec![capped("vision", YieldBy::Process, 2)];
  let (mut master, stand, demands) =
    demanding(all, services, &[("vision", all)], &["vision a", "vision b", "vision c"]).await;
  let board = Arc::new(Mutex::new(Board::default()));
  master.attach(board.clone());
  let mut using = ticket(1, "vision", true, None);
  using["inUse"] = json!(true);
  let in_use_on_c = slave(9000.0, store_resident(), None, json!([using]));
  stand.answers.lock().unwrap().insert("c".into(), in_use_on_c.clone());
  rounds(&mut master, 1).await;
  assert_eq!(shown(&board, &master, "vision").cards_in_use, ["c"]);

  // c is lost with its turn in use in its last reading: that card counts no more, so both others are open.
  let gone = json!({ "error": "no answer" });
  stand.answers.lock().unwrap().insert("c".into(), gone.clone());
  rounds(&mut master, 1).await;
  assert_eq!(shown(&board, &master, "vision").cards_in_use, Vec::<String>::new());
  let first = ask(&demands, "vision", None, None);
  let second = ask(&demands, "vision", None, None);
  let third = ask(&demands, "vision", None, None);
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, first), ["a"]);
  assert_eq!(granted_on(&demands, second), ["b"]);
  let reason = demand(&demands, third).reason.unwrap();
  assert_eq!(reason.code, DemandWait::Ceiling);
  assert!(reason.text.contains("uses 2 cards and its ceiling is 2: a, b"), "{}", reason.text);

  // c comes back still holding it: above its ceiling, nothing is taken, and it is given only what it uses.
  stand.answers.lock().unwrap().insert("c".into(), in_use_on_c);
  rounds(&mut master, 1).await;
  assert_eq!(shown(&board, &master, "vision").cards_in_use, ["a", "b", "c"]);
  assert_eq!(granted_on(&demands, first), ["a"]);
  assert_eq!(granted_on(&demands, second), ["b"]);
  assert_eq!(granted_on(&demands, third), ["c"]);
  assert!(adapted(&stand).is_empty());
  assert!(demands.book.lock().unwrap().give_back(third));
  let fourth = ask(&demands, "vision", None, None);
  assert!(demands.book.lock().unwrap().give_back(first));
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, fourth), ["c"]);

  // A demand's seat is the master's own word: it counts on a node lost with it granted there.
  stand.answers.lock().unwrap().insert("b".into(), gone);
  rounds(&mut master, 1).await;
  assert!(shown(&board, &master, "vision").cards_in_use.contains(&"b".to_owned()));
}

#[tokio::test]
async fn a_lent_card_counts_for_the_service_it_is_lent_to_and_comes_back_once_the_callers_is_below_its_ceiling()
 {
  let all: &[&str] = &["a", "b", "c"];
  let services = vec![
    capped("vision", YieldBy::Process, 1),
    capped("coder", YieldBy::Process, 2),
    declared("voice", 2.0, YieldBy::Process),
  ];
  let (mut master, stand, demands) = demanding(
    all,
    services,
    &[("vision", all), ("coder", all), ("voice", all)],
    &["vision a", "coder b", "voice c"],
  )
  .await;
  let voice = ask(&demands, "voice", None, None);
  let coder = ask(&demands, "coder", None, None);
  let outer = ask(&demands, "vision", None, None);
  rounds(&mut master, 1).await;
  assert_eq!(
    [granted_on(&demands, voice), granted_on(&demands, coder), granted_on(&demands, outer)],
    [["c"], ["b"], ["a"]]
  );

  // Every card in use and the coder below its ceiling: the caller's card is lent to it.
  let inner = ask(&demands, "coder", Some(outer), None);
  rounds(&mut master, 3).await;
  assert_eq!(granted_on(&demands, inner), ["a"]);
  assert_eq!(demand(&demands, outer).state, DemandState::Lent);
  assert_eq!(adapted(&stand), ["vision stop a", "coder start a"]);

  // c freed: the lent card counts for the coder, at its ceiling of two, and no longer for the vision, which
  // takes c though asked after the coder.
  demands.book.lock().unwrap().give_back(voice);
  let later = ask(&demands, "coder", None, None);
  let vision = ask(&demands, "vision", None, None);
  rounds(&mut master, 3).await;
  let waiting = demand(&demands, later);
  assert_eq!(waiting.reason.unwrap().code, DemandWait::Ceiling);
  assert_eq!(granted_on(&demands, vision), ["c"]);
  assert_eq!(adapted(&stand), ["vision stop a", "coder start a", "voice stop c", "vision start c"]);

  // The lent demand given back: the vision uses c, its ceiling, so the caller's card waits on it.
  demands.book.lock().unwrap().give_back(inner);
  rounds(&mut master, 3).await;
  let owed = demand(&demands, outer);
  assert_eq!(owed.state, DemandState::Lent);
  assert_eq!(owed.reason.unwrap().code, DemandWait::Ceiling);
  assert_eq!(adapted(&stand).len(), 4);

  // c given back: the caller's card comes back to it, and the coder waiting takes c.
  demands.book.lock().unwrap().give_back(vision);
  rounds(&mut master, 3).await;
  assert_eq!(
    (demand(&demands, outer).state, granted_on(&demands, outer)),
    (DemandState::Granted, vec!["a".to_owned()])
  );
  assert_eq!(granted_on(&demands, later), ["c"]);
  let moved = adapted(&stand);
  for one in ["coder stop a", "vision start a", "vision stop c", "coder start c"] {
    assert!(moved[4..].iter().any(|done| done == one), "{moved:?}");
  }
}

#[tokio::test]
async fn the_master_makes_no_room_for_a_ticket_that_would_put_its_service_above_its_ceiling() {
  let (mut master, stand) = master_of(slave(1500.0, store_resident(), None, json!([])), &["a", "b"], None);
  *stand.declared.lock().unwrap() = vec![capped("voice", YieldBy::Turn, 1)];
  let mut using = ticket(1, "voice", true, None);
  using["inUse"] = json!(true);
  stand
    .answers
    .lock()
    .unwrap()
    .insert("a".into(), slave(1500.0, store_resident(), None, json!([using])));
  stand
    .answers
    .lock()
    .unwrap()
    .insert("b".into(), slave(1500.0, store_resident(), None, asking(2)));
  master.discover().await;
  master.poll().await;
  master.poll().await;
  assert!(sent(&stand, "evict").is_empty());
  let said = master.state().events;
  assert!(
    said
      .iter()
      .any(|event| event.code == "ticket-held" && event.text.contains("its ceiling is 1: a")),
    "{said:?}"
  );

  // Its turn on a rests: below its ceiling, b is made room on.
  stand
    .answers
    .lock()
    .unwrap()
    .insert("a".into(), slave(1500.0, store_resident(), None, json!([])));
  master.poll().await;
  let evicted = sent(&stand, "evict");
  assert_eq!(evicted.len(), 1, "{evicted:?}");
  assert!(evicted[0].contains("/card-units/model%2Fstore"), "{evicted:?}");
}

#[tokio::test]
async fn a_start_that_never_answers_holds_no_round_and_a_claim_meanwhile_stops_the_occupant_there() {
  let (_, stand) = master_of(slave(9000.0, store_resident(), None, json!([])), &["a"], None);
  *stand.declared.lock().unwrap() = vec![
    declared("vision", 2.0, YieldBy::Process),
    declared("coder", 2.0, YieldBy::Process),
    declared("trainer", 0.5, YieldBy::Turn),
  ];
  placed(&stand, &[("vision", &["a"]), ("coder", &["a"])]);
  stand.running.lock().unwrap().insert("vision a".into());
  // The coder was stopped to yield a, and nothing that made it yield stands: its start is held by the test.
  let yields = json!({ "stopped": [
    { "serviceName": "coder", "nodeName": "a", "reason": "trainer claims the card", "kind": "yield" },
  ] });
  std::fs::write(stand.dir.join("process-yields.json"), yields.to_string()).unwrap();
  let gate = Arc::new(tokio::sync::Notify::new());
  stand.gates.lock().unwrap().insert("coder start a".into(), gate.clone());
  let mut master = Master::new(Arc::new(StandWorld(stand.clone())), stand.dir.join("card-rules.yaml"), 2.0);
  let demands = Arc::new(Demands::default());
  master.attach_demands(demands.clone());
  master.discover().await;
  let reads = || {
    stand
      .commands
      .lock()
      .unwrap()
      .iter()
      .filter(|command| command.ends_with("/card"))
      .count()
  };
  rounds(&mut master, 1).await;
  let coder = ask(&demands, "coder", None, None);

  // Every round reads the node while the start hangs, the start is run once, and a demand of the coder waits
  // on it, starting there.
  let before = reads();
  rounds(&mut master, 5).await;
  assert_eq!(reads(), before + 5);
  assert_eq!(adapted(&stand), ["coder start a"]);
  let waiting = demand(&demands, coder);
  assert_eq!(waiting.state, DemandState::Waiting);
  assert_eq!(waiting.reason.unwrap().code, DemandWait::Starting);

  // A claim of a lower tier comes while it hangs: the vision standing there is stopped for it.
  *stand.answer.lock().unwrap() = slave(9000.0, store_resident(), Some("trainer"), json!([]));
  rounds(&mut master, 2).await;
  assert_eq!(reads(), before + 7);
  assert_eq!(adapted(&stand), ["coder start a", "vision stop a"]);
  assert!(said(&master, "occupant-stopped", "vision"));
  assert!(!said(&master, "occupant-started", "coder"));

  // The start answers at last: the round after takes it, and the coder, standing now, yields to the claim
  // as well.
  gate.notify_one();
  rounds(&mut master, 3).await;
  assert!(said(&master, "occupant-started", "coder"));
  assert!(said(&master, "occupant-stopped", "coder"));
  assert_eq!(adapted(&stand), ["coder start a", "vision stop a", "coder stop a"]);
}

/// The time a stand-in caller's call on a demand comes and is answered, in epoch milliseconds.
static CALLED_AT: AtomicI64 = AtomicI64::new(0);

fn called_at() -> i64 {
  CALLED_AT.load(Ordering::SeqCst)
}

#[tokio::test]
async fn a_demand_whose_caller_falls_silent_past_its_lease_is_given_back_and_one_without_a_lease_never_is()
{
  let one: &[&str] = &["a"];
  let (mut master, stand, demands) =
    demanding(one, vec![declared("vision", 2.0, YieldBy::Process)], &[("vision", one)], &["vision a"])
      .await;
  let at = |seconds: f64| *stand.clock.lock().unwrap() = seconds;

  // Asked at 1000s with a lease of five seconds, and granted; a demand naming none waits behind it.
  let leased = DemandAsk {
    service_name: "vision".into(),
    count: None,
    within: None,
    work_key: None,
    reference: Some("painting".into()),
    rank: None,
    pool: None,
    lease_ms: Some(5000),
    wait_ms: None,
  };
  let held = demands.book.lock().unwrap().ask(&leased, 1_000_000).unwrap().id;
  let unleased = ask(&demands, "vision", None, None);
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, held), ["a"]);
  assert_eq!(demand(&demands, held).lease_ms, Some(5000));
  assert_eq!(demand(&demands, unleased).state, DemandState::Waiting);

  // A call held open on it keeps it however long the call is held.
  CALLED_AT.store(1_001_000, Ordering::SeqCst);
  let (_, call) = demands.call(held, called_at).unwrap();
  at(1100.0);
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, held), ["a"]);

  // Answered at 1100s, the lease runs from then: kept until five seconds have passed with no call on it.
  CALLED_AT.store(1_100_000, Ordering::SeqCst);
  drop(call);
  at(1104.999);
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, held), ["a"]);
  assert!(!said(&master, "demand-lapsed", "vision"));

  // Its caller silent past the lease: given back without it, said, and its card goes to the one waiting.
  at(1105.0);
  rounds(&mut master, 1).await;
  assert!(!demands.book.lock().unwrap().held.contains_key(&held));
  assert!(demands.call(held, called_at).is_none());
  assert!(said(&master, "demand-lapsed", "vision"));
  assert_eq!(granted_on(&demands, unleased), ["a"]);

  // A demand that names no lease stands through any silence.
  at(1_000_000.0);
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, unleased), ["a"]);
}

/// A ticket the slave holds back behind the demands of the services named (docs/node-arbiter.md, 「Places of
/// the master's demands」).
fn held_back(id: i64, service: &str, behind: &[&str]) -> Value {
  let mut one = waiting(id, service, None);
  one["waitsFor"] = json!(behind);
  one
}

/// Every places hand the master sent with its reads.
fn places_handed(stand: &Stand) -> Vec<String> {
  stand
    .commands
    .lock()
    .unwrap()
    .iter()
    .filter(|command| command.contains("/card/places"))
    .cloned()
    .collect()
}

#[tokio::test]
async fn a_later_request_of_its_tier_never_passes_a_waiting_demand_whose_service_comes_back_seated() {
  let services = vec![declared("painter", 2.0, YieldBy::Process), declared("voice", 2.0, YieldBy::Turn)];
  let (mut master, stand, demands) =
    demanding(&["a"], services, &[("painter", &["a"]), ("voice", &["a"])], &["painter a"]).await;
  // The voice asks the card while the painter stands idle: the painter goes down for it.
  *stand.answer.lock().unwrap() = slave(9000.0, store_resident(), None, json!([waiting(1, "voice", None)]));
  rounds(&mut master, 2).await;
  assert_eq!(adapted(&stand), ["painter stop a"]);

  // A demand for the painter waits behind the voice's turn in use, and the card is handed its place.
  let mut speaking = ticket(1, "voice", true, None);
  speaking["inUse"] = json!(true);
  *stand.answer.lock().unwrap() = slave(9000.0, store_resident(), None, json!([speaking]));
  let draw = ask(&demands, "painter", None, None);
  rounds(&mut master, 2).await;
  assert_eq!(demand(&demands, draw).reason.unwrap().code, DemandWait::InUse);
  let handed = places_handed(&stand);
  assert!(
    handed.last().is_some_and(
      |hand| hand.contains(r#""serviceName":"painter""#) && hand.contains(r#""granted":false"#)
    ),
    "{handed:?}"
  );

  // The voice's turn ends, and its next request comes while the painter is brought back: the slave holds it
  // behind the painter's place, the painter is not stopped for it, and the demand is granted.
  *stand.answer.lock().unwrap() = slave(9000.0, store_resident(), None, json!([]));
  rounds(&mut master, 1).await;
  *stand.answer.lock().unwrap() =
    slave(9000.0, store_resident(), None, json!([held_back(2, "voice", &["painter"])]));
  rounds(&mut master, 3).await;
  assert_eq!(adapted(&stand), ["painter stop a", "painter start a"]);
  assert_eq!(granted_on(&demands, draw), ["a"]);
  let handed = places_handed(&stand);
  assert!(handed.last().is_some_and(|hand| hand.contains(r#""granted":true"#)), "{handed:?}");

  // Given back, the place goes with it: the card is handed no places once, then none at all.
  assert!(demands.book.lock().unwrap().give_back(draw));
  rounds(&mut master, 3).await;
  let handed = places_handed(&stand);
  assert!(handed.last().is_some_and(|hand| hand.contains(r#"{"places":[]}"#)), "{handed:?}");
  let count = handed.len();
  rounds(&mut master, 2).await;
  assert_eq!(places_handed(&stand).len(), count);
}

#[tokio::test]
async fn a_card_is_handed_the_place_that_holds_it_and_the_one_that_waits_for_it_together() {
  let services = vec![declared("painter", 2.0, YieldBy::Process), declared("voice", 2.0, YieldBy::Turn)];
  let (mut master, stand, demands) =
    demanding(&["a"], services, &[("painter", &["a"]), ("voice", &["a"])], &["voice a"]).await;
  let speak = ask(&demands, "voice", None, None);
  rounds(&mut master, 2).await;
  assert_eq!(granted_on(&demands, speak), ["a"]);

  let draw = ask(&demands, "painter", None, None);
  rounds(&mut master, 2).await;
  assert_eq!(demand(&demands, draw).reason.unwrap().code, DemandWait::InUse);
  let handed = places_handed(&stand);
  let hand = handed.last().unwrap();
  let start = hand.find(r#"{"places":"#).unwrap();
  let body: Value = serde_json::Deserializer::from_str(&hand[start..]).into_iter().next().unwrap().unwrap();
  let mut places: Vec<(&str, bool)> = body["places"]
    .as_array()
    .unwrap()
    .iter()
    .map(|place| (place["serviceName"].as_str().unwrap(), place["granted"].as_bool().unwrap()))
    .collect();
  places.sort_unstable();
  assert_eq!(places, [("painter", false), ("voice", true)]);
}

#[tokio::test]
async fn a_claimants_ticket_held_behind_a_running_demand_takes_nothing_from_it_until_the_slave_admits_it() {
  let services = vec![declared("painter", 2.0, YieldBy::Process)];
  let (mut master, stand, demands) =
    demanding(&["a"], services, &[("painter", &["a"])], &["painter a"]).await;
  rewrite_rules(
    &stand,
    &format!(
      "occupants:\n  - {{ name: tester, claims: true, first: true, tier: 0, seen_by: {{ tickets: true }}, ram_free: 0 }}\n{}",
      RULES.trim_start()
    ),
  );
  let draw = ask(&demands, "painter", None, None);
  rounds(&mut master, 1).await;
  assert_eq!(granted_on(&demands, draw), ["a"]);

  // The claimant asks while the draw runs: the slave holds its ticket behind the draw's place.
  *stand.answer.lock().unwrap() =
    slave(9000.0, store_resident(), None, json!([held_back(3, "tester", &["painter"])]));
  rounds(&mut master, 5).await;
  assert!(adapted(&stand).is_empty());
  assert_eq!(demand(&demands, draw).state, DemandState::Granted);

  // Admitted, its bound passed or the place gone, it takes the card as any claimant does.
  *stand.answer.lock().unwrap() =
    slave(9000.0, store_resident(), None, json!([waiting(3, "tester", None)]));
  rounds(&mut master, 2).await;
  assert_eq!(adapted(&stand), ["painter stop a"]);
  assert_eq!(demand(&demands, draw).taken.as_deref(), Some("tester"));
}

#[tokio::test]
async fn a_demand_is_not_judged_on_a_node_no_group_chooses_and_says_which() {
  let (mut master, stand) = master_of(slave(9000.0, store_resident(), None, json!([])), &["a"], None);
  *stand.declared.lock().unwrap() = vec![declared("painter", 2.0, YieldBy::Process)];
  placed(&stand, &[("painter", &["a"])]);
  stand.roles.lock().unwrap().insert("a".into(), "other".into());
  let demands = Arc::new(Demands::default());
  master.attach_demands(demands.clone());
  master.discover().await;
  rounds(&mut master, 2).await;
  let draw = ask(&demands, "painter", None, None);
  rounds(&mut master, 2).await;

  let waiting = demand(&demands, draw);
  assert!(waiting.cards.is_empty());
  let reason = waiting.reason.expect("it waits").text;
  assert!(reason.contains("no declaration gives a its reserve_mib"), "{reason}");
}

#[tokio::test]
async fn a_waiting_demand_ends_once_nothing_lists_machines() {
  let (mut master, stand, demands) = demanding(&["a"], two_engines(), &[("coder", &["a"])], &[]).await;
  let waiting = ask(&demands, "coder", None, None);
  assert!(demands.book.lock().unwrap().end_unplaceable(waiting, 1000).is_none());

  *stand.vacant.lock().unwrap() = true;
  master.discover().await;

  let mut book = demands.book.lock().unwrap();
  let (code, _) = book.end_unplaceable(waiting, 1000).expect("the demand is ended");
  assert_eq!(code, bmo_arbiter_client::ErrorCode::NoPlace);
  assert!(book.held.is_empty());
}
