use super::*;

fn answer(free: f64) -> Value {
  slave(free, store_resident(), None, json!([]))
}

fn names(master: &Master) -> Vec<String> {
  master.state().nodes.into_iter().map(|node| node.name).collect()
}

fn noted(master: &Master, code: &str) -> usize {
  master.state().events.iter().filter(|event| event.code == code).count()
}

/// The slaves answering anew after the clock moves, and one round read.
async fn polled_later(master: &mut Master, stand: &Stand, free: f64) {
  *stand.answer.lock().unwrap() = answer(free);
  *stand.clock.lock().unwrap() += 60.0;
  master.poll().await;
}

fn assert_read_anew(master: &Master, free: f64, at_ms: i64) {
  for node in master.state().nodes {
    assert_eq!(node.link.state, LinkState::Connected, "{}", node.name);
    assert_eq!(node.link.read_at, Some(at_ms), "{}", node.name);
    assert_eq!(node.cards[0].free_mib, Some(free), "{}", node.name);
  }
}

#[tokio::test]
async fn a_list_that_does_not_read_keeps_the_machines_and_says_so_once() {
  let (mut master, stand) = master_of(answer(3000.0), &["a", "b"], None);
  master.discover().await;
  assert_eq!(noted(&master, "machines-read"), 0);

  *stand.list_fault.lock().unwrap() = Some("restarting".into());
  *stand.clock.lock().unwrap() += 60.0;
  master.discover().await;
  master.discover().await;

  let said = master.state().master;
  assert_eq!(
    (said.machines_read_at, said.machines_error.as_deref()),
    (Some(1_000_000), Some("restarting"))
  );
  assert_eq!(noted(&master, "machines-unreadable"), 1);
  assert_eq!(names(&master), ["a", "b"]);
  polled_later(&mut master, &stand, 2000.0).await;
  assert_read_anew(&master, 2000.0, 1_120_000);

  *stand.list_fault.lock().unwrap() = None;
  master.discover().await;
  let said = master.state().master;
  assert_eq!((said.machines_read_at, said.machines_error), (Some(1_120_000), None));
  assert_eq!(noted(&master, "machines-read"), 1);
}

#[tokio::test]
async fn a_node_not_reached_at_a_discovery_is_still_read() {
  let (mut master, stand) = master_of(answer(3000.0), &["a"], None);
  master.discover().await;

  stand.unreached.lock().unwrap().insert("a".into());
  master.discover().await;
  polled_later(&mut master, &stand, 2000.0).await;

  assert_read_anew(&master, 2000.0, 1_060_000);
}

#[tokio::test]
async fn a_machine_gone_from_a_list_read_is_gone_at_once() {
  let (mut master, stand) = master_of(answer(3000.0), &["a", "b"], None);
  master.discover().await;

  stand.nodes.lock().unwrap().retain(|name| name != "b");
  master.discover().await;
  assert_eq!(names(&master), ["a"]);

  stand.nodes.lock().unwrap().clear();
  master.discover().await;
  assert!(names(&master).is_empty());
  assert_eq!(master.state().master.machines_error, None);
}
