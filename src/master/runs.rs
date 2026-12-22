//! The adapter verbs run beside the rounds, and what each answer does once a round takes it.

use std::panic::AssertUnwindSafe;

use futures_util::FutureExt;

use super::kept::StopKind;
use super::{Master, Stop, instance_of};
use crate::placement::{AdapterAnswer, Declaration};

/// An adapter verb running beside the rounds: the service, the node and the verb.
pub(super) type RunKey = (String, String, &'static str);

/// What a verb run beside the rounds is for, which says what its answer does once a round takes it.
pub(super) enum Purpose {
  /// A `stop` that yields the card or hands it over, with why.
  Down(Stop),
  /// A `start` once nothing that made it yield stands, its `health` read after it.
  Back,
  /// A `health` read of a placed instance.
  Health,
}

impl Purpose {
  fn verb(&self) -> &'static str {
    match self {
      Purpose::Down(_) => "stop",
      Purpose::Back => "start",
      Purpose::Health => "health",
    }
  }
}

/// A verb's answer handed back to the rounds: whose and where, what it was for, what the adapter answered,
/// and for a `start` that answered, the `health` read after it.
pub(super) struct Answered {
  service: String,
  node: String,
  purpose: Purpose,
  answer: AdapterAnswer,
  health: Option<AdapterAnswer>,
}

impl Master {
  /// An adapter verb run beside the rounds for the service on the node, its answer handed back to the
  /// first round after it comes; none where that verb of the service runs there already. The verb runs to
  /// its own end (docs/api.md, 「Adapters」).
  pub(super) fn run(
    &mut self,
    declaration: &Declaration,
    node: &str,
    placed: Vec<String>,
    purpose: Purpose,
  ) {
    let verb = purpose.verb();
    if !self.runs.insert((declaration.service.clone(), node.to_owned(), verb)) {
      return;
    }
    let world = self.world.clone();
    let declaration = declaration.clone();
    let node = node.to_owned();
    let out = self.answers_out.clone();
    // The end of a start or a stop has the next round come at once.
    let wake = self.demands.clone().filter(|_| verb != "health");
    tokio::spawn(async move {
      let ran = async {
        let answer = world.adapter(&declaration, verb, &node, &placed).await;
        // where a service started answers now, which a demand granted there hands on
        let health = match purpose {
          Purpose::Back if answer.ok => Some(world.adapter(&declaration, "health", &node, &placed).await),
          _ => None,
        };
        (answer, health)
      };
      let (answer, health) = AssertUnwindSafe(ran)
        .catch_unwind()
        .await
        .unwrap_or_else(|_| (AdapterAnswer::refused("the adapter's run broke off"), None));
      let answered = Answered {
        service: declaration.service,
        node,
        purpose,
        answer,
        health,
      };
      // A master that has ended takes no answer.
      let _ = out.send(answered);
      if let Some(demands) = wake {
        demands.wake.notify_one();
      }
    });
  }

  /// The services whose `start` or `stop` runs beside the rounds on the node, each with the verb.
  pub(super) fn moving_on<'a>(
    &'a self,
    node: &'a str,
  ) -> impl Iterator<Item = (&'a str, &'static str)> + 'a {
    self
      .runs
      .iter()
      .filter(move |(_, at, verb)| at == node && *verb != "health")
      .map(|(service, _, verb)| (service.as_str(), *verb))
  }

  /// Whether a `start` or a `stop` of the service runs beside the rounds on the node.
  pub(super) fn moving(&self, service: &str, node: &str) -> bool {
    self.moving_on(node).any(|(one, _)| one == service)
  }

  /// Every answer of a verb run beside the rounds that has come, taken in and acted on.
  pub(super) fn take_answers(&mut self) {
    let before = self.instances.clone();
    while let Ok(answered) = self.answers_in.try_recv() {
      self.take_answer(answered);
    }
    if self.instances != before {
      self.revision += 1;
    }
  }

  /// Every `start` and `stop` running beside the rounds waited for to its answer, and each answer taken: what
  /// a master read only once does before it ends.
  pub async fn finish_runs(&mut self) {
    while self.runs.iter().any(|(_, _, verb)| *verb != "health") {
      let Some(answered) = self.answers_in.recv().await else { return };
      self.take_answer(answered);
    }
  }

  /// One verb's answer acted on: a health read adopted where nothing moved the instance since it began, an
  /// occupant's stop or start said and kept, or its failure said once and tried again at the next round.
  fn take_answer(&mut self, answered: Answered) {
    let Answered {
      service,
      node,
      purpose,
      answer,
      health,
    } = answered;
    self.runs.remove(&(service.clone(), node.clone(), purpose.verb()));
    let key = (service, node);
    match purpose {
      Purpose::Health => {
        if self.touched.contains(&key) || self.bringing.contains_key(&key.1) {
          return;
        }
        match instance_of(&answer) {
          Some(instance) => self.standing_again(key, instance, "its health answering running"),
          None => {
            self.instances.remove(&key);
          }
        }
      }
      Purpose::Down(why) => {
        let failed = (key.0.clone(), key.1.clone(), "stop");
        if answer.ok {
          self.yields_failed.remove(&failed);
          let how = match why.kind {
            StopKind::Yield => "to yield the card",
            StopKind::Handover => "to hand the card over",
          };
          self.say(Some(&key.1), "occupant-stopped", format!("{} stopped {how}: {}", key.0, why.reason));
          self.instances.remove(&key);
          self.touched.insert(key.clone());
          self.stopped.insert(key, why);
          self.save_yields();
        } else if self.yields_failed.get(&failed) != Some(&answer.detail) {
          self.say(
            Some(&key.1),
            "occupant-stop-failed",
            format!("{} was not stopped ({}); trying again", key.0, answer.detail),
          );
          self.yields_failed.insert(failed, answer.detail);
        }
      }
      Purpose::Back => {
        let failed = (key.0.clone(), key.1.clone(), "start");
        if answer.ok {
          self.yields_failed.remove(&failed);
          self.say(
            Some(&key.1),
            "occupant-started",
            format!("{} started again: the card is its turn", key.0),
          );
          self.stopped.remove(&key);
          self.save_yields();
          self.touched.insert(key.clone());
          match health.as_ref().and_then(instance_of) {
            Some(instance) => self.instances.insert(key, instance),
            None => self.instances.remove(&key),
          };
        } else if self.yields_failed.get(&failed) != Some(&answer.detail) {
          self.say(
            Some(&key.1),
            "occupant-start-failed",
            format!("{} was not started ({}); trying again", key.0, answer.detail),
          );
          self.yields_failed.insert(failed, answer.detail);
        }
      }
    }
  }
}
