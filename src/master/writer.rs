//! The thread the master's own files are written on, so no round and no call waits on the disk.

use std::collections::VecDeque;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::JoinHandle;

use super::World;
use crate::placement::write_whole;
use crate::rules::log_rules;

enum Job {
  /// A file replaced by `text`, `name` saying which where it fails.
  Save {
    path: PathBuf,
    text: String,
    name: &'static str,
  },
  RulesLog {
    folder: PathBuf,
    stamp: String,
    said: String,
  },
}

/// Writes what it is handed in the order handed, except that only the last of the saves of one file still
/// waiting is written. Dropping it waits until everything handed over is written.
pub(super) struct Writer {
  jobs: Option<Sender<Job>>,
  thread: Option<JoinHandle<()>>,
}

impl Writer {
  pub(super) fn new(world: Arc<dyn World>) -> Self {
    let (jobs, handed) = mpsc::channel();
    let thread = std::thread::spawn(move || write_all(handed, world.as_ref()));
    Writer {
      jobs: Some(jobs),
      thread: Some(thread),
    }
  }

  pub(super) fn save(&self, path: PathBuf, text: String, name: &'static str) {
    self.hand(Job::Save { path, text, name });
  }

  pub(super) fn log_rules(&self, folder: PathBuf, stamp: String, said: String) {
    self.hand(Job::RulesLog {
      folder,
      stamp,
      said,
    });
  }

  fn hand(&self, job: Job) {
    let jobs = self.jobs.as_ref().expect("the writer takes jobs until it is dropped");
    jobs.send(job).expect("the writer's thread runs until it is dropped");
  }
}

impl Drop for Writer {
  fn drop(&mut self) {
    self.jobs = None;
    if let Some(thread) = self.thread.take()
      && thread.join().is_err()
    {
      eprintln!("bmo-arbiter: the writer of the master's files panicked");
    }
  }
}

fn write_all(handed: Receiver<Job>, world: &dyn World) {
  let mut waiting = VecDeque::new();
  loop {
    if waiting.is_empty() {
      match handed.recv() {
        Ok(job) => queue(&mut waiting, job),
        Err(_) => return,
      }
    }
    while let Ok(job) = handed.try_recv() {
      queue(&mut waiting, job);
    }
    match waiting.pop_front() {
      Some(Job::Save { path, text, name }) => {
        if let Err(fault) = write_whole(&path, &text) {
          world.log(&format!("master: {name} was not written: {fault}"));
        }
      }
      Some(Job::RulesLog {
        folder,
        stamp,
        said,
      }) => log_rules(&folder, &stamp, &said),
      None => {}
    }
  }
}

fn queue(waiting: &mut VecDeque<Job>, job: Job) {
  if let Job::Save { path, .. } = &job {
    waiting.retain(|one| !matches!(one, Job::Save { path: older, .. } if older == path));
  }
  waiting.push_back(job);
}
