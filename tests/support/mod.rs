//! What the tests share: the root, the contract, and how the repository checks name a path.

pub mod contract;

use std::ffi::CString;
use std::io::{ErrorKind, Read};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;
use std::sync::mpsc::{self, RecvTimeoutError};
use std::time::{Duration, Instant};

pub const ROOT: &str = env!("CARGO_MANIFEST_DIR");

/// Directories no check reads: build output, git's own, Python's byte-code caches and virtual environments,
/// and the TypeScript package's installed dependencies.
const SKIPPED: [&str; 5] = ["target", ".git", "__pycache__", ".venv", "node_modules"];

pub fn is_skipped(name: &str) -> bool {
  SKIPPED.contains(&name)
}

/// A path as it reads relative to the root, for a failure's message.
pub fn shown(path: &Path) -> String {
  path.strip_prefix(ROOT).unwrap_or(path).display().to_string()
}

/// A write held stuck: a FIFO where the file's `.partial` stands, which its writer waits on until a reader
/// opens it. It is freed by `release`, once `bound` has passed, or as this is dropped.
pub struct HeldWrite {
  release: mpsc::Sender<()>,
  read: mpsc::Receiver<(bool, String)>,
}

impl HeldWrite {
  pub fn at(partial: &Path, bound: Duration) -> HeldWrite {
    let named = CString::new(partial.as_os_str().as_bytes()).unwrap();
    assert_eq!(unsafe { libc::mkfifo(named.as_ptr(), 0o600) }, 0, "{}", std::io::Error::last_os_error());
    let partial = partial.to_owned();
    let (release, held) = mpsc::channel();
    let (done, read) = mpsc::channel();
    std::thread::spawn(move || {
      let freed = held.recv_timeout(bound) != Err(RecvTimeoutError::Timeout);
      let _ = done.send((freed, read_fifo(&partial, bound)));
    });
    HeldWrite { release, read }
  }

  /// The write let through: whether it was still held when asked, rather than freed by the bound, and what it
  /// wrote, empty where nothing was written within the bound.
  pub fn release(self) -> (bool, String) {
    let _ = self.release.send(());
    self.read.recv().expect("the FIFO is read")
  }
}

// Opened without blocking, so a FIFO no writer ever opens holds no test past the bound.
fn read_fifo(path: &Path, bound: Duration) -> String {
  let mut fifo = std::fs::File::options().read(true).custom_flags(libc::O_NONBLOCK).open(path).unwrap();
  let mut text = Vec::new();
  let until = Instant::now() + bound;
  while Instant::now() < until {
    match fifo.read_to_end(&mut text) {
      Ok(_) if !text.is_empty() => break,
      Ok(_) => {}
      Err(fault) if fault.kind() == ErrorKind::WouldBlock => {}
      Err(fault) => panic!("{}: {fault}", path.display()),
    }
    std::thread::sleep(Duration::from_millis(10));
  }
  String::from_utf8(text).unwrap()
}
