//! What the tests share: the root, the contract, and how the repository checks name a path.

pub mod contract;

use std::path::Path;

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
