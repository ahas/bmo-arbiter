//! How the master reaches a node by its registered name (docs/api.md, 「The machines」, 「Node shells」). What a
//! node is reached by belongs to whoever fills `agency/machines`, so its target is asked there at every run; a hub
//! node is driven through the console script by its agent's name, an ssh node by the batch login its target lays
//! out, and either runs a command in bash.

use std::future::Future;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;

use bmo_app_attach::{Attachment, Slots};
use bmo_chain::identity_key;
use reqwest::{Method, Url};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use tokio::process::Command;

use crate::admission::{Account, NAMESPACE};

/// Where the master's slave answers on each node's loopback.
pub(crate) const SLAVE: &str = "http://127.0.0.1:7439";
/// The command a node answers its slave's card to.
pub(crate) const SLAVE_UNITS: &str = "curl -s http://127.0.0.1:7439/card";

/// A future boxed to be handed across a trait object.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// What a call on a node came back with.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RunResult {
  pub code: i32,
  pub stdout: String,
  pub stderr: String,
  /// How many times the call was made, where more than once.
  pub attempts: u32,
}

impl RunResult {
  pub fn ok(&self) -> bool {
    self.code == 0
  }

  /// Why the call came back as it did, never empty: its exit code, with the tail of what it wrote.
  pub fn fault(&self) -> String {
    let said =
      tail(if self.stderr.trim().is_empty() { self.stdout.trim() } else { self.stderr.trim() }, 300);
    let why = format!("exit code {}", self.code);
    let whole = if said.is_empty() { format!("{why}, no output") } else { format!("{why}: {said}") };
    if self.attempts > 1 {
      format!("tried {} times, the last {whole}", self.attempts)
    } else {
      whole
    }
  }

  /// A call that never ran, and why.
  pub fn refused(why: impl Into<String>) -> Self {
    Self {
      code: -1,
      stderr: why.into(),
      attempts: 1,
      ..Self::default()
    }
  }
}

pub(crate) fn tail(text: &str, chars: usize) -> &str {
  let count = text.chars().count();
  if count <= chars {
    return text;
  }
  let start = text.char_indices().nth(count - chars).map_or(0, |(at, _)| at);
  &text[start..]
}

/// A program run to its end, however long it takes, each line it writes to its standard output handed on as
/// it comes and kept whole besides.
pub async fn run_streaming(
  argv: &[String],
  cwd: Option<&Path>,
  on_line: &(dyn Fn(&str) + Send + Sync),
) -> RunResult {
  use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};

  let Some((program, args)) = argv.split_first() else {
    return RunResult {
      code: -1,
      ..RunResult::default()
    };
  };
  let mut command = Command::new(program);
  command
    .args(args)
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .kill_on_drop(true);
  if let Some(dir) = cwd {
    command.current_dir(dir);
  }
  let mut child = match command.spawn() {
    Ok(child) => child,
    Err(fault) => {
      return RunResult {
        code: -1,
        stderr: format!("{program}: {fault}"),
        attempts: 1,
        ..RunResult::default()
      };
    }
  };
  let stdout = child.stdout.take().expect("piped");
  let mut stderr = child.stderr.take().expect("piped");
  let mut kept = String::new();
  let mut lines = BufReader::new(stdout).lines();
  let errors = tokio::spawn(async move {
    let mut said = String::new();
    let _ = stderr.read_to_string(&mut said).await;
    said
  });
  while let Ok(Some(line)) = lines.next_line().await {
    on_line(&line);
    kept.push_str(&line);
    kept.push('\n');
  }
  let status = child.wait().await;
  let said = errors.await.unwrap_or_default();
  match status {
    Ok(status) => RunResult {
      code: status.code().unwrap_or(-1),
      stdout: kept,
      stderr: said,
      attempts: 1,
    },
    Err(fault) => RunResult {
      code: -1,
      stdout: kept,
      stderr: fault.to_string(),
      attempts: 1,
    },
  }
}

/// A program run to its end, however long it takes.
pub async fn run(argv: &[String], cwd: Option<&Path>) -> RunResult {
  let Some((program, args)) = argv.split_first() else {
    return RunResult {
      code: -1,
      ..RunResult::default()
    };
  };
  let mut command = Command::new(program);
  command
    .args(args)
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .kill_on_drop(true);
  if let Some(dir) = cwd {
    command.current_dir(dir);
  }
  let child = match command.spawn() {
    Ok(child) => child,
    Err(fault) => {
      return RunResult {
        code: -1,
        stderr: format!("{program}: {fault}"),
        attempts: 1,
        ..RunResult::default()
      };
    }
  };
  match child.wait_with_output().await {
    Ok(done) => RunResult {
      code: done.status.code().unwrap_or(-1),
      stdout: String::from_utf8_lossy(&done.stdout).into_owned(),
      stderr: String::from_utf8_lossy(&done.stderr).into_owned(),
      attempts: 1,
    },
    Err(fault) => RunResult {
      code: -1,
      stderr: fault.to_string(),
      attempts: 1,
      ..RunResult::default()
    },
  }
}

/// Where the account's own folder is, from the environment.
pub fn home() -> PathBuf {
  std::env::var_os("HOME").map(PathBuf::from).unwrap_or_else(|| PathBuf::from("/"))
}

/// A path written `~/…` under the account's own folder; any other as it is written.
pub fn expand_home(path: &str) -> String {
  match path.strip_prefix("~/") {
    Some(rest) => home().join(rest).to_string_lossy().into_owned(),
    None if path == "~" => home().to_string_lossy().into_owned(),
    None => path.to_owned(),
  }
}

/// The `bun` the console script and an adapter whose first word is `bun` run on: the one `BMO_BUN`
/// names, the account's own install, else the one on the path.
pub fn bun() -> String {
  if let Some(named) = std::env::var_os("BMO_BUN").filter(|one| !one.is_empty()) {
    return named.to_string_lossy().into_owned();
  }
  let installed = home().join(".bun/bin/bun");
  if installed.exists() {
    installed.to_string_lossy().into_owned()
  } else {
    "bun".to_owned()
  }
}

/// The console script a hub node is driven with, as `BMO_HUB_CONSOLE` names it; it has no default, so a
/// deployment that reaches such nodes names it.
pub fn hub_console() -> Result<String, String> {
  match std::env::var_os("BMO_HUB_CONSOLE").filter(|one| !one.is_empty()) {
    Some(named) => Ok(named.to_string_lossy().into_owned()),
    None => Err("BMO_HUB_CONSOLE names no console script, so a node of the hub kind is not reached".into()),
  }
}

/// A node's connection type: logged into over SSH, or an agent reached through its hub.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum NodeKind {
  Ssh,
  Hub,
}

/// The language an ssh node's login answers a command in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum LoginShell {
  Posix,
  Powershell,
}

/// How to reach a node, as `GET /nodes/{name}/target` answers it, in the fields the master reads.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Target {
  pub node_name: String,
  pub kind: NodeKind,
  pub role: Option<String>,
  pub host: Option<String>,
  pub port: Option<u16>,
  pub user: Option<String>,
  pub key_path: Option<String>,
  pub shell: Option<LoginShell>,
  #[serde(default)]
  pub ssh_options: Vec<String>,
  #[serde(default)]
  pub ssh_args: Vec<String>,
  pub agent_name: Option<String>,
}

#[derive(Deserialize)]
struct NodePage {
  items: Vec<Listed>,
  more: bool,
}

#[derive(Deserialize)]
struct Listed {
  name: String,
}

/// A node's connection as the machine list gives it: never a credential, only where one is kept, with the
/// node's role — the services its row reserves it for, or none.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Connection {
  pub way: Way,
  pub role: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Way {
  Ssh {
    host: String,
    port: u16,
    user: String,
    key_path: Option<String>,
    /// The batch login laid out for `ssh` ahead of the command, as the target gives it.
    ssh_args: Vec<String>,
    /// The batch login's OpenSSH options, each given after `-o`.
    ssh_options: Vec<String>,
    powershell: bool,
  },
  Hub {
    agent: String,
  },
}

fn word(value: Option<&String>) -> Option<String> {
  value.filter(|one| !one.is_empty()).cloned()
}

/// The connection out of a node's target, or why the target does not make one.
pub fn connection_of(target: &Target) -> Result<Connection, String> {
  let name = &target.node_name;
  let lacks = |field: &str| format!("the target of {name} gives no {field}");
  let way = match target.kind {
    NodeKind::Hub => Way::Hub {
      agent: word(target.agent_name.as_ref()).ok_or_else(|| lacks("agentName"))?,
    },
    NodeKind::Ssh => Way::Ssh {
      host: word(target.host.as_ref()).ok_or_else(|| lacks("host"))?,
      port: target.port.ok_or_else(|| lacks("port"))?,
      user: word(target.user.as_ref()).ok_or_else(|| lacks("user"))?,
      key_path: word(target.key_path.as_ref()),
      ssh_args: target.ssh_args.clone(),
      ssh_options: target.ssh_options.clone(),
      powershell: target.shell == Some(LoginShell::Powershell),
    },
  };
  Ok(Connection {
    way,
    role: word(target.role.as_ref()),
  })
}

/// The slot the list of machines is read from.
pub const MACHINES: &str = "agency/machines";

// The TCP keep-alive probes a call of the slot is watched by, which tell a service gone without closing; no call
// is cut short by a limit.
const KEEP_ALIVE: Duration = Duration::from_secs(15);

/// The machines, asked of whoever fills `agency/machines` under the master's own key (bmo-app-sdk's
/// `docs/slots.md`).
#[derive(Clone)]
pub struct NodeRegistry {
  // None where no account service is named: nothing then fills the slot.
  slots: Option<Arc<Slots>>,
  data_root: PathBuf,
}

impl std::fmt::Debug for NodeRegistry {
  fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
    formatter.write_str("NodeRegistry")
  }
}

impl NodeRegistry {
  /// The machines as the account service of the environment names who fills the slot, or why that account
  /// service or the master's key is not read.
  pub fn from_env(data_root: &Path) -> Result<Self, String> {
    let slots = Account::from_env()?.map(|account| account.slots(data_root)).transpose()?;
    Ok(Self::on(slots, data_root))
  }

  /// The machines of whoever `slots` says fills the slot, each call under the master's key in `data_root`.
  pub fn on(slots: Option<Slots>, data_root: &Path) -> Self {
    Self {
      slots: slots.map(Arc::new),
      data_root: data_root.to_owned(),
    }
  }

  // The first filler by name, none where nothing fills the slot; an error is a list never read.
  async fn filler(&self) -> Result<Option<Attachment>, String> {
    let Some(slots) = &self.slots else { return Ok(None) };
    slots
      .first(MACHINES)
      .await
      .map_err(|why| format!("who fills {MACHINES} could not be read: {why}"))
  }

  /// The name of the service that lists the machines, as a console calls it; none where none is known to.
  pub async fn service(&self) -> Option<String> {
    self.filler().await.ok().flatten().map(|one| one.service)
  }

  /// Whether nothing fills the slot; a list never read says nothing either way.
  pub async fn vacant(&self) -> bool {
    matches!(self.filler().await, Ok(None))
  }

  async fn call<T: DeserializeOwned>(
    &self,
    method: Method,
    path: &[&str],
    after: Option<&str>,
    body: Option<&Value>,
  ) -> Result<T, String> {
    let address = self.filler().await?.ok_or_else(|| format!("nothing fills {MACHINES}"))?.address;
    let unreached = |why: &dyn std::fmt::Display| format!("{MACHINES} did not answer: {why}");
    let key = identity_key(&self.data_root, NAMESPACE)?;
    let http = bmo_app_transport::apply(reqwest::Client::builder().tcp_keepalive(KEEP_ALIVE), &address)
      .build()
      .map_err(|why| unreached(&why))?;
    let mut url = Url::parse(&address).map_err(|why| unreached(&why))?;
    url
      .path_segments_mut()
      .map_err(|()| unreached(&"its address is no base of a path"))?
      .pop_if_empty()
      .extend(path);
    if let Some(after) = after {
      url.query_pairs_mut().append_pair("after", after);
    }
    let mut request = http.request(method, url).bearer_auth(key);
    if let Some(body) = body {
      request = request.json(body);
    }
    let answer = request.send().await.map_err(|why| unreached(&why))?;
    let status = answer.status();
    let text = answer.text().await.map_err(|why| unreached(&why))?;
    if !status.is_success() {
      let said = serde_json::from_str::<Value>(&text)
        .ok()
        .and_then(|said| said["error"].as_str().map(str::to_owned))
        .unwrap_or(text);
      return Err(format!("{MACHINES} answered {}: {said}", status.as_u16()));
    }
    serde_json::from_str(&text).map_err(|why| unreached(&why))
  }

  /// Every node the list holds, by name, in its order; none where nothing fills the slot. A list that does not
  /// read whole is an error, never a shorter list.
  pub async fn listed_nodes(&self) -> Result<Vec<String>, String> {
    if self.filler().await?.is_none() {
      return Ok(Vec::new());
    }
    let mut names = Vec::new();
    let mut after: Option<String> = None;
    loop {
      let page = self.call::<NodePage>(Method::GET, &["nodes"], after.as_deref(), None).await?;
      let last = page.items.last().map(|node| node.name.clone());
      names.extend(page.items.into_iter().map(|node| node.name));
      match last {
        Some(last) if page.more => after = Some(last),
        _ => return Ok(names),
      }
    }
  }

  /// The node's connection as the list has it now, whatever shell it logs into, or why it could not be had.
  pub async fn listed_connection(&self, name: &str) -> Result<Connection, String> {
    let target = self
      .call::<Target>(Method::GET, &["nodes", name, "target"], None, None)
      .await
      .map_err(|fault| format!("no connection was had for {name}: {fault}"))?;
    connection_of(&target)
  }

  /// The node's connection as the list has it now, or why it could not be had or takes no bash.
  pub async fn read_connection(&self, name: &str) -> Result<Connection, String> {
    let connection = self.listed_connection(name).await?;
    if matches!(
      connection.way,
      Way::Ssh {
        powershell: true,
        ..
      }
    ) {
      return Err(format!("{name} logs into Windows PowerShell, so it takes no bash command"));
    }
    Ok(connection)
  }

  /// The node's role written on the list: the services joined by `+`, or none.
  pub async fn set_role(&self, node: &str, role: Option<&str>) -> Result<(), String> {
    self
      .call::<Value>(Method::PATCH, &["nodes", node], None, Some(&json!({ "role": role })))
      .await
      .map(|_| ())
      .map_err(|fault| format!("{node}'s role was not taken: {fault}"))
  }
}

/// A node's shell: a command run there, a file carried there.
#[derive(Debug, Clone)]
pub struct NodeShell {
  pub connection: Connection,
}

impl NodeShell {
  /// The argv a command runs by on the node, handed to bash whatever shell the account logs into, or why
  /// the node cannot be reached.
  pub fn exec_argv(&self, command: &str) -> Result<Vec<String>, String> {
    Ok(match &self.connection.way {
      Way::Hub { agent } => {
        vec![bun(), hub_console()?, "exec".into(), "-a".into(), agent.clone(), command.to_owned()]
      }
      Way::Ssh { ssh_args, .. } => {
        let mut argv = vec!["ssh".to_owned()];
        argv.extend(ssh_args.iter().cloned());
        argv.push(format!("bash -c '{}'", command.replace('\'', "'\\''")));
        argv
      }
    })
  }

  /// The argv a file is carried to the node by, or why the node cannot be reached.
  pub fn upload_argv(&self, local: &Path, remote: &str) -> Result<Vec<String>, String> {
    let local = local.to_string_lossy().into_owned();
    Ok(match &self.connection.way {
      Way::Hub { agent } => vec![
        bun(),
        hub_console()?,
        "upload".into(),
        local,
        remote.to_owned(),
        "-a".into(),
        agent.clone(),
      ],
      Way::Ssh {
        host,
        port,
        user,
        key_path,
        ssh_options,
        ..
      } => {
        let mut argv = vec!["scp".to_owned(), "-q".to_owned()];
        for option in ssh_options {
          argv.extend(["-o".to_owned(), option.clone()]);
        }
        if let Some(key) = key_path {
          argv.extend(["-i".to_owned(), expand_home(key)]);
        }
        argv.extend(["-P".to_owned(), port.to_string(), local, format!("{user}@{host}:{remote}")]);
        argv
      }
    })
  }

  pub async fn exec(&self, command: &str) -> RunResult {
    match self.exec_argv(command) {
      Ok(argv) => run(&argv, None).await,
      Err(why) => RunResult::refused(why),
    }
  }

  /// A file carried to the node, made once more where the first try failed, since what breaks one is most
  /// often the tunnel of the moment.
  pub async fn upload(&self, local: &Path, remote: &str) -> RunResult {
    let argv = match self.upload_argv(local, remote) {
      Ok(argv) => argv,
      Err(why) => return RunResult::refused(why),
    };
    let first = run(&argv, None).await;
    if first.ok() {
      return first;
    }
    RunResult {
      attempts: 2,
      ..run(&argv, None).await
    }
  }
}

/// The two calls an install makes on one node: a command run there in bash, and a file carried there.
/// A node's shell is one; a test stands in another.
pub trait NodeCalls: Send + Sync {
  fn exec<'a>(&'a self, command: &'a str) -> BoxFuture<'a, RunResult>;
  fn upload<'a>(&'a self, local: &'a Path, remote: &'a str) -> BoxFuture<'a, RunResult>;
}

impl NodeCalls for NodeShell {
  fn exec<'a>(&'a self, command: &'a str) -> BoxFuture<'a, RunResult> {
    Box::pin(NodeShell::exec(self, command))
  }

  fn upload<'a>(&'a self, local: &'a Path, remote: &'a str) -> BoxFuture<'a, RunResult> {
    Box::pin(NodeShell::upload(self, local, remote))
  }
}
