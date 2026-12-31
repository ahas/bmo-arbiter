//! The world a placement acts on (docs/placement.md, 「Placing the services」): the services declared in
//! the declaration roots, read as each request is taken, the machine list, each node's shell, the node
//! arbiter's install, and each service's adapter run as the command it is.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::install::{
  CARD_CONFIG, InstallOptions, OCCUPANTS_FILE, Timing, home_command, install, parse_home,
  rival_units_from_env,
};
use crate::machine::probe_machine;
use crate::master::BoxFuture;
use crate::placement::{AdapterAnswer, Declaration, Hands, NodeRow, Say};
use crate::reach::{NodeRegistry, NodeShell, SLAVE_UNITS, bun, run_streaming, tail};
use crate::roots::DeclarationRoots;
use crate::rules::{NodeFacts, read_rules, rules_path};
use crate::verbs::{carry_rules, log_push, slave_desktop, with_declared};

const NONE_MARK: &str = "__BMO_NO_OCCUPANTS__";

pub struct LiveHands {
  /// The machines' list, or why it cannot be asked.
  pub registry: Result<NodeRegistry, String>,
  /// The roots the services' declarations are read from.
  pub declaration_roots: Arc<DeclarationRoots>,
  /// The arbiter's own tree, whose `card/` its install carries.
  pub code_root: PathBuf,
  pub data_root: PathBuf,
}

impl LiveHands {
  fn registry(&self) -> Result<&NodeRegistry, String> {
    self.registry.as_ref().map_err(Clone::clone)
  }

  async fn shell(&self, node: &str) -> Result<NodeShell, String> {
    Ok(NodeShell {
      connection: self.registry()?.read_connection(node).await?,
    })
  }
}

/// What an adapter's last line says, or a refusal naming what it wrote instead.
pub fn answer_of(stdout: &str, code: i32, stderr: &str) -> AdapterAnswer {
  let last = stdout.lines().map(str::trim).rfind(|line| !line.is_empty()).unwrap_or_default();
  match serde_json::from_str::<AdapterAnswer>(last) {
    Ok(answer) => answer,
    Err(_) => {
      let said = if stderr.trim().is_empty() { last } else { stderr.trim() };
      AdapterAnswer::refused(format!("the adapter gave no answer (exit code {code}): {}", tail(said, 300)))
    }
  }
}

impl Hands for LiveHands {
  fn refresh_declarations(&self) -> BoxFuture<'_, ()> {
    Box::pin(self.declaration_roots.refresh())
  }

  fn declarations(&self) -> Result<Vec<Declaration>, String> {
    self.declaration_roots.declarations()
  }

  fn nodes(&self) -> BoxFuture<'_, Result<Vec<NodeRow>, String>> {
    Box::pin(async move {
      let registry = self.registry()?;
      let mut rows = Vec::new();
      for name in registry.listed_nodes().await? {
        let connection = registry.listed_connection(&name).await?;
        rows.push(NodeRow {
          name,
          role: connection.role,
        });
      }
      Ok(rows)
    })
  }

  fn desktop<'a>(&'a self, node: &'a str) -> BoxFuture<'a, Result<bool, String>> {
    Box::pin(async move {
      let shell = self.shell(node).await?;
      slave_desktop(&shell.exec(SLAVE_UNITS).await.stdout)
        .ok_or_else(|| format!("{node}: the node's arbiter did not say whether its machine is a desktop"))
    })
  }

  fn set_role<'a>(&'a self, node: &'a str, role: Option<&'a str>) -> BoxFuture<'a, Result<(), String>> {
    Box::pin(async move { self.registry()?.set_role(node, role).await })
  }

  fn occupants<'a>(&'a self, node: &'a str) -> BoxFuture<'a, Result<Option<String>, String>> {
    Box::pin(async move {
      let shell = self.shell(node).await?;
      let ran = shell.exec(&format!("cat ~/{OCCUPANTS_FILE} 2>/dev/null || echo {NONE_MARK}")).await;
      if !ran.ok() {
        return Err(ran.fault());
      }
      let text = ran.stdout.trim();
      Ok((text != NONE_MARK).then(|| text.to_owned()))
    })
  }

  fn write_occupants<'a>(
    &'a self,
    node: &'a str,
    order: Option<&'a str>,
  ) -> BoxFuture<'a, Result<(), String>> {
    Box::pin(async move {
      let shell = self.shell(node).await?;
      let Some(order) = order else {
        let ran = shell.exec(&format!("rm -f ~/{OCCUPANTS_FILE}")).await;
        return if ran.ok() { Ok(()) } else { Err(ran.fault()) };
      };
      // A transfer opens the path it is handed with no shell in the way, so it is named from the home.
      let asked = shell.exec(&home_command()).await;
      let home = parse_home(&asked.stdout);
      let Some(home) = home else {
        return Err(format!("{node} did not answer: {}", asked.fault()));
      };
      let scratch = tempfile::Builder::new()
        .prefix("bmo-card-occupants-")
        .tempdir()
        .map_err(|fault| fault.to_string())?;
      let local = scratch.path().join("occupants");
      std::fs::write(&local, format!("{order}\n")).map_err(|fault| fault.to_string())?;
      let made = shell.exec(&format!("mkdir -p ~/{CARD_CONFIG}")).await;
      if !made.ok() {
        return Err(made.fault());
      }
      let carried = shell.upload(&local, &format!("{home}/{OCCUPANTS_FILE}.partial")).await;
      if !carried.ok() {
        return Err(carried.fault());
      }
      let moved = shell.exec(&format!("mv ~/{OCCUPANTS_FILE}.partial ~/{OCCUPANTS_FILE}")).await;
      if moved.ok() { Ok(()) } else { Err(moved.fault()) }
    })
  }

  fn arbiter<'a>(&'a self, node: &'a str, say: &'a Say) -> BoxFuture<'a, Result<(), String>> {
    Box::pin(async move {
      let rules = read_rules(&rules_path(&self.data_root)).map_err(|fault| fault.0)?.unwrap_or_default();
      let rules = with_declared(rules, &self.declaration_roots)?;
      let connection = self.registry()?.listed_connection(node).await?;
      let shell = NodeShell { connection };
      // A node whose arbiter does not stand yet is a desktop where its machine is a WSL one, as its install
      // sets it up.
      let desktop = match slave_desktop(&shell.exec(SLAVE_UNITS).await.stdout) {
        Some(desktop) => desktop,
        None => probe_machine(&shell).await.map_err(|why| format!("{node}: {why}"))?.wsl,
      };
      let facts = NodeFacts {
        name: node.to_owned(),
        role: shell.connection.role.clone(),
        desktop,
      };
      let options = InstallOptions {
        role: facts.role.clone(),
        code_root: self.code_root.clone(),
        store_gib: rules.group_of(&facts).and_then(|group| group.store_gib).map(|size| size.0),
        rival_units: rival_units_from_env(),
        timing: Timing::from_env(),
      };
      let told = |line: String| say(line);
      // The install runs to its end, however long its environment and its checkpoints take to stand.
      let outcome = install(node, &shell, &options, &told).await;
      if !outcome.ok {
        return Err(format!(
          "the arbiter was not stood: stopped at {}: {}",
          outcome.step.map_or("?", |step| step.word()),
          outcome.fault.unwrap_or_default()
        ));
      }
      let part = rules.for_node(&facts);
      let hash = carry_rules(&shell, &part)
        .await
        .map_err(|fault| format!("the rules were not written: {fault}"))?;
      let (data_root, pushed, written) = (self.data_root.clone(), node.to_owned(), hash.clone());
      tokio::task::spawn_blocking(move || log_push(&data_root, &pushed, &written))
        .await
        .map_err(|fault| format!("the push was not logged: {fault}"))?;
      say(format!("{node}: rules {hash}"));
      Ok(())
    })
  }

  fn adapter<'a>(
    &'a self,
    declaration: &'a Declaration,
    verb: &'a str,
    node: Option<&'a str>,
    placed: &'a [String],
    say: &'a Say,
  ) -> BoxFuture<'a, AdapterAnswer> {
    Box::pin(async move {
      let Some(command) = &declaration.adapter else {
        return AdapterAnswer {
          ok: true,
          node: node.map(str::to_owned),
          state: Some("running".into()),
          ..AdapterAnswer::default()
        };
      };
      let mut argv: Vec<String> =
        command.iter().map(|word| if word == "bun" { bun() } else { word.clone() }).collect();
      argv.push(verb.to_owned());
      if let Some(node) = node {
        argv.extend(["--node".to_owned(), node.to_owned()]);
      }
      argv.extend(["--placed".to_owned(), placed.join(",")]);
      // An adapter runs to its own end, however long its verb takes (docs/api.md, 「Adapters」).
      let ran = run_streaming(&argv, Some(Path::new(&declaration.dir)), &|line| {
        if !line.trim_start().starts_with('{') {
          say(line.to_owned());
        }
      })
      .await;
      answer_of(&ran.stdout, ran.code, &ran.stderr)
    })
  }
}
