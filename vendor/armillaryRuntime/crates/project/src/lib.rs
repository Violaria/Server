//! Foreground tools for a project opened on the user's own machine.
use armillaryProtocol::{ModelCallTool, ToolCall};
use cap_std::{ambient_authority, fs::Dir};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
};

mod activity;
mod desktop;
mod dialogue;
mod files;
pub mod folder;
mod history;
mod notebook;
mod peers;
pub mod plugins;
mod prompts;
mod receipt;
mod search;
mod shell;
pub mod skills;
pub mod tasks;
mod torch;
mod watch;
mod worktree;

pub struct Project {
    directory: Dir,
    /// Other directories the file tools reach, by the name they use.
    added: BTreeMap<String, (PathBuf, Dir)>,
    /// Whether changes and commands wait for an approved plan.
    pub planning: bool,
    turn: usize,
    changes: Vec<history::Applied>,
    pub root: PathBuf,
    worktree: Option<worktree::Worktree>,
    pub library: skills::Library,
    lastCommand: Option<Value>,
    peers: Option<peers::Peers>,
    pub dialogue: dialogue::Dialogue,
    pub watches: watch::Watches,
    trimAfterTurn: Option<usize>,
    observed: BTreeMap<PathBuf, [u8; 32]>,
}

fn invalid(message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn arg<'a>(args: &'a Value, name: &str) -> io::Result<&'a str> {
    args.get(name)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid(&format!("Missing string: {name}")))
}

fn hash(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

/// Who let a tool call run.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Decision {
    /// The call reads only; nobody was asked.
    Unasked,
    Operator,
    /// The model that judges actions in the operator's place.
    AutoMode,
    Denied,
}
impl Decision {
    fn name(self) -> &'static str {
        match self {
            Self::Unasked => "unasked",
            Self::Operator => "operator",
            Self::AutoMode => "autoMode",
            Self::Denied => "denied",
        }
    }
}

pub enum Action {
    Read(Value),
    Change(files::Change),
    Command(String),
    Wait(u64),
    Notify(String),
    Page(desktop::Page),
    Trim(usize),
    Watch(watch::Source, u64),
    StopWatch(String),
    Deliver(activity::Delivery),
    Tasks(String, Value),
    EnterWorktree(String),
    LeaveWorktree(worktree::Leave),
}

impl Project {
    pub fn open(root: &Path) -> io::Result<Self> {
        let root = root.canonicalize()?;
        Ok(Self {
            directory: Dir::open_ambient_dir(&root, ambient_authority())?,
            added: BTreeMap::new(),
            planning: false,
            turn: 0,
            changes: Vec::new(),
            root,
            worktree: None,
            library: skills::Library::default(),
            lastCommand: None,
            peers: None,
            dialogue: dialogue::Dialogue::default(),
            watches: watch::Watches::default(),
            trimAfterTurn: None,
            observed: BTreeMap::new(),
        })
    }

    pub fn join(&mut self, state: &Path, scope: &str) -> io::Result<()> {
        self.peers = Some(peers::Peers::join(state, scope, &self.root)?);
        Ok(())
    }
    pub fn peers(&self) -> io::Result<Value> {
        self.peers
            .as_ref()
            .ok_or_else(|| invalid("Project has not joined a peer group"))?
            .list()
    }

    pub fn completeTurn(&mut self) -> io::Result<()> {
        self.dialogue.finish()?;
        if let Some(keep) = self.trimAfterTurn.take() {
            self.dialogue.keep(keep)?;
        }
        Ok(())
    }

    /// Drops the turn in progress and keeps the completed ones.
    pub fn abandonTurn(&mut self) {
        self.dialogue.abandon();
        self.trimAfterTurn = None;
    }

    pub fn prepare(&mut self, call: &ToolCall) -> io::Result<Action> {
        let args = &call.arguments;
        if self.planning
            && matches!(
                call.name.as_str(),
                "Write" | "Edit" | "NotebookEdit" | "EnterWorktree" | shell::NAME
            )
        {
            return Err(invalid(
                "Plan mode is on: present the plan with ExitPlanMode first",
            ));
        }
        match call.name.as_str() {
            name if tasks::named(name) => Ok(Action::Tasks(name.into(), args.clone())),
            "Read" => self.readFile(arg(args, "path")?).map(Action::Read),
            "Write" | "Edit" | "NotebookEdit" => {
                self.prepareChange(&call.name, args).map(Action::Change)
            }
            "Glob" | "Grep" => self
                .search(&call.name, arg(args, "pattern")?)
                .map(Action::Read),
            "Monitor" | "SubscribePR" => match arg(args, "action")? {
                "list" => Ok(Action::Read(self.watches.list())),
                "stop" => Ok(Action::StopWatch(arg(args, "id")?.into())),
                "start" => {
                    let source = if call.name == "SubscribePR" {
                        watch::Source::pullRequest(
                            arg(args, "repository")?,
                            activity::integer(args, "number", u32::MAX as u64)?,
                        )?
                    } else {
                        watch::Source::File(files::projectPath(arg(args, "path")?)?)
                    };
                    let seconds = if args.get("seconds").is_some() {
                        activity::integer(args, "seconds", 1800)?
                    } else {
                        300
                    };
                    Ok(Action::Watch(source, seconds))
                }
                _ => Err(invalid("Unknown watch action")),
            },
            "WebBrowser" => desktop::Page::new(args).map(Action::Page),
            "PushNotification" => {
                let message = arg(args, "message")?;
                if message.trim().is_empty()
                    || message.len() > 1024
                    || message.chars().any(char::is_control)
                {
                    return Err(invalid(
                        "Expected a one-line notification of at most 1024 bytes",
                    ));
                }
                Ok(Action::Notify(message.into()))
            }
            "CtxInspect" => Ok(Action::Read(self.dialogue.inspect())),
            "Snip" => {
                let keep = args["keepTurns"]
                    .as_u64()
                    .filter(|n| *n <= 64)
                    .ok_or_else(|| invalid("Expected keepTurns from 0 to 64"))?;
                Ok(Action::Trim(keep as usize))
            }
            "Skill" => self.library.call(args).map(Action::Read),
            "EnterWorktree" => self.worktreeName(args).map(Action::EnterWorktree),
            "ExitWorktree" => self.leaving(args).map(Action::LeaveWorktree),
            "ListPeers" => self.peers().map(Action::Read),
            "Sleep" => Ok(Action::Wait(activity::integer(args, "seconds", 1800)?)),
            "TerminalCapture" => {
                self.lastCommand.clone().map(Action::Read).ok_or_else(|| {
                    invalid("No completed shell command in this project conversation")
                })
            }
            "SendUserFile" => {
                activity::Delivery::read(self, arg(args, "path")?).map(Action::Deliver)
            }
            "OverflowTest" if activity::diagnosticsEnabled() => {
                let bytes = activity::integer(args, "bytes", 16384)? as usize;
                Ok(Action::Read(
                    json!({"bytes":bytes,"text":"X".repeat(bytes)}),
                ))
            }
            shell::NAME => {
                let command = arg(args, "command")?;
                if command.is_empty() || command.len() > 16384 {
                    return Err(invalid("Invalid command length"));
                }
                Ok(Action::Command(command.into()))
            }
            _ => Err(invalid("Unknown project tool")),
        }
    }

    pub fn preview(&self, action: &Action) -> Option<Value> {
        match action {
            Action::Read(_) | Action::Wait(_) | Action::Tasks(..) => None,
            Action::Deliver(file) => Some(file.preview()),
            Action::Notify(text) => Some(json!({"desktopNotification":text})),
            Action::Page(page) => Some(page.preview()),
            Action::Watch(source, seconds) => {
                Some(json!({"watch":source.describe(),"seconds":seconds}))
            }
            Action::EnterWorktree(name) => Some(json!({"enterWorktree":name})),
            Action::LeaveWorktree(leave) => Some(
                json!({"leaveWorktree":self.root,"remove":leave.remove,"discardChanges":leave.discard}),
            ),
            Action::StopWatch(id) => Some(json!({"stopWatch":id})),
            Action::Trim(keep) => Some(json!({"keepNewestTurnsAfterThisTurn":keep})),
            Action::Change(change) => {
                Some(json!({"path":change.path,"before":change.before,"after":change.after}))
            }
            Action::Command(script) => Some(json!({"command":script,"cwd":self.root})),
        }
    }

    pub async fn resolve(
        &mut self,
        state: &Path,
        scope: &str,
        modelCall: &str,
        call: &ToolCall,
        action: Action,
        decision: Decision,
    ) -> io::Result<Value> {
        // Read-only operations bind the receipt to their original arguments.
        let preview = self.preview(&action);
        let preview = match &preview {
            Some(effect) => effect,
            None => &call.arguments,
        };
        let receipt =
            receipt::Receipt::begin(state, scope, modelCall, call, &self.root, preview, decision)?;
        if decision == Decision::Denied {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "User approval not granted",
            ));
        }
        let result = self.apply(state, action).await;
        receipt.finish(&result)?;
        result
    }

    async fn apply(&mut self, state: &Path, action: Action) -> io::Result<Value> {
        match action {
            Action::Read(value) => Ok(value),
            Action::Change(change) => self.writeChange(change),
            Action::Wait(seconds) => activity::wait(seconds).await,
            Action::Tasks(name, args) => tasks::Tasks::of(state, self.origin()).call(&name, &args),
            Action::Watch(source, seconds) => {
                let (directory, source) = match source {
                    watch::Source::File(path) => {
                        let (directory, inside) = self.place(&path);
                        (directory.try_clone()?, watch::Source::File(inside))
                    }
                    other => (self.directory.try_clone()?, other),
                };
                self.watches.start(directory, source, seconds).await
            }
            Action::EnterWorktree(name) => self.enterWorktree(state, &name).await,
            Action::LeaveWorktree(leave) => self.leaveWorktree(leave).await,
            Action::StopWatch(id) => self.watches.stop(&id),
            Action::Trim(keep) => {
                self.trimAfterTurn = Some(keep);
                Ok(json!({"keepTurns":keep,"when":"afterTurn"}))
            }
            Action::Deliver(file) => file.deliver(state),
            Action::Notify(text) => desktop::notify(&text).await,
            Action::Page(page) => page.render(state).await,
            Action::Command(command) => {
                self.lastCommand = None;
                let result = shell::run(&self.root, &command).await?;
                self.lastCommand = Some(result.clone());
                Ok(result)
            }
        }
    }
}

pub fn definitions() -> Vec<ModelCallTool> {
    [
        ("Read", "Read a UTF-8 file in this local project before changing it.", &["path"][..]),
        ("Write", "Create or replace a UTF-8 file in this project. Existing files must have been read.", &["path","content"]),
        ("Edit", "Replace one exact occurrence in a previously read UTF-8 file.", &["path","oldText","newText"]),
        ("Glob", "Find project files by relative glob pattern, e.g. **/*.rs.", &["pattern"]),
        ("Grep", "Find lines in project text files matching a regular expression.", &["pattern"]),
        (shell::NAME, shell::DESCRIPTION, &["command"]),
    ].into_iter().map(|(name,description,fields)| {
        let properties: serde_json::Map<_,_> = fields.iter().map(|field|(field.to_string(),json!({"type":"string"}))).collect();
        ModelCallTool{name:name.into(),description:description.into(),inputSchema:json!({"type":"object","properties":properties,"required":fields,"additionalProperties":false})}
    }).chain(std::iter::once(notebook::definition())).chain(activity::definitions()).chain(tasks::definitions()).chain(worktree::definitions()).chain(std::iter::once(skills::definition())).chain(interaction()).collect()
}

/// Tools the foreground client answers itself, by asking the operator.
fn interaction() -> [ModelCallTool; 3] {
    [
        activity::tool(
            "AskUserQuestion",
            "Ask the operator one to four questions, each with two to four options to choose from. The operator may also answer in their own words.",
            json!({"questions":{"type":"array","minItems":1,"maxItems":4,"items":{
                "type":"object","required":["question","options"],"additionalProperties":false,
                "properties":{
                    "question":{"type":"string"},
                    "multiSelect":{"type":"boolean"},
                    "options":{"type":"array","minItems":2,"maxItems":4,"items":{
                        "type":"object","required":["label"],"additionalProperties":false,
                        "properties":{"label":{"type":"string"},"description":{"type":"string"}}}}}}}}),
            &["questions"],
        ),
        activity::tool(
            "EnterPlanMode",
            "Ask the operator to plan the work before any file is changed. Use it for work with several possible approaches.",
            json!({}),
            &[],
        ),
        activity::tool(
            "ExitPlanMode",
            "Present the plan, in Markdown, for the operator's approval. Approval ends plan mode.",
            json!({"plan":{"type":"string"}}),
            &["plan"],
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    fn call(name: &str, arguments: Value) -> ToolCall {
        ToolCall {
            id: "one".into(),
            name: name.into(),
            arguments,
        }
    }
    #[tokio::test]
    async fn projectEditsObservePreviewsAndConcurrentChanges() {
        let temp = tempfile::tempdir().unwrap();
        std::fs::write(temp.path().join("a.txt"), "one\r\n").unwrap();
        let mut project = Project::open(temp.path()).unwrap();
        let read = call("Read", json!({"path":"a.txt"}));
        let edit = call(
            "Edit",
            json!({"path":"a.txt","oldText":"one","newText":"two"}),
        );
        assert!(project.prepare(&edit).is_err());
        project.prepare(&read).unwrap();
        let action = project.prepare(&edit).unwrap();
        std::fs::write(temp.path().join("a.txt"), "raced").unwrap();
        assert!(project.apply(temp.path(), action).await.is_err());
        std::fs::write(temp.path().join("a.txt"), "one\r\n").unwrap();
        let action = project.prepare(&edit).unwrap();
        project.apply(temp.path(), action).await.unwrap();
        assert_eq!(
            std::fs::read(temp.path().join("a.txt")).unwrap(),
            b"two\r\n"
        );
        let create = call("Write", json!({"path":"b.txt","content":"new"}));
        let action = project.prepare(&create).unwrap();
        std::fs::write(temp.path().join("b.txt"), "other").unwrap();
        assert!(project.apply(temp.path(), action).await.is_err());
        assert_eq!(std::fs::read(temp.path().join("b.txt")).unwrap(), b"other");
        assert!(
            project
                .prepare(&call("Read", json!({"path":"../outside"})))
                .is_err()
        );
    }
}

#[cfg(test)]
mod activityTests;
