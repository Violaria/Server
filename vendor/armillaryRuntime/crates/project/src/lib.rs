//! Foreground tools for a project opened on the user's own machine.
use ArmillaryProtocol::{ModelCallTool, ToolCall};
use cap_std::{ambient_authority, fs::Dir};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    io,
    path::{Path, PathBuf},
};

mod Desktop;
mod Files;
pub mod FolderWorkspace;
mod Notebook;
pub mod ProjectPlugins;
mod Prompts;
mod Receipt;
mod Search;
mod Shell;
pub mod Skills;
pub mod Tasks;
mod Torch;

pub struct Project {
    directory: Dir,
    pub root: PathBuf,
    pub library: Skills::Library,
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
    Denied,
}
impl Decision {
    fn name(self) -> &'static str {
        match self {
            Self::Unasked => "unasked",
            Self::Operator => "operator",
            Self::Denied => "denied",
        }
    }
}

pub enum Action {
    Read(Value),
    Change(Files::Change),
    Command(String),
    Tasks(String, Value),
}

impl Project {
    pub fn open(root: &Path) -> io::Result<Self> {
        let root = root.canonicalize()?;
        Ok(Self {
            directory: Dir::open_ambient_dir(&root, ambient_authority())?,
            root,
            library: Skills::Library::default(),
            observed: BTreeMap::new(),
        })
    }

    pub fn prepare(&mut self, call: &ToolCall) -> io::Result<Action> {
        let args = &call.arguments;
        match call.name.as_str() {
            name if Tasks::named(name) => Ok(Action::Tasks(name.into(), args.clone())),
            "Read" => self.readFile(arg(args, "path")?).map(Action::Read),
            "Write" | "Edit" | "NotebookEdit" => {
                self.prepareChange(&call.name, args).map(Action::Change)
            }
            "Glob" | "Grep" => self
                .search(&call.name, arg(args, "pattern")?)
                .map(Action::Read),
            Shell::NAME => {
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
            Action::Read(_) | Action::Tasks(..) => None,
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
            Receipt::Receipt::begin(state, scope, modelCall, call, &self.root, preview, decision)?;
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
            Action::Tasks(name, args) => Tasks::Tasks::of(state, &self.root).call(&name, &args),
            Action::Command(command) => Shell::run(&self.root, &command).await,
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
        (Shell::NAME, Shell::DESCRIPTION, &["command"]),
    ].into_iter().map(|(name,description,fields)| {
        let properties: serde_json::Map<_,_> = fields.iter().map(|field|(field.to_string(),json!({"type":"string"}))).collect();
        ModelCallTool{name:name.into(),description:description.into(),inputSchema:json!({"type":"object","properties":properties,"required":fields,"additionalProperties":false})}
    }).chain(std::iter::once(Notebook::definition())).chain(Tasks::definitions()).collect()
}

fn tool(name: &str, description: &str, properties: Value, required: &[&str]) -> ModelCallTool {
    ModelCallTool {
        name: name.into(),
        description: description.into(),
        inputSchema: json!({
            "type":"object","properties":properties,"required":required,"additionalProperties":false
        }),
    }
}

#[cfg(test)]
mod Tests {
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
mod ProjectTests;
