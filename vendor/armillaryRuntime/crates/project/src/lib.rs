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
    Directory: Dir,
    pub Root: PathBuf,
    pub Library: Skills::Library,
    Observed: BTreeMap<PathBuf, [u8; 32]>,
}

fn Invalid(Message: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, Message)
}

fn Arg<'a>(Args: &'a Value, Name: &str) -> io::Result<&'a str> {
    Args.get(Name)
        .and_then(Value::as_str)
        .ok_or_else(|| Invalid(&format!("Missing string: {Name}")))
}

fn Hash(Bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(Bytes).into()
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
    fn Name(self) -> &'static str {
        match self {
            Self::Unasked => "Unasked",
            Self::Operator => "Operator",
            Self::Denied => "Denied",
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
    pub fn Open(Root: &Path) -> io::Result<Self> {
        let Root = Root.canonicalize()?;
        Ok(Self {
            Directory: Dir::open_ambient_dir(&Root, ambient_authority())?,
            Root,
            Library: Skills::Library::default(),
            Observed: BTreeMap::new(),
        })
    }

    pub fn Prepare(&mut self, Call: &ToolCall) -> io::Result<Action> {
        let Args = &Call.Arguments;
        match Call.Name.as_str() {
            Name if Tasks::Named(Name) => Ok(Action::Tasks(Name.into(), Args.clone())),
            "Read" => self.ReadFile(Arg(Args, "Path")?).map(Action::Read),
            "Write" | "Edit" | "NotebookEdit" => {
                self.PrepareChange(&Call.Name, Args).map(Action::Change)
            }
            "Glob" | "Grep" => self
                .Search(&Call.Name, Arg(Args, "Pattern")?)
                .map(Action::Read),
            Shell::Name => {
                let Command = Arg(Args, "Command")?;
                if Command.is_empty() || Command.len() > 16384 {
                    return Err(Invalid("Invalid command length"));
                }
                Ok(Action::Command(Command.into()))
            }
            _ => Err(Invalid("Unknown project tool")),
        }
    }

    pub fn Preview(&self, Action: &Action) -> Option<Value> {
        match Action {
            Action::Read(_) | Action::Tasks(..) => None,
            Action::Change(Change) => {
                Some(json!({"Path":Change.Path,"Before":Change.Before,"After":Change.After}))
            }
            Action::Command(Script) => Some(json!({"Command":Script,"Cwd":self.Root})),
        }
    }

    pub async fn Resolve(
        &mut self,
        State: &Path,
        Scope: &str,
        ModelCall: &str,
        Call: &ToolCall,
        Action: Action,
        Decision: Decision,
    ) -> io::Result<Value> {
        // Read-only operations bind the receipt to their original arguments.
        let Preview = self.Preview(&Action);
        let Preview = match &Preview {
            Some(Effect) => Effect,
            None => &Call.Arguments,
        };
        let Receipt =
            Receipt::Receipt::Begin(State, Scope, ModelCall, Call, &self.Root, Preview, Decision)?;
        if Decision == Decision::Denied {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "User approval not granted",
            ));
        }
        let Result = self.Apply(State, Action).await;
        Receipt.Finish(&Result)?;
        Result
    }

    async fn Apply(&mut self, State: &Path, Action: Action) -> io::Result<Value> {
        match Action {
            Action::Read(Value) => Ok(Value),
            Action::Change(Change) => self.WriteChange(Change),
            Action::Tasks(Name, Args) => Tasks::Tasks::Of(State, &self.Root).Call(&Name, &Args),
            Action::Command(Command) => Shell::Run(&self.Root, &Command).await,
        }
    }
}

pub fn Definitions() -> Vec<ModelCallTool> {
    [
        ("Read", "Read a UTF-8 file in this local project before changing it.", &["Path"][..]),
        ("Write", "Create or replace a UTF-8 file in this project. Existing files must have been read.", &["Path","Content"]),
        ("Edit", "Replace one exact occurrence in a previously read UTF-8 file.", &["Path","OldText","NewText"]),
        ("Glob", "Find project files by relative glob pattern, e.g. **/*.rs.", &["Pattern"]),
        ("Grep", "Find lines in project text files matching a regular expression.", &["Pattern"]),
        (Shell::Name, Shell::Description, &["Command"]),
    ].into_iter().map(|(Name,Description,Fields)| {
        let Properties: serde_json::Map<_,_> = Fields.iter().map(|Field|(Field.to_string(),json!({"type":"string"}))).collect();
        ModelCallTool{Name:Name.into(),Description:Description.into(),InputSchema:json!({"type":"object","properties":Properties,"required":Fields,"additionalProperties":false})}
    }).chain(std::iter::once(Notebook::Definition())).chain(Tasks::Definitions()).collect()
}

fn Tool(Name: &str, Description: &str, Properties: Value, Required: &[&str]) -> ModelCallTool {
    ModelCallTool {
        Name: Name.into(),
        Description: Description.into(),
        InputSchema: json!({
            "type":"object","properties":Properties,"required":Required,"additionalProperties":false
        }),
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    fn Call(Name: &str, Arguments: Value) -> ToolCall {
        ToolCall {
            Id: "one".into(),
            Name: Name.into(),
            Arguments,
        }
    }
    #[tokio::test]
    async fn ProjectEditsObservePreviewsAndConcurrentChanges() {
        let Temp = tempfile::tempdir().unwrap();
        std::fs::write(Temp.path().join("a.txt"), "one\r\n").unwrap();
        let mut Project = Project::Open(Temp.path()).unwrap();
        let Read = Call("Read", json!({"Path":"a.txt"}));
        let Edit = Call(
            "Edit",
            json!({"Path":"a.txt","OldText":"one","NewText":"two"}),
        );
        assert!(Project.Prepare(&Edit).is_err());
        Project.Prepare(&Read).unwrap();
        let Action = Project.Prepare(&Edit).unwrap();
        std::fs::write(Temp.path().join("a.txt"), "raced").unwrap();
        assert!(Project.Apply(Temp.path(), Action).await.is_err());
        std::fs::write(Temp.path().join("a.txt"), "one\r\n").unwrap();
        let Action = Project.Prepare(&Edit).unwrap();
        Project.Apply(Temp.path(), Action).await.unwrap();
        assert_eq!(
            std::fs::read(Temp.path().join("a.txt")).unwrap(),
            b"two\r\n"
        );
        let Create = Call("Write", json!({"Path":"b.txt","Content":"new"}));
        let Action = Project.Prepare(&Create).unwrap();
        std::fs::write(Temp.path().join("b.txt"), "other").unwrap();
        assert!(Project.Apply(Temp.path(), Action).await.is_err());
        assert_eq!(std::fs::read(Temp.path().join("b.txt")).unwrap(), b"other");
        assert!(
            Project
                .Prepare(&Call("Read", json!({"Path":"../outside"})))
                .is_err()
        );
    }
}

#[cfg(test)]
mod ProjectTests;
