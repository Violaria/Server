//! The task list of a project, kept in the operator's state directory.
use super::*;
use serde::{Deserialize, Serialize};
use std::fs;

/// Tasks of one project.
const Limit: usize = 200;
const TextBytes: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub enum Status {
    Pending,
    InProgress,
    Completed,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Task {
    pub Id: u64,
    pub Subject: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub Description: String,
    pub Status: Status,
    /// Tasks that have to be completed before this one.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub BlockedBy: Vec<u64>,
}
#[derive(Default, Serialize, Deserialize)]
struct List {
    Last: u64,
    Tasks: Vec<Task>,
}
impl List {
    fn Add(&mut self, Subject: &str, Description: &str, Status: Status) -> io::Result<Task> {
        if Subject.trim().is_empty() || Subject.len() > TextBytes || Description.len() > TextBytes {
            return Err(Invalid(
                "Expected a subject, and at most 4096 bytes of each text",
            ));
        }
        if self.Tasks.len() >= Limit {
            return Err(Invalid("A project keeps at most 200 tasks"));
        }
        self.Last += 1;
        let Task = Task {
            Id: self.Last,
            Subject: Subject.into(),
            Description: Description.into(),
            Status,
            BlockedBy: Vec::new(),
        };
        self.Tasks.push(Task.clone());
        Ok(Task)
    }
    fn Position(&self, Id: u64) -> io::Result<usize> {
        self.Tasks
            .iter()
            .position(|Task| Task.Id == Id)
            .ok_or_else(|| Invalid("Unknown task"))
    }
}

pub struct Tasks {
    Path: PathBuf,
}
impl Tasks {
    /// The tasks of the project in `root`, which is an absolute path.
    pub fn Of(State: &Path, Root: &Path) -> Self {
        let Name = Hash(Root.as_os_str().as_encoded_bytes())
            .iter()
            .map(|Byte| format!("{Byte:02x}"))
            .collect::<String>();
        Self {
            Path: State.join("projectTasks").join(format!("{Name}.json")),
        }
    }
    pub fn Path(&self) -> &Path {
        &self.Path
    }
    fn Read(&self) -> io::Result<List> {
        match fs::read(&self.Path) {
            Ok(Bytes) => Ok(serde_json::from_slice(&Bytes)?),
            Err(Error) if Error.kind() == io::ErrorKind::NotFound => Ok(List::default()),
            Err(Error) => Err(Error),
        }
    }
    fn Edit<T>(&self, Change: impl FnOnce(&mut List) -> io::Result<T>) -> io::Result<T> {
        let Parent = self
            .Path
            .parent()
            .ok_or_else(|| Invalid("Missing parent"))?;
        fs::create_dir_all(Parent)?;
        let Lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.Path.with_extension("lock"))?;
        Lock.lock()?;
        let mut List = self.Read()?;
        let Result = Change(&mut List)?;
        Receipt::Replace(&self.Path, &serde_json::to_vec(&List)?)?;
        Ok(Result)
    }
    pub fn List(&self) -> io::Result<Vec<Task>> {
        Ok(self.Read()?.Tasks)
    }
    pub fn Get(&self, Id: u64) -> io::Result<Task> {
        let List = self.Read()?;
        Ok(List.Tasks[List.Position(Id)?].clone())
    }
    pub fn Create(&self, Subject: &str, Description: &str) -> io::Result<Task> {
        self.Edit(|List| List.Add(Subject, Description, Status::Pending))
    }
    /// Changes the named fields. The status `deleted` removes the task.
    pub fn Update(&self, Id: u64, Fields: &Value) -> io::Result<Value> {
        self.Edit(|List| {
            let Position = List.Position(Id)?;
            if Fields["Status"] == "Deleted" {
                List.Tasks.remove(Position);
                for Task in &mut List.Tasks {
                    Task.BlockedBy.retain(|Other| *Other != Id);
                }
                return Ok(json!({"Deleted":Id}));
            }
            let mut Task = List.Tasks[Position].clone();
            if let Some(Status) = Fields.get("Status") {
                Task.Status = serde_json::from_value(Status.clone())?;
            }
            for (Name, Field) in [
                ("Subject", &mut Task.Subject),
                ("Description", &mut Task.Description),
            ] {
                if Fields.get(Name).is_some() {
                    let Text = Arg(Fields, Name)?;
                    if Text.len() > TextBytes || (Name == "Subject" && Text.trim().is_empty()) {
                        return Err(Invalid("Expected a text of at most 4096 bytes"));
                    }
                    *Field = Text.into();
                }
            }
            if let Some(Blocking) = Fields.get("BlockedBy") {
                let Blocking: Vec<u64> = serde_json::from_value(Blocking.clone())?;
                for Other in &Blocking {
                    if *Other == Id {
                        return Err(Invalid("A task cannot wait for itself"));
                    }
                    List.Position(*Other)?;
                }
                Task.BlockedBy = Blocking;
            }
            List.Tasks[Position] = Task.clone();
            Ok(serde_json::to_value(Task)?)
        })
    }
    /// Replaces the list. A list whose tasks are all completed is cleared.
    fn Write(&self, Todos: &[Value]) -> io::Result<Value> {
        self.Edit(|List| {
            let Before = std::mem::take(&mut List.Tasks);
            for Todo in Todos {
                let Status = serde_json::from_value(Todo["Status"].clone())?;
                List.Add(Arg(Todo, "Content")?, "", Status)?;
            }
            let Written = List.Tasks.clone();
            if Written.iter().all(|Task| Task.Status == Status::Completed) {
                List.Tasks.clear();
            }
            Ok(json!({"Before":Before,"Tasks":Written}))
        })
    }
    pub(super) fn Call(&self, Name: &str, Args: &Value) -> io::Result<Value> {
        match Name {
            "TodoWrite" => self.Write(
                Args["Todos"]
                    .as_array()
                    .ok_or_else(|| Invalid("Missing list: todos"))?,
            ),
            "TaskCreate" => {
                let Description = match Args.get("Description") {
                    Some(_) => Arg(Args, "Description")?,
                    None => "",
                };
                Ok(serde_json::to_value(
                    self.Create(Arg(Args, "Subject")?, Description)?,
                )?)
            }
            "TaskGet" => Ok(serde_json::to_value(self.Get(Identifier(Args)?)?)?),
            "TaskUpdate" => self.Update(Identifier(Args)?, Args),
            "TaskList" => Ok(json!({"Tasks":self.List()?})),
            _ => Err(Invalid("Unknown task tool")),
        }
    }
}
fn Identifier(Args: &Value) -> io::Result<u64> {
    Args["Id"]
        .as_u64()
        .ok_or_else(|| Invalid("Missing number: id"))
}
pub(super) fn Named(Name: &str) -> bool {
    matches!(
        Name,
        "TodoWrite" | "TaskCreate" | "TaskGet" | "TaskUpdate" | "TaskList"
    )
}
pub(super) fn Definitions() -> Vec<ModelCallTool> {
    let Status = json!({"enum":["Pending","InProgress","Completed"]});
    let Id = json!({"type":"integer","minimum":1});
    vec![
        Tool(
            "TodoWrite",
            "Replace the project's task list. Use it to plan and track work of three or more steps: mark one task InProgress while working on it and Completed as soon as it is done.",
            json!({"Todos":{"type":"array","items":{"type":"object","required":["Content","Status"],"additionalProperties":false,
                "properties":{"Content":{"type":"string"},"Status":Status}}}}),
            &["Todos"],
        ),
        Tool(
            "TaskCreate",
            "Add one task to the project's task list.",
            json!({"Subject":{"type":"string"},"Description":{"type":"string"}}),
            &["Subject"],
        ),
        Tool(
            "TaskGet",
            "Read one task of the project's task list.",
            json!({"Id":Id}),
            &["Id"],
        ),
        Tool(
            "TaskUpdate",
            "Change a task. The status Deleted removes it; BlockedBy names the tasks to complete first.",
            json!({"Id":Id,"Subject":{"type":"string"},"Description":{"type":"string"},
                "Status":{"enum":["Pending","InProgress","Completed","Deleted"]},
                "BlockedBy":{"type":"array","items":Id}}),
            &["Id"],
        ),
        Tool("TaskList", "List the project's tasks.", json!({}), &[]),
    ]
}
