//! The task list of a project, kept in the operator's state directory.
use super::*;
use serde::{Deserialize, Serialize};
use std::fs;

/// Tasks of one project.
const LIMIT: usize = 200;
const TEXT: usize = 4096;

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Status {
    Pending,
    InProgress,
    Completed,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Task {
    pub id: u64,
    pub subject: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    pub status: Status,
    /// Tasks that have to be completed before this one.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blockedBy: Vec<u64>,
}
#[derive(Default, Serialize, Deserialize)]
struct List {
    last: u64,
    tasks: Vec<Task>,
}
impl List {
    fn add(&mut self, subject: &str, description: &str, status: Status) -> io::Result<Task> {
        if subject.trim().is_empty() || subject.len() > TEXT || description.len() > TEXT {
            return Err(invalid(
                "Expected a subject, and at most 4096 bytes of each text",
            ));
        }
        if self.tasks.len() >= LIMIT {
            return Err(invalid("A project keeps at most 200 tasks"));
        }
        self.last += 1;
        let task = Task {
            id: self.last,
            subject: subject.into(),
            description: description.into(),
            status,
            blockedBy: Vec::new(),
        };
        self.tasks.push(task.clone());
        Ok(task)
    }
    fn position(&self, id: u64) -> io::Result<usize> {
        self.tasks
            .iter()
            .position(|task| task.id == id)
            .ok_or_else(|| invalid("Unknown task"))
    }
}

pub struct Tasks {
    path: PathBuf,
}
impl Tasks {
    /// The tasks of the project in `root`, which is an absolute path.
    pub fn of(state: &Path, root: &Path) -> Self {
        let name = hash(root.as_os_str().as_encoded_bytes())
            .iter()
            .map(|byte| format!("{byte:02x}"))
            .collect::<String>();
        Self {
            path: state.join("projectTasks").join(format!("{name}.json")),
        }
    }
    pub fn path(&self) -> &Path {
        &self.path
    }
    fn read(&self) -> io::Result<List> {
        match fs::read(&self.path) {
            Ok(bytes) => Ok(serde_json::from_slice(&bytes)?),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(List::default()),
            Err(error) => Err(error),
        }
    }
    fn edit<T>(&self, change: impl FnOnce(&mut List) -> io::Result<T>) -> io::Result<T> {
        let parent = self
            .path
            .parent()
            .ok_or_else(|| invalid("Missing parent"))?;
        fs::create_dir_all(parent)?;
        let lock = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(self.path.with_extension("lock"))?;
        lock.lock()?;
        let mut list = self.read()?;
        let result = change(&mut list)?;
        receipt::replace(&self.path, &serde_json::to_vec(&list)?)?;
        Ok(result)
    }
    pub fn list(&self) -> io::Result<Vec<Task>> {
        Ok(self.read()?.tasks)
    }
    pub fn get(&self, id: u64) -> io::Result<Task> {
        let list = self.read()?;
        Ok(list.tasks[list.position(id)?].clone())
    }
    pub fn create(&self, subject: &str, description: &str) -> io::Result<Task> {
        self.edit(|list| list.add(subject, description, Status::Pending))
    }
    /// Changes the named fields. The status `deleted` removes the task.
    pub fn update(&self, id: u64, fields: &Value) -> io::Result<Value> {
        self.edit(|list| {
            let position = list.position(id)?;
            if fields["status"] == "deleted" {
                list.tasks.remove(position);
                for task in &mut list.tasks {
                    task.blockedBy.retain(|other| *other != id);
                }
                return Ok(json!({"deleted":id}));
            }
            let mut task = list.tasks[position].clone();
            if let Some(status) = fields.get("status") {
                task.status = serde_json::from_value(status.clone())?;
            }
            for (name, field) in [
                ("subject", &mut task.subject),
                ("description", &mut task.description),
            ] {
                if fields.get(name).is_some() {
                    let text = arg(fields, name)?;
                    if text.len() > TEXT || (name == "subject" && text.trim().is_empty()) {
                        return Err(invalid("Expected a text of at most 4096 bytes"));
                    }
                    *field = text.into();
                }
            }
            if let Some(blocking) = fields.get("blockedBy") {
                let blocking: Vec<u64> = serde_json::from_value(blocking.clone())?;
                for other in &blocking {
                    if *other == id {
                        return Err(invalid("A task cannot wait for itself"));
                    }
                    list.position(*other)?;
                }
                task.blockedBy = blocking;
            }
            list.tasks[position] = task.clone();
            Ok(serde_json::to_value(task)?)
        })
    }
    /// Replaces the list. A list whose tasks are all completed is cleared.
    fn write(&self, todos: &[Value]) -> io::Result<Value> {
        self.edit(|list| {
            let before = std::mem::take(&mut list.tasks);
            for todo in todos {
                let status = serde_json::from_value(todo["status"].clone())?;
                list.add(arg(todo, "content")?, "", status)?;
            }
            let written = list.tasks.clone();
            if written.iter().all(|task| task.status == Status::Completed) {
                list.tasks.clear();
            }
            Ok(json!({"before":before,"tasks":written}))
        })
    }
    pub(super) fn call(&self, name: &str, args: &Value) -> io::Result<Value> {
        match name {
            "TodoWrite" => self.write(
                args["todos"]
                    .as_array()
                    .ok_or_else(|| invalid("Missing list: todos"))?,
            ),
            "TaskCreate" => {
                let description = match args.get("description") {
                    Some(_) => arg(args, "description")?,
                    None => "",
                };
                Ok(serde_json::to_value(
                    self.create(arg(args, "subject")?, description)?,
                )?)
            }
            "TaskGet" => Ok(serde_json::to_value(self.get(identifier(args)?)?)?),
            "TaskUpdate" => self.update(identifier(args)?, args),
            "TaskList" => Ok(json!({"tasks":self.list()?})),
            _ => Err(invalid("Unknown task tool")),
        }
    }
}
fn identifier(args: &Value) -> io::Result<u64> {
    args["id"]
        .as_u64()
        .ok_or_else(|| invalid("Missing number: id"))
}
pub(super) fn named(name: &str) -> bool {
    matches!(
        name,
        "TodoWrite" | "TaskCreate" | "TaskGet" | "TaskUpdate" | "TaskList"
    )
}
pub(super) fn definitions() -> Vec<ModelCallTool> {
    let status = json!({"enum":["pending","inProgress","completed"]});
    let id = json!({"type":"integer","minimum":1});
    vec![
        activity::tool(
            "TodoWrite",
            "Replace the project's task list. Use it to plan and track work of three or more steps: mark one task inProgress while working on it and completed as soon as it is done.",
            json!({"todos":{"type":"array","items":{"type":"object","required":["content","status"],"additionalProperties":false,
                "properties":{"content":{"type":"string"},"status":status}}}}),
            &["todos"],
        ),
        activity::tool(
            "TaskCreate",
            "Add one task to the project's task list.",
            json!({"subject":{"type":"string"},"description":{"type":"string"}}),
            &["subject"],
        ),
        activity::tool(
            "TaskGet",
            "Read one task of the project's task list.",
            json!({"id":id}),
            &["id"],
        ),
        activity::tool(
            "TaskUpdate",
            "Change a task. The status deleted removes it; blockedBy names the tasks to complete first.",
            json!({"id":id,"subject":{"type":"string"},"description":{"type":"string"},
                "status":{"enum":["pending","inProgress","completed","deleted"]},
                "blockedBy":{"type":"array","items":id}}),
            &["id"],
        ),
        activity::tool("TaskList", "List the project's tasks.", json!({}), &[]),
    ]
}
