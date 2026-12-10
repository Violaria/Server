//! Local observations and delivery for one foreground project.
use super::*;
use cap_std::fs::File;
use std::io::{Read, Write};
use tokio::time::{Duration, sleep};

const DELIVERY_LIMIT: u64 = 8 * 1024 * 1024;

pub struct Delivery {
    path: PathBuf,
    bytes: Vec<u8>,
    digest: String,
}
impl Delivery {
    pub(super) fn read(project: &Project, path: &str) -> io::Result<Self> {
        let path = files::projectPath(path)?;
        let (directory, inside) = project.place(&path);
        let file: File = directory.open(&inside)?;
        let metadata = file.metadata()?;
        if !metadata.is_file() || metadata.len() > DELIVERY_LIMIT {
            return Err(invalid("Expected a regular project file of at most 8 MiB"));
        }
        let mut bytes = Vec::new();
        file.take(DELIVERY_LIMIT + 1).read_to_end(&mut bytes)?;
        if bytes.len() as u64 > DELIVERY_LIMIT {
            return Err(invalid("File grew past delivery limit"));
        }
        let digest = format!("{:x}", Sha256::digest(&bytes));
        Ok(Self {
            path,
            bytes,
            digest,
        })
    }
    pub(super) fn preview(&self) -> Value {
        json!({"file":self.path,"bytes":self.bytes.len(),"sha256":self.digest,"destination":"local user file inbox"})
    }
    pub(super) fn deliver(self, state: &Path) -> io::Result<Value> {
        let name = self
            .path
            .file_name()
            .ok_or_else(|| invalid("Missing file name"))?;
        let inbox = state
            .join("receivedFiles")
            .join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&inbox)?;
        let mut temp = tempfile::NamedTempFile::new_in(&inbox)?;
        temp.write_all(&self.bytes)?;
        temp.as_file().sync_all()?;
        let path = inbox.join(name);
        temp.persist_noclobber(&path).map_err(|e| e.error)?;
        Ok(json!({"file":path,"bytes":self.bytes.len(),"sha256":self.digest}))
    }
}
pub(super) fn integer(args: &Value, field: &str, max: u64) -> io::Result<u64> {
    args[field]
        .as_u64()
        .filter(|n| (1..=max).contains(n))
        .ok_or_else(|| invalid(&format!("{field} must be between 1 and {max}")))
}
pub(super) async fn wait(seconds: u64) -> io::Result<Value> {
    sleep(Duration::from_secs(seconds)).await;
    Ok(json!({"elapsedSeconds":seconds}))
}
pub(super) fn tool(
    name: &str,
    description: &str,
    properties: Value,
    required: &[&str],
) -> ModelCallTool {
    ModelCallTool {
        name: name.into(),
        description: description.into(),
        inputSchema: json!({
            "type":"object","properties":properties,"required":required,"additionalProperties":false
        }),
    }
}
pub(super) fn definitions() -> Vec<ModelCallTool> {
    let mut tools = vec![
        tool(
            "PushNotification",
            "Send one desktop notification to the local user.",
            json!({"message":{"type":"string","maxLength":1024}}),
            &["message"],
        ),
        tool(
            "WebBrowser",
            "Render an HTTP(S) development page in an isolated local Chromium browser and capture the resulting DOM or screenshot.",
            json!({"url":{"type":"string"},"mode":{"enum":["dom","screenshot"]}}),
            &["url", "mode"],
        ),
        tool(
            "Monitor",
            "Start a background watch for project file or directory metadata changes, list watches, or stop one by id.",
            json!({"action":{"enum":["start","list","stop"]},"path":{"type":"string"},"id":{"type":"string"},"seconds":{"type":"integer","minimum":1,"maximum":1800}}),
            &["action"],
        ),
        tool(
            "SubscribePR",
            "Watch a GitHub pull request for changes to reviews, comments and CI via the installed authenticated gh CLI. List or stop watches.",
            json!({"action":{"enum":["start","list","stop"]},"repository":{"type":"string"},"number":{"type":"integer","minimum":1},"id":{"type":"string"},"seconds":{"type":"integer","minimum":1,"maximum":1800}}),
            &["action"],
        ),
        tool(
            "CtxInspect",
            "Inspect the model call, reported usage, and retained project conversation turns.",
            json!({}),
            &[],
        ),
        tool(
            "Snip",
            "Keep only the newest completed turns for future requests. Takes effect after this turn.",
            json!({"keepTurns":{"type":"integer","minimum":0,"maximum":64}}),
            &["keepTurns"],
        ),
        tool(
            "ListPeers",
            "List other live local project conversations for this Host identity.",
            json!({}),
            &[],
        ),
        tool(
            "Sleep",
            "Wait without starting a shell. The operator can interrupt this wait.",
            json!({"seconds":{"type":"integer","minimum":1,"maximum":1800}}),
            &["seconds"],
        ),
        tool(
            "TerminalCapture",
            "Get the captured stdout, stderr and exit code of the last command in this project conversation.",
            json!({}),
            &[],
        ),
        tool(
            "SendUserFile",
            "Deliver a project file to this user's local file inbox. Binary files are supported.",
            json!({"path":{"type":"string"}}),
            &["path"],
        ),
    ];
    if diagnosticsEnabled() {
        tools.push(tool(
            "OverflowTest",
            "Generate a deterministic bounded diagnostic payload of the requested byte length.",
            json!({"bytes":{"type":"integer","minimum":1,"maximum":16384}}),
            &["bytes"],
        ));
    }
    tools
}
pub(super) fn diagnosticsEnabled() -> bool {
    std::env::var("ARMILLARY_PROJECT_DIAGNOSTICS").as_deref() == Ok("1")
}
