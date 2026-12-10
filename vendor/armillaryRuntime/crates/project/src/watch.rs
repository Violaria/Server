//! Bounded project watches. Each task belongs to its foreground conversation.
use super::*;
use std::time::Duration;
use tokio::process::Command;
use tokio::{sync::mpsc, task::JoinHandle, time};

pub enum Source {
    File(PathBuf),
    PullRequest { repo: String, number: u64 },
}
impl Source {
    pub fn describe(&self) -> Value {
        match self {
            Self::File(path) => json!({"file":path}),
            Self::PullRequest { repo, number } => json!({"repository":repo,"pullRequest":number}),
        }
    }
    pub fn pullRequest(repo: &str, number: u64) -> io::Result<Self> {
        let validPart = |part: &str| {
            !part.is_empty()
                && part.len() <= 100
                && !part.starts_with(['.', '-'])
                && part
                    .bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
        };
        if number == 0
            || !repo
                .split_once('/')
                .is_some_and(|(a, b)| validPart(a) && validPart(b))
        {
            return Err(invalid(
                "Expected owner/repository and a positive pull request number",
            ));
        }
        Ok(Self::PullRequest {
            repo: repo.into(),
            number,
        })
    }
    async fn sample(&self, dir: &Dir) -> io::Result<Value> {
        match self {
            Self::File(path) => match dir.metadata(path) {
                Ok(meta) => Ok(
                    json!({"exists":true,"size":meta.len(),"directory":meta.is_dir(),
                    "modified":meta.modified()?.into_std().duration_since(std::time::UNIX_EPOCH).map_err(io::Error::other)?.as_nanos().to_string()}),
                ),
                Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(json!({"exists":false})),
                Err(e) => Err(e),
            },
            Self::PullRequest { repo, number } => {
                let mut command = Command::new("gh");
                command.current_dir(std::env::temp_dir()).env("GH_PROMPT_DISABLED","1").env("GH_HOST","github.com")
                    .args(["pr","view",&number.to_string(),"--repo",&format!("github.com/{repo}"),"--json",
                           "state,headRefOid,reviews,statusCheckRollup,comments,reviewDecision","--jq",
                           "{state,headRefOid,reviewDecision,reviews:[.reviews[]|{id,state}],checks:[.statusCheckRollup[]|{name,context,status,state,conclusion}],comments:[.comments[].id]}"])
                    .stdin(std::process::Stdio::null()).kill_on_drop(true);
                let out = time::timeout(Duration::from_secs(20), super::shell::output(command))
                    .await
                    .map_err(|_| invalid("GitHub read timed out"))??;
                if out["exitCode"] != 0 {
                    return Err(io::Error::other("gh pr view failed"));
                }
                if out["truncated"] == true {
                    return Err(invalid("Pull request status exceeds limit"));
                }
                let stdout = arg(&out, "stdout")?;
                let data: Value = serde_json::from_str(stdout)?;
                Ok(
                    json!({"state":data["state"],"reviewDecision":data["reviewDecision"],"head":data["headRefOid"],
                    "reviews":data["reviews"].as_array().map(Vec::len),"comments":data["comments"].as_array().map(Vec::len),
                    "checks":data["checks"],"activityDigest":format!("{:x}",Sha256::digest(stdout.as_bytes()))}),
                )
            }
        }
    }
}
pub struct Watches {
    sender: mpsc::Sender<Value>,
    receiver: mpsc::Receiver<Value>,
    tasks: BTreeMap<String, (Value, JoinHandle<Result<(), mpsc::error::SendError<Value>>>)>,
}
impl Default for Watches {
    fn default() -> Self {
        let (sender, receiver) = mpsc::channel(64);
        Self {
            sender,
            receiver,
            tasks: BTreeMap::new(),
        }
    }
}
impl Watches {
    pub fn list(&self) -> Value {
        json!(
            self.tasks
                .iter()
                .filter(|(_, (_, task))| !task.is_finished())
                .map(|(id, (source, _))| json!({"id":id,"source":source}))
                .collect::<Vec<_>>()
        )
    }
    pub fn stop(&mut self, id: &str) -> io::Result<Value> {
        let (_, task) = self
            .tasks
            .remove(id)
            .ok_or_else(|| invalid("Unknown watch"))?;
        task.abort();
        Ok(json!({"stopped":id}))
    }
    pub async fn event(&mut self) -> Option<Value> {
        self.receiver.recv().await
    }
    pub(super) async fn start(
        &mut self,
        dir: Dir,
        source: Source,
        seconds: u64,
    ) -> io::Result<Value> {
        self.tasks.retain(|_, (_, t)| !t.is_finished());
        if self.tasks.len() >= 8 {
            return Err(invalid("At most eight watches can run at once"));
        }
        let mut previous = source.sample(&dir).await?;
        let id = uuid::Uuid::new_v4().to_string();
        let description = source.describe();
        let receipt = json!({"watch":id,"source":description,"initial":previous,"seconds":seconds});
        let sender = self.sender.clone();
        let key = id.clone();
        let ended = description.clone();
        let step = match source {
            Source::File(_) => Duration::from_millis(500),
            Source::PullRequest { .. } => Duration::from_secs(30),
        };
        let task = tokio::spawn(async move {
            let watch = async {
                loop {
                    time::sleep(step).await;
                    match source.sample(&dir).await {
                        Ok(current) if current != previous => {
                            sender.send(json!({"watch":key,"source":source.describe(),"changed":current})).await?;
                            previous = current;
                        }
                        Ok(_) => (),
                        Err(error) => {
                            return sender
                                .send(json!({"watch":key,"source":source.describe(),"error":error.to_string()}))
                                .await;
                        }
                    }
                }
            };
            match time::timeout(Duration::from_secs(seconds), watch).await {
                Ok(outcome) => outcome,
                Err(_) => {
                    sender
                        .send(json!({"watch":key,"source":ended,"status":"expired"}))
                        .await
                }
            }
        });
        self.tasks.insert(id, (description, task));
        Ok(receipt)
    }
}
impl Drop for Watches {
    fn drop(&mut self) {
        for (_, task) in self.tasks.values() {
            task.abort();
        }
    }
}
