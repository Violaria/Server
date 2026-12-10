//! Terminal adapter: a durable binding is attached once, never launched during recovery.
use super::*;
use crate::Tools;
use armillaryCore::{
    JobContext, JobExecutor, JobExecutorSpec, JobOutput, SessionContext, ToolHost,
};
use armillaryProtocol::*;
use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::{process::Stdio, sync::Arc};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TerminalConfig {
    pub holder: Executable,
    pub interactionDescription: String,
    /// Start holders through the supervisor in the terminals root, outside this
    /// Host's process lifetime. The executor digest does not depend on it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub supervised: bool,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    directory: PathBuf,
    launch: PtyLaunchConfig,
}

pub struct TerminalJobExecutor {
    tools: Arc<Tools>,
    execution: ExecutionConfig,
    holder: Executable,
    root: PathBuf,
    spec: JobExecutorSpec,
    setsid: Executable,
    supervised: bool,
}

impl TerminalJobExecutor {
    pub fn new(
        tools: Arc<Tools>,
        execution: ExecutionConfig,
        config: &TerminalConfig,
        root: PathBuf,
    ) -> Result<Self> {
        if !config.holder.path.is_absolute()
            || !root.is_absolute()
            || config.interactionDescription.trim().is_empty()
        {
            return Err(fault("pty.config"));
        }
        verify(&config.holder)?;
        let holderPath = config
            .holder
            .path
            .canonicalize()
            .map_err(|_| fault("pty.config"))?;
        let parent = root
            .parent()
            .ok_or_else(|| fault("pty.config"))?
            .canonicalize()
            .map_err(|_| fault("pty.config"))?;
        for workspace in tools.workspaces.values() {
            let workspace = workspace
                .path
                .canonicalize()
                .map_err(|_| fault("pty.config"))?;
            if holderPath.starts_with(&workspace) || parent.starts_with(&workspace) {
                return Err(fault("pty.endpoint"));
            }
        }
        let setsid = Executable {
            path: "/usr/bin/setsid".into(),
            sha256: digest(&std::fs::read("/usr/bin/setsid").map_err(|_| fault("pty.config"))?),
        };
        let command = tools
            .execution
            .as_ref()
            .ok_or_else(|| fault("pty.config"))?
            .describe();
        let schema: Value =
            serde_json::from_str(armillaryProtocol::SCHEMA).map_err(|_| fault("pty.config"))?;
        let spec = JobExecutorSpec {
            kind: "terminal".into(),
            inputSchema: json!({"type":"object","properties":{"command":command.inputSchema,"size":schema["$defs"]["PtySize"]},"required":["command","size"],"additionalProperties":false}),
            implementationDigest: digest(&armillaryCore::stableJson::toVec(&json!({"version":"terminal","executor":command.implementationDigest,"holder":config.holder,"setsid":setsid})).map_err(|_| fault("pty.config"))?),
        };
        Ok(Self {
            tools,
            execution,
            holder: config.holder.clone(),
            root,
            spec,
            setsid,
            supervised: config.supervised,
        })
    }

    fn call(input: &Value) -> ToolCall {
        ToolCall {
            id: "jobTerminal".into(),
            name: "Exec".into(),
            arguments: input["command"].clone(),
        }
    }

    fn binding(&self, context: &JobContext) -> Result<Binding> {
        let bound = context
            .binding
            .as_ref()
            .ok_or_else(|| fault("job.bindingMissing"))?;
        let mut binding: Binding =
            serde_json::from_value(bound.value.clone()).map_err(|_| fault("pty.config"))?;
        binding.launch = PtyLaunchConfig::decode(
            &serde_json::to_vec(&bound.value["launch"]).map_err(|_| fault("pty.config"))?,
        )?;
        let ticket = binding
            .launch
            .ticket
            .as_ref()
            .ok_or_else(|| fault("pty.config"))?;
        if bound.executorDigest != self.spec.implementationDigest
            || bound.expiresAt != ticket.expiresAt
            || binding.directory != self.root.join(&context.jobId)
            || binding.launch.sessionId != context.sessionId
            || binding.launch.jobId != context.jobId
            || binding.launch.workspaceId != context.workspaceId
        {
            return Err(fault("pty.identity"));
        }
        Ok(binding)
    }

    fn client(&self, context: &JobContext) -> Result<PtyClient> {
        let binding = self.binding(context)?;
        Ok(PtyClient::new(
            &binding.directory,
            binding.launch.identity()?,
        ))
    }

    /// Start the bound holder: through the supervisor when configured, otherwise
    /// as a child that outlives this Host process.
    async fn launch(&self, binding: &Binding) -> Result<Option<tokio::process::Child>> {
        let executable = self.holder.clone();
        let root = self.root.clone();
        tokio::task::spawn_blocking(move || {
            use std::os::unix::fs::{DirBuilderExt, MetadataExt};
            verify(&executable)?;
            match std::fs::DirBuilder::new().mode(0o700).create(&root) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(_) => return Err(fault("pty.endpoint")),
            }
            let metadata = std::fs::symlink_metadata(root).map_err(|_| fault("pty.endpoint"))?;
            if !metadata.is_dir()
                || metadata.mode() & 0o777 != 0o700
                || metadata.uid() != rustix::process::getuid().as_raw()
            {
                return Err(fault("pty.endpoint"));
            }
            Ok(())
        })
        .await
        .map_err(|_| fault("pty.task"))??;
        if self.supervised {
            super::supervisor::request(
                &self.root,
                &self.holder.sha256,
                &binding.launch.jobId,
                &binding.launch,
            )
            .await?;
            return Ok(None);
        }
        let bytes = serde_json::to_vec(&binding.launch).map_err(|_| fault("pty.config"))?;
        if bytes.len() > LIMIT_PTY_FRAME_BYTES as usize {
            return Err(fault("pty.frame"));
        }
        // The holder must not inherit a descriptor passed to another sandbox.
        let mut child = crate::worktree::exclusively(|| {
            tokio::process::Command::new(&self.holder.path)
                .arg("--directory")
                .arg(&binding.directory)
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .stderr(Stdio::null())
                .spawn()
                .map_err(|_| fault("pty.spawn"))
        })?;
        let mut input = child.stdin.take().ok_or_else(|| fault("pty.spawn"))?;
        let mut output = child.stdout.take().ok_or_else(|| fault("pty.spawn"))?;
        tokio::time::timeout(super::HOLDER_STARTUP, async {
            input
                .write_all(&bytes)
                .await
                .map_err(|_| fault("pty.transport"))?;
            drop(input);
            let mut ready = [0; 6];
            output
                .read_exact(&mut ready)
                .await
                .map_err(|_| fault("pty.spawn"))?;
            if &ready != b"ready\n" {
                return Err(fault("pty.spawn"));
            }
            Ok(())
        })
        .await
        .map_err(|_| fault("pty.timeout"))??;
        Ok(Some(child))
    }
}

#[async_trait]
impl JobExecutor for TerminalJobExecutor {
    fn specification(&self) -> JobExecutorSpec {
        self.spec.clone()
    }
    fn recoverable(&self) -> bool {
        true
    }
    fn workspaceGate(
        &self,
        context: &SessionContext,
    ) -> Result<Option<Arc<dyn armillaryCore::WorkspaceGate>>> {
        self.tools.jobWorkspace(context)
    }
    async fn stop(&self, context: &JobContext) -> Result<()> {
        self.client(context)?
            .request(PtyOperation::Stop(PtyStop {
                kind: "stop".into(),
            }))
            .await?;
        Ok(())
    }

    async fn prepare(&self, context: &SessionContext, input: &Value) -> Result<JobPlan> {
        let preview = self
            .tools
            .prepare(context, &Self::call(input))
            .await?
            .ok_or_else(|| fault("pty.config"))?;
        let ToolPreview::Command(command) = &preview else {
            return Err(fault("pty.config"));
        };
        Ok(JobPlan {
            kind: self.spec.kind.clone(),
            executorDigest: self.spec.implementationDigest.clone(),
            sideEffect: SideEffect::Reconcile,
            input: input.clone(),
            timeoutSeconds: command.command.timeoutSeconds,
            outputLimitBytes: command.command.outputLimitBytes,
            prepared: json!(preview),
        })
    }

    async fn bind(&self, context: &JobContext, plan: &JobPlan) -> Result<Option<JobBinding>> {
        let workspace = self.tools.workspace(context)?;
        let workspaceId = context.workspaceId.clone();
        let sessionId = context.sessionId.clone();
        let jobId = context.jobId.clone();
        let execution = self.execution.clone();
        let call = Self::call(&plan.input);
        let size =
            serde_json::from_value(plan.input["size"].clone()).map_err(|_| fault("pty.size"))?;
        let mut launch = tokio::task::spawn_blocking(move || {
            PtyLaunchConfig::prepare(
                workspace,
                workspaceId,
                sessionId,
                jobId,
                execution,
                call,
                size,
            )
        })
        .await
        .map_err(|_| fault("pty.task"))??;
        if json!(launch.preview) != plan.prepared || launch.setsid.sha256 != self.setsid.sha256 {
            return Err(fault("pty.previewChanged"));
        }
        let ticket = launch.ticket()?;
        Ok(Some(JobBinding {
            executorDigest: plan.executorDigest.clone(),
            expiresAt: ticket.expiresAt,
            value: json!(Binding {
                directory: self.root.join(&context.jobId),
                launch
            }),
        }))
    }

    async fn execute(
        &self,
        context: &JobContext,
        _plan: &JobPlan,
        _output: Arc<dyn JobOutput>,
    ) -> Result<JobOutcome> {
        let binding = self.binding(context)?;
        if context
            .control
            .stopping
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(fault("job.detached"));
        }
        if !context.recovering && context.control.cancel.is_cancelled() {
            return Ok(JobOutcome {
                content: json!({"code":"run.cancelled"}),
                isError: true,
                artifacts: vec![],
                receipt: None,
            });
        }
        let _holder = if context.recovering {
            None
        } else {
            self.launch(&binding).await?
        };
        let client = self.client(context)?;
        let mut after = "0".to_owned();
        let mut stopped = false;
        loop {
            if context
                .control
                .stopping
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(fault("job.detached"));
            }
            if context.control.cancel.is_cancelled() && !stopped {
                client
                    .request(PtyOperation::Stop(PtyStop {
                        kind: "stop".into(),
                    }))
                    .await?;
                stopped = true;
            }
            let view = client
                .request(read(&after, LIMIT_PTY_VIEW_MILLISECONDS))
                .await?;
            after = view.nextCursor.clone();
            if view.state != PtyState::Running {
                let view = client.request(read("0", 0)).await?;
                if view.faultCode.as_deref() == Some("pty.inputUnknown") {
                    return Err(fault("pty.inputUnknown"));
                }
                let bytes = STANDARD
                    .decode(&view.data)
                    .map_err(|_| fault("pty.output"))?;
                let text = safeText(&bytes);
                return Ok(JobOutcome {
                    content: json!({"state":view.state,"exitCode":view.exitCode,"signal":view.signal,"faultCode":view.faultCode,"text":text,"truncated":view.gap,"externalStatus":view.externalStatus}),
                    isError: view.state != PtyState::Exited || view.exitCode != Some(0),
                    artifacts: vec![],
                    receipt: None,
                });
            }
        }
    }

    async fn observe(&self, context: &JobContext, after: &str) -> Result<JobObservation> {
        let view = self.client(context)?.request(read(after, 0)).await?;
        let bytes = STANDARD
            .decode(&view.data)
            .map_err(|_| fault("pty.output"))?;
        let mut text = safeText(&bytes);
        let omitted = text.len() > LIMIT_JOB_OBSERVATION_TEXT_BYTES as usize;
        if omitted {
            text = text.split_off(
                text.ceil_char_boundary(text.len() - LIMIT_JOB_OBSERVATION_TEXT_BYTES as usize),
            );
        }
        Ok(JobObservation {
            truncated: omitted || view.gap,
            value: json!(view),
            text,
        })
    }

    fn validateInteraction(&self, operation: &Value) -> Result<()> {
        armillaryProtocol::validate("TerminalInteraction", operation)
            .map_err(|_| fault("pty.request"))?;
        if operation["kind"] == "input" {
            let bytes = STANDARD
                .decode(
                    operation["data"]
                        .as_str()
                        .ok_or_else(|| fault("pty.request"))?,
                )
                .map_err(|_| fault("pty.request"))?;
            if bytes.is_empty() || bytes.len() > LIMIT_PTY_INPUT_BYTES as usize {
                return Err(fault("pty.inputLimit"));
            }
        }
        Ok(())
    }

    async fn interact(
        &self,
        context: &JobContext,
        request: &JobInteractionRequest,
    ) -> Result<Value> {
        self.validateInteraction(&request.operation)?;
        let mut value = request.operation.clone();
        value["sequence"] = json!(request.sequence);
        let operation = serde_json::from_value(value).map_err(|_| fault("pty.request"))?;
        Ok(json!(self.client(context)?.request(operation).await?))
    }
}

fn verify(executable: &Executable) -> Result<()> {
    if digest(&std::fs::read(&executable.path).map_err(|_| fault("pty.config"))?)
        != executable.sha256
    {
        return Err(fault("pty.config"));
    }
    Ok(())
}

fn read(after: &str, waitMilliseconds: u64) -> PtyOperation {
    PtyOperation::Read(PtyRead {
        kind: "read".into(),
        after: after.into(),
        waitMilliseconds,
    })
}

fn safeText(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes)
        .chars()
        .flat_map(|character| {
            if character.is_control() && character != '\n' && character != '\t' {
                character.escape_default().collect::<Vec<_>>()
            } else {
                vec![character]
            }
        })
        .collect()
}
