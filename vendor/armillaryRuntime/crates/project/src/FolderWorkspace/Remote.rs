//! Remote commands: a program the operator registered, run as the operator
//! in a folder of the device or in a directory of the Job.
use super::{Arguments, Digest, Fault, Outcome};
use ArmillaryKernel::BuildCommandPreview;
use ArmillaryProtocol::{CommandPreview, DeviceProgram, ToolCall, ToolPreview, ToolResult};
use serde::Deserialize;
use std::{collections::BTreeMap, future::Future, path::Path};

/// The Job kind and the name of its call.
pub const Kind: &str = "RemoteCommand";
/// How long a command runs when its call states no time.
const TimeoutSeconds: u64 = 3600;
/// The output a command keeps of each stream.
const OutputBytes: u64 = 65_536;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    Program: String,
    Arguments: Vec<String>,
    #[serde(default)]
    Cwd: Option<String>,
    #[serde(default)]
    TimeoutSeconds: Option<u64>,
}

/// The SHA-256 of a program file.
pub fn ProgramDigest(Path: &Path) -> std::io::Result<String> {
    Ok(Digest(&std::fs::read(Path)?))
}

/// The registered program a call names, whose file is still the one registered.
fn Registered<'a>(Programs: &'a [DeviceProgram], Name: &str) -> Outcome<&'a DeviceProgram> {
    let Program = Programs
        .iter()
        .find(|Program| Program.Name == Name)
        .ok_or_else(|| {
            Fault(
                "Execution.NotFound",
                format!("The operator of this device has not registered the program {Name}"),
            )
        })?;
    match ProgramDigest(Path::new(&Program.Path)) {
        Ok(Sha256) if Sha256 == Program.Sha256 => Ok(Program),
        Ok(_) => Err(Fault(
            "Execution.Changed",
            format!("{} changed since it was registered", Program.Path),
        )),
        Err(Error) => Err(Fault(
            "Execution.Changed",
            format!("{}: {Error}", Program.Path),
        )),
    }
}

/// The preview of a remote command. `place` names where it runs: the folder,
/// or the directory of the Job.
pub fn Prepare(Programs: &[DeviceProgram], Place: &str, Call: &ToolCall) -> Outcome<ToolPreview> {
    let Request: Request = Arguments(Call)?;
    let Program = Registered(Programs, &Request.Program)?;
    let Cwd = Request.Cwd.unwrap_or_else(|| ".".into());
    super::Place(&Cwd)?;
    Ok(BuildCommandPreview(CommandPreview {
        ProgramId: Program.Name.clone(),
        Program: Program.Path.clone(),
        ProgramSha256: Program.Sha256.clone(),
        Arguments: Request.Arguments,
        WorkspaceId: Digest(Place.as_bytes()),
        DirectoryFingerprint: Digest(format!("{Place}:{Cwd}").as_bytes()),
        Cwd,
        ExecutorDigest: Digest(Kind.as_bytes()),
        Isolation: "None".into(),
        Network: "Host".into(),
        Environment: BTreeMap::new(),
        TimeoutSeconds: Request.TimeoutSeconds.unwrap_or(TimeoutSeconds),
        OutputLimitBytes: OutputBytes,
    }))
}

/// Runs an approved remote command in `root`.
pub async fn Run(
    Programs: &[DeviceProgram],
    Root: &Path,
    Call: &ToolCall,
    Preview: &ToolPreview,
    Cancelled: impl Future<Output = ()>,
) -> Outcome<ToolResult> {
    let ToolPreview::Command(Approved) = Preview else {
        return Err(Fault(
            "Tool.InvalidPreview",
            "A remote command needs a command preview",
        ));
    };
    let Program = Registered(Programs, &Approved.Command.ProgramId)?;
    if Program.Path != Approved.Command.Program || Program.Sha256 != Approved.Command.ProgramSha256
    {
        return Err(Fault(
            "Execution.Changed",
            "The program differs from the approved one",
        ));
    }
    let Root = Root
        .canonicalize()
        .map_err(|Error| Fault("Workspace.Missing", Error.to_string()))?;
    super::Command::Run(&Root, Call, Preview, Cancelled).await
}
