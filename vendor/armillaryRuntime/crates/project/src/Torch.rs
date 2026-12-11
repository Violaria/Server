//! The PyTorch environment of a project.
use super::*;
use tokio::process::Command;

/// Prints one JSON object about the interpreter and its PyTorch.
const Report: &str = r#"
import json, sys
report = {"Python": sys.version.split()[0], "Executable": sys.executable}
try:
    import torch
except ImportError as error:
    report["Error"] = str(error)
else:
    report["Torch"] = torch.__version__
    report["Cuda"] = torch.version.cuda
    report["CudaAvailable"] = torch.cuda.is_available()
    if torch.cuda.is_available():
        devices = []
        for index in range(torch.cuda.device_count()):
            free, total = torch.cuda.mem_get_info(index)
            devices.append({"Name": torch.cuda.get_device_name(index), "FreeMiB": free >> 20, "TotalMiB": total >> 20})
        report["Devices"] = devices
    mps = getattr(torch.backends, "mps", None)
    if mps is not None and mps.is_available():
        report["Mps"] = True
print(json.dumps(report))
"#;

impl Project {
    /// The interpreter of the project's virtual environment, else the one on the path.
    fn Python(&self) -> PathBuf {
        let Inside = if cfg!(windows) {
            "Scripts/python.exe"
        } else {
            "bin/python"
        };
        let Own = [".venv", "venv"]
            .map(|Environment| self.Root.join(Environment).join(Inside))
            .into_iter()
            .find(|Path| Path.is_file());
        match Own {
            Some(Path) => Path,
            None => PathBuf::from(if cfg!(windows) { "python" } else { "python3" }),
        }
    }
    pub async fn Torch(&self) -> io::Result<Value> {
        // Isolated mode keeps files of the project from standing in for Python's own modules.
        let mut Command = Command::new(self.Python());
        Command
            .current_dir(&self.Root)
            .args(["-I", "-c", Report])
            .kill_on_drop(true);
        let Result = Shell::Output(Command).await?;
        if Result["ExitCode"] != 0 {
            return Err(io::Error::other(Arg(&Result, "Stderr")?.trim().to_owned()));
        }
        Ok(serde_json::from_str(Arg(&Result, "Stdout")?)?)
    }
}
