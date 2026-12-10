//! The PyTorch environment of a project.
use super::*;
use tokio::process::Command;

/// Prints one JSON object about the interpreter and its PyTorch.
const REPORT: &str = r#"
import json, sys
report = {"python": sys.version.split()[0], "executable": sys.executable}
try:
    import torch
except ImportError as error:
    report["error"] = str(error)
else:
    report["torch"] = torch.__version__
    report["cuda"] = torch.version.cuda
    report["cudaAvailable"] = torch.cuda.is_available()
    if torch.cuda.is_available():
        devices = []
        for index in range(torch.cuda.device_count()):
            free, total = torch.cuda.mem_get_info(index)
            devices.append({"name": torch.cuda.get_device_name(index), "freeMiB": free >> 20, "totalMiB": total >> 20})
        report["devices"] = devices
    mps = getattr(torch.backends, "mps", None)
    if mps is not None and mps.is_available():
        report["mps"] = True
print(json.dumps(report))
"#;

impl Project {
    /// The interpreter of the project's virtual environment, else the one on the path.
    fn python(&self) -> PathBuf {
        let inside = if cfg!(windows) {
            "Scripts/python.exe"
        } else {
            "bin/python"
        };
        let own = [".venv", "venv"]
            .map(|environment| self.root.join(environment).join(inside))
            .into_iter()
            .find(|path| path.is_file());
        match own {
            Some(path) => path,
            None => PathBuf::from(if cfg!(windows) { "python" } else { "python3" }),
        }
    }
    pub async fn torch(&self) -> io::Result<Value> {
        // Isolated mode keeps files of the project from standing in for Python's own modules.
        let mut command = Command::new(self.python());
        command
            .current_dir(&self.root)
            .args(["-I", "-c", REPORT])
            .kill_on_drop(true);
        let result = shell::output(command).await?;
        if result["exitCode"] != 0 {
            return Err(io::Error::other(arg(&result, "stderr")?.trim().to_owned()));
        }
        Ok(serde_json::from_str(arg(&result, "stdout")?)?)
    }
}
