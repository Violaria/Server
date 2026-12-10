//! Desktop integrations use argument vectors and a fresh browser profile.
use super::*;
use tokio::process::Command;

pub struct Page {
    url: url::Url,
    screenshot: bool,
}
impl Page {
    pub(super) fn new(args: &Value) -> io::Result<Self> {
        let url = url::Url::parse(arg(args, "url")?).map_err(io::Error::other)?;
        if !matches!(url.scheme(), "http" | "https")
            || !url.username().is_empty()
            || url.password().is_some()
        {
            return Err(invalid(
                "Expected an HTTP(S) development page without embedded credentials",
            ));
        }
        let screenshot = match arg(args, "mode")? {
            "dom" => false,
            "screenshot" => true,
            _ => return Err(invalid("Expected dom or screenshot")),
        };
        Ok(Self { url, screenshot })
    }
    pub(super) fn preview(&self) -> Value {
        json!({"open":self.url.as_str(),"capture":if self.screenshot{"screenshot"}else{"dom"}})
    }
    pub(super) async fn render(self, state: &Path) -> io::Result<Value> {
        let profile = tempfile::tempdir()?;
        let mut command = Command::new(browser()?);
        let mut profileArg = std::ffi::OsString::from("--user-data-dir=");
        profileArg.push(profile.path());
        command
            .current_dir(profile.path())
            .args([
                "--headless",
                "--no-first-run",
                "--disable-extensions",
                "--disable-background-networking",
                "--window-size=1280,800",
                "--timeout=12000",
            ])
            .arg(profileArg);
        if self.screenshot {
            command.arg("--screenshot=capture.png");
        } else {
            command.arg("--dump-dom");
        }
        command.arg(self.url.as_str());
        let result = super::shell::output(command).await?;
        if result["exitCode"] != 0 {
            return Err(io::Error::other(format!(
                "Browser exited with {}: {}",
                result["exitCode"], result["stderr"]
            )));
        }
        if !self.screenshot {
            return Ok(
                json!({"url":self.url.as_str(),"dom":result["stdout"],"truncated":result["truncated"]}),
            );
        }
        let folder = state.join("browserCaptures");
        std::fs::create_dir_all(&folder)?;
        let path = folder.join(format!("{}.png", uuid::Uuid::new_v4()));
        std::fs::copy(profile.path().join("capture.png"), &path)?;
        Ok(json!({"url":self.url.as_str(),"file":path}))
    }
}
fn browser() -> io::Result<PathBuf> {
    if let Some(path) = std::env::var_os("ARMILLARY_BROWSER") {
        let path = PathBuf::from(path);
        if path.is_absolute() && path.is_file() {
            return Ok(path);
        }
        return Err(invalid(
            "ARMILLARY_BROWSER must name an installed browser by absolute path",
        ));
    }
    #[cfg(windows)]
    let candidates = ["ProgramFiles", "ProgramFiles(x86)", "LOCALAPPDATA"]
        .into_iter()
        .filter_map(std::env::var_os)
        .flat_map(|base| {
            [
                "Google/Chrome/Application/chrome.exe",
                "Microsoft/Edge/Application/msedge.exe",
            ]
            .map(|rel| Path::new(&base).join(rel))
        });
    #[cfg(not(windows))]
    let candidates = [
        "/usr/bin/chromium",
        "/usr/bin/chromium-browser",
        "/usr/bin/google-chrome",
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    ]
    .into_iter()
    .map(PathBuf::from);
    candidates
        .into_iter()
        .find(|path| path.is_file())
        .ok_or_else(|| invalid("Install Chromium, Chrome or Edge, or set ARMILLARY_BROWSER"))
}

pub(super) async fn notify(text: &str) -> io::Result<Value> {
    #[cfg(target_os = "macos")]
    let mut cmd = Command::new("/usr/bin/osascript");
    #[cfg(target_os = "macos")]
    cmd.args([
        "-e",
        "on run argv",
        "-e",
        "display notification (item 1 of argv) with title \"Armillary\"",
        "-e",
        "end run",
        "--",
        text,
    ]);
    #[cfg(windows)]
    let mut cmd = super::shell::powershell()?;
    #[cfg(windows)]
    cmd.env("ARMILLARY_NOTICE_TEXT",text).args(["-NoProfile","-NonInteractive","-Command",
        "$ErrorActionPreference='Stop'; Add-Type -AssemblyName System.Windows.Forms; Add-Type -AssemblyName System.Drawing; $n=New-Object System.Windows.Forms.NotifyIcon; try { $n.Icon=[System.Drawing.SystemIcons]::Information; $n.Visible=$true; $n.ShowBalloonTip(4000,'Armillary',$env:ARMILLARY_NOTICE_TEXT,[System.Windows.Forms.ToolTipIcon]::Info); Start-Sleep -Seconds 4 } finally { $n.Dispose() }"]);
    #[cfg(not(any(windows, target_os = "macos")))]
    let mut cmd = Command::new("notify-send");
    #[cfg(not(any(windows, target_os = "macos")))]
    cmd.args(["--", "Armillary", text]);
    let result = super::shell::output(cmd).await?;
    if result["exitCode"] != 0 {
        return Err(io::Error::other(format!(
            "Desktop notification failed: {}",
            result["stderr"]
        )));
    }
    Ok(json!({"submitted":true}))
}
