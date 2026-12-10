//! Desktop integrations use argument vectors and a fresh browser profile.
use super::*;
use tokio::process::Command;

/// Bytes of a page's document that a Session reads.
const DOCUMENT: usize = 65_536;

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
                // Waiting for a key ring that no desktop provides takes longer than the page.
                "--password-store=basic",
                "--timeout=20000",
                "--dump-dom",
            ])
            .arg(profileArg);
        if self.screenshot {
            // On Windows the browser works in its own directory.
            let mut capture = std::ffi::OsString::from("--screenshot=");
            capture.push(profile.path().join("capture.png"));
            command.arg(capture);
        }
        command.arg(self.url.as_str());
        let result = super::shell::output(command).await?;
        if result["stderr"]
            .as_str()
            .is_some_and(|said| said.contains("No usable sandbox"))
        {
            return Err(io::Error::other(
                "The system gives this browser no sandbox. Install Chromium or Chrome as a package of the system, or name one with ARMILLARY_BROWSER",
            ));
        }
        if result["exitCode"] != 0 {
            return Err(io::Error::other(format!(
                "Browser exited with {}: {}",
                result["exitCode"], result["stderr"]
            )));
        }
        // The browser answers with an empty document when the time is over.
        if result["stdout"].as_str().is_none_or(|dom| {
            let dom = dom.trim();
            dom.is_empty() || dom == "<html><head></head><body></body></html>"
        }) {
            return Err(io::Error::other("The page did not load"));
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
/// The document of a page, as a Session in a folder reads it.
pub(crate) async fn read(args: &Value) -> io::Result<Value> {
    let page = Page::new(&json!({"url":arg(args, "url")?,"mode":"dom"}))?;
    let mut read = page.render(Path::new("")).await?;
    // The model reads the first part of a long document.
    if let Some(dom) = read["dom"].as_str()
        && dom.len() > DOCUMENT
    {
        let mut end = DOCUMENT;
        while !dom.is_char_boundary(end) {
            end -= 1;
        }
        read["dom"] = json!(&dom[..end]);
        read["truncated"] = json!(true);
    }
    Ok(read)
}
pub(crate) async fn told(args: &Value) -> io::Result<Value> {
    notify(arg(args, "message")?).await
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
        "/usr/bin/microsoft-edge",
        "/snap/bin/chromium",
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    ]
    .into_iter()
    .map(PathBuf::from);
    candidates
        .into_iter()
        .find(|path| path.is_file())
        .ok_or_else(|| invalid("Install Chromium, Chrome or Edge, or set ARMILLARY_BROWSER"))
}

/// Shows a notification that stays in the notification center. Windows asks for the name of the
/// program that shows one, which the registry holds.
#[cfg(windows)]
const NOTICE: &str = r#"
$ErrorActionPreference='Stop'
$id='Armillary'; $key="HKCU:\Software\Classes\AppUserModelId\$id"
if(-not(Test-Path $key)){New-Item -Path $key -Force|Out-Null}
Set-ItemProperty -Path $key -Name DisplayName -Value 'Armillary'
[Windows.UI.Notifications.ToastNotificationManager,Windows.UI.Notifications,ContentType=WindowsRuntime]|Out-Null
[Windows.Data.Xml.Dom.XmlDocument,Windows.Data.Xml.Dom,ContentType=WindowsRuntime]|Out-Null
$x=New-Object Windows.Data.Xml.Dom.XmlDocument
$x.LoadXml('<toast><visual><binding template="ToastGeneric"><text>Armillary</text><text>'+[Security.SecurityElement]::Escape($env:ARMILLARY_NOTICE_TEXT)+'</text></binding></visual></toast>')
$n=[Windows.UI.Notifications.ToastNotificationManager]::CreateToastNotifier($id)
$n.Show((New-Object Windows.UI.Notifications.ToastNotification $x))
Start-Sleep -Milliseconds 300
if("$($n.Setting)" -ne 'Enabled'){throw "Windows does not show notifications: $($n.Setting)"}
"#;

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
    cmd.env("ARMILLARY_NOTICE_TEXT", text).args([
        "-NoProfile",
        "-NonInteractive",
        "-Command",
        NOTICE,
    ]);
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
