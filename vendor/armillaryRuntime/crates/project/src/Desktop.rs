//! Desktop integrations use argument vectors and a fresh browser profile.
use super::*;
use tokio::process::Command;

/// Bytes of a page's document that a Session reads.
const Document: usize = 65_536;

struct Page {
    Url: url::Url,
}
impl Page {
    fn New(Url: &str) -> io::Result<Self> {
        let Url = url::Url::parse(Url).map_err(io::Error::other)?;
        if !matches!(Url.scheme(), "http" | "https")
            || !Url.username().is_empty()
            || Url.password().is_some()
        {
            return Err(Invalid(
                "Expected an HTTP(S) development page without embedded credentials",
            ));
        }
        Ok(Self { Url })
    }
    async fn Render(self) -> io::Result<Value> {
        let Profile = tempfile::tempdir()?;
        let mut Command = Command::new(Browser()?);
        let mut ProfileArg = std::ffi::OsString::from("--user-data-dir=");
        ProfileArg.push(Profile.path());
        Command
            .current_dir(Profile.path())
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
            .arg(ProfileArg);
        Command.arg(self.Url.as_str());
        let Result = super::Shell::Output(Command).await?;
        if Result["Stderr"]
            .as_str()
            .is_some_and(|Said| Said.contains("No usable sandbox"))
        {
            return Err(io::Error::other(
                "The system gives this browser no sandbox. Install Chromium or Chrome as a package of the system, or name one with ARMILLARY_BROWSER",
            ));
        }
        if Result["ExitCode"] != 0 {
            return Err(io::Error::other(format!(
                "Browser exited with {}: {}",
                Result["ExitCode"], Result["Stderr"]
            )));
        }
        // The browser answers with an empty document when the time is over.
        if Result["Stdout"].as_str().is_none_or(|Dom| {
            let Dom = Dom.trim();
            Dom.is_empty() || Dom == "<html><head></head><body></body></html>"
        }) {
            return Err(io::Error::other("The page did not load"));
        }
        Ok(json!({"Url":self.Url.as_str(),"Dom":Result["Stdout"],"Truncated":Result["Truncated"]}))
    }
}
/// The document of a page, as a Session in a folder reads it.
pub(crate) async fn Read(Args: &Value) -> io::Result<Value> {
    let mut Read = Page::New(Arg(Args, "Url")?)?.Render().await?;
    // The model reads the first part of a long document.
    if let Some(Dom) = Read["Dom"].as_str()
        && Dom.len() > Document
    {
        let mut End = Document;
        while !Dom.is_char_boundary(End) {
            End -= 1;
        }
        Read["Dom"] = json!(&Dom[..End]);
        Read["Truncated"] = json!(true);
    }
    Ok(Read)
}
pub(crate) async fn Told(Args: &Value) -> io::Result<Value> {
    Notify(Arg(Args, "Message")?).await
}
fn Browser() -> io::Result<PathBuf> {
    if let Some(Path) = std::env::var_os("ARMILLARY_BROWSER") {
        let Path = PathBuf::from(Path);
        if Path.is_absolute() && Path.is_file() {
            return Ok(Path);
        }
        return Err(Invalid(
            "ARMILLARY_BROWSER must name an installed browser by absolute path",
        ));
    }
    #[cfg(windows)]
    let Candidates = ["ProgramFiles", "ProgramFiles(x86)", "LOCALAPPDATA"]
        .into_iter()
        .filter_map(std::env::var_os)
        .flat_map(|Base| {
            [
                "Google/Chrome/Application/chrome.exe",
                "Microsoft/Edge/Application/msedge.exe",
            ]
            .map(|Rel| Path::new(&Base).join(Rel))
        });
    #[cfg(not(windows))]
    let Candidates = [
        "/usr/bin/chromium",
        "/usr/bin/chromium-browser",
        "/usr/bin/google-chrome",
        "/usr/bin/microsoft-edge",
        "/snap/bin/chromium",
        "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome",
    ]
    .into_iter()
    .map(PathBuf::from);
    Candidates
        .into_iter()
        .find(|Path| Path.is_file())
        .ok_or_else(|| Invalid("Install Chromium, Chrome or Edge, or set ARMILLARY_BROWSER"))
}

/// Shows a notification that stays in the notification center. Windows asks for the name of the
/// program that shows one, which the registry holds.
#[cfg(windows)]
const Notice: &str = r#"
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

async fn Notify(Text: &str) -> io::Result<Value> {
    #[cfg(target_os = "macos")]
    let mut Cmd = Command::new("/usr/bin/osascript");
    #[cfg(target_os = "macos")]
    Cmd.args([
        "-e",
        "on run argv",
        "-e",
        "display notification (item 1 of argv) with title \"Armillary\"",
        "-e",
        "end run",
        "--",
        Text,
    ]);
    #[cfg(windows)]
    let mut Cmd = super::Shell::Powershell()?;
    #[cfg(windows)]
    Cmd.env("ARMILLARY_NOTICE_TEXT", Text).args([
        "-NoProfile",
        "-NonInteractive",
        "-Command",
        Notice,
    ]);
    #[cfg(not(any(windows, target_os = "macos")))]
    let mut Cmd = Command::new("notify-send");
    #[cfg(not(any(windows, target_os = "macos")))]
    Cmd.args(["--", "Armillary", Text]);
    let Result = super::Shell::Output(Cmd).await?;
    if Result["ExitCode"] != 0 {
        return Err(io::Error::other(format!(
            "Desktop notification failed: {}",
            Result["Stderr"]
        )));
    }
    Ok(json!({"Submitted":true}))
}
