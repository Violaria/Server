//! What permission rules cover, and the rules a request suggests.
use crate::{
    Fault, ReadOnlyCommands, Result,
    ShellScript::{self, Command, Word},
};
use ArmillaryProtocol::{
    CommandPreview, JobToolPreview, PermissionRule, PermissionRuleView, ToolCall, ToolPreview,
};

/// The tool whose rules name commands.
const Exec: &str = "Exec";
/// The tool whose rules name recipients.
const MailSend: &str = "MailSend";
/// The Job kind, and the tool of rules, that copies files between devices.
const Transfer: &str = "Transfer";
/// The Job kind, and the tool of rules, that opens a shell on a device.
const ShellTool: &str = "Shell";
/// The most rules one request suggests.
const Suggestions: usize = 8;
const ArgumentCount: usize = 64;
const ArgumentBytes: usize = 4096;
/// Programs whose first argument names what they do.
const Subcommands: [&str; 18] = [
    "bun", "cargo", "docker", "gh", "git", "go", "just", "kubectl", "make", "npm", "pip", "pip3",
    "pnpm", "podman", "poetry", "rustup", "uv", "yarn",
];

pub fn Validate(Rule: &PermissionRule) -> Result<()> {
    let Invalid = |Message: &str| Err(Fault::New("PermissionRule.Invalid", Message));
    ArmillaryProtocol::ValidateDocument("PermissionRule", &serde_json::json!(Rule))
        .map_err(|Error| Fault::New("PermissionRule.Invalid", Error))?;
    let Limits = [
        Rule.ReadOnly.is_some(),
        Rule.Program.is_some(),
        Rule.Path.is_some(),
        Rule.Recipients.is_some(),
    ];
    if Limits.iter().filter(|Limit| **Limit).count() > 1 {
        return Invalid("A rule names at most one of ReadOnly, Program, Path and Recipients");
    }
    if Rule.Recipients.is_some() && Rule.Tool != MailSend {
        return Invalid("Only MailSend rules name recipients");
    }
    if Rule.ReadOnly == Some(false) {
        return Invalid("ReadOnly can only be true");
    }
    if (Rule.ReadOnly.is_some() || Rule.Program.is_some()) && Rule.Tool != Exec {
        return Invalid("Only Exec rules name commands");
    }
    if Rule.Device.is_some() && ![Exec, Transfer, ShellTool].contains(&Rule.Tool.as_str()) {
        return Invalid("Only Exec, Transfer and Shell rules name a device");
    }
    if Rule.Arguments.is_some() && Rule.Program.is_none()
        || Rule.More.is_some() && Rule.Arguments.is_none()
    {
        return Invalid("Arguments belong to a program, and more to arguments");
    }
    if let Some(Path) = &Rule.Path
        && (Path.starts_with('/') || Path.split('/').any(|Part| Part.is_empty() || Part == ".."))
    {
        return Invalid("A path is relative to the Workspace");
    }
    Ok(())
}

/// The first of `rules` that covers the request alone or with others.
pub fn Covering<'a>(
    Rules: &'a [PermissionRuleView],
    Call: &ToolCall,
    Preview: Option<&ToolPreview>,
) -> Option<&'a PermissionRuleView> {
    if matches!(Preview, Some(ToolPreview::Phone(_))) {
        return None;
    }
    let Find = |Tool: &str, Covers: &dyn Fn(&PermissionRule) -> bool| {
        Rules
            .iter()
            .find(|View| View.Rule.Tool == Tool && Covers(&View.Rule))
    };
    let Whole = |Rule: &PermissionRule| {
        Rule.ReadOnly.is_none()
            && Rule.Program.is_none()
            && Rule.Path.is_none()
            && Rule.Device.is_none()
            && Rule.Recipients.is_none()
    };
    if let Some(View) = Find(&Call.Name, &Whole) {
        return Some(View);
    }
    if let Some(Target) = RequestedShell(Preview) {
        return Find(ShellTool, &|Rule| {
            Rule.ReadOnly.is_none()
                && Rule.Program.is_none()
                && Rule.Path.is_none()
                && Reaches(Rule, Some(&Target))
        });
    }
    if let Some(Target) = RequestedTransfer(Preview) {
        return Find(Transfer, &|Rule| {
            Rule.ReadOnly.is_none()
                && Rule.Program.is_none()
                && Rule.Path.is_none()
                && Reaches(Rule, Some(&Target))
        });
    }
    if let Some((Command, Device)) = RequestedCommand(Call, Preview) {
        let Request = Request::Of(&Command);
        let Here = |Rule: &PermissionRule| Reaches(Rule, Device.as_ref());
        let Everything = |Rule: &PermissionRule| {
            Rule.ReadOnly.is_none() && Rule.Program.is_none() && Rule.Path.is_none()
        };
        if let Some(View) = Find(Exec, &|Rule| {
            Here(Rule) && (Everything(Rule) || NamesCommand(Rule, &Request.Whole))
        }) {
            return Some(View);
        }
        let mut First = None;
        for Command in Request.Commands.as_ref()? {
            let View = Find(Exec, &|Rule| {
                Here(Rule) && CoversCommand(Rule, Command, Request.Trusted)
            })?;
            First.get_or_insert(View);
        }
        return First;
    }
    if let Some(ToolPreview::Mail(Mail)) = Preview {
        let Addresses: Vec<&str> = Mail
            .Mail
            .To
            .iter()
            .chain(&Mail.Mail.Cc)
            .map(|Address| Address.Email.as_str())
            .collect();
        return Find(MailSend, &|Rule| {
            Rule.Recipients.as_ref().is_some_and(|Patterns| {
                !Addresses.is_empty()
                    && Addresses.iter().all(|Address| {
                        Patterns
                            .iter()
                            .any(|Pattern| MatchesAddress(Pattern, Address))
                    })
            })
        });
    }
    // A patch is covered when the rule covers every file it changes.
    if let Some(ToolPreview::Patch(Patch)) = Preview {
        return Find(&Call.Name, &|Rule| {
            Rule.Path.as_ref().is_some_and(|Pattern| {
                Patch.Patch.Changes.iter().all(|Change| {
                    MatchesPath(Pattern, &Change.Path)
                        && Change
                            .MoveTo
                            .as_ref()
                            .is_none_or(|Target| MatchesPath(Pattern, Target))
                })
            })
        });
    }
    let Some(ToolPreview::FileChange(File)) = Preview else {
        return None;
    };
    Find(&Call.Name, &|Rule| {
        Rule.Path
            .as_ref()
            .is_some_and(|Pattern| MatchesPath(Pattern, &File.FileChange.Path))
    })
}

/// The rules that would cover the request, or none when it is better asked
/// each time.
pub fn Suggested(Call: &ToolCall, Preview: Option<&ToolPreview>) -> Vec<PermissionRule> {
    if let Some(Target) = RequestedShell(Preview) {
        return vec![PermissionRule {
            Tool: ShellTool.into(),
            ReadOnly: None,
            Program: None,
            Arguments: None,
            More: None,
            Path: None,
            Device: Some(format!("#{}", Target.Number)),
            Recipients: None,
        }];
    }
    if let Some(Target) = RequestedTransfer(Preview) {
        return vec![PermissionRule {
            Tool: Transfer.into(),
            ReadOnly: None,
            Program: None,
            Arguments: None,
            More: None,
            Path: None,
            Device: Some(format!("#{}", Target.Number)),
            Recipients: None,
        }];
    }
    if let Some((Command, Device)) = RequestedCommand(Call, Preview) {
        let Named = Device.map(|Device| format!("#{}", Device.Number));
        return SuggestedCommands(&Request::Of(&Command))
            .into_iter()
            .map(|Rule| PermissionRule {
                Device: Named.clone(),
                ..Rule
            })
            .collect();
    }
    let Tool = |Name: &str| PermissionRule {
        Tool: Name.into(),
        ReadOnly: None,
        Program: None,
        Arguments: None,
        More: None,
        Path: None,
        Device: None,
        Recipients: None,
    };
    match Preview {
        Some(ToolPreview::Mail(Mail)) => {
            // One rule for the domains the message goes to.
            let mut Domains: Vec<String> = Vec::new();
            for Address in Mail.Mail.To.iter().chain(&Mail.Mail.Cc) {
                let Some((_, Domain)) = Address.Email.rsplit_once('@') else {
                    return vec![];
                };
                let Pattern = format!("*@{}", Domain.to_ascii_lowercase());
                if !Domains.contains(&Pattern) {
                    Domains.push(Pattern);
                }
            }
            if Domains.is_empty() || Domains.len() > 32 {
                return vec![];
            }
            vec![PermissionRule {
                Recipients: Some(Domains),
                ..Tool(MailSend)
            }]
        }
        Some(ToolPreview::FileChange(File)) => {
            let Path = &File.FileChange.Path;
            if Path.contains(['*', '?']) {
                return vec![];
            }
            let Pattern = match Path.rsplit_once('/') {
                Some((Folder, _)) => format!("{Folder}/**"),
                None => Path.clone(),
            };
            let Tools = match Call.Name.as_str() {
                "Edit" | "Write" => vec!["Edit", "Write"],
                Name => vec![Name],
            };
            Tools
                .into_iter()
                .map(|Name| PermissionRule {
                    Path: Some(Pattern.clone()),
                    ..Tool(Name)
                })
                .collect()
        }
        Some(ToolPreview::Phone(_)) => Vec::new(),
        None | Some(ToolPreview::Mcp(_) | ToolPreview::Research(_)) => vec![Tool(&Call.Name)],
        _ => vec![],
    }
}

/// The device a remote command runs on, as its prepared Job names it.
#[derive(Clone, serde::Deserialize)]
pub struct RemoteDevice {
    pub Id: String,
    pub Number: u64,
    pub Name: String,
}
/// What a prepared remote command holds: the device and the command preview.
#[derive(serde::Deserialize)]
struct RemotePlan {
    Device: RemoteDevice,
    Preview: ToolPreview,
}

/// What a prepared transfer holds that rules look at: its destination.
#[derive(serde::Deserialize)]
struct TransferPlan {
    To: TransferEnd,
}
#[derive(serde::Deserialize)]
struct TransferEnd {
    Device: RemoteDevice,
}
/// The device a transfer writes to.
fn RequestedTransfer(Preview: Option<&ToolPreview>) -> Option<RemoteDevice> {
    match Preview? {
        ToolPreview::Job(JobToolPreview { Job, .. }) if Job.Kind == Transfer => {
            let Plan: TransferPlan = serde_json::from_value(Job.Prepared.clone()).ok()?;
            Some(Plan.To.Device)
        }
        _ => None,
    }
}

/// What a prepared shell holds that rules look at: its device.
#[derive(serde::Deserialize)]
struct ShellPlan {
    Device: RemoteDevice,
}
/// The device a shell opens on.
fn RequestedShell(Preview: Option<&ToolPreview>) -> Option<RemoteDevice> {
    match Preview? {
        ToolPreview::Job(JobToolPreview { Job, .. }) if Job.Kind == ShellTool => {
            let Plan: ShellPlan = serde_json::from_value(Job.Prepared.clone()).ok()?;
            Some(Plan.Device)
        }
        _ => None,
    }
}

/// Whether a device names `device`: `*`, `#number`, name or ID.
pub fn NamesDevice(Pattern: &str, Device: &RemoteDevice) -> bool {
    Pattern == "*"
        || Pattern == Device.Id
        || Pattern == Device.Name
        || Pattern
            .strip_prefix('#')
            .is_some_and(|Number| Number.parse() == Ok(Device.Number))
}
/// Whether a rule reaches a command on `device`, or on this Host without one.
fn Reaches(Rule: &PermissionRule, Device: Option<&RemoteDevice>) -> bool {
    match (&Rule.Device, Device) {
        (None, _) => true,
        (Some(Pattern), Some(Device)) => NamesDevice(Pattern, Device),
        (Some(_), None) => false,
    }
}

/// The command of an `Exec` call, of a background command, which runs in the
/// same sandbox, or of a remote command with its device.
fn RequestedCommand(
    Call: &ToolCall,
    Preview: Option<&ToolPreview>,
) -> Option<(CommandPreview, Option<RemoteDevice>)> {
    match Preview? {
        ToolPreview::Command(Preview) if Call.Name == Exec => Some((Preview.Command.clone(), None)),
        ToolPreview::Job(JobToolPreview { Job, .. }) if Job.Kind == "Command" => {
            match serde_json::from_value(Job.Prepared.clone()).ok()? {
                ToolPreview::Command(Preview) => Some((Preview.Command, None)),
                _ => None,
            }
        }
        ToolPreview::Job(JobToolPreview { Job, .. }) if Job.Kind == "RemoteCommand" => {
            let Plan: RemotePlan = serde_json::from_value(Job.Prepared.clone()).ok()?;
            match Plan.Preview {
                ToolPreview::Command(Preview) => Some((Preview.Command, Some(Plan.Device))),
                _ => None,
            }
        }
        _ => None,
    }
}

struct Request {
    /// The registered program with its arguments.
    Whole: Command,
    /// The commands it runs, when they are known.
    Commands: Option<Vec<Command>>,
    /// Programs go by their names: they are those of the system.
    Trusted: bool,
}
impl Request {
    fn Of(Preview: &CommandPreview) -> Self {
        let Literal = |Text: &String| Word {
            Text: Text.clone(),
            Pattern: false,
        };
        let mut Whole = vec![Literal(&Preview.ProgramId)];
        Whole.extend(Preview.Arguments.iter().map(Literal));
        let System = Preview
            .Program
            .strip_prefix("/usr/bin/")
            .or(Preview.Program.strip_prefix("/bin/"));
        // A device finds its shell by name.
        let Shell = matches!(System.unwrap_or(&Preview.Program), "bash" | "dash" | "sh");
        let Commands = match Preview.Arguments.as_slice() {
            [Flag, Script] if Shell && matches!(Flag.as_str(), "-c" | "-lc") => {
                ShellScript::Read(Script)
            }
            _ => Some(vec![Whole.clone()]),
        };
        Self {
            Trusted: System.is_some_and(|Name| Shell || Name == Preview.ProgramId),
            Whole,
            Commands,
        }
    }
}

fn NamesCommand(Rule: &PermissionRule, Command: &Command) -> bool {
    let Some((Program, Arguments)) = Command.split_first() else {
        return false;
    };
    if Program.Pattern || Rule.Program.as_ref() != Some(&Program.Text) {
        return false;
    }
    let Some(Named) = &Rule.Arguments else {
        return true;
    };
    let Enough = if Rule.More == Some(true) {
        Arguments.len() >= Named.len()
    } else {
        Arguments.len() == Named.len()
    };
    Enough
        && Named
            .iter()
            .zip(Arguments)
            .all(|(Name, Argument)| *Name == Argument.Text)
}

fn CoversCommand(Rule: &PermissionRule, Command: &Command, Trusted: bool) -> bool {
    NamesCommand(Rule, Command)
        || Rule.ReadOnly == Some(true) && Trusted && ReadOnlyCommands::Reads(Command)
}

fn SuggestedCommands(Request: &Request) -> Vec<PermissionRule> {
    let Exactly = |Command: &Command| CommandRule(Command, Command.len() - 1, false);
    let Whole = || Exactly(&Request.Whole).into_iter().collect();
    let Some(Commands) = &Request.Commands else {
        return Whole();
    };
    let mut Rules: Vec<PermissionRule> = Vec::new();
    for Command in Commands {
        let Rule = if Request.Trusted && ReadOnlyCommands::Reads(Command) {
            Some(PermissionRule {
                Tool: Exec.into(),
                ReadOnly: Some(true),
                Program: None,
                Arguments: None,
                More: None,
                Path: None,
                Device: None,
                Recipients: None,
            })
        } else if Command[0].Pattern {
            None
        } else {
            match Subcommand(Command) {
                Some(Named) => CommandRule(Command, Named, true),
                None => Exactly(Command),
            }
        };
        let Some(Rule) = Rule else {
            return Whole();
        };
        if !Rules.contains(&Rule) {
            Rules.push(Rule);
        }
    }
    if Rules.len() > Suggestions {
        return Whole();
    }
    Rules
}

/// How many leading arguments name what a program with subcommands does.
fn Subcommand(Command: &Command) -> Option<usize> {
    if !Subcommands.contains(&Command[0].Text.as_str()) {
        return None;
    }
    let Named = |Word: Option<&Word>| {
        Word.is_some_and(|Word| {
            !Word.Pattern
                && Word.Text.starts_with(|C: char| C.is_ascii_lowercase())
                && Word
                    .Text
                    .chars()
                    .all(|C| C.is_ascii_alphanumeric() || ":_-".contains(C))
        })
    };
    if !Named(Command.get(1)) {
        return None;
    }
    let Scripts = matches!(
        Command[0].Text.as_str(),
        "bun" | "npm" | "pnpm" | "yarn" | "uv"
    ) && Command[1].Text == "run";
    if Scripts {
        return Named(Command.get(2)).then_some(2);
    }
    Some(1)
}

fn CommandRule(Command: &Command, Named: usize, More: bool) -> Option<PermissionRule> {
    let Arguments: Vec<String> = Command[1..=Named]
        .iter()
        .map(|Word| Word.Text.clone())
        .collect();
    if Arguments.len() > ArgumentCount
        || Arguments
            .iter()
            .any(|Argument| Argument.chars().count() > ArgumentBytes)
    {
        return None;
    }
    Some(PermissionRule {
        Tool: Exec.into(),
        ReadOnly: None,
        Program: Some(Command[0].Text.clone()),
        Arguments: Some(Arguments),
        More: More.then_some(true),
        Path: None,
        Device: None,
        Recipients: None,
    })
}

/// `*` and `?` match within a name, `**` any number of folders.
/// Whether `address` matches `pattern`, where `*` stands for any characters;
/// letters match in either case.
pub fn MatchesAddress(Pattern: &str, Address: &str) -> bool {
    fn Glob(Pattern: &[u8], Text: &[u8]) -> bool {
        match Pattern.split_first() {
            None => Text.is_empty(),
            Some((b'*', Rest)) => (0..=Text.len()).any(|Skip| Glob(Rest, &Text[Skip..])),
            Some((Byte, Rest)) => Text
                .split_first()
                .is_some_and(|(First, Tail)| First == Byte && Glob(Rest, Tail)),
        }
    }
    Glob(
        Pattern.to_ascii_lowercase().as_bytes(),
        Address.to_ascii_lowercase().as_bytes(),
    )
}

fn MatchesPath(Pattern: &str, Path: &str) -> bool {
    fn Segments(Pattern: &[&str], Path: &[&str]) -> bool {
        match (Pattern, Path) {
            ([], []) => true,
            (["**"], Names) => !Names.is_empty(),
            (["**", Rest @ ..], _) => {
                Segments(Rest, Path)
                    || Path
                        .split_first()
                        .is_some_and(|(_, Tail)| Segments(Pattern, Tail))
            }
            ([First, Rest @ ..], [Name, Tail @ ..]) => {
                MatchesName(First, Name) && Segments(Rest, Tail)
            }
            _ => false,
        }
    }
    let Path: Vec<&str> = Path.split('/').collect();
    !Path.contains(&"..") && Segments(&Pattern.split('/').collect::<Vec<_>>(), &Path)
}
fn MatchesName(Pattern: &str, Name: &str) -> bool {
    let Pattern: Vec<char> = Pattern.chars().collect();
    let Name: Vec<char> = Name.chars().collect();
    let (mut At, mut Seen) = (0, 0);
    // The last `*` and how much of the name it takes so far.
    let mut Star: Option<(usize, usize)> = None;
    while Seen < Name.len() {
        if At < Pattern.len() && Pattern[At] == '*' {
            Star = Some((At, Seen));
            At += 1;
        } else if At < Pattern.len() && (Pattern[At] == '?' || Pattern[At] == Name[Seen]) {
            At += 1;
            Seen += 1;
        } else if let Some((Position, Taken)) = Star {
            Star = Some((Position, Taken + 1));
            At = Position + 1;
            Seen = Taken + 1;
        } else {
            return false;
        }
    }
    Pattern[At..].iter().all(|Character| *Character == '*')
}

#[cfg(test)]
mod Tests {
    use super::*;
    use serde_json::json;

    fn Rule(Value: serde_json::Value) -> PermissionRule {
        let Rule = serde_json::from_value(Value).unwrap();
        Validate(&Rule).unwrap();
        Rule
    }
    fn ExecCall(Program: &str, Arguments: &[&str]) -> (ToolCall, ToolPreview) {
        let Digest = "0".repeat(64);
        let Preview = json!({"Kind":"Command","Digest":Digest,"Command":{
            "ProgramId":Program,"Program":format!("/usr/bin/{Program}"),"ProgramSha256":Digest,
            "Arguments":Arguments,"WorkspaceId":"w","Cwd":".","DirectoryFingerprint":Digest,
            "ExecutorDigest":Digest,"Isolation":"Bubblewrap","Network":"Disabled",
            "Environment":{},"TimeoutSeconds":10,"OutputLimitBytes":1024}});
        let Call = ToolCall {
            Id: "c".into(),
            Name: Exec.into(),
            Arguments: json!({}),
        };
        (Call, serde_json::from_value(Preview).unwrap())
    }
    fn File(Tool: &str, Path: &str) -> (ToolCall, ToolPreview) {
        let Digest = "0".repeat(64);
        let Preview = json!({"Kind":"FileChange","Digest":Digest,"FileChange":{
            "Path":Path,"Operation":"Edit","BeforeVersion":Digest,"BeforeSha256":Digest,
            "AfterSha256":Digest,"BeforeSize":"1","AfterSize":"1","Diff":""}});
        let Call = ToolCall {
            Id: "c".into(),
            Name: Tool.into(),
            Arguments: json!({}),
        };
        (Call, serde_json::from_value(Preview).unwrap())
    }
    fn Views(Rules: &[PermissionRule]) -> Vec<PermissionRuleView> {
        Rules
            .iter()
            .map(|Rule| PermissionRuleView {
                Id: "r".into(),
                Rule: Rule.clone(),
                WorkspaceId: "w".into(),
                SessionId: None,
                CreatedBy: "p".into(),
                CreatedAtUnixMs: 0,
            })
            .collect()
    }
    fn Covers(Rules: &[PermissionRule], (Call, Preview): &(ToolCall, ToolPreview)) -> bool {
        Covering(&Views(Rules), Call, Some(Preview)).is_some()
    }
    #[test]
    fn PhonePreviewCannotBeRememberedOrCoveredByAWholeToolRule() {
        let Call = ToolCall {
            Id: "call".into(),
            Name: "PhoneTap".into(),
            Arguments: json!({}),
        };
        let Digest = "0".repeat(64);
        let Preview = serde_json::from_value(json!({"Kind":"Phone","Digest":Digest,"Phone":{
            "Action":"Tap","Package":"org.armillary.fixture","PhoneId":Digest,"BindingDigest":Digest
        }}))
        .unwrap();
        let Grant = Views(&[Rule(json!({"Tool":"PhoneTap"}))]);
        assert!(Covering(&Grant, &Call, None).is_some());
        assert!(Covering(&Grant, &Call, Some(&Preview)).is_none());
        assert!(Suggested(&Call, Some(&Preview)).is_empty());
    }

    fn Mail(To: &[&str], Cc: &[&str]) -> (ToolCall, ToolPreview) {
        let Address = |Email: &&str| json!({"Email": Email});
        let Preview = json!({"Kind":"Mail","Digest":"0".repeat(64),"Mail":{
            "Mailbox":"sender","From":{"Email":"sender@local.internal"},
            "To":To.iter().map(Address).collect::<Vec<_>>(),
            "Cc":Cc.iter().map(Address).collect::<Vec<_>>(),
            "Subject":"Report","Body":"Done."}});
        let Call = ToolCall {
            Id: "c".into(),
            Name: MailSend.into(),
            Arguments: json!({}),
        };
        (Call, serde_json::from_value(Preview).unwrap())
    }

    #[test]
    fn AMailRuleCoversASendOnlyWhenEveryRecipientMatches() {
        let Rules = [Rule(
            json!({"Tool":"MailSend","Recipients":["*@local.internal","operator@example.com"]}),
        )];
        assert!(Covers(&Rules, &Mail(&["agent@local.internal"], &[])));
        assert!(Covers(
            &Rules,
            &Mail(&["Agent@Local.Internal"], &["OPERATOR@example.com"])
        ));
        assert!(!Covers(&Rules, &Mail(&["someone@example.com"], &[])));
        assert!(!Covers(
            &Rules,
            &Mail(&["agent@local.internal"], &["someone@example.com"])
        ));
        assert!(!Covers(
            &Rules,
            &Mail(&["agent@local.internal.example.com"], &[])
        ));
        // A rule for every MailSend covers any recipient; a recipient rule
        // belongs to MailSend alone.
        assert!(Covers(
            &[Rule(json!({"Tool":"MailSend"}))],
            &Mail(&["someone@example.com"], &[])
        ));
        let Other: PermissionRule =
            serde_json::from_value(json!({"Tool":"Write","Recipients":["*"]})).unwrap();
        assert!(Validate(&Other).is_err());
    }

    #[test]
    fn ScriptsAreCoveredCommandByCommand() {
        let Rules = [
            Rule(json!({"Tool":"Exec","ReadOnly":true})),
            Rule(json!({"Tool":"Exec","Program":"cargo","Arguments":["test"],"More":true})),
            Rule(json!({"Tool":"Exec","Program":"make","Arguments":["build"]})),
        ];
        for Script in [
            "ls",
            "ls | head && cargo test -p core 2>&1",
            "cd src; make build",
        ] {
            assert!(
                Covers(&Rules, &ExecCall("bash", &["-c", Script])),
                "{Script}"
            );
        }
        for Script in [
            "rm a",
            "ls && rm a",
            "cargo test; cargo publish",
            "cargo",
            "make build install",
            "make buildx",
            "ls > a",
            "ls $(rm a)",
            "./cargo test",
        ] {
            assert!(
                !Covers(&Rules, &ExecCall("bash", &["-c", Script])),
                "{Script}"
            );
        }
        assert!(!Covers(&Rules, &ExecCall("bash", &["-c", "ls", "x"])));
        assert!(!Covers(&Rules, &ExecCall("bash", &["script.sh"])));
        assert!(Covers(&Rules, &ExecCall("cargo", &["test", "x"])));
        // A program registered under a system program's name is not that program.
        let (Call, mut Preview) = ExecCall("ls", &[]);
        if let ToolPreview::Command(Value) = &mut Preview {
            Value.Command.Program = "/opt/tools/ls".into();
        }
        assert!(!Covers(&Rules, &(Call, Preview)));
    }

    #[test]
    fn ScriptsOfADeviceAreCoveredByTheProgramsTheyName() {
        let Folder = |Script: &str| {
            let (Call, mut Preview) = ExecCall("bash", &["-c", Script]);
            if let ToolPreview::Command(Value) = &mut Preview {
                Value.Command.Program = "bash".into();
            }
            (Call, Preview)
        };
        let Rules = [
            Rule(json!({"Tool":"Exec","ReadOnly":true})),
            Rule(json!({"Tool":"Exec","Program":"cargo","Arguments":["test"],"More":true})),
        ];
        assert!(Covers(&Rules, &Folder("cargo test -p core")));
        assert!(!Covers(&Rules, &Folder("cargo test; rm a")));
        // The operator's own programs may come before those of the system.
        assert!(!Covers(&Rules, &Folder("ls")));
        let (Call, Preview) = Folder("cargo test -p core");
        assert_eq!(Suggested(&Call, Some(&Preview)), [Rules[1].clone()]);
    }

    #[test]
    fn WholeToolsAndOtherTools() {
        let All = [Rule(json!({"Tool":"Exec"}))];
        assert!(Covers(&All, &ExecCall("bash", &["-c", "x $(y)"])));
        assert!(!Covers(&All, &File("Edit", "a")));
        let Call = ToolCall {
            Id: "c".into(),
            Name: "WebFetch".into(),
            Arguments: json!({}),
        };
        assert!(Covering(&Views(&All), &Call, None).is_none());
        let Rules = Suggested(&Call, None);
        assert!(Covering(&Views(&Rules), &Call, None).is_some());
    }

    #[test]
    fn PathsMatchWithinTheWorkspace() {
        for (Pattern, Path, Matches) in [
            ("src/**", "src/a/b.rs", true),
            ("src/**", "src", false),
            ("src/**", "srcs/a", false),
            ("**", "a/b", true),
            ("**/*.md", "a.md", true),
            ("**/*.md", "a/b/c.md", true),
            ("*.md", "a/b.md", false),
            ("a?c*", "abcd", true),
            ("src/**", "src/../x", false),
        ] {
            let Rules = [Rule(json!({"Tool":"Edit","Path":Pattern}))];
            assert_eq!(
                Covers(&Rules, &File("Edit", Path)),
                Matches,
                "{Pattern} {Path}"
            );
            assert!(!Covers(&Rules, &File("Write", Path)));
        }
    }

    #[test]
    fn SuggestionsCoverTheirRequest() {
        let Script = |Text: &str| ExecCall("bash", &["-c", Text]);
        for Request in [
            Script("ls && cargo test -p core | tail -3"),
            Script("npm run build:web"),
            Script("rm -r target"),
            Script("cat $(ls)"),
            ExecCall("python", &["x.py"]),
            File("Edit", "src/app/a.ts"),
            File("Write", "a.md"),
        ] {
            let Rules = Suggested(&Request.0, Some(&Request.1));
            assert!(Covers(&Rules, &Request), "{Rules:?}");
            Rules.iter().for_each(|Rule| Validate(Rule).unwrap());
        }
        let Rules = |(Call, Preview): (ToolCall, ToolPreview)| Suggested(&Call, Some(&Preview));
        assert_eq!(
            Rules(Script("ls; cargo test -p a; cargo test -p b")),
            [
                Rule(json!({"Tool":"Exec","ReadOnly":true})),
                Rule(json!({"Tool":"Exec","Program":"cargo","Arguments":["test"],"More":true})),
            ]
        );
        assert_eq!(
            Rules(Script("rm -r a")),
            [Rule(
                json!({"Tool":"Exec","Program":"rm","Arguments":["-r","a"]})
            )]
        );
        assert_eq!(
            Rules(Script("for f in a; do rm $f; done")),
            [Rule(
                json!({"Tool":"Exec","Program":"bash","Arguments":["-c","for f in a; do rm $f; done"]})
            )]
        );
        assert!(Rules(Script(&"rm $x;".repeat(1000))).is_empty());
    }

    #[test]
    fn RulesNameOneLimit() {
        for Value in [
            json!({"Tool":"Exec","ReadOnly":true,"Program":"ls"}),
            json!({"Tool":"Exec","ReadOnly":false}),
            json!({"Tool":"Edit","Program":"ls"}),
            json!({"Tool":"Exec","Arguments":["x"]}),
            json!({"Tool":"Exec","Program":"x","More":true}),
            json!({"Tool":"Edit","Path":"/etc/**"}),
            json!({"Tool":"Edit","Path":"../x"}),
        ] {
            let Rule: PermissionRule = serde_json::from_value(Value.clone()).unwrap();
            assert!(Validate(&Rule).is_err(), "{Value}");
        }
    }
}
