//! What permission rules cover, and the rules a request suggests.
use crate::{
    Fault, Result, ReadOnlyCommands,
    ShellScript::{self, Command, Word},
};
use ArmillaryProtocol::{
    CommandPreview, JobToolPreview, PermissionRule, PermissionRuleView, ToolCall, ToolPreview,
};

/// The tool whose rules name commands.
const EXEC: &str = "Exec";
/// The most rules one request suggests.
const SUGGESTIONS: usize = 8;
const ARGUMENTS: usize = 64;
const ARGUMENT_BYTES: usize = 4096;
/// Programs whose first argument names what they do.
const SUBCOMMANDS: [&str; 18] = [
    "bun", "cargo", "docker", "gh", "git", "go", "just", "kubectl", "make", "npm", "pip", "pip3",
    "pnpm", "podman", "poetry", "rustup", "uv", "yarn",
];

pub fn validate(rule: &PermissionRule) -> Result<()> {
    let invalid = |message: &str| Err(Fault::new("permissionRule.invalid", message));
    ArmillaryProtocol::ValidateDocument("PermissionRule", &serde_json::json!(rule))
        .map_err(|error| Fault::new("permissionRule.invalid", error))?;
    let limits = [
        rule.readOnly.is_some(),
        rule.program.is_some(),
        rule.path.is_some(),
    ];
    if limits.iter().filter(|limit| **limit).count() > 1 {
        return invalid("A rule names at most one of readOnly, program and path");
    }
    if rule.readOnly == Some(false) {
        return invalid("readOnly can only be true");
    }
    if (rule.readOnly.is_some() || rule.program.is_some()) && rule.tool != EXEC {
        return invalid("Only Exec rules name commands");
    }
    if rule.arguments.is_some() && rule.program.is_none()
        || rule.more.is_some() && rule.arguments.is_none()
    {
        return invalid("Arguments belong to a program, and more to arguments");
    }
    if let Some(path) = &rule.path
        && (path.starts_with('/') || path.split('/').any(|part| part.is_empty() || part == ".."))
    {
        return invalid("A path is relative to the Workspace");
    }
    Ok(())
}

/// The first of `rules` that covers the request alone or with others.
pub fn covering<'a>(
    rules: &'a [PermissionRuleView],
    call: &ToolCall,
    preview: Option<&ToolPreview>,
) -> Option<&'a PermissionRuleView> {
    let find = |tool: &str, covers: &dyn Fn(&PermissionRule) -> bool| {
        rules
            .iter()
            .find(|view| view.rule.tool == tool && covers(&view.rule))
    };
    let whole = |rule: &PermissionRule| {
        rule.readOnly.is_none() && rule.program.is_none() && rule.path.is_none()
    };
    if let Some(view) = find(&call.name, &whole) {
        return Some(view);
    }
    if let Some(command) = requestedCommand(call, preview) {
        let request = Request::of(&command);
        if let Some(view) = find(EXEC, &|rule| {
            whole(rule) || namesCommand(rule, &request.whole)
        }) {
            return Some(view);
        }
        let mut first = None;
        for command in request.commands.as_ref()? {
            let view = find(EXEC, &|rule| coversCommand(rule, command, request.trusted))?;
            first.get_or_insert(view);
        }
        return first;
    }
    let Some(ToolPreview::FileChange(file)) = preview else {
        return None;
    };
    find(&call.name, &|rule| {
        rule.path
            .as_ref()
            .is_some_and(|pattern| matchesPath(pattern, &file.fileChange.path))
    })
}

/// The rules that would cover the request, or none when it is better asked
/// each time.
pub fn suggested(call: &ToolCall, preview: Option<&ToolPreview>) -> Vec<PermissionRule> {
    if let Some(command) = requestedCommand(call, preview) {
        return suggestedCommands(&Request::of(&command));
    }
    let tool = |name: &str| PermissionRule {
        tool: name.into(),
        readOnly: None,
        program: None,
        arguments: None,
        more: None,
        path: None,
    };
    match preview {
        Some(ToolPreview::FileChange(file)) => {
            let path = &file.fileChange.path;
            if path.contains(['*', '?']) {
                return vec![];
            }
            let pattern = match path.rsplit_once('/') {
                Some((folder, _)) => format!("{folder}/**"),
                None => path.clone(),
            };
            let tools = match call.name.as_str() {
                "Edit" | "Write" => vec!["Edit", "Write"],
                name => vec![name],
            };
            tools
                .into_iter()
                .map(|name| PermissionRule {
                    path: Some(pattern.clone()),
                    ..tool(name)
                })
                .collect()
        }
        None | Some(ToolPreview::Mcp(_) | ToolPreview::Research(_)) => vec![tool(&call.name)],
        _ => vec![],
    }
}

/// The command of an `Exec` call or of a background command, which runs in the
/// same sandbox.
fn requestedCommand(call: &ToolCall, preview: Option<&ToolPreview>) -> Option<CommandPreview> {
    match preview? {
        ToolPreview::Command(preview) if call.name == EXEC => Some(preview.command.clone()),
        ToolPreview::Job(JobToolPreview { job, .. }) if job.kind == "command" => {
            match serde_json::from_value(job.prepared.clone()).ok()? {
                ToolPreview::Command(preview) => Some(preview.command),
                _ => None,
            }
        }
        _ => None,
    }
}

struct Request {
    /// The registered program with its arguments.
    whole: Command,
    /// The commands it runs, when they are known.
    commands: Option<Vec<Command>>,
    /// Programs go by their names: they are those of the system.
    trusted: bool,
}
impl Request {
    fn of(preview: &CommandPreview) -> Self {
        let literal = |text: &String| Word {
            text: text.clone(),
            pattern: false,
        };
        let mut whole = vec![literal(&preview.programId)];
        whole.extend(preview.arguments.iter().map(literal));
        let system = preview
            .program
            .strip_prefix("/usr/bin/")
            .or(preview.program.strip_prefix("/bin/"));
        // A computer finds its shell by name.
        let shell = matches!(system.unwrap_or(&preview.program), "bash" | "dash" | "sh");
        let commands = match preview.arguments.as_slice() {
            [flag, script] if shell && matches!(flag.as_str(), "-c" | "-lc") => {
                ShellScript::read(script)
            }
            _ => Some(vec![whole.clone()]),
        };
        Self {
            trusted: system.is_some_and(|name| shell || name == preview.programId),
            whole,
            commands,
        }
    }
}

fn namesCommand(rule: &PermissionRule, command: &Command) -> bool {
    let Some((program, arguments)) = command.split_first() else {
        return false;
    };
    if program.pattern || rule.program.as_ref() != Some(&program.text) {
        return false;
    }
    let Some(named) = &rule.arguments else {
        return true;
    };
    let enough = if rule.more == Some(true) {
        arguments.len() >= named.len()
    } else {
        arguments.len() == named.len()
    };
    enough
        && named
            .iter()
            .zip(arguments)
            .all(|(name, argument)| *name == argument.text)
}

fn coversCommand(rule: &PermissionRule, command: &Command, trusted: bool) -> bool {
    namesCommand(rule, command)
        || rule.readOnly == Some(true) && trusted && ReadOnlyCommands::reads(command)
}

fn suggestedCommands(request: &Request) -> Vec<PermissionRule> {
    let exactly = |command: &Command| commandRule(command, command.len() - 1, false);
    let whole = || exactly(&request.whole).into_iter().collect();
    let Some(commands) = &request.commands else {
        return whole();
    };
    let mut rules: Vec<PermissionRule> = Vec::new();
    for command in commands {
        let rule = if request.trusted && ReadOnlyCommands::reads(command) {
            Some(PermissionRule {
                tool: EXEC.into(),
                readOnly: Some(true),
                program: None,
                arguments: None,
                more: None,
                path: None,
            })
        } else if command[0].pattern {
            None
        } else {
            match subcommand(command) {
                Some(named) => commandRule(command, named, true),
                None => exactly(command),
            }
        };
        let Some(rule) = rule else {
            return whole();
        };
        if !rules.contains(&rule) {
            rules.push(rule);
        }
    }
    if rules.len() > SUGGESTIONS {
        return whole();
    }
    rules
}

/// How many leading arguments name what a program with subcommands does.
fn subcommand(command: &Command) -> Option<usize> {
    if !SUBCOMMANDS.contains(&command[0].text.as_str()) {
        return None;
    }
    let named = |word: Option<&Word>| {
        word.is_some_and(|word| {
            !word.pattern
                && word.text.starts_with(|c: char| c.is_ascii_lowercase())
                && word
                    .text
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || ":_-".contains(c))
        })
    };
    if !named(command.get(1)) {
        return None;
    }
    let scripts = matches!(
        command[0].text.as_str(),
        "bun" | "npm" | "pnpm" | "yarn" | "uv"
    ) && command[1].text == "run";
    if scripts {
        return named(command.get(2)).then_some(2);
    }
    Some(1)
}

fn commandRule(command: &Command, named: usize, more: bool) -> Option<PermissionRule> {
    let arguments: Vec<String> = command[1..=named]
        .iter()
        .map(|word| word.text.clone())
        .collect();
    if arguments.len() > ARGUMENTS
        || arguments
            .iter()
            .any(|argument| argument.chars().count() > ARGUMENT_BYTES)
    {
        return None;
    }
    Some(PermissionRule {
        tool: EXEC.into(),
        readOnly: None,
        program: Some(command[0].text.clone()),
        arguments: Some(arguments),
        more: more.then_some(true),
        path: None,
    })
}

/// `*` and `?` match within a name, `**` any number of folders.
fn matchesPath(pattern: &str, path: &str) -> bool {
    fn segments(pattern: &[&str], path: &[&str]) -> bool {
        match (pattern, path) {
            ([], []) => true,
            (["**"], names) => !names.is_empty(),
            (["**", rest @ ..], _) => {
                segments(rest, path)
                    || path
                        .split_first()
                        .is_some_and(|(_, tail)| segments(pattern, tail))
            }
            ([first, rest @ ..], [name, tail @ ..]) => {
                matchesName(first, name) && segments(rest, tail)
            }
            _ => false,
        }
    }
    let path: Vec<&str> = path.split('/').collect();
    !path.contains(&"..") && segments(&pattern.split('/').collect::<Vec<_>>(), &path)
}
fn matchesName(pattern: &str, name: &str) -> bool {
    let pattern: Vec<char> = pattern.chars().collect();
    let name: Vec<char> = name.chars().collect();
    let (mut at, mut seen) = (0, 0);
    // The last `*` and how much of the name it takes so far.
    let mut star: Option<(usize, usize)> = None;
    while seen < name.len() {
        if at < pattern.len() && pattern[at] == '*' {
            star = Some((at, seen));
            at += 1;
        } else if at < pattern.len() && (pattern[at] == '?' || pattern[at] == name[seen]) {
            at += 1;
            seen += 1;
        } else if let Some((position, taken)) = star {
            star = Some((position, taken + 1));
            at = position + 1;
            seen = taken + 1;
        } else {
            return false;
        }
    }
    pattern[at..].iter().all(|character| *character == '*')
}

#[cfg(test)]
mod Tests {
    use super::*;
    use serde_json::json;

    fn rule(value: serde_json::Value) -> PermissionRule {
        let rule = serde_json::from_value(value).unwrap();
        validate(&rule).unwrap();
        rule
    }
    fn exec(program: &str, arguments: &[&str]) -> (ToolCall, ToolPreview) {
        let digest = "0".repeat(64);
        let preview = json!({"kind":"command","digest":digest,"command":{
            "programId":program,"program":format!("/usr/bin/{program}"),"programSha256":digest,
            "arguments":arguments,"workspaceId":"w","cwd":".","directoryFingerprint":digest,
            "executorDigest":digest,"isolation":"bubblewrap","network":"disabled",
            "environment":{},"timeoutSeconds":10,"outputLimitBytes":1024}});
        let call = ToolCall {
            id: "c".into(),
            name: EXEC.into(),
            arguments: json!({}),
        };
        (call, serde_json::from_value(preview).unwrap())
    }
    fn file(tool: &str, path: &str) -> (ToolCall, ToolPreview) {
        let digest = "0".repeat(64);
        let preview = json!({"kind":"fileChange","digest":digest,"fileChange":{
            "path":path,"operation":"edit","beforeVersion":digest,"beforeSha256":digest,
            "afterSha256":digest,"beforeSize":"1","afterSize":"1","diff":""}});
        let call = ToolCall {
            id: "c".into(),
            name: tool.into(),
            arguments: json!({}),
        };
        (call, serde_json::from_value(preview).unwrap())
    }
    fn views(rules: &[PermissionRule]) -> Vec<PermissionRuleView> {
        rules
            .iter()
            .map(|rule| PermissionRuleView {
                id: "r".into(),
                rule: rule.clone(),
                workspaceId: "w".into(),
                sessionId: None,
                createdBy: "p".into(),
                createdAtUnixMs: 0,
            })
            .collect()
    }
    fn covers(rules: &[PermissionRule], (call, preview): &(ToolCall, ToolPreview)) -> bool {
        covering(&views(rules), call, Some(preview)).is_some()
    }

    #[test]
    fn scriptsAreCoveredCommandByCommand() {
        let rules = [
            rule(json!({"tool":"Exec","readOnly":true})),
            rule(json!({"tool":"Exec","program":"cargo","arguments":["test"],"more":true})),
            rule(json!({"tool":"Exec","program":"make","arguments":["build"]})),
        ];
        for script in [
            "ls",
            "ls | head && cargo test -p core 2>&1",
            "cd src; make build",
        ] {
            assert!(covers(&rules, &exec("bash", &["-c", script])), "{script}");
        }
        for script in [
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
            assert!(!covers(&rules, &exec("bash", &["-c", script])), "{script}");
        }
        assert!(!covers(&rules, &exec("bash", &["-c", "ls", "x"])));
        assert!(!covers(&rules, &exec("bash", &["script.sh"])));
        assert!(covers(&rules, &exec("cargo", &["test", "x"])));
        // A program registered under a system program's name is not that program.
        let (call, mut preview) = exec("ls", &[]);
        if let ToolPreview::Command(value) = &mut preview {
            value.command.program = "/opt/tools/ls".into();
        }
        assert!(!covers(&rules, &(call, preview)));
    }

    #[test]
    fn scriptsOfAComputerAreCoveredByTheProgramsTheyName() {
        let folder = |script: &str| {
            let (call, mut preview) = exec("bash", &["-c", script]);
            if let ToolPreview::Command(value) = &mut preview {
                value.command.program = "bash".into();
            }
            (call, preview)
        };
        let rules = [
            rule(json!({"tool":"Exec","readOnly":true})),
            rule(json!({"tool":"Exec","program":"cargo","arguments":["test"],"more":true})),
        ];
        assert!(covers(&rules, &folder("cargo test -p core")));
        assert!(!covers(&rules, &folder("cargo test; rm a")));
        // The operator's own programs may come before those of the system.
        assert!(!covers(&rules, &folder("ls")));
        let (call, preview) = folder("cargo test -p core");
        assert_eq!(suggested(&call, Some(&preview)), [rules[1].clone()]);
    }

    #[test]
    fn wholeToolsAndOtherTools() {
        let all = [rule(json!({"tool":"Exec"}))];
        assert!(covers(&all, &exec("bash", &["-c", "x $(y)"])));
        assert!(!covers(&all, &file("Edit", "a")));
        let call = ToolCall {
            id: "c".into(),
            name: "WebFetch".into(),
            arguments: json!({}),
        };
        assert!(covering(&views(&all), &call, None).is_none());
        let rules = suggested(&call, None);
        assert!(covering(&views(&rules), &call, None).is_some());
    }

    #[test]
    fn pathsMatchWithinTheWorkspace() {
        for (pattern, path, matches) in [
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
            let rules = [rule(json!({"tool":"Edit","path":pattern}))];
            assert_eq!(
                covers(&rules, &file("Edit", path)),
                matches,
                "{pattern} {path}"
            );
            assert!(!covers(&rules, &file("Write", path)));
        }
    }

    #[test]
    fn suggestionsCoverTheirRequest() {
        let script = |text: &str| exec("bash", &["-c", text]);
        for request in [
            script("ls && cargo test -p core | tail -3"),
            script("npm run build:web"),
            script("rm -r target"),
            script("cat $(ls)"),
            exec("python", &["x.py"]),
            file("Edit", "src/app/a.ts"),
            file("Write", "a.md"),
        ] {
            let rules = suggested(&request.0, Some(&request.1));
            assert!(covers(&rules, &request), "{rules:?}");
            rules.iter().for_each(|rule| validate(rule).unwrap());
        }
        let rules = |(call, preview): (ToolCall, ToolPreview)| suggested(&call, Some(&preview));
        assert_eq!(
            rules(script("ls; cargo test -p a; cargo test -p b")),
            [
                rule(json!({"tool":"Exec","readOnly":true})),
                rule(json!({"tool":"Exec","program":"cargo","arguments":["test"],"more":true})),
            ]
        );
        assert_eq!(
            rules(script("rm -r a")),
            [rule(
                json!({"tool":"Exec","program":"rm","arguments":["-r","a"]})
            )]
        );
        assert_eq!(
            rules(script("for f in a; do rm $f; done")),
            [rule(
                json!({"tool":"Exec","program":"bash","arguments":["-c","for f in a; do rm $f; done"]})
            )]
        );
        assert!(rules(script(&"rm $x;".repeat(1000))).is_empty());
    }

    #[test]
    fn rulesNameOneLimit() {
        for value in [
            json!({"tool":"Exec","readOnly":true,"program":"ls"}),
            json!({"tool":"Exec","readOnly":false}),
            json!({"tool":"Edit","program":"ls"}),
            json!({"tool":"Exec","arguments":["x"]}),
            json!({"tool":"Exec","program":"x","more":true}),
            json!({"tool":"Edit","path":"/etc/**"}),
            json!({"tool":"Edit","path":"../x"}),
        ] {
            let rule: PermissionRule = serde_json::from_value(value.clone()).unwrap();
            assert!(validate(&rule).is_err(), "{value}");
        }
    }
}
