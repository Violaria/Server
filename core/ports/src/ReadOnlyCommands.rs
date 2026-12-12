//! Commands that only read, with the arguments that make some of them write or
//! run another program excluded.
use crate::ShellScript::Word;

/// Commands that read whatever their arguments are.
const AnyArguments: [&str; 57] = [
    ":",
    "basename",
    "cat",
    "cd",
    "cksum",
    "cmp",
    "column",
    "comm",
    "cut",
    "date",
    "df",
    "diff",
    "dirname",
    "du",
    "echo",
    "egrep",
    "exit",
    "false",
    "fgrep",
    "fold",
    "free",
    "grep",
    "head",
    "hexdump",
    "id",
    "jq",
    "ls",
    "lscpu",
    "md5sum",
    "nl",
    "nproc",
    "od",
    "paste",
    "printenv",
    "printf",
    "ps",
    "pwd",
    "readlink",
    "realpath",
    "rev",
    "seq",
    "sha1sum",
    "sha256sum",
    "sha512sum",
    "sleep",
    "stat",
    "strings",
    "tac",
    "tail",
    "test",
    "tr",
    "true",
    "type",
    "uname",
    "uptime",
    "wc",
    "which",
];
/// Programs whose `--version` may be asked.
const Versioned: [&str; 12] = [
    "bash", "cargo", "gcc", "git", "go", "make", "node", "npm", "python", "python3", "rustc",
    "rustup",
];

/// Whether the command only reads.
pub(crate) fn Reads(Command: &[Word]) -> bool {
    let Some((Program, Arguments)) = Command.split_first() else {
        return false;
    };
    if Program.Pattern {
        return false;
    }
    let Program = Program.Text.as_str();
    if AnyArguments.contains(&Program) {
        return true;
    }
    if Versioned.contains(&Program) && matches!(Arguments, [Only] if Only.Text == "--version") {
        return true;
    }
    // A file name the shell inserts first in a word could read as an option.
    if Arguments
        .iter()
        .any(|Word| Word.Pattern && Word.Text.starts_with(['*', '?', '[', '-']))
    {
        return false;
    }
    let Words: Vec<&str> = Arguments.iter().map(|Word| Word.Text.as_str()).collect();
    match Program {
        "command" => Words.first() == Some(&"-v"),
        "fd" => !Words
            .iter()
            .any(|Word| Short(Word, &['x', 'X']) || Word.starts_with("--exec")),
        "file" => !Words
            .iter()
            .any(|Word| Short(Word, &['C']) || Word.starts_with("--c")),
        "find" => !Words.iter().any(|Word| {
            ["-exec", "-ok", "-delete", "-fprint", "-fls"]
                .iter()
                .any(|Action| Word.starts_with(Action))
        }),
        "git" => Git(&Words),
        "rg" => !Words
            .iter()
            .any(|Word| Word.starts_with("--pre") || Word.starts_with("--hostname-bin")),
        "sed" => Sed(&Words),
        "sort" => !Words
            .iter()
            .any(|Word| Short(Word, &['o']) || Word.starts_with("--o") || Word.starts_with("--c")),
        "tree" => !Words.iter().any(|Word| Short(Word, &['o', 'R'])),
        "uniq" => {
            !Arguments.iter().any(|Word| Word.Pattern)
                && Words
                    .iter()
                    .filter(|Word| **Word == "-" || !Word.starts_with('-'))
                    .count()
                    <= 1
        }
        _ => false,
    }
}

/// A group of short options that contains one of `options`.
fn Short(Word: &str, Options: &[char]) -> bool {
    Word.starts_with('-') && !Word.starts_with("--") && Word.contains(Options)
}

/// `sed -n` with a script that only prints lines.
fn Sed(Words: &[&str]) -> bool {
    let [Quiet, Script, Files @ ..] = Words else {
        return false;
    };
    let Line = |Address: &str| {
        Address == "$" || (!Address.is_empty() && Address.bytes().all(|Byte| Byte.is_ascii_digit()))
    };
    *Quiet == "-n"
        && Script.split(';').all(|Print| {
            Print
                .strip_suffix('p')
                .is_some_and(|Range| match Range.split_once(',') {
                    Some((First, Last)) => Line(First) && Line(Last),
                    None => Line(Range),
                })
        })
        && Files.iter().all(|File| !File.starts_with('-'))
}

fn Git(Words: &[&str]) -> bool {
    let Words = match Words {
        ["--no-pager", Rest @ ..] => Rest,
        Words => Words,
    };
    let Some((Subcommand, Options)) = Words.split_first() else {
        return false;
    };
    // Options that write the output to a file or run a configured program.
    if Options
        .iter()
        .any(|Option| Option.starts_with("--ou") || Option.starts_with("--ext"))
    {
        return false;
    }
    let Listing = [
        "-a",
        "-r",
        "-v",
        "-vv",
        "--all",
        "--list",
        "--remotes",
        "--show-current",
        "--verbose",
    ];
    match *Subcommand {
        "blame" | "cat-file" | "check-ignore" | "count-objects" | "describe" | "diff"
        | "diff-tree" | "for-each-ref" | "log" | "ls-files" | "ls-tree" | "merge-base"
        | "name-rev" | "rev-list" | "rev-parse" | "shortlog" | "show" | "status" => true,
        "branch" => Options.iter().all(|Option| Listing.contains(Option)),
        "config" => matches!(Options.first(), Some(&("--get" | "--list" | "-l"))),
        "reflog" => Options
            .first()
            .is_none_or(|First| *First == "show" || First.starts_with('-')),
        "remote" => matches!(Options, [] | ["-v"]),
        "stash" | "worktree" => Options.first() == Some(&"list"),
        "tag" => matches!(Options.first(), None | Some(&("-l" | "--list"))),
        _ => false,
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    fn All(Script: &str) -> bool {
        crate::ShellScript::Read(Script)
            .unwrap()
            .iter()
            .all(|Command| Reads(Command))
    }

    #[test]
    fn ReadingCommands() {
        for Script in [
            "ls -la src | head -20",
            "git status && git --no-pager log --oneline -5 && git diff HEAD~1 -- a",
            "git branch -a; git remote -v; git stash list; git tag -l 'v*'",
            "find . -name '*.rs' -newer a | sort -u | uniq -c",
            "rg -n 'fn main' src",
            "sed -n '10,20p' a.rs b.rs",
            "sed -n '1p;$p' a",
            "cat *.md | wc -l",
            "python --version",
            "command -v cargo",
            "cd src && pwd",
        ] {
            assert!(All(Script), "{Script}");
        }
    }

    #[test]
    fn WritingCommands() {
        for Script in [
            "rm a",
            "find . -delete",
            "find . -exec rm a ';'",
            "find . -okdir rm a",
            "find *",
            "sort -o a b",
            "sort -uo a b",
            "sort --output=a b",
            "sort --compress-program=sh a",
            "uniq a b",
            "uniq a*",
            "sed -i s/a/b/ f",
            "sed -n 'w out' f",
            "sed -n 1p -i f",
            "sed -n '1,2!d' f",
            "rg --pre sh x",
            "fd -x rm",
            "fd -Hx rm",
            "tree -o out",
            "file -C -m a",
            "git commit -m x",
            "git -c core.pager=sh log",
            "git diff --output=x",
            "git branch new",
            "git tag v1",
            "git stash",
            "git config user.name x",
            "git reflog expire",
            "git push",
            "python x.py",
            "python --version x",
            "awk '{}' f",
            "xargs rm",
            "env ls",
            "tee out",
            "command rm a",
        ] {
            assert!(!All(Script), "{Script}");
        }
    }
}
