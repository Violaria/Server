//! Commands that only read, with the arguments that make some of them write or
//! run another program excluded.
use crate::shellScript::Word;

/// Commands that read whatever their arguments are.
const ANY_ARGUMENTS: [&str; 57] = [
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
const VERSIONED: [&str; 12] = [
    "bash", "cargo", "gcc", "git", "go", "make", "node", "npm", "python", "python3", "rustc",
    "rustup",
];

/// Whether the command only reads.
pub(crate) fn reads(command: &[Word]) -> bool {
    let Some((program, arguments)) = command.split_first() else {
        return false;
    };
    if program.pattern {
        return false;
    }
    let program = program.text.as_str();
    if ANY_ARGUMENTS.contains(&program) {
        return true;
    }
    if VERSIONED.contains(&program) && matches!(arguments, [only] if only.text == "--version") {
        return true;
    }
    // A file name the shell inserts first in a word could read as an option.
    if arguments
        .iter()
        .any(|word| word.pattern && word.text.starts_with(['*', '?', '[', '-']))
    {
        return false;
    }
    let words: Vec<&str> = arguments.iter().map(|word| word.text.as_str()).collect();
    match program {
        "command" => words.first() == Some(&"-v"),
        "fd" => !words
            .iter()
            .any(|word| short(word, &['x', 'X']) || word.starts_with("--exec")),
        "file" => !words
            .iter()
            .any(|word| short(word, &['C']) || word.starts_with("--c")),
        "find" => !words.iter().any(|word| {
            ["-exec", "-ok", "-delete", "-fprint", "-fls"]
                .iter()
                .any(|action| word.starts_with(action))
        }),
        "git" => git(&words),
        "rg" => !words
            .iter()
            .any(|word| word.starts_with("--pre") || word.starts_with("--hostname-bin")),
        "sed" => sed(&words),
        "sort" => !words
            .iter()
            .any(|word| short(word, &['o']) || word.starts_with("--o") || word.starts_with("--c")),
        "tree" => !words.iter().any(|word| short(word, &['o', 'R'])),
        "uniq" => {
            !arguments.iter().any(|word| word.pattern)
                && words
                    .iter()
                    .filter(|word| **word == "-" || !word.starts_with('-'))
                    .count()
                    <= 1
        }
        _ => false,
    }
}

/// A group of short options that contains one of `options`.
fn short(word: &str, options: &[char]) -> bool {
    word.starts_with('-') && !word.starts_with("--") && word.contains(options)
}

/// `sed -n` with a script that only prints lines.
fn sed(words: &[&str]) -> bool {
    let [quiet, script, files @ ..] = words else {
        return false;
    };
    let line = |address: &str| {
        address == "$" || (!address.is_empty() && address.bytes().all(|byte| byte.is_ascii_digit()))
    };
    *quiet == "-n"
        && script.split(';').all(|print| {
            print
                .strip_suffix('p')
                .is_some_and(|range| match range.split_once(',') {
                    Some((first, last)) => line(first) && line(last),
                    None => line(range),
                })
        })
        && files.iter().all(|file| !file.starts_with('-'))
}

fn git(words: &[&str]) -> bool {
    let words = match words {
        ["--no-pager", rest @ ..] => rest,
        words => words,
    };
    let Some((subcommand, options)) = words.split_first() else {
        return false;
    };
    // Options that write the output to a file or run a configured program.
    if options
        .iter()
        .any(|option| option.starts_with("--ou") || option.starts_with("--ext"))
    {
        return false;
    }
    let listing = [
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
    match *subcommand {
        "blame" | "cat-file" | "check-ignore" | "count-objects" | "describe" | "diff"
        | "diff-tree" | "for-each-ref" | "log" | "ls-files" | "ls-tree" | "merge-base"
        | "name-rev" | "rev-list" | "rev-parse" | "shortlog" | "show" | "status" => true,
        "branch" => options.iter().all(|option| listing.contains(option)),
        "config" => matches!(options.first(), Some(&("--get" | "--list" | "-l"))),
        "reflog" => options
            .first()
            .is_none_or(|first| *first == "show" || first.starts_with('-')),
        "remote" => matches!(options, [] | ["-v"]),
        "stash" | "worktree" => options.first() == Some(&"list"),
        "tag" => matches!(options.first(), None | Some(&("-l" | "--list"))),
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn all(script: &str) -> bool {
        crate::shellScript::read(script)
            .unwrap()
            .iter()
            .all(|command| reads(command))
    }

    #[test]
    fn readingCommands() {
        for script in [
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
            assert!(all(script), "{script}");
        }
    }

    #[test]
    fn writingCommands() {
        for script in [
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
            assert!(!all(script), "{script}");
        }
    }
}
