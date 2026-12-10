//! Reads a shell script that only lists plain commands. Anything the shell
//! would expand, substitute, redirect to a file or run in the background makes
//! the script unreadable, so a reader never mistakes what it runs.
use std::{iter::Peekable, str::Chars};

/// A word of a command after quote removal.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Word {
    pub text: String,
    /// The shell replaces the word with the file names it matches.
    pub pattern: bool,
}
pub(crate) type Command = Vec<Word>;

const KEYWORDS: [&str; 18] = [
    "if", "then", "elif", "else", "fi", "for", "while", "until", "do", "done", "case", "esac",
    "select", "function", "time", "coproc", "!", "[[",
];

#[derive(Default)]
struct Reader {
    commands: Vec<Command>,
    command: Command,
    text: String,
    started: bool,
    quoted: bool,
    pattern: bool,
}
impl Reader {
    fn push(&mut self, character: char) {
        self.started = true;
        self.text.push(character);
    }
    fn endWord(&mut self) -> Option<()> {
        if !self.started {
            return Some(());
        }
        let word = Word {
            text: std::mem::take(&mut self.text),
            pattern: self.pattern,
        };
        if self.command.is_empty()
            && !self.quoted
            && (assigns(&word.text) || KEYWORDS.contains(&word.text.as_str()))
        {
            return None;
        }
        self.command.push(word);
        (self.started, self.quoted, self.pattern) = (false, false, false);
        Some(())
    }
    /// Ends a command; `joined` when an operator needs one on its left.
    fn endCommand(&mut self, joined: bool) -> Option<()> {
        self.endWord()?;
        if !self.command.is_empty() {
            self.commands.push(std::mem::take(&mut self.command));
            return Some(());
        }
        (!joined).then_some(())
    }
}

fn assigns(word: &str) -> bool {
    word.split_once('=').is_some_and(|(name, _)| {
        let name = name.strip_suffix('+').unwrap_or(name);
        let mut characters = name.chars();
        characters
            .next()
            .is_some_and(|first| first.is_ascii_alphabetic() || first == '_')
            && characters
                .all(|next| next.is_ascii_alphanumeric() || matches!(next, '_' | '[' | ']'))
    })
}

/// The commands of a script in their order, or `None` for a script that is not
/// a list of plain commands.
pub(crate) fn read(script: &str) -> Option<Vec<Command>> {
    let mut reader = Reader::default();
    let mut input = script.chars().peekable();
    // An operator that needs a command on its right is still waiting for it.
    let mut open = false;
    while let Some(character) = input.next() {
        match character {
            ' ' | '\t' => reader.endWord()?,
            ';' => reader.endCommand(open)?,
            // An operator's command may start on the next line.
            '\n' => reader.endCommand(false)?,
            '&' | '|' => {
                let double = input.next_if_eq(&character).is_some();
                if (character == '&' && !double) || input.peek() == Some(&'&') {
                    return None;
                }
                reader.endCommand(true)?;
                open = true;
                continue;
            }
            '>' | '<' => redirect(&mut reader, &mut input, character)?,
            '\'' => {
                (reader.started, reader.quoted) = (true, true);
                loop {
                    match input.next()? {
                        '\'' => break,
                        literal => reader.push(literal),
                    }
                }
            }
            '"' => {
                (reader.started, reader.quoted) = (true, true);
                doubleQuoted(&mut reader, &mut input)?;
            }
            '\\' => {
                let literal = input.next().filter(|next| *next != '\n')?;
                reader.quoted = true;
                reader.push(literal);
            }
            '$' | '`' | '(' | ')' | '{' | '}' => return None,
            '#' if !reader.started => return None,
            '~' if !reader.started || reader.text.ends_with(['=', ':']) => return None,
            '*' | '?' | '[' | ']' => {
                reader.pattern = true;
                reader.push(character);
            }
            control if control.is_control() => return None,
            literal => reader.push(literal),
        }
        if reader.started {
            open = false;
        }
    }
    reader.endCommand(open)?;
    (!reader.commands.is_empty()).then_some(reader.commands)
}

fn doubleQuoted(reader: &mut Reader, input: &mut Peekable<Chars>) -> Option<()> {
    loop {
        match input.next()? {
            '"' => return Some(()),
            '$' | '`' => return None,
            '\\' => match input.next()? {
                '\n' => return None,
                escaped @ ('$' | '`' | '"' | '\\') => reader.push(escaped),
                other => {
                    reader.push('\\');
                    reader.push(other);
                }
            },
            literal => reader.push(literal),
        }
    }
}

/// Accepts a redirection that touches no file: to or from `/dev/null`, or to
/// another descriptor.
fn redirect(reader: &mut Reader, input: &mut Peekable<Chars>, direction: char) -> Option<()> {
    let descriptor =
        reader.started && !reader.quoted && reader.text.chars().all(|c| c.is_ascii_digit());
    if descriptor {
        reader.text.clear();
        reader.started = false;
    } else {
        reader.endWord()?;
    }
    if direction == '>' {
        input.next_if_eq(&'>');
        if input.next_if_eq(&'&').is_some() {
            input.next_if(|c| c.is_ascii_digit() || *c == '-')?;
            return delimited(input);
        }
    }
    while input.next_if(|c| matches!(c, ' ' | '\t')).is_some() {}
    for expected in "/dev/null".chars() {
        input.next_if_eq(&expected)?;
    }
    delimited(input)
}
fn delimited(input: &mut Peekable<Chars>) -> Option<()> {
    input
        .peek()
        .is_none_or(|next| matches!(next, ' ' | '\t' | '\n' | ';' | '|' | '&' | '>' | '<'))
        .then_some(())
}

#[cfg(test)]
mod Tests {
    use super::*;

    fn texts(script: &str) -> Option<Vec<Vec<String>>> {
        read(script).map(|commands| {
            commands
                .into_iter()
                .map(|command| command.into_iter().map(|word| word.text).collect())
                .collect()
        })
    }

    #[test]
    fn listsPlainCommands() {
        for (script, commands) in [
            ("ls -la", vec![vec!["ls", "-la"]]),
            (
                "cd src && grep -n 'a b' \"x y\" | head -5; pwd\n\nls",
                vec![
                    vec!["cd", "src"],
                    vec!["grep", "-n", "a b", "x y"],
                    vec!["head", "-5"],
                    vec!["pwd"],
                    vec!["ls"],
                ],
            ),
            (
                "cargo test 2>&1 >/dev/null || true",
                vec![vec!["cargo", "test"], vec!["true"]],
            ),
            ("ls 2> /dev/null", vec![vec!["ls"]]),
            (
                "git diff HEAD~1 a\\ b",
                vec![vec!["git", "diff", "HEAD~1", "a b"]],
            ),
            ("echo '' \"\\$x\" a#b", vec![vec!["echo", "", "$x", "a#b"]]),
            ("ls &&\n pwd", vec![vec!["ls"], vec!["pwd"]]),
        ] {
            let commands: Vec<Vec<String>> = commands
                .into_iter()
                .map(|words| words.into_iter().map(String::from).collect())
                .collect();
            assert_eq!(texts(script), Some(commands), "{script}");
        }
        assert!(read("ls *.rs").unwrap()[0][1].pattern);
        assert!(!read("ls '*.rs'").unwrap()[0][1].pattern);
    }

    #[test]
    fn refusesWhatTheShellWouldInterpret() {
        for script in [
            "",
            "   ",
            "cat $HOME",
            "cat \"$HOME\"",
            "cat `ls`",
            "cat $(ls)",
            "cat <(ls)",
            "ls > out",
            "ls >> out",
            "ls >/dev/nullx",
            "ls &> /dev/null",
            "ls >| out",
            "cat < in",
            "cat <<EOF\nx\nEOF",
            "sleep 1 &",
            "ls & rm x",
            "ls |& cat",
            "ls &&",
            "&& ls",
            "| ls",
            "ls && ; pwd",
            "ls | | cat",
            "FOO=1 ls",
            "a[0]=1",
            "PATH+=:. ls",
            "if true; then ls; fi",
            "for f in a; do ls; done",
            "{ ls; }",
            "ls {a,b}",
            "(ls)",
            "f() { ls; }",
            "ls # x",
            "ls ~",
            "ls 'a",
            "ls \"a",
            "ls \\",
            "ls \\\n-l",
            "! ls",
            "time ls",
            "ls\u{7}",
        ] {
            assert_eq!(read(script), None, "{script:?}");
        }
    }
}
