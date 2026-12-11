//! Reads a shell script that only lists plain commands. Anything the shell
//! would expand, substitute, redirect to a file or run in the background makes
//! the script unreadable, so a reader never mistakes what it runs.
use std::{iter::Peekable, str::Chars};

/// A word of a command after quote removal.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Word {
    pub Text: String,
    /// The shell replaces the word with the file names it matches.
    pub Pattern: bool,
}
pub(crate) type Command = Vec<Word>;

const Keywords: [&str; 18] = [
    "if", "then", "elif", "else", "fi", "for", "while", "until", "do", "done", "case", "esac",
    "select", "function", "time", "coproc", "!", "[[",
];

#[derive(Default)]
struct Reader {
    Commands: Vec<Command>,
    Command: Command,
    Text: String,
    Started: bool,
    Quoted: bool,
    Pattern: bool,
}
impl Reader {
    fn Push(&mut self, Character: char) {
        self.Started = true;
        self.Text.push(Character);
    }
    fn EndWord(&mut self) -> Option<()> {
        if !self.Started {
            return Some(());
        }
        let Word = Word {
            Text: std::mem::take(&mut self.Text),
            Pattern: self.Pattern,
        };
        if self.Command.is_empty()
            && !self.Quoted
            && (Assigns(&Word.Text) || Keywords.contains(&Word.Text.as_str()))
        {
            return None;
        }
        self.Command.push(Word);
        (self.Started, self.Quoted, self.Pattern) = (false, false, false);
        Some(())
    }
    /// Ends a command; `joined` when an operator needs one on its left.
    fn EndCommand(&mut self, Joined: bool) -> Option<()> {
        self.EndWord()?;
        if !self.Command.is_empty() {
            self.Commands.push(std::mem::take(&mut self.Command));
            return Some(());
        }
        (!Joined).then_some(())
    }
}

fn Assigns(Word: &str) -> bool {
    Word.split_once('=').is_some_and(|(Name, _)| {
        let Name = Name.strip_suffix('+').unwrap_or(Name);
        let mut Characters = Name.chars();
        Characters
            .next()
            .is_some_and(|First| First.is_ascii_alphabetic() || First == '_')
            && Characters
                .all(|Next| Next.is_ascii_alphanumeric() || matches!(Next, '_' | '[' | ']'))
    })
}

/// The commands of a script in their order, or `None` for a script that is not
/// a list of plain commands.
pub(crate) fn Read(Script: &str) -> Option<Vec<Command>> {
    let mut Reader = Reader::default();
    let mut Input = Script.chars().peekable();
    // An operator that needs a command on its right is still waiting for it.
    let mut Open = false;
    while let Some(Character) = Input.next() {
        match Character {
            ' ' | '\t' => Reader.EndWord()?,
            ';' => Reader.EndCommand(Open)?,
            // An operator's command may start on the next line.
            '\n' => Reader.EndCommand(false)?,
            '&' | '|' => {
                let Double = Input.next_if_eq(&Character).is_some();
                if (Character == '&' && !Double) || Input.peek() == Some(&'&') {
                    return None;
                }
                Reader.EndCommand(true)?;
                Open = true;
                continue;
            }
            '>' | '<' => Redirect(&mut Reader, &mut Input, Character)?,
            '\'' => {
                (Reader.Started, Reader.Quoted) = (true, true);
                loop {
                    match Input.next()? {
                        '\'' => break,
                        Literal => Reader.Push(Literal),
                    }
                }
            }
            '"' => {
                (Reader.Started, Reader.Quoted) = (true, true);
                DoubleQuoted(&mut Reader, &mut Input)?;
            }
            '\\' => {
                let Literal = Input.next().filter(|Next| *Next != '\n')?;
                Reader.Quoted = true;
                Reader.Push(Literal);
            }
            '$' | '`' | '(' | ')' | '{' | '}' => return None,
            '#' if !Reader.Started => return None,
            '~' if !Reader.Started || Reader.Text.ends_with(['=', ':']) => return None,
            '*' | '?' | '[' | ']' => {
                Reader.Pattern = true;
                Reader.Push(Character);
            }
            Control if Control.is_control() => return None,
            Literal => Reader.Push(Literal),
        }
        if Reader.Started {
            Open = false;
        }
    }
    Reader.EndCommand(Open)?;
    (!Reader.Commands.is_empty()).then_some(Reader.Commands)
}

fn DoubleQuoted(Reader: &mut Reader, Input: &mut Peekable<Chars>) -> Option<()> {
    loop {
        match Input.next()? {
            '"' => return Some(()),
            '$' | '`' => return None,
            '\\' => match Input.next()? {
                '\n' => return None,
                Escaped @ ('$' | '`' | '"' | '\\') => Reader.Push(Escaped),
                Other => {
                    Reader.Push('\\');
                    Reader.Push(Other);
                }
            },
            Literal => Reader.Push(Literal),
        }
    }
}

/// Accepts a redirection that touches no file: to or from `/dev/null`, or to
/// another descriptor.
fn Redirect(Reader: &mut Reader, Input: &mut Peekable<Chars>, Direction: char) -> Option<()> {
    let Descriptor =
        Reader.Started && !Reader.Quoted && Reader.Text.chars().all(|C| C.is_ascii_digit());
    if Descriptor {
        Reader.Text.clear();
        Reader.Started = false;
    } else {
        Reader.EndWord()?;
    }
    if Direction == '>' {
        Input.next_if_eq(&'>');
        if Input.next_if_eq(&'&').is_some() {
            Input.next_if(|C| C.is_ascii_digit() || *C == '-')?;
            return Delimited(Input);
        }
    }
    while Input.next_if(|C| matches!(C, ' ' | '\t')).is_some() {}
    for Expected in "/dev/null".chars() {
        Input.next_if_eq(&Expected)?;
    }
    Delimited(Input)
}
fn Delimited(Input: &mut Peekable<Chars>) -> Option<()> {
    Input
        .peek()
        .is_none_or(|Next| matches!(Next, ' ' | '\t' | '\n' | ';' | '|' | '&' | '>' | '<'))
        .then_some(())
}

#[cfg(test)]
mod Tests {
    use super::*;

    fn Texts(Script: &str) -> Option<Vec<Vec<String>>> {
        Read(Script).map(|Commands| {
            Commands
                .into_iter()
                .map(|Command| Command.into_iter().map(|Word| Word.Text).collect())
                .collect()
        })
    }

    #[test]
    fn ListsPlainCommands() {
        for (Script, Commands) in [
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
            let Commands: Vec<Vec<String>> = Commands
                .into_iter()
                .map(|Words| Words.into_iter().map(String::from).collect())
                .collect();
            assert_eq!(Texts(Script), Some(Commands), "{Script}");
        }
        assert!(Read("ls *.rs").unwrap()[0][1].Pattern);
        assert!(!Read("ls '*.rs'").unwrap()[0][1].Pattern);
    }

    #[test]
    fn RefusesWhatTheShellWouldInterpret() {
        for Script in [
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
            assert_eq!(Read(Script), None, "{Script:?}");
        }
    }
}
