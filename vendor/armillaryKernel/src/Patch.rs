//! The patch format of `ApplyPatch`: the file-oriented diff OpenAI models are
//! trained to write. The Host and the device parse it alike and apply its
//! hunks to the files they hold.
use crate::{Fault, HashBytes, Result};
use ArmillaryProtocol::{PatchFileChange, PatchPreview, PatchToolPreview, ToolPreview};
use serde_json::json;

/// The grammar a provider that accepts grammar tools constrains the patch to.
pub const Grammar: &str = r#"start: begin_patch hunk+ end_patch
begin_patch: "*** Begin Patch" LF
end_patch: "*** End Patch" LF?

hunk: add_hunk | delete_hunk | update_hunk
add_hunk: "*** Add File: " filename LF add_line+
delete_hunk: "*** Delete File: " filename LF
update_hunk: "*** Update File: " filename LF change_move? change?

filename: /(.+)/
add_line: "+" /(.*)/ LF -> line

change_move: "*** Move to: " filename LF
change: (change_context | change_line)+ eof_line?
change_context: ("@@" | "@@ " /(.+)/) LF
change_line: ("+" | "-" | " ") /(.*)/ LF
eof_line: "*** End of File" LF

%import common.LF
"#;

/// The most files one patch changes.
pub const MaxFiles: usize = 64;

/// One section of an updated file: the lines it replaces and their replacement.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Chunk {
    /// A line that precedes the section, such as the signature of its function.
    pub Anchor: Option<String>,
    pub Old: Vec<String>,
    pub New: Vec<String>,
    /// The section ends the file.
    pub AtEnd: bool,
}

/// What a patch does to one file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileOperation {
    Add {
        Path: String,
        Content: String,
    },
    Delete {
        Path: String,
    },
    Update {
        Path: String,
        MoveTo: Option<String>,
        Chunks: Vec<Chunk>,
    },
}
impl FileOperation {
    pub fn Path(&self) -> &str {
        match self {
            Self::Add { Path, .. } | Self::Delete { Path } | Self::Update { Path, .. } => Path,
        }
    }
}

fn Invalid(Line: usize, Message: impl std::fmt::Display) -> Fault {
    Fault::New("Patch.Invalid", format!("Line {}: {Message}", Line + 1)).Param("Line", Line + 1)
}

/// Reads a patch. Surrounding blank lines and a heredoc wrapper are tolerated.
pub fn Parse(Text: &str) -> Result<Vec<FileOperation>> {
    let Lines: Vec<&str> = Text.lines().collect();
    let mut Start = 0;
    while Start < Lines.len() && Lines[Start].trim() != "*** Begin Patch" {
        Start += 1;
    }
    if Start == Lines.len() {
        return Err(Invalid(0, "The patch must begin with `*** Begin Patch`"));
    }
    let mut Index = Start + 1;
    let mut Operations = Vec::new();
    loop {
        let Some(Line) = Lines.get(Index) else {
            return Err(Invalid(Index, "The patch must end with `*** End Patch`"));
        };
        let Line = Line.trim_end();
        if Line == "*** End Patch" {
            break;
        }
        if let Some(Path) = Line.strip_prefix("*** Add File: ") {
            Index += 1;
            let mut Content = String::new();
            while let Some(Added) = Lines.get(Index).and_then(|Line| Line.strip_prefix('+')) {
                Content.push_str(Added);
                Content.push('\n');
                Index += 1;
            }
            Operations.push(FileOperation::Add {
                Path: Path.trim().into(),
                Content,
            });
        } else if let Some(Path) = Line.strip_prefix("*** Delete File: ") {
            Index += 1;
            Operations.push(FileOperation::Delete {
                Path: Path.trim().into(),
            });
        } else if let Some(Path) = Line.strip_prefix("*** Update File: ") {
            Index += 1;
            let mut MoveTo = None;
            if let Some(Target) = Lines
                .get(Index)
                .and_then(|Line| Line.trim_end().strip_prefix("*** Move to: "))
            {
                MoveTo = Some(Target.trim().to_owned());
                Index += 1;
            }
            let mut Chunks: Vec<Chunk> = Vec::new();
            let mut Current: Option<Chunk> = None;
            while let Some(&Raw) = Lines.get(Index) {
                let Trimmed = Raw.trim_end();
                if Trimmed.starts_with("*** ") && Trimmed != "*** End of File" {
                    break;
                }
                Index += 1;
                if Trimmed == "*** End of File" {
                    Current.get_or_insert_with(Chunk::default).AtEnd = true;
                    continue;
                }
                if Trimmed == "@@" || Trimmed.starts_with("@@ ") {
                    if let Some(Done) = Current.take() {
                        Chunks.push(Done);
                    }
                    let Anchor = Trimmed[2..].trim();
                    Current = Some(Chunk {
                        Anchor: (!Anchor.is_empty()).then(|| Anchor.to_owned()),
                        ..Chunk::default()
                    });
                    continue;
                }
                let Chunk = Current.get_or_insert_with(Chunk::default);
                match Raw.chars().next() {
                    Some('+') => Chunk.New.push(Raw[1..].to_owned()),
                    Some('-') => Chunk.Old.push(Raw[1..].to_owned()),
                    Some(' ') => {
                        Chunk.Old.push(Raw[1..].to_owned());
                        Chunk.New.push(Raw[1..].to_owned());
                    }
                    // An empty line in a hunk is an empty context line.
                    None => {
                        Chunk.Old.push(String::new());
                        Chunk.New.push(String::new());
                    }
                    Some(_) => {
                        return Err(Invalid(
                            Index - 1,
                            "A hunk line must start with a space, `+` or `-`",
                        ));
                    }
                }
            }
            if let Some(Done) = Current.take() {
                Chunks.push(Done);
            }
            if Chunks.is_empty() && MoveTo.is_none() {
                return Err(Invalid(Index - 1, format!("`{Path}` has no hunk")));
            }
            Operations.push(FileOperation::Update {
                Path: Path.trim().into(),
                MoveTo,
                Chunks,
            });
        } else if Line.trim().is_empty() {
            Index += 1;
        } else {
            return Err(Invalid(
                Index,
                "Expected `*** Add File:`, `*** Delete File:`, `*** Update File:` or `*** End Patch`",
            ));
        }
    }
    if Operations.is_empty() {
        return Err(Invalid(Index, "The patch changes no file"));
    }
    if Operations.len() > MaxFiles {
        return Err(Fault::New(
            "Patch.Limit",
            format!("A patch changes at most {MaxFiles} files"),
        ));
    }
    Ok(Operations)
}

/// Where `Wanted` occurs in `Lines` at or after `From`: exactly, then with
/// trailing whitespace ignored, then with surrounding whitespace ignored.
fn Seek(Lines: &[String], Wanted: &[String], From: usize, AtEnd: bool) -> Option<usize> {
    if Wanted.is_empty() {
        return Some(if AtEnd { Lines.len() } else { From });
    }
    if Wanted.len() > Lines.len() {
        return None;
    }
    let Last = Lines.len() - Wanted.len();
    let Candidates: Vec<usize> = if AtEnd {
        vec![Last]
    } else {
        (From.min(Last + 1)..=Last).collect()
    };
    let Compare: [fn(&str, &str) -> bool; 3] = [
        |A, B| A == B,
        |A, B| A.trim_end() == B.trim_end(),
        |A, B| A.trim() == B.trim(),
    ];
    Compare.iter().find_map(|Same| {
        Candidates.iter().copied().find(|&Start| {
            Wanted
                .iter()
                .enumerate()
                .all(|(Offset, Line)| Same(&Lines[Start + Offset], Line))
        })
    })
}

/// The text of a file after its chunks; chunks apply in order, each after
/// the previous one.
pub fn Apply(Path: &str, Before: &str, Chunks: &[Chunk]) -> Result<String> {
    let mut Lines: Vec<String> = Before.lines().map(str::to_owned).collect();
    let mut Position = 0;
    for (Number, Chunk) in Chunks.iter().enumerate() {
        if let Some(Anchor) = &Chunk.Anchor {
            let Found = Seek(&Lines, std::slice::from_ref(Anchor), Position, false)
                .ok_or_else(|| Unmatched(Path, Number, Anchor))?;
            Position = Found + 1;
        }
        let Start = Seek(&Lines, &Chunk.Old, Position, Chunk.AtEnd)
            .or_else(|| {
                // A chunk whose last old line is the empty end of the file.
                let Trimmed = Chunk.Old.strip_suffix(&[String::new()])?;
                Seek(&Lines, Trimmed, Position, Chunk.AtEnd)
            })
            .ok_or_else(|| Unmatched(Path, Number, &Chunk.Old.join("\n")))?;
        let End = (Start + Chunk.Old.len()).min(Lines.len());
        Lines.splice(Start..End, Chunk.New.iter().cloned());
        Position = Start + Chunk.New.len();
    }
    let mut After = Lines.join("\n");
    if !Lines.is_empty() {
        After.push('\n');
    }
    Ok(After)
}

fn Unmatched(Path: &str, Number: usize, Lines: &str) -> Fault {
    let Shown: String = Lines.chars().take(400).collect();
    Fault::New(
        "Patch.Match",
        format!(
            "Hunk {} of `{Path}` does not match the file; read the file again. Expected lines:\n{Shown}",
            Number + 1
        ),
    )
    .Param("Path", Path)
}

/// One file as a patch leaves it: its text before and after, absent when the
/// file does not exist before or after.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedFile {
    pub Path: String,
    pub Before: Option<String>,
    pub After: Option<String>,
}

/// The files a patch changes, in the order to write them, and its preview.
/// `read` returns a file's text, or nothing when the file does not exist.
pub fn Plan(
    Text: &str,
    mut Read: impl FnMut(&str) -> Result<Option<String>>,
) -> Result<(Vec<PlannedFile>, ToolPreview)> {
    let Operations = Parse(Text)?;
    // Later operations see what earlier ones made of a file.
    let mut Files: Vec<PlannedFile> = Vec::new();
    let mut Current = |Files: &mut Vec<PlannedFile>, Path: &str| -> Result<usize> {
        if let Some(Index) = Files.iter().position(|File| File.Path == Path) {
            return Ok(Index);
        }
        let Before = Read(Path)?;
        Files.push(PlannedFile {
            Path: Path.into(),
            After: Before.clone(),
            Before,
        });
        Ok(Files.len() - 1)
    };
    let mut Moves: Vec<(String, String)> = Vec::new();
    for Operation in &Operations {
        let Index = Current(&mut Files, Operation.Path())?;
        match Operation {
            FileOperation::Add { Content, .. } => Files[Index].After = Some(Content.clone()),
            FileOperation::Delete { Path } => {
                if Files[Index].After.take().is_none() {
                    return Err(Absent(Path));
                }
            }
            FileOperation::Update {
                Path,
                MoveTo,
                Chunks,
            } => {
                let Before = Files[Index].After.clone().ok_or_else(|| Absent(Path))?;
                let After = Apply(Path, &Before, Chunks)?;
                match MoveTo.as_deref().filter(|Target| *Target != Path) {
                    Some(Target) => {
                        Files[Index].After = None;
                        let Moved = Current(&mut Files, Target)?;
                        Files[Moved].After = Some(After);
                        Moves.push((Path.clone(), Target.to_owned()));
                    }
                    None => Files[Index].After = Some(After),
                }
            }
        }
    }
    let Changed: Vec<PlannedFile> = Files
        .into_iter()
        .filter(|File| File.Before != File.After)
        .collect();
    if Changed.is_empty() {
        return Err(Fault::New("Patch.Unchanged", "The patch changes nothing"));
    }
    let mut Diff = String::new();
    let mut Listed = Vec::new();
    for File in &Changed {
        let Before = File.Before.as_deref();
        let After = File.After.as_deref();
        Diff.push_str(&UnifiedDiff(&File.Path, Before, After));
        Listed.push(PatchFileChange {
            Path: File.Path.clone(),
            Operation: match (Before, After) {
                (None, _) => "Create",
                (_, None) => "Delete",
                _ => "Edit",
            }
            .into(),
            MoveTo: None,
            BeforeVersion: Before
                .map_or_else(|| "Missing".into(), |Text| HashBytes(Text.as_bytes())),
            BeforeSha256: Before.map_or_else(String::new, |Text| HashBytes(Text.as_bytes())),
            AfterSha256: After.map_or_else(String::new, |Text| HashBytes(Text.as_bytes())),
            BeforeSize: Before.map_or(0, str::len).to_string(),
            AfterSize: After.map_or(0, str::len).to_string(),
        });
    }
    // A move shows as the old path deleted, naming its target, and the new one created.
    for (From, To) in &Moves {
        if let Some(Change) = Listed
            .iter_mut()
            .find(|Change| &Change.Path == From && Change.Operation == "Delete")
        {
            Change.MoveTo = Some(To.clone());
        }
    }
    let Preview = BuildPatchPreview(Listed, Diff);
    Ok((Changed, Preview))
}

fn Absent(Path: &str) -> Fault {
    Fault::New("Patch.Missing", format!("`{Path}` does not exist")).Param("Path", Path)
}

/// A unified diff of one file, headed by its path in both lines.
/// A missing file has no lines on its side.
fn UnifiedDiff(Path: &str, Before: Option<&str>, After: Option<&str>) -> String {
    let Existed = Before.is_some();
    let Old: Vec<&str> = Before
        .into_iter()
        .flat_map(|Text| Text.split_inclusive('\n'))
        .collect();
    let New: Vec<&str> = After
        .into_iter()
        .flat_map(|Text| Text.split_inclusive('\n'))
        .collect();
    let Prefix = Old.iter().zip(&New).take_while(|(A, B)| A == B).count();
    let Suffix = Old[Prefix..]
        .iter()
        .rev()
        .zip(New[Prefix..].iter().rev())
        .take_while(|(A, B)| A == B)
        .count();
    let Start = Prefix.saturating_sub(3);
    let OldEnd = (Old.len() - Suffix + 3).min(Old.len());
    let NewEnd = (New.len() - Suffix + 3).min(New.len());
    let mut Out = format!(
        "--- a/{Path}\n+++ {}\n@@ -{},{} +{},{} @@\n",
        if After.is_some() {
            format!("b/{Path}")
        } else {
            "/dev/null".into()
        },
        Start + usize::from(OldEnd > Start && Existed),
        OldEnd - Start,
        Start + usize::from(NewEnd > Start),
        NewEnd - Start,
    );
    let mut Line = |Mark: char, Text: &str| {
        Out.push(Mark);
        Out.push_str(Text);
        if !Text.ends_with('\n') {
            Out.push('\n');
        }
    };
    for Text in &Old[Start..Prefix] {
        Line(' ', Text);
    }
    for Text in &Old[Prefix..Old.len() - Suffix] {
        Line('-', Text);
    }
    for Text in &New[Prefix..New.len() - Suffix] {
        Line('+', Text);
    }
    for Text in &Old[Old.len() - Suffix..OldEnd] {
        Line(' ', Text);
    }
    Out
}

/// The preview of a patch: its file changes and one combined diff.
pub fn BuildPatchPreview(Changes: Vec<PatchFileChange>, Diff: String) -> ToolPreview {
    let Patch = PatchPreview { Changes, Diff };
    ToolPreview::Patch(PatchToolPreview {
        Kind: "Patch".into(),
        Digest: HashBytes(&crate::StableJson::ToVec(&json!(Patch)).expect("JSON value")),
        Patch,
    })
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn UpdatesAddsAndDeletes() {
        let Patch = "*** Begin Patch\n*** Update File: a.txt\n@@ fn main\n one\n-two\n+zwei\n three\n*** Add File: b.txt\n+hello\n*** Delete File: c.txt\n*** End Patch\n";
        let Operations = Parse(Patch).unwrap();
        assert_eq!(Operations.len(), 3);
        let FileOperation::Update { Chunks, .. } = &Operations[0] else {
            panic!()
        };
        let After = Apply("a.txt", "fn main\none\ntwo\nthree\n", Chunks).unwrap();
        assert_eq!(After, "fn main\none\nzwei\nthree\n");
        assert_eq!(
            Operations[1],
            FileOperation::Add {
                Path: "b.txt".into(),
                Content: "hello\n".into()
            }
        );
    }

    #[test]
    fn PlansAMoveAndANewFile() {
        let Patch = "*** Begin Patch\n*** Update File: a.txt\n*** Move to: c.txt\n@@\n-x\n+y\n*** Add File: b.txt\n+new\n*** End Patch";
        let (Files, Preview) = Plan(
            Patch,
            |Path| Ok((Path == "a.txt").then(|| "x\n".to_owned())),
        )
        .unwrap();
        assert_eq!(Files.len(), 3);
        let ToolPreview::Patch(Preview) = Preview else {
            panic!()
        };
        let Moved = &Preview.Patch.Changes[0];
        assert_eq!(
            (Moved.Operation.as_str(), Moved.MoveTo.as_deref()),
            ("Delete", Some("c.txt"))
        );
        assert!(Preview.Patch.Diff.contains("--- a/c.txt\n+++ b/c.txt"));
    }

    #[test]
    fn ToleratesTrailingWhitespaceAndRefusesStrangers() {
        let Chunks = [Chunk {
            Old: vec!["a  ".into()],
            New: vec!["b".into()],
            ..Chunk::default()
        }];
        assert_eq!(Apply("x", "a\n", &Chunks).unwrap(), "b\n");
        let Missing = [Chunk {
            Old: vec!["z".into()],
            New: vec![],
            ..Chunk::default()
        }];
        assert_eq!(Apply("x", "a\n", &Missing).unwrap_err().Code, "Patch.Match");
        assert!(Parse("hello").is_err());
    }
}
