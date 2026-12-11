//! `Glob` and `Grep` in a folder.
use super::{Arguments, Fault, IoFault, Outcome, Place};
use crate::Search::Rules;
use ArmillaryProtocol::ToolCall;
use cap_std::fs::{Dir, File};
use globset::{Glob, GlobBuilder, GlobMatcher};
use regex::{Regex, RegexBuilder};
use serde_json::{Value, json};
use std::{
    collections::BTreeSet,
    io::Read,
    path::{Path, PathBuf},
    rc::Rc,
    time::{Duration, Instant},
};

const Entries: usize = 100_000;
const FileBytes: u64 = 1_048_576;
const TotalBytes: u64 = 32 * 1_048_576;
const Output: usize = 131_072;
const DepthLimit: usize = 32;
const Time: Duration = Duration::from_secs(10);
const VersionControl: [&str; 4] = [".git", ".hg", ".svn", ".jj"];

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Arguments {
    Pattern: String,
    Path: Option<String>,
    Limit: Option<usize>,
    #[serde(default)]
    Offset: usize,
    #[serde(default)]
    IncludeHidden: bool,
    #[serde(default)]
    IncludeIgnored: bool,
    Glob: Option<String>,
    #[serde(default)]
    CaseInsensitive: bool,
    OutputMode: Option<String>,
    #[serde(default)]
    Context: usize,
}
/// What a Glob call lists.
struct Listing {
    Matcher: GlobMatcher,
    /// How far below the start it reaches; without a bound it lists files only.
    Levels: Option<usize>,
}
impl Listing {
    fn New(Pattern: &str) -> Result<Self, globset::Error> {
        let Pattern = Pattern.strip_prefix("./").unwrap_or(Pattern);
        let Pattern = Pattern.trim_end_matches('/');
        Ok(Self {
            Matcher: GlobBuilder::new(Pattern)
                .literal_separator(true)
                .build()?
                .compile_matcher(),
            Levels: (!Pattern.contains("**")).then(|| Pattern.matches('/').count()),
        })
    }
}
struct Search {
    /// Where the search starts.
    Start: PathBuf,
    Listing: Option<Listing>,
    Glob: Option<GlobMatcher>,
    Regex: Option<Regex>,
    Mode: String,
    Hidden: bool,
    Everything: bool,
    Limit: usize,
    Offset: usize,
    Context: usize,
    Started: Instant,
    Results: Vec<Value>,
    Output: usize,
    Seen: usize,
    Visited: usize,
    Ignored: usize,
    Scanned: usize,
    Skipped: usize,
    Bytes: u64,
    Truncated: bool,
    Stop: bool,
}

pub(super) fn Search(Folder: &Dir, Call: &ToolCall) -> Outcome<Value> {
    let Asked: Arguments = Arguments(Call)?;
    let Files = Call.Name == "Glob";
    let Pattern = |Error: &dyn std::fmt::Display| Fault("Search.Pattern", Error.to_string());
    let Listing = Files
        .then(|| Listing::New(&Asked.Pattern))
        .transpose()
        .map_err(|Error| Pattern(&Error))?;
    let Glob = Asked
        .Glob
        .as_deref()
        .map(Glob::new)
        .transpose()
        .map_err(|Error| Pattern(&Error))?
        .map(|Glob| Glob.compile_matcher());
    let Regex = if Files {
        None
    } else {
        let Built = RegexBuilder::new(&Asked.Pattern)
            .case_insensitive(Asked.CaseInsensitive)
            .size_limit(1_048_576)
            .nest_limit(128)
            .build();
        Some(Built.map_err(|Error| Pattern(&Error))?)
    };
    let Path: PathBuf = Place(Asked.Path.as_deref().unwrap_or("."))?
        .components()
        .filter(|Part| matches!(Part, std::path::Component::Normal(_)))
        .collect();
    let mut Search = Search {
        Start: Path.clone(),
        Listing,
        Glob,
        Regex,
        Mode: if Files {
            "Files".into()
        } else {
            Asked.OutputMode.unwrap_or_else(|| "Content".into())
        },
        Hidden: Asked.IncludeHidden,
        Everything: Asked.IncludeIgnored,
        Limit: Asked.Limit.unwrap_or(if Files { 100 } else { 250 }),
        Offset: Asked.Offset,
        Context: Asked.Context,
        Started: Instant::now(),
        Results: vec![],
        Output: 0,
        Seen: 0,
        Visited: 0,
        Ignored: 0,
        Scanned: 0,
        Skipped: 0,
        Bytes: 0,
        Truncated: false,
        Stop: false,
    };
    let Named = if Path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        &Path
    };
    let Metadata = Folder
        .metadata(Named)
        .map_err(|Error| Fault("Search.Path", Error.to_string()))?;
    if Metadata.is_dir() {
        let Rules = Search.Above(Folder, &Path)?;
        let Directory = Folder.open_dir(Named).map_err(IoFault)?;
        Search.Directory(&Path, &Directory, Rules, 0)?;
    } else if Metadata.is_file() && !Files {
        Search.File(&Path, Folder.open(Named).map_err(IoFault)?);
    } else {
        return Err(Fault(
            "Search.Path",
            "Search requires a directory or a regular Grep target",
        ));
    }
    Ok(
        json!({"Mode":Search.Mode,"Results":Search.Results,"Truncated":Search.Truncated,"Skipped":Search.Skipped,"Ignored":Search.Ignored,"ScannedFiles":Search.Scanned,"VisitedEntries":Search.Visited,"ReadBytes":Search.Bytes,"Offset":Search.Offset}),
    )
}
/// A path as tools name it, on Windows too.
fn Named(Path: &Path) -> String {
    let Parts: Vec<_> = Path
        .components()
        .map(|Part| Part.as_os_str().to_string_lossy())
        .collect();
    Parts.join("/")
}
impl Search {
    /// The ignore rules of the directories that contain `path`.
    fn Above(&self, Folder: &Dir, Path: &Path) -> Outcome<Option<Rc<Rules>>> {
        if self.Everything {
            return Ok(None);
        }
        let mut Rules = None;
        let mut At = PathBuf::new();
        let mut Directory = Folder.try_clone().map_err(IoFault)?;
        for Part in Path.components() {
            Rules = Some(Rules::Enter(&Directory, &At, Rules).map_err(IoFault)?);
            At.push(Part);
            Directory = Directory.open_dir(Part).map_err(IoFault)?;
        }
        Ok(Rules)
    }
    fn Push(&mut self, Value: Value) {
        self.Seen += 1;
        if self.Seen <= self.Offset {
            return;
        }
        let Size = Value.to_string().len();
        if self.Results.len() >= self.Limit || self.Output + Size > Output {
            self.Truncated = true;
            self.Stop = true;
            return;
        }
        self.Output += Size;
        self.Results.push(Value);
    }
    fn Late(&mut self) -> bool {
        if self.Started.elapsed() > Time {
            self.Truncated = true;
            self.Stop = true;
        }
        self.Stop
    }
    /// Whether a Glob call lists `path`.
    fn Lists(&self, Path: &Path) -> bool {
        let Below = Path.strip_prefix(&self.Start).unwrap_or(Path);
        self.Listing
            .as_ref()
            .is_some_and(|Listing| Listing.Matcher.is_match(Below))
    }
    fn Directory(
        &mut self,
        Base: &Path,
        Directory: &Dir,
        Above: Option<Rc<Rules>>,
        Depth: usize,
    ) -> Outcome<()> {
        if Depth >= DepthLimit {
            self.Truncated = true;
            self.Skipped += 1;
            return Ok(());
        }
        let Rules = if self.Everything {
            None
        } else {
            Some(Rules::Enter(Directory, Base, Above).map_err(IoFault)?)
        };
        let mut Names = Vec::new();
        for Entry in Directory.entries().map_err(IoFault)? {
            if self.Late() {
                return Ok(());
            }
            self.Visited += 1;
            if self.Visited > Entries {
                self.Truncated = true;
                self.Stop = true;
                break;
            }
            let Some((Name, Kind)) = Entry.ok().and_then(|Entry| {
                let Name = Entry.file_name().to_str()?.to_owned();
                Some((Name, Entry.file_type().ok()?))
            }) else {
                self.Skipped += 1;
                continue;
            };
            if VersionControl.contains(&Name.as_str()) || (!self.Hidden && Name.starts_with('.')) {
                continue;
            }
            Names.push((Name, Kind));
        }
        Names.sort_by(|Left, Right| Left.0.cmp(&Right.0));
        for (Name, Kind) in Names {
            if self.Late() {
                break;
            }
            let Path = Base.join(&Name);
            if Rules
                .as_ref()
                .is_some_and(|Rules| Rules.Ignores(&Path, Kind.is_dir()))
            {
                self.Ignored += 1;
            } else if Kind.is_dir() {
                if let Some(Levels) = self.Listing.as_ref().and_then(|Listing| Listing.Levels) {
                    if self.Lists(&Path) {
                        self.Push(json!({"Path":format!("{}/", Named(&Path))}));
                    }
                    if Depth >= Levels {
                        continue;
                    }
                }
                match Directory.open_dir(&Name) {
                    Ok(Child) => self.Directory(&Path, &Child, Rules.clone(), Depth + 1)?,
                    Err(_) => self.Skipped += 1,
                }
            } else if Kind.is_file() {
                match Directory.open(&Name) {
                    Ok(File) => self.File(&Path, File),
                    Err(_) => self.Skipped += 1,
                }
            } else {
                self.Skipped += 1;
            }
        }
        Ok(())
    }
    fn File(&mut self, Path: &Path, File: File) {
        if self.Listing.is_some() && !self.Lists(Path) {
            return;
        }
        if self.Glob.as_ref().is_some_and(|Glob| {
            !Glob.is_match(Path) && !Path.file_name().is_some_and(|Name| Glob.is_match(Name))
        }) {
            return;
        }
        self.Scanned += 1;
        let Path = Named(Path);
        let Some(Regex) = self.Regex.clone() else {
            return self.Push(json!({ "Path": Path }));
        };
        let mut Bytes = Vec::new();
        if File.take(FileBytes + 1).read_to_end(&mut Bytes).is_err()
            || Bytes.len() as u64 > FileBytes
        {
            self.Skipped += 1;
            return;
        }
        self.Bytes += Bytes.len() as u64;
        if self.Bytes > TotalBytes {
            self.Truncated = true;
            self.Stop = true;
            return;
        }
        let Some(Text) = String::from_utf8(Bytes)
            .ok()
            .filter(|Text| super::CheckText(Text).is_ok())
        else {
            self.Skipped += 1;
            return;
        };
        let Lines: Vec<_> = Text.lines().collect();
        let Matches: BTreeSet<usize> = Lines
            .iter()
            .enumerate()
            .filter(|(_, Line)| Regex.is_match(Line))
            .map(|(Index, _)| Index)
            .collect();
        if Matches.is_empty() {
            return;
        }
        match self.Mode.as_str() {
            "FilesWithMatches" => return self.Push(json!({ "Path": Path })),
            "Count" => return self.Push(json!({"Path":Path,"Matches":Matches.len()})),
            _ => {}
        }
        let Selected: BTreeSet<usize> = Matches
            .iter()
            .flat_map(|Index| {
                Index.saturating_sub(self.Context)..=(Index + self.Context).min(Lines.len() - 1)
            })
            .collect();
        for Index in Selected {
            let Line = Lines[Index];
            let mut End = Line.len().min(8192);
            while !Line.is_char_boundary(End) {
                End -= 1;
            }
            self.Truncated |= End < Line.len();
            self.Push(json!({"Path":Path,"Line":Index+1,"Text":&Line[..End],"IsMatch":Matches.contains(&Index),"LineTruncated":End<Line.len()}));
            if self.Stop {
                break;
            }
        }
    }
}
