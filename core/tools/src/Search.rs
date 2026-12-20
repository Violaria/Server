//! Bounded tree search using the pinned workspace descriptor, not process cwd.
use super::Workspace;
use ArmillaryProtocol::{SideEffect, ToolCall};
use ArmillaryServerPorts::{Control, Fault, Result, Schemas::SchemaCache, ToolSpec};
use SearchFilters::{Rules, VersionControl};
use globset::{Glob, GlobBuilder, GlobMatcher};
use regex::{Regex, RegexBuilder};
use serde_json::{Value, json};
use std::os::unix::fs::MetadataExt;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::Read,
    sync::Arc,
    time::{Duration, Instant},
};

const MaxEntries: usize = 100_000;
const MaxFile: usize = 1_048_576;
const MaxBytes: usize = 32 * 1_048_576;
const MaxOutput: usize = 131_072;
/// What the pattern of a Glob call means to the model that writes it.
const GlobPattern: &str = "Relative to `Path`. `*` stays within one folder: a pattern without `**` lists the files and folders of its own level, folders ending in `/`. `**/*.rs` finds files at any depth.";
/// The `OutputMode` that lists each matching file once.
const FilesWithMatches: &str = "FilesWithMatches";
#[derive(Default)]
pub(crate) struct SearchTools {
    Entries: BTreeMap<String, (ToolSpec, Arc<jsonschema::Validator>)>,
}
impl SearchTools {
    pub fn New(Descriptions: BTreeMap<String, String>, Schemas: &SchemaCache) -> Result<Self> {
        let mut Entries = BTreeMap::new();
        for (Name, Description) in Descriptions {
            if !["Glob", "Grep"].contains(&Name.as_str()) || Description.trim().is_empty() {
                return Err(Fault::New(
                    "Tool.Config",
                    "Search tools require an explicit description",
                ));
            }
            let mut Props = json!({"Pattern":{"type":"string","minLength":1,"maxLength":1024},"Path":{"type":"string","minLength":1,"maxLength":4096},"Limit":{"type":"integer","minimum":1,"maximum":500},"Offset":{"type":"integer","minimum":0,"maximum":10000},"IncludeHidden":{"type":"boolean"},"IncludeIgnored":{"type":"boolean"}});
            if Name == "Glob" {
                Props["Pattern"]["description"] = GlobPattern.into();
            } else {
                Props["Glob"] = json!({"type":"string","minLength":1,"maxLength":1024});
                Props["CaseInsensitive"] = json!({"type":"boolean"});
                Props["OutputMode"] =
                    json!({"type":"string","enum":["Content",FilesWithMatches,"Count"]});
                Props["Context"] = json!({"type":"integer","minimum":0,"maximum":3});
            }
            let Schema = json!({"type":"object","properties":Props,"required":["Pattern"],"additionalProperties":false});
            let Validator = Schemas
                .Compiled(&Schema)
                .map_err(|Error| Fault::New("Tool.Schema", Error))?;
            let Spec = ToolSpec {
                Freeform: None,
                Name: Name.clone(),
                Description,
                InputSchema: Schema,
                OutputSchema: json!({"type":"object"}),
                SideEffect: SideEffect::None,
                ImplementationDigest: "armillarySearch".into(),
                Attributes: ArmillaryServerPorts::ToolAttributePolicy::Declared(
                    if Name == "Glob" {
                        "File.Glob"
                    } else {
                        "File.Grep"
                    },
                    ArmillaryProtocol::ToolApprovalKind::Never,
                    ArmillaryProtocol::ToolScope::Both,
                ),
            };
            Entries.insert(Name, (Spec, Validator));
        }
        Ok(Self { Entries })
    }
    pub fn Contains(&self, Name: &str) -> bool {
        self.Entries.contains_key(Name)
    }
    pub fn Describe(&self) -> Vec<ToolSpec> {
        self.Entries.values().map(|Value| Value.0.clone()).collect()
    }
    pub fn Validate(&self, Call: &ToolCall) -> Result<ToolSpec> {
        let (Spec, Validator) = self
            .Entries
            .get(&Call.Name)
            .ok_or_else(|| Fault::New("Tool.Unknown", "Search tool is unavailable"))?;
        Validator
            .validate(&Call.Arguments)
            .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))?;
        Ok(Spec.clone())
    }
}
/// Arguments of Glob and Grep as their input schema declares them. Flags and
/// counters the call leaves out are off and zero.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct SearchArguments {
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
/// Results a Glob call returns when it states no limit.
const DefaultGlobLimit: usize = 100;
/// Results a Grep call returns when it states no limit.
const DefaultGrepLimit: usize = 250;
impl SearchArguments {
    fn Decode(Call: &ToolCall) -> Result<Self> {
        serde_json::from_value(Call.Arguments.clone())
            .map_err(|Error| Fault::New("Tool.InvalidArguments", Error.to_string()))
    }
    /// A search that names no path starts at the workspace root.
    fn Path(&self) -> &str {
        self.Path.as_ref().map_or(".", String::as_str)
    }
    /// Grep reports matching lines unless the call selects another output mode.
    fn OutputMode(&self) -> &str {
        self.OutputMode.as_ref().map_or("Content", String::as_str)
    }
    /// A call without a limit gets the default page of its tool.
    fn Limit(&self, IsGlob: bool) -> usize {
        match self.Limit {
            Some(Explicit) => Explicit,
            // File listing and content search have separate result limits.
            None => {
                if IsGlob {
                    DefaultGlobLimit
                } else {
                    DefaultGrepLimit
                }
            }
        }
    }
}
/// What a Glob call lists.
struct Listing {
    Matcher: GlobMatcher,
    /// How far below the start it reaches; without a bound it lists files only.
    Levels: Option<usize>,
}
impl Listing {
    fn New(Pattern: &str) -> std::result::Result<Self, globset::Error> {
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
struct Search<'a> {
    Workspace: &'a Workspace,
    Control: &'a Control,
    Started: Instant,
    /// Where the search starts.
    Start: &'a str,
    Listing: Option<Listing>,
    Glob: Option<GlobMatcher>,
    Regex: Option<Regex>,
    Mode: &'a str,
    Hidden: bool,
    /// Ignore rules on the walked path; none when the call includes ignored entries.
    Rules: Option<Rules>,
    Ignored: usize,
    Limit: usize,
    Offset: usize,
    Context: usize,
    Visited: usize,
    Bytes: usize,
    Scanned: usize,
    Skipped: usize,
    Truncated: bool,
    Stop: bool,
    Seen: usize,
    OutputBytes: usize,
    Results: Vec<Value>,
}
impl Workspace {
    pub(crate) fn Search(&self, Call: &ToolCall, Control: &Control) -> Result<Value> {
        let Arguments = SearchArguments::Decode(Call)?;
        let IsGlob = Call.Name == "Glob";
        let Invalid = |Error: globset::Error| Fault::New("Search.Pattern", Error.to_string());
        let Listing = IsGlob
            .then(|| Listing::New(&Arguments.Pattern))
            .transpose()
            .map_err(Invalid)?;
        let Glob = Arguments
            .Glob
            .as_deref()
            .map(|Text| Glob::new(Text).map(|Glob| Glob.compile_matcher()))
            .transpose()
            .map_err(Invalid)?;
        let Regex = if IsGlob {
            None
        } else {
            Some(
                RegexBuilder::new(&Arguments.Pattern)
                    .case_insensitive(Arguments.CaseInsensitive)
                    .size_limit(1_048_576)
                    .nest_limit(128)
                    .build()
                    .map_err(|Error| Fault::New("Search.Pattern", Error.to_string()))?,
            )
        };
        let Path = Arguments.Path();
        let Initial = self.OpenRelative(Path, false)?;
        let Metadata = Initial.metadata().map_err(IoError)?;
        let Rules = if Arguments.IncludeIgnored {
            None
        } else if Metadata.is_dir() {
            Some(Rules::New(self, Path)?)
        } else {
            // A single Grep target is searched as named; rules of its directory are not needed.
            None
        };
        let mut Search = Search {
            Workspace: self,
            Control,
            Started: Instant::now(),
            Start: Path,
            Listing,
            Glob,
            Regex,
            Mode: Arguments.OutputMode(),
            Hidden: Arguments.IncludeHidden,
            Rules,
            Ignored: 0,
            Limit: Arguments.Limit(IsGlob),
            Offset: Arguments.Offset,
            Context: Arguments.Context,
            Visited: 0,
            Bytes: 0,
            Scanned: 0,
            Skipped: 0,
            Truncated: false,
            Stop: false,
            Seen: 0,
            OutputBytes: 0,
            Results: vec![],
        };
        Search.Check()?;
        if Metadata.is_dir() {
            Search.Directory(Path, Initial, 0)?;
        } else if Metadata.is_file() && !IsGlob {
            Search.File(Path, Initial)?;
        } else {
            return Err(Fault::New(
                "Search.Path",
                "Search requires a directory or a regular Grep target",
            ));
        }
        if let Some(Rules) = &Search.Rules {
            Search.Skipped += Rules.Skipped;
            Search.Bytes += Rules.Bytes;
            Search.Truncated |= Rules.Incomplete;
        }
        Ok(
            json!({"Mode":if IsGlob{"Files"}else{Search.Mode},"Results":Search.Results,"Truncated":Search.Truncated,"Skipped":Search.Skipped,"Ignored":Search.Ignored,"ScannedFiles":Search.Scanned,"VisitedEntries":Search.Visited,"ReadBytes":Search.Bytes,"Offset":Search.Offset}),
        )
    }
}
fn IoError(Error: impl std::fmt::Display) -> Fault {
    Fault::New("search.io", Error.to_string())
}
impl Search<'_> {
    fn Check(&mut self) -> Result<()> {
        if self.Control.Cancel.is_cancelled() {
            return Err(Fault::Cancelled());
        }
        if self.Started.elapsed() > Duration::from_secs(10) {
            self.Truncated = true;
            self.Stop = true;
        }
        Ok(())
    }
    fn Push(&mut self, Value: Value) {
        self.Seen += 1;
        if self.Seen <= self.Offset {
            return;
        }
        let Size = ArmillaryServerPorts::StableJson::ToVec(&Value)
            .expect("JSON")
            .len();
        if self.Results.len() >= self.Limit || self.OutputBytes + Size > MaxOutput {
            self.Truncated = true;
            self.Stop = true;
            return;
        }
        self.OutputBytes += Size;
        self.Results.push(Value);
    }
    /// Whether a Glob call lists `path`.
    fn Lists(&self, Path: &str) -> bool {
        let Below = Path
            .strip_prefix(self.Start)
            .filter(|_| self.Start != ".")
            .unwrap_or(Path);
        self.Listing
            .as_ref()
            .is_some_and(|Listing| Listing.Matcher.is_match(Below.trim_start_matches('/')))
    }
    fn Directory(&mut self, Path: &str, File: File, Depth: usize) -> Result<()> {
        self.Check()?;
        if self.Stop {
            return Ok(());
        }
        if Depth >= 32 {
            self.Truncated = true;
            self.Skipped += 1;
            return Ok(());
        }
        let mut Names = Vec::new();
        for Entry in rustix::fs::Dir::read_from(&File).map_err(IoError)? {
            self.Check()?;
            if self.Stop {
                break;
            }
            let Entry = match Entry {
                Ok(Entry) => Entry,
                Err(_) => {
                    self.Skipped += 1;
                    self.Truncated = true;
                    continue;
                }
            };
            let Name = match Entry.file_name().to_str() {
                Ok(Name) => Name,
                Err(_) => {
                    self.Skipped += 1;
                    continue;
                }
            };
            if [".", ".."].contains(&Name) {
                continue;
            }
            self.Visited += 1;
            if self.Visited > MaxEntries {
                self.Truncated = true;
                self.Stop = true;
                break;
            }
            if Name.chars().any(char::is_control) {
                self.Skipped += 1;
                continue;
            }
            if VersionControl.contains(&Name) || (!self.Hidden && Name.starts_with('.')) {
                continue;
            }
            Names.push(Name.to_owned());
        }
        Names.sort();
        for Name in Names {
            self.Check()?;
            if self.Stop {
                break;
            }
            let Relative = if Path == "." {
                Name
            } else {
                format!("{Path}/{Name}")
            };
            let Child = match self.Workspace.OpenRelative(&Relative, false) {
                Ok(File) => File,
                Err(_) => {
                    self.Skipped += 1;
                    continue;
                }
            };
            let Meta = Child.metadata().map_err(IoError)?;
            if self
                .Rules
                .as_ref()
                .is_some_and(|Rules| Rules.Ignores(&Relative, Meta.is_dir()))
            {
                self.Ignored += 1;
                continue;
            }
            if Meta.is_dir() {
                if let Some(Levels) = self.Listing.as_ref().and_then(|Listing| Listing.Levels) {
                    if self.Lists(&Relative) {
                        self.Push(json!({"Path":format!("{Relative}/")}));
                    }
                    if Depth >= Levels {
                        continue;
                    }
                }
                let Workspace = self.Workspace;
                if let Some(Rules) = &mut self.Rules {
                    Rules.Enter(Workspace, &Relative)?;
                }
                self.Directory(&Relative, Child, Depth + 1)?;
                if let Some(Rules) = &mut self.Rules {
                    Rules.Leave();
                }
            } else if Meta.is_file() {
                self.File(&Relative, Child)?;
            } else {
                self.Skipped += 1;
            }
        }
        Ok(())
    }
    fn File(&mut self, Path: &str, mut File: File) -> Result<()> {
        let Meta = File.metadata().map_err(IoError)?;
        if Meta.nlink() != 1 {
            self.Skipped += 1;
            return Ok(());
        }
        if self.Listing.is_some() && !self.Lists(Path) {
            return Ok(());
        }
        if self.Glob.as_ref().is_some_and(|Glob| {
            // `rsplit` always yields a last piece; the fallback is unreachable.
            !Glob.is_match(Path)
                && !Glob.is_match(
                    Path.rsplit('/')
                        .next()
                        .expect("split always yields at least one field"),
                )
        }) {
            return Ok(());
        }
        self.Scanned += 1;
        if self.Regex.is_none() {
            self.Push(json!({"Path":Path}));
            return Ok(());
        }
        if Meta.len() > MaxFile as u64 {
            self.Skipped += 1;
            return Ok(());
        }
        if self.Bytes + Meta.len() as usize > MaxBytes {
            self.Truncated = true;
            self.Stop = true;
            return Ok(());
        }
        let mut Bytes = Vec::new();
        (&mut File)
            .take(MaxFile as u64 + 1)
            .read_to_end(&mut Bytes)
            .map_err(IoError)?;
        self.Bytes += Bytes.len();
        if Bytes.len() > MaxFile || self.Bytes > MaxBytes {
            self.Skipped += 1;
            self.Truncated = true;
            return Ok(());
        }
        let Text = match std::str::from_utf8(&Bytes) {
            Ok(Text)
                if !Text.chars().any(|Character| {
                    Character.is_control() && !['\n', '\r', '\t'].contains(&Character)
                }) =>
            {
                Text
            }
            _ => {
                self.Skipped += 1;
                return Ok(());
            }
        };
        let Lines: Vec<_> = Text.lines().collect();
        let mut Selected = BTreeSet::new();
        let mut Matches = BTreeSet::new();
        for (Index, Line) in Lines.iter().enumerate() {
            self.Check()?;
            if self.Stop {
                return Ok(());
            }
            if self.Regex.as_ref().expect("Grep").is_match(Line) {
                Matches.insert(Index);
                if self.Mode == "Content" {
                    Selected.extend(
                        Index.saturating_sub(self.Context)
                            ..=(Index + self.Context).min(Lines.len() - 1),
                    );
                } else if self.Mode == FilesWithMatches {
                    break;
                }
            }
        }
        if Matches.is_empty() {
            return Ok(());
        }
        match self.Mode {
            FilesWithMatches => self.Push(json!({"Path":Path})),
            "Count" => self.Push(json!({"Path":Path,"Matches":Matches.len()})),
            _ => {
                for Index in Selected {
                    let Line = Lines[Index];
                    let mut End = Line.len().min(8192);
                    while !Line.is_char_boundary(End) {
                        End -= 1;
                    }
                    self.Push(json!({"Path":Path,"Line":Index+1,"Text":&Line[..End],"IsMatch":Matches.contains(&Index),"LineTruncated":End<Line.len()}));
                    if End < Line.len() {
                        self.Truncated = true;
                    }
                    if self.Stop {
                        break;
                    }
                }
            }
        }
        Ok(())
    }
}
mod SearchFilters;
#[cfg(test)]
mod Tests;
