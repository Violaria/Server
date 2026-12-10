//! Bounded tree search using the pinned workspace descriptor, not process cwd.
use super::Workspace;
use ArmillaryCore::{Control, Fault, Result, Schemas::SchemaCache, ToolSpec};
use ArmillaryProtocol::{SideEffect, ToolCall};
use SearchFilters::{Rules, VERSION_CONTROL};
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

const MAX_ENTRIES: usize = 100_000;
const MAX_FILE: usize = 1_048_576;
const MAX_BYTES: usize = 32 * 1_048_576;
const MAX_OUTPUT: usize = 131_072;
/// What the pattern of a Glob call means to the model that writes it.
const GLOB_PATTERN: &str = "Relative to `path`. `*` stays within one folder: a pattern without `**` lists the files and folders of its own level, folders ending in `/`. `**/*.rs` finds files at any depth.";
/// The `outputMode` that lists each matching file once.
const FILES_WITH_MATCHES: &str = "filesWithMatches";
#[derive(Default)]
pub(crate) struct SearchTools {
    entries: BTreeMap<String, (ToolSpec, Arc<jsonschema::Validator>)>,
}
impl SearchTools {
    pub fn new(descriptions: BTreeMap<String, String>, schemas: &SchemaCache) -> Result<Self> {
        let mut entries = BTreeMap::new();
        for (name, description) in descriptions {
            if !["Glob", "Grep"].contains(&name.as_str()) || description.trim().is_empty() {
                return Err(Fault::new(
                    "tool.config",
                    "Search tools require an explicit description",
                ));
            }
            let mut props = json!({"pattern":{"type":"string","minLength":1,"maxLength":1024},"path":{"type":"string","minLength":1,"maxLength":4096},"limit":{"type":"integer","minimum":1,"maximum":500},"offset":{"type":"integer","minimum":0,"maximum":10000},"includeHidden":{"type":"boolean"},"includeIgnored":{"type":"boolean"}});
            if name == "Glob" {
                props["pattern"]["description"] = GLOB_PATTERN.into();
            } else {
                props["glob"] = json!({"type":"string","minLength":1,"maxLength":1024});
                props["caseInsensitive"] = json!({"type":"boolean"});
                props["outputMode"] =
                    json!({"type":"string","enum":["content",FILES_WITH_MATCHES,"count"]});
                props["context"] = json!({"type":"integer","minimum":0,"maximum":3});
            }
            let schema = json!({"type":"object","properties":props,"required":["pattern"],"additionalProperties":false});
            let validator = schemas
                .compiled(&schema)
                .map_err(|error| Fault::new("tool.schema", error))?;
            let spec = ToolSpec {
                name: name.clone(),
                description,
                inputSchema: schema,
                outputSchema: json!({"type":"object"}),
                sideEffect: SideEffect::None,
                implementationDigest: "armillarySearch".into(),
                attributes: ArmillaryCore::ToolAttributePolicy::declared(
                    if name == "Glob" {
                        "file.glob"
                    } else {
                        "file.grep"
                    },
                    ArmillaryProtocol::ToolApprovalKind::Never,
                    ArmillaryProtocol::ToolScope::Both,
                ),
            };
            entries.insert(name, (spec, validator));
        }
        Ok(Self { entries })
    }
    pub fn contains(&self, name: &str) -> bool {
        self.entries.contains_key(name)
    }
    pub fn describe(&self) -> Vec<ToolSpec> {
        self.entries.values().map(|value| value.0.clone()).collect()
    }
    pub fn validate(&self, call: &ToolCall) -> Result<ToolSpec> {
        let (spec, validator) = self
            .entries
            .get(&call.name)
            .ok_or_else(|| Fault::new("tool.unknown", "Search tool is unavailable"))?;
        validator
            .validate(&call.arguments)
            .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))?;
        Ok(spec.clone())
    }
}
/// Arguments of Glob and Grep as their input schema declares them. Flags and
/// counters the call leaves out are off and zero.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SearchArguments {
    pattern: String,
    path: Option<String>,
    limit: Option<usize>,
    #[serde(default)]
    offset: usize,
    #[serde(default)]
    includeHidden: bool,
    #[serde(default)]
    includeIgnored: bool,
    glob: Option<String>,
    #[serde(default)]
    caseInsensitive: bool,
    outputMode: Option<String>,
    #[serde(default)]
    context: usize,
}
/// Results a Glob call returns when it states no limit.
const DEFAULT_GLOB_LIMIT: usize = 100;
/// Results a Grep call returns when it states no limit.
const DEFAULT_GREP_LIMIT: usize = 250;
impl SearchArguments {
    fn decode(call: &ToolCall) -> Result<Self> {
        serde_json::from_value(call.arguments.clone())
            .map_err(|error| Fault::new("tool.invalidArguments", error.to_string()))
    }
    /// A search that names no path starts at the workspace root.
    fn path(&self) -> &str {
        self.path.as_deref().unwrap_or(".")
    }
    /// Grep reports matching lines unless the call selects another output mode.
    fn outputMode(&self) -> &str {
        self.outputMode.as_deref().unwrap_or("content")
    }
    /// A call without a limit gets the default page of its tool.
    fn limit(&self, isGlob: bool) -> usize {
        self.limit.unwrap_or(if isGlob {
            DEFAULT_GLOB_LIMIT
        } else {
            DEFAULT_GREP_LIMIT
        })
    }
}
/// What a Glob call lists.
struct Listing {
    matcher: GlobMatcher,
    /// How far below the start it reaches; without a bound it lists files only.
    levels: Option<usize>,
}
impl Listing {
    fn new(pattern: &str) -> std::result::Result<Self, globset::Error> {
        let pattern = pattern.strip_prefix("./").unwrap_or(pattern);
        let pattern = pattern.trim_end_matches('/');
        Ok(Self {
            matcher: GlobBuilder::new(pattern)
                .literal_separator(true)
                .build()?
                .compile_matcher(),
            levels: (!pattern.contains("**")).then(|| pattern.matches('/').count()),
        })
    }
}
struct Search<'a> {
    workspace: &'a Workspace,
    control: &'a Control,
    started: Instant,
    /// Where the search starts.
    start: &'a str,
    listing: Option<Listing>,
    glob: Option<GlobMatcher>,
    regex: Option<Regex>,
    mode: &'a str,
    hidden: bool,
    /// Ignore rules on the walked path; none when the call includes ignored entries.
    rules: Option<Rules>,
    ignored: usize,
    limit: usize,
    offset: usize,
    context: usize,
    visited: usize,
    bytes: usize,
    scanned: usize,
    skipped: usize,
    truncated: bool,
    stop: bool,
    seen: usize,
    outputBytes: usize,
    results: Vec<Value>,
}
impl Workspace {
    pub(crate) fn search(&self, call: &ToolCall, control: &Control) -> Result<Value> {
        let arguments = SearchArguments::decode(call)?;
        let isGlob = call.name == "Glob";
        let invalid = |error: globset::Error| Fault::new("search.pattern", error.to_string());
        let listing = isGlob
            .then(|| Listing::new(&arguments.pattern))
            .transpose()
            .map_err(invalid)?;
        let glob = arguments
            .glob
            .as_deref()
            .map(|text| Glob::new(text).map(|glob| glob.compile_matcher()))
            .transpose()
            .map_err(invalid)?;
        let regex = if isGlob {
            None
        } else {
            Some(
                RegexBuilder::new(&arguments.pattern)
                    .case_insensitive(arguments.caseInsensitive)
                    .size_limit(1_048_576)
                    .nest_limit(128)
                    .build()
                    .map_err(|error| Fault::new("search.pattern", error.to_string()))?,
            )
        };
        let path = arguments.path();
        let initial = self.openRelative(path, false)?;
        let metadata = initial.metadata().map_err(ioError)?;
        let rules = if arguments.includeIgnored {
            None
        } else if metadata.is_dir() {
            Some(Rules::new(self, path)?)
        } else {
            // A single Grep target is searched as named; rules of its directory are not needed.
            None
        };
        let mut search = Search {
            workspace: self,
            control,
            started: Instant::now(),
            start: path,
            listing,
            glob,
            regex,
            mode: arguments.outputMode(),
            hidden: arguments.includeHidden,
            rules,
            ignored: 0,
            limit: arguments.limit(isGlob),
            offset: arguments.offset,
            context: arguments.context,
            visited: 0,
            bytes: 0,
            scanned: 0,
            skipped: 0,
            truncated: false,
            stop: false,
            seen: 0,
            outputBytes: 0,
            results: vec![],
        };
        search.check()?;
        if metadata.is_dir() {
            search.directory(path, initial, 0)?;
        } else if metadata.is_file() && !isGlob {
            search.file(path, initial)?;
        } else {
            return Err(Fault::new(
                "search.path",
                "Search requires a directory or a regular Grep target",
            ));
        }
        if let Some(rules) = &search.rules {
            search.skipped += rules.skipped;
            search.bytes += rules.bytes;
            search.truncated |= rules.incomplete;
        }
        Ok(
            json!({"mode":if isGlob{"files"}else{search.mode},"results":search.results,"truncated":search.truncated,"skipped":search.skipped,"ignored":search.ignored,"scannedFiles":search.scanned,"visitedEntries":search.visited,"readBytes":search.bytes,"offset":search.offset}),
        )
    }
}
fn ioError(error: impl std::fmt::Display) -> Fault {
    Fault::new("search.io", error.to_string())
}
impl Search<'_> {
    fn check(&mut self) -> Result<()> {
        if self.control.cancel.is_cancelled() {
            return Err(Fault::cancelled());
        }
        if self.started.elapsed() > Duration::from_secs(10) {
            self.truncated = true;
            self.stop = true;
        }
        Ok(())
    }
    fn push(&mut self, value: Value) {
        self.seen += 1;
        if self.seen <= self.offset {
            return;
        }
        let size = ArmillaryCore::StableJson::toVec(&value)
            .expect("JSON")
            .len();
        if self.results.len() >= self.limit || self.outputBytes + size > MAX_OUTPUT {
            self.truncated = true;
            self.stop = true;
            return;
        }
        self.outputBytes += size;
        self.results.push(value);
    }
    /// Whether a Glob call lists `path`.
    fn lists(&self, path: &str) -> bool {
        let below = path
            .strip_prefix(self.start)
            .filter(|_| self.start != ".")
            .unwrap_or(path);
        self.listing
            .as_ref()
            .is_some_and(|listing| listing.matcher.is_match(below.trim_start_matches('/')))
    }
    fn directory(&mut self, path: &str, file: File, depth: usize) -> Result<()> {
        self.check()?;
        if self.stop {
            return Ok(());
        }
        if depth >= 32 {
            self.truncated = true;
            self.skipped += 1;
            return Ok(());
        }
        let mut names = Vec::new();
        for entry in rustix::fs::Dir::read_from(&file).map_err(ioError)? {
            self.check()?;
            if self.stop {
                break;
            }
            let entry = match entry {
                Ok(entry) => entry,
                Err(_) => {
                    self.skipped += 1;
                    self.truncated = true;
                    continue;
                }
            };
            let name = match entry.file_name().to_str() {
                Ok(name) => name,
                Err(_) => {
                    self.skipped += 1;
                    continue;
                }
            };
            if [".", ".."].contains(&name) {
                continue;
            }
            self.visited += 1;
            if self.visited > MAX_ENTRIES {
                self.truncated = true;
                self.stop = true;
                break;
            }
            if name.chars().any(char::is_control) {
                self.skipped += 1;
                continue;
            }
            if VERSION_CONTROL.contains(&name) || (!self.hidden && name.starts_with('.')) {
                continue;
            }
            names.push(name.to_owned());
        }
        names.sort();
        for name in names {
            self.check()?;
            if self.stop {
                break;
            }
            let relative = if path == "." {
                name
            } else {
                format!("{path}/{name}")
            };
            let child = match self.workspace.openRelative(&relative, false) {
                Ok(file) => file,
                Err(_) => {
                    self.skipped += 1;
                    continue;
                }
            };
            let meta = child.metadata().map_err(ioError)?;
            if self
                .rules
                .as_ref()
                .is_some_and(|rules| rules.ignores(&relative, meta.is_dir()))
            {
                self.ignored += 1;
                continue;
            }
            if meta.is_dir() {
                if let Some(levels) = self.listing.as_ref().and_then(|listing| listing.levels) {
                    if self.lists(&relative) {
                        self.push(json!({"path":format!("{relative}/")}));
                    }
                    if depth >= levels {
                        continue;
                    }
                }
                let workspace = self.workspace;
                if let Some(rules) = &mut self.rules {
                    rules.enter(workspace, &relative)?;
                }
                self.directory(&relative, child, depth + 1)?;
                if let Some(rules) = &mut self.rules {
                    rules.leave();
                }
            } else if meta.is_file() {
                self.file(&relative, child)?;
            } else {
                self.skipped += 1;
            }
        }
        Ok(())
    }
    fn file(&mut self, path: &str, mut file: File) -> Result<()> {
        let meta = file.metadata().map_err(ioError)?;
        if meta.nlink() != 1 {
            self.skipped += 1;
            return Ok(());
        }
        if self.listing.is_some() && !self.lists(path) {
            return Ok(());
        }
        if self.glob.as_ref().is_some_and(|glob| {
            // `rsplit` always yields a last piece; the fallback is unreachable.
            !glob.is_match(path) && !glob.is_match(path.rsplit('/').next().unwrap_or(path))
        }) {
            return Ok(());
        }
        self.scanned += 1;
        if self.regex.is_none() {
            self.push(json!({"path":path}));
            return Ok(());
        }
        if meta.len() > MAX_FILE as u64 {
            self.skipped += 1;
            return Ok(());
        }
        if self.bytes + meta.len() as usize > MAX_BYTES {
            self.truncated = true;
            self.stop = true;
            return Ok(());
        }
        let mut bytes = Vec::new();
        (&mut file)
            .take(MAX_FILE as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(ioError)?;
        self.bytes += bytes.len();
        if bytes.len() > MAX_FILE || self.bytes > MAX_BYTES {
            self.skipped += 1;
            self.truncated = true;
            return Ok(());
        }
        let text = match std::str::from_utf8(&bytes) {
            Ok(text)
                if !text.chars().any(|character| {
                    character.is_control() && !['\n', '\r', '\t'].contains(&character)
                }) =>
            {
                text
            }
            _ => {
                self.skipped += 1;
                return Ok(());
            }
        };
        let lines: Vec<_> = text.lines().collect();
        let mut selected = BTreeSet::new();
        let mut matches = BTreeSet::new();
        for (index, line) in lines.iter().enumerate() {
            self.check()?;
            if self.stop {
                return Ok(());
            }
            if self.regex.as_ref().expect("Grep").is_match(line) {
                matches.insert(index);
                if self.mode == "content" {
                    selected.extend(
                        index.saturating_sub(self.context)
                            ..=(index + self.context).min(lines.len() - 1),
                    );
                } else if self.mode == FILES_WITH_MATCHES {
                    break;
                }
            }
        }
        if matches.is_empty() {
            return Ok(());
        }
        match self.mode {
            FILES_WITH_MATCHES => self.push(json!({"path":path})),
            "count" => self.push(json!({"path":path,"matches":matches.len()})),
            _ => {
                for index in selected {
                    let line = lines[index];
                    let mut end = line.len().min(8192);
                    while !line.is_char_boundary(end) {
                        end -= 1;
                    }
                    self.push(json!({"path":path,"line":index+1,"text":&line[..end],"isMatch":matches.contains(&index),"lineTruncated":end<line.len()}));
                    if end < line.len() {
                        self.truncated = true;
                    }
                    if self.stop {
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
