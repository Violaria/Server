//! `Glob` and `Grep` in a folder.
use super::{Outcome, arguments, fault, ioFault, place};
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

const ENTRIES: usize = 100_000;
const FILE: u64 = 1_048_576;
const BYTES: u64 = 32 * 1_048_576;
const OUTPUT: usize = 131_072;
const DEPTH: usize = 32;
const TIME: Duration = Duration::from_secs(10);
const VERSION_CONTROL: [&str; 4] = [".git", ".hg", ".svn", ".jj"];

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Arguments {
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
/// What a Glob call lists.
struct Listing {
    matcher: GlobMatcher,
    /// How far below the start it reaches; without a bound it lists files only.
    levels: Option<usize>,
}
impl Listing {
    fn new(pattern: &str) -> Result<Self, globset::Error> {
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
struct Search {
    /// Where the search starts.
    start: PathBuf,
    listing: Option<Listing>,
    glob: Option<GlobMatcher>,
    regex: Option<Regex>,
    mode: String,
    hidden: bool,
    everything: bool,
    limit: usize,
    offset: usize,
    context: usize,
    started: Instant,
    results: Vec<Value>,
    output: usize,
    seen: usize,
    visited: usize,
    ignored: usize,
    scanned: usize,
    skipped: usize,
    bytes: u64,
    truncated: bool,
    stop: bool,
}

pub(super) fn search(folder: &Dir, call: &ToolCall) -> Outcome<Value> {
    let asked: Arguments = arguments(call)?;
    let files = call.name == "Glob";
    let pattern = |error: &dyn std::fmt::Display| fault("search.pattern", error.to_string());
    let listing = files
        .then(|| Listing::new(&asked.pattern))
        .transpose()
        .map_err(|error| pattern(&error))?;
    let glob = asked
        .glob
        .as_deref()
        .map(Glob::new)
        .transpose()
        .map_err(|error| pattern(&error))?
        .map(|glob| glob.compile_matcher());
    let regex = if files {
        None
    } else {
        let built = RegexBuilder::new(&asked.pattern)
            .case_insensitive(asked.caseInsensitive)
            .size_limit(1_048_576)
            .nest_limit(128)
            .build();
        Some(built.map_err(|error| pattern(&error))?)
    };
    let path: PathBuf = place(asked.path.as_deref().unwrap_or("."))?
        .components()
        .filter(|part| matches!(part, std::path::Component::Normal(_)))
        .collect();
    let mut search = Search {
        start: path.clone(),
        listing,
        glob,
        regex,
        mode: if files {
            "files".into()
        } else {
            asked.outputMode.unwrap_or_else(|| "content".into())
        },
        hidden: asked.includeHidden,
        everything: asked.includeIgnored,
        limit: asked.limit.unwrap_or(if files { 100 } else { 250 }),
        offset: asked.offset,
        context: asked.context,
        started: Instant::now(),
        results: vec![],
        output: 0,
        seen: 0,
        visited: 0,
        ignored: 0,
        scanned: 0,
        skipped: 0,
        bytes: 0,
        truncated: false,
        stop: false,
    };
    let named = if path.as_os_str().is_empty() {
        Path::new(".")
    } else {
        &path
    };
    let metadata = folder
        .metadata(named)
        .map_err(|error| fault("search.path", error.to_string()))?;
    if metadata.is_dir() {
        let rules = search.above(folder, &path)?;
        let directory = folder.open_dir(named).map_err(ioFault)?;
        search.directory(&path, &directory, rules, 0)?;
    } else if metadata.is_file() && !files {
        search.file(&path, folder.open(named).map_err(ioFault)?);
    } else {
        return Err(fault(
            "search.path",
            "Search requires a directory or a regular Grep target",
        ));
    }
    Ok(
        json!({"mode":search.mode,"results":search.results,"truncated":search.truncated,"skipped":search.skipped,"ignored":search.ignored,"scannedFiles":search.scanned,"visitedEntries":search.visited,"readBytes":search.bytes,"offset":search.offset}),
    )
}
/// A path as tools name it, on Windows too.
fn named(path: &Path) -> String {
    let parts: Vec<_> = path
        .components()
        .map(|part| part.as_os_str().to_string_lossy())
        .collect();
    parts.join("/")
}
impl Search {
    /// The ignore rules of the directories that contain `path`.
    fn above(&self, folder: &Dir, path: &Path) -> Outcome<Option<Rc<Rules>>> {
        if self.everything {
            return Ok(None);
        }
        let mut rules = None;
        let mut at = PathBuf::new();
        let mut directory = folder.try_clone().map_err(ioFault)?;
        for part in path.components() {
            rules = Some(Rules::enter(&directory, &at, rules).map_err(ioFault)?);
            at.push(part);
            directory = directory.open_dir(part).map_err(ioFault)?;
        }
        Ok(rules)
    }
    fn push(&mut self, value: Value) {
        self.seen += 1;
        if self.seen <= self.offset {
            return;
        }
        let size = value.to_string().len();
        if self.results.len() >= self.limit || self.output + size > OUTPUT {
            self.truncated = true;
            self.stop = true;
            return;
        }
        self.output += size;
        self.results.push(value);
    }
    fn late(&mut self) -> bool {
        if self.started.elapsed() > TIME {
            self.truncated = true;
            self.stop = true;
        }
        self.stop
    }
    /// Whether a Glob call lists `path`.
    fn lists(&self, path: &Path) -> bool {
        let below = path.strip_prefix(&self.start).unwrap_or(path);
        self.listing
            .as_ref()
            .is_some_and(|listing| listing.matcher.is_match(below))
    }
    fn directory(
        &mut self,
        base: &Path,
        directory: &Dir,
        above: Option<Rc<Rules>>,
        depth: usize,
    ) -> Outcome<()> {
        if depth >= DEPTH {
            self.truncated = true;
            self.skipped += 1;
            return Ok(());
        }
        let rules = if self.everything {
            None
        } else {
            Some(Rules::enter(directory, base, above).map_err(ioFault)?)
        };
        let mut names = Vec::new();
        for entry in directory.entries().map_err(ioFault)? {
            if self.late() {
                return Ok(());
            }
            self.visited += 1;
            if self.visited > ENTRIES {
                self.truncated = true;
                self.stop = true;
                break;
            }
            let Some((name, kind)) = entry.ok().and_then(|entry| {
                let name = entry.file_name().to_str()?.to_owned();
                Some((name, entry.file_type().ok()?))
            }) else {
                self.skipped += 1;
                continue;
            };
            if VERSION_CONTROL.contains(&name.as_str()) || (!self.hidden && name.starts_with('.')) {
                continue;
            }
            names.push((name, kind));
        }
        names.sort_by(|left, right| left.0.cmp(&right.0));
        for (name, kind) in names {
            if self.late() {
                break;
            }
            let path = base.join(&name);
            if rules
                .as_ref()
                .is_some_and(|rules| rules.ignores(&path, kind.is_dir()))
            {
                self.ignored += 1;
            } else if kind.is_dir() {
                if let Some(levels) = self.listing.as_ref().and_then(|listing| listing.levels) {
                    if self.lists(&path) {
                        self.push(json!({"path":format!("{}/", named(&path))}));
                    }
                    if depth >= levels {
                        continue;
                    }
                }
                match directory.open_dir(&name) {
                    Ok(child) => self.directory(&path, &child, rules.clone(), depth + 1)?,
                    Err(_) => self.skipped += 1,
                }
            } else if kind.is_file() {
                match directory.open(&name) {
                    Ok(file) => self.file(&path, file),
                    Err(_) => self.skipped += 1,
                }
            } else {
                self.skipped += 1;
            }
        }
        Ok(())
    }
    fn file(&mut self, path: &Path, file: File) {
        if self.listing.is_some() && !self.lists(path) {
            return;
        }
        if self.glob.as_ref().is_some_and(|glob| {
            !glob.is_match(path) && !path.file_name().is_some_and(|name| glob.is_match(name))
        }) {
            return;
        }
        self.scanned += 1;
        let path = named(path);
        let Some(regex) = self.regex.clone() else {
            return self.push(json!({ "path": path }));
        };
        let mut bytes = Vec::new();
        if file.take(FILE + 1).read_to_end(&mut bytes).is_err() || bytes.len() as u64 > FILE {
            self.skipped += 1;
            return;
        }
        self.bytes += bytes.len() as u64;
        if self.bytes > BYTES {
            self.truncated = true;
            self.stop = true;
            return;
        }
        let Some(text) = String::from_utf8(bytes)
            .ok()
            .filter(|text| super::checkText(text).is_ok())
        else {
            self.skipped += 1;
            return;
        };
        let lines: Vec<_> = text.lines().collect();
        let matches: BTreeSet<usize> = lines
            .iter()
            .enumerate()
            .filter(|(_, line)| regex.is_match(line))
            .map(|(index, _)| index)
            .collect();
        if matches.is_empty() {
            return;
        }
        match self.mode.as_str() {
            "filesWithMatches" => return self.push(json!({ "path": path })),
            "count" => return self.push(json!({"path":path,"matches":matches.len()})),
            _ => {}
        }
        let selected: BTreeSet<usize> = matches
            .iter()
            .flat_map(|index| {
                index.saturating_sub(self.context)..=(index + self.context).min(lines.len() - 1)
            })
            .collect();
        for index in selected {
            let line = lines[index];
            let mut end = line.len().min(8192);
            while !line.is_char_boundary(end) {
                end -= 1;
            }
            self.truncated |= end < line.len();
            self.push(json!({"path":path,"line":index+1,"text":&line[..end],"isMatch":matches.contains(&index),"lineTruncated":end<line.len()}));
            if self.stop {
                break;
            }
        }
    }
}
