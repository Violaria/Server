use super::*;
use globset::Glob;
use ignore::gitignore::{Gitignore, GitignoreBuilder};
use regex::Regex;
use std::{
    rc::Rc,
    time::{Duration, Instant},
};
/// The ignore rules of a directory and of those above it, the deepest first.
pub(crate) struct Rules {
    matcher: Option<Gitignore>,
    above: Option<Rc<Rules>>,
}
impl Rules {
    /// Adds the rules of the `.gitignore` in `dir`, whose project path is `base`.
    pub(crate) fn enter(dir: &Dir, base: &Path, above: Option<Rc<Rules>>) -> io::Result<Rc<Self>> {
        let text = match dir.open(".gitignore") {
            // A rule file that is not text within the limit excludes nothing.
            Ok(file) => files::readText(file).ok(),
            Err(_) => None,
        };
        let matcher = match text {
            Some(text) => {
                let mut builder = GitignoreBuilder::new(base);
                // Git skips a pattern it cannot parse and applies the rest.
                for line in text.lines() {
                    builder.add_line(None, line).ok();
                }
                Some(builder.build().map_err(io::Error::other)?)
            }
            None => None,
        };
        Ok(Rc::new(Self { matcher, above }))
    }
    pub(crate) fn ignores(&self, path: &Path, isDirectory: bool) -> bool {
        let mut level = Some(self);
        while let Some(rules) = level {
            if let Some(matcher) = &rules.matcher {
                let found = matcher.matched(path, isDirectory);
                if !found.is_none() {
                    return found.is_ignore();
                }
            }
            level = rules.above.as_deref();
        }
        false
    }
}

impl Project {
    /// Whether the project's ignore rules leave out this directory or one above it.
    pub(super) fn ignored(&self, path: &Path) -> bool {
        let Ok(mut dir) = self.directory.try_clone() else {
            return true;
        };
        let mut place = PathBuf::new();
        let mut rules = None;
        for part in path.components() {
            let Ok(entered) = Rules::enter(&dir, &place, rules.take()) else {
                return true;
            };
            place.push(part);
            if entered.ignores(&place, true) {
                return true;
            }
            rules = Some(entered);
            match dir.open_dir(part) {
                Ok(child) => dir = child,
                Err(_) => return true,
            }
        }
        false
    }
    pub(super) fn search(&self, name: &str, pattern: &str) -> io::Result<Value> {
        if pattern.is_empty() || pattern.len() > 1024 {
            return Err(invalid("Invalid pattern length"));
        }
        let glob = (name == "Glob")
            .then(|| Glob::new(pattern).map(|g| g.compile_matcher()))
            .transpose()
            .map_err(io::Error::other)?;
        let regex = (name == "Grep")
            .then(|| Regex::new(pattern))
            .transpose()
            .map_err(io::Error::other)?;
        let mut pending = Vec::new();
        for (name, (_, added)) in &self.added {
            let rules = Rules::enter(added, Path::new(name), None)?;
            pending.push((PathBuf::from(name), added.try_clone()?, rules));
        }
        let rules = Rules::enter(&self.directory, Path::new(""), None)?;
        pending.push((PathBuf::new(), self.directory.try_clone()?, rules));
        let mut matches = Vec::new();
        let mut scanned = 0;
        let mut bytes = 0;
        let start = Instant::now();
        while let Some((base, dir, rules)) = pending.pop() {
            for entry in dir.entries()? {
                scanned += 1;
                if scanned > 10000
                    || bytes > 16 * 1024 * 1024
                    || matches.len() >= 100
                    || start.elapsed() > Duration::from_secs(5)
                {
                    return Ok(json!({"matches":matches,"truncated":true}));
                }
                let entry = entry?;
                let file = entry.file_name();
                let path = base.join(&file);
                let ty = entry.file_type()?;
                if file == ".git" || rules.ignores(&path, ty.is_dir()) {
                    continue;
                }
                if ty.is_dir() {
                    let child = dir.open_dir(file)?;
                    let rules = Rules::enter(&child, &path, Some(rules.clone()))?;
                    pending.push((path, child, rules));
                } else if ty.is_file() {
                    if let Some(glob) = &glob
                        && glob.is_match(&path)
                    {
                        matches.push(json!({"path":path}));
                    }
                    if let Some(regex) = &regex {
                        let file = dir.open(file)?;
                        let size = file.metadata()?.len();
                        if size > files::FILE_LIMIT as u64 {
                            continue;
                        }
                        bytes += size;
                        let Ok(text) = files::readText(file) else {
                            continue;
                        };
                        for (i, line) in text
                            .lines()
                            .enumerate()
                            .filter(|(_, line)| regex.is_match(line))
                        {
                            matches.push(json!({"path":path,"line":i+1,"text":line.chars().take(256).collect::<String>()}));
                            if matches.len() >= 100 {
                                return Ok(json!({"matches":matches,"truncated":true}));
                            }
                        }
                    }
                }
            }
        }
        Ok(json!({"matches":matches,"truncated":false}))
    }
}
