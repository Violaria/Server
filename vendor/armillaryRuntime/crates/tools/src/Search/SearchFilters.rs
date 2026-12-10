//! Ignore rules of the workspace, applied while search walks it.
//!
//! Rules come only from files inside the workspace, read through the same
//! descriptor-relative opens as the search: `.ignore` and `.gitignore` of every
//! directory on the walked path, `.git/info/exclude` of a repository whose `.git`
//! directory is the workspace's, and the built-in names. The deepest directory with
//! a matching pattern decides; within a directory `.ignore` comes before
//! `.gitignore`, then `info/exclude`, then the built-in names.
use super::{Workspace, ioError};
use ArmillaryCore::Result;
use ignore::Match;
use ignore::gitignore::{Gitignore, GitignoreBuilder};
use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

/// Version-control directories, never searched and never counted as ignored.
pub(super) const VERSION_CONTROL: [&str; 6] = [".git", ".svn", ".hg", ".bzr", ".jj", ".sl"];
/// Names excluded unless an ignore file re-includes them.
const BUILT_IN: [&str; 4] = ["node_modules", "target", "dist", ".venv"];
/// Ignore files of one directory, highest precedence first.
const FILES: [&str; 2] = [".ignore", ".gitignore"];
const MAX_RULE_FILE: u64 = 65_536;
const MAX_RULE_FILES: usize = 256;
const MAX_RULE_BYTES: usize = 1_048_576;

pub(super) struct Rules {
    /// Matchers of each directory on the walked path, the root first; within a
    /// directory, highest precedence first.
    levels: Vec<Vec<Gitignore>>,
    files: usize,
    pub(super) bytes: usize,
    pub(super) skipped: usize,
    /// An ignore file could not be applied, so entries it names may be listed.
    pub(super) incomplete: bool,
}

/// The path a matcher sees for a workspace-relative path: rooted at `/`, so each
/// matcher can strip the directory it belongs to.
fn rooted(relative: &str) -> PathBuf {
    if relative == "." {
        PathBuf::from("/")
    } else {
        Path::new("/").join(relative)
    }
}

fn child(directory: &str, name: &str) -> String {
    if directory == "." {
        name.to_owned()
    } else {
        format!("{directory}/{name}")
    }
}

impl Rules {
    /// Rules of the workspace root, then of each directory down to `directory`.
    pub(super) fn new(workspace: &Workspace, directory: &str) -> Result<Self> {
        let mut rules = Self {
            levels: vec![],
            files: 0,
            bytes: 0,
            skipped: 0,
            incomplete: false,
        };
        let mut root = rules.load(workspace, ".")?;
        if workspace.openRelative(".git", true).is_ok()
            && let Some(exclude) = rules.read(workspace, ".git/info/exclude", ".")?
        {
            root.push(exclude);
        }
        let mut builtIn = GitignoreBuilder::new("/");
        for name in BUILT_IN {
            builtIn
                .add_line(None, name)
                .map_err(|error| ArmillaryCore::Fault::new("search.rules", error.to_string()))?;
        }
        root.push(
            builtIn
                .build()
                .map_err(|error| ArmillaryCore::Fault::new("search.rules", error.to_string()))?,
        );
        rules.levels.push(root);
        if directory != "." {
            let mut current = String::from(".");
            for part in directory.split('/') {
                current = child(&current, part);
                rules.enter(workspace, &current)?;
            }
        }
        Ok(rules)
    }
    /// Adds the rules of `directory` before the walk descends into it.
    pub(super) fn enter(&mut self, workspace: &Workspace, directory: &str) -> Result<()> {
        let level = self.load(workspace, directory)?;
        self.levels.push(level);
        Ok(())
    }
    /// Drops the rules of the directory the walk leaves.
    pub(super) fn leave(&mut self) {
        self.levels.pop();
    }
    /// Whether the rules exclude the workspace-relative `path`.
    pub(super) fn ignores(&self, path: &str, isDirectory: bool) -> bool {
        let path = rooted(path);
        for level in self.levels.iter().rev() {
            for matcher in level {
                match matcher.matched(&path, isDirectory) {
                    Match::None => {}
                    Match::Ignore(_) => return true,
                    Match::Whitelist(_) => return false,
                }
            }
        }
        false
    }
    fn load(&mut self, workspace: &Workspace, directory: &str) -> Result<Vec<Gitignore>> {
        let mut level = Vec::new();
        for name in FILES {
            if let Some(matcher) = self.read(workspace, &child(directory, name), directory)? {
                level.push(matcher);
            }
        }
        Ok(level)
    }
    fn skip(&mut self) -> Result<Option<Gitignore>> {
        self.skipped += 1;
        self.incomplete = true;
        Ok(None)
    }
    /// Reads one ignore file whose patterns are relative to `directory`. A missing
    /// file is no rule; one that cannot be applied is skipped.
    fn read(
        &mut self,
        workspace: &Workspace,
        path: &str,
        directory: &str,
    ) -> Result<Option<Gitignore>> {
        let file = match workspace.openIfPresent(path) {
            Ok(Some(file)) => file,
            Ok(None) => return Ok(None),
            Err(_) => return self.skip(),
        };
        if self.files >= MAX_RULE_FILES {
            return self.skip();
        }
        self.files += 1;
        let meta = file.metadata().map_err(ioError)?;
        if !meta.is_file()
            || meta.nlink() != 1
            || meta.len() > MAX_RULE_FILE
            || self.bytes + meta.len() as usize > MAX_RULE_BYTES
        {
            return self.skip();
        }
        let mut bytes = Vec::new();
        file.take(MAX_RULE_FILE + 1)
            .read_to_end(&mut bytes)
            .map_err(ioError)?;
        self.bytes += bytes.len();
        if bytes.len() as u64 > MAX_RULE_FILE || self.bytes > MAX_RULE_BYTES {
            return self.skip();
        }
        let Ok(text) = std::str::from_utf8(&bytes) else {
            return self.skip();
        };
        let mut builder = GitignoreBuilder::new(rooted(directory));
        for line in text.lines() {
            if builder.add_line(None, line).is_err() {
                // Git skips a pattern it cannot parse and applies the rest.
                continue;
            }
        }
        match builder.build() {
            Ok(matcher) => Ok(Some(matcher)),
            Err(_) => self.skip(),
        }
    }
}
