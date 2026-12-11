//! Ignore rules of the workspace, applied while search walks it.
//!
//! Rules come only from files inside the workspace, read through the same
//! descriptor-relative opens as the search: `.ignore` and `.gitignore` of every
//! directory on the walked path, `.git/info/exclude` of a repository whose `.git`
//! directory is the workspace's, and the built-in names. The deepest directory with
//! a matching pattern decides; within a directory `.ignore` comes before
//! `.gitignore`, then `info/exclude`, then the built-in names.
use super::{IoError, Workspace};
use ArmillaryCore::Result;
use ignore::Match;
use ignore::gitignore::{Gitignore, GitignoreBuilder};
use std::io::Read;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

/// Version-control directories, never searched and never counted as ignored.
pub(super) const VersionControl: [&str; 6] = [".git", ".svn", ".hg", ".bzr", ".jj", ".sl"];
/// Names excluded unless an ignore file re-includes them.
const BuiltInFilters: [&str; 4] = ["node_modules", "target", "dist", ".venv"];
/// Ignore files of one directory, highest precedence first.
const Files: [&str; 2] = [".ignore", ".gitignore"];
const MaxRuleFile: u64 = 65_536;
const MaxRuleFiles: usize = 256;
const MaxRuleBytes: usize = 1_048_576;

pub(super) struct Rules {
    /// Matchers of each directory on the walked path, the root first; within a
    /// directory, highest precedence first.
    Levels: Vec<Vec<Gitignore>>,
    Files: usize,
    pub(super) Bytes: usize,
    pub(super) Skipped: usize,
    /// An ignore file could not be applied, so entries it names may be listed.
    pub(super) Incomplete: bool,
}

/// The path a matcher sees for a workspace-relative path: rooted at `/`, so each
/// matcher can strip the directory it belongs to.
fn Rooted(Relative: &str) -> PathBuf {
    if Relative == "." {
        PathBuf::from("/")
    } else {
        Path::new("/").join(Relative)
    }
}

fn Child(Directory: &str, Name: &str) -> String {
    if Directory == "." {
        Name.to_owned()
    } else {
        format!("{Directory}/{Name}")
    }
}

impl Rules {
    /// Rules of the workspace root, then of each directory down to `directory`.
    pub(super) fn New(Workspace: &Workspace, Directory: &str) -> Result<Self> {
        let mut Rules = Self {
            Levels: vec![],
            Files: 0,
            Bytes: 0,
            Skipped: 0,
            Incomplete: false,
        };
        let mut Root = Rules.Load(Workspace, ".")?;
        if Workspace.OpenRelative(".git", true).is_ok()
            && let Some(Exclude) = Rules.Read(Workspace, ".git/info/exclude", ".")?
        {
            Root.push(Exclude);
        }
        let mut BuiltIn = GitignoreBuilder::new("/");
        for Name in BuiltInFilters {
            BuiltIn
                .add_line(None, Name)
                .map_err(|Error| ArmillaryCore::Fault::New("Search.Rules", Error.to_string()))?;
        }
        Root.push(
            BuiltIn
                .build()
                .map_err(|Error| ArmillaryCore::Fault::New("Search.Rules", Error.to_string()))?,
        );
        Rules.Levels.push(Root);
        if Directory != "." {
            let mut Current = String::from(".");
            for Part in Directory.split('/') {
                Current = Child(&Current, Part);
                Rules.Enter(Workspace, &Current)?;
            }
        }
        Ok(Rules)
    }
    /// Adds the rules of `directory` before the walk descends into it.
    pub(super) fn Enter(&mut self, Workspace: &Workspace, Directory: &str) -> Result<()> {
        let Level = self.Load(Workspace, Directory)?;
        self.Levels.push(Level);
        Ok(())
    }
    /// Drops the rules of the directory the walk leaves.
    pub(super) fn Leave(&mut self) {
        self.Levels.pop();
    }
    /// Whether the rules exclude the workspace-relative `path`.
    pub(super) fn Ignores(&self, Path: &str, IsDirectory: bool) -> bool {
        let Path = Rooted(Path);
        for Level in self.Levels.iter().rev() {
            for Matcher in Level {
                match Matcher.matched(&Path, IsDirectory) {
                    Match::None => {}
                    Match::Ignore(_) => return true,
                    Match::Whitelist(_) => return false,
                }
            }
        }
        false
    }
    fn Load(&mut self, Workspace: &Workspace, Directory: &str) -> Result<Vec<Gitignore>> {
        let mut Level = Vec::new();
        for Name in Files {
            if let Some(Matcher) = self.Read(Workspace, &Child(Directory, Name), Directory)? {
                Level.push(Matcher);
            }
        }
        Ok(Level)
    }
    fn Skip(&mut self) -> Result<Option<Gitignore>> {
        self.Skipped += 1;
        self.Incomplete = true;
        Ok(None)
    }
    /// Reads one ignore file whose patterns are relative to `directory`. A missing
    /// file is no rule; one that cannot be applied is skipped.
    fn Read(
        &mut self,
        Workspace: &Workspace,
        Path: &str,
        Directory: &str,
    ) -> Result<Option<Gitignore>> {
        let File = match Workspace.OpenIfPresent(Path) {
            Ok(Some(File)) => File,
            Ok(None) => return Ok(None),
            Err(_) => return self.Skip(),
        };
        if self.Files >= MaxRuleFiles {
            return self.Skip();
        }
        self.Files += 1;
        let Meta = File.metadata().map_err(IoError)?;
        if !Meta.is_file()
            || Meta.nlink() != 1
            || Meta.len() > MaxRuleFile
            || self.Bytes + Meta.len() as usize > MaxRuleBytes
        {
            return self.Skip();
        }
        let mut Bytes = Vec::new();
        File.take(MaxRuleFile + 1)
            .read_to_end(&mut Bytes)
            .map_err(IoError)?;
        self.Bytes += Bytes.len();
        if Bytes.len() as u64 > MaxRuleFile || self.Bytes > MaxRuleBytes {
            return self.Skip();
        }
        let Ok(Text) = std::str::from_utf8(&Bytes) else {
            return self.Skip();
        };
        let mut Builder = GitignoreBuilder::new(Rooted(Directory));
        for Line in Text.lines() {
            if Builder.add_line(None, Line).is_err() {
                // Git skips a pattern it cannot parse and applies the rest.
                continue;
            }
        }
        match Builder.build() {
            Ok(Matcher) => Ok(Some(Matcher)),
            Err(_) => self.Skip(),
        }
    }
}
