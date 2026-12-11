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
    Matcher: Option<Gitignore>,
    Above: Option<Rc<Rules>>,
}
impl Rules {
    /// Adds the rules of the `.gitignore` in `dir`, whose project path is `base`.
    pub(crate) fn Enter(Dir: &Dir, Base: &Path, Above: Option<Rc<Rules>>) -> io::Result<Rc<Self>> {
        let Text = match Dir.open(".gitignore") {
            // A rule file that is not text within the limit excludes nothing.
            Ok(File) => Files::ReadText(File).ok(),
            Err(_) => None,
        };
        let Matcher = match Text {
            Some(Text) => {
                let mut Builder = GitignoreBuilder::new(Base);
                // Git skips a pattern it cannot parse and applies the rest.
                for Line in Text.lines() {
                    Builder.add_line(None, Line).ok();
                }
                Some(Builder.build().map_err(io::Error::other)?)
            }
            None => None,
        };
        Ok(Rc::new(Self { Matcher, Above }))
    }
    pub(crate) fn Ignores(&self, Path: &Path, IsDirectory: bool) -> bool {
        let mut Level = Some(self);
        while let Some(Rules) = Level {
            if let Some(Matcher) = &Rules.Matcher {
                let Found = Matcher.matched(Path, IsDirectory);
                if !Found.is_none() {
                    return Found.is_ignore();
                }
            }
            Level = Rules.Above.as_deref();
        }
        false
    }
}

impl Project {
    pub(super) fn Search(&self, Name: &str, Pattern: &str) -> io::Result<Value> {
        if Pattern.is_empty() || Pattern.len() > 1024 {
            return Err(Invalid("Invalid pattern length"));
        }
        let Glob = (Name == "Glob")
            .then(|| Glob::new(Pattern).map(|G| G.compile_matcher()))
            .transpose()
            .map_err(io::Error::other)?;
        let Regex = (Name == "Grep")
            .then(|| Regex::new(Pattern))
            .transpose()
            .map_err(io::Error::other)?;
        let mut Pending = Vec::new();
        let Rules = Rules::Enter(&self.Directory, Path::new(""), None)?;
        Pending.push((PathBuf::new(), self.Directory.try_clone()?, Rules));
        let mut Matches = Vec::new();
        let mut Scanned = 0;
        let mut Bytes = 0;
        let Start = Instant::now();
        while let Some((Base, Dir, Rules)) = Pending.pop() {
            for Entry in Dir.entries()? {
                Scanned += 1;
                if Scanned > 10000
                    || Bytes > 16 * 1024 * 1024
                    || Matches.len() >= 100
                    || Start.elapsed() > Duration::from_secs(5)
                {
                    return Ok(json!({"Matches":Matches,"Truncated":true}));
                }
                let Entry = Entry?;
                let File = Entry.file_name();
                let Path = Base.join(&File);
                let Ty = Entry.file_type()?;
                if File == ".git" || Rules.Ignores(&Path, Ty.is_dir()) {
                    continue;
                }
                if Ty.is_dir() {
                    let Child = Dir.open_dir(File)?;
                    let Rules = Rules::Enter(&Child, &Path, Some(Rules.clone()))?;
                    Pending.push((Path, Child, Rules));
                } else if Ty.is_file() {
                    if let Some(Glob) = &Glob
                        && Glob.is_match(&Path)
                    {
                        Matches.push(json!({"Path":Path}));
                    }
                    if let Some(Regex) = &Regex {
                        let File = Dir.open(File)?;
                        let Size = File.metadata()?.len();
                        if Size > Files::FileLimit as u64 {
                            continue;
                        }
                        Bytes += Size;
                        let Ok(Text) = Files::ReadText(File) else {
                            continue;
                        };
                        for (I, Line) in Text
                            .lines()
                            .enumerate()
                            .filter(|(_, Line)| Regex.is_match(Line))
                        {
                            Matches.push(json!({"Path":Path,"Line":I+1,"Text":Line.chars().take(256).collect::<String>()}));
                            if Matches.len() >= 100 {
                                return Ok(json!({"Matches":Matches,"Truncated":true}));
                            }
                        }
                    }
                }
            }
        }
        Ok(json!({"Matches":Matches,"Truncated":false}))
    }
}
