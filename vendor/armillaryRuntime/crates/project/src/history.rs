//! What the conversation changed, and the directories it works in.
use super::*;

/// Changes kept for review and restoration.
const KEPT: usize = 256;

/// One file change of the conversation.
pub struct Applied {
    pub turn: usize,
    pub path: PathBuf,
    pub before: Option<String>,
    pub after: String,
}

impl Project {
    /// Counts a turn; changes are recorded under it.
    pub fn beginTurn(&mut self) {
        self.turn += 1;
    }
    pub fn changes(&self) -> &[Applied] {
        &self.changes
    }
    pub(super) fn recordChange(&mut self, path: PathBuf, before: Option<String>, after: String) {
        if self.changes.len() == KEPT {
            self.changes.remove(0);
        }
        self.changes.push(Applied {
            turn: self.turn,
            path,
            before,
            after,
        });
    }
    /// The files the model has read or written.
    pub fn files(&self) -> Value {
        json!({"files":self.observed.keys().collect::<Vec<_>>()})
    }

    /// Restores every file changed since `turn` to its content before that turn.
    /// Nothing is restored when one of them was changed by something else.
    pub fn rewind(&mut self, turn: usize) -> io::Result<Value> {
        let mut first = BTreeMap::new();
        let mut last = BTreeMap::new();
        for change in self.changes.iter().filter(|change| change.turn >= turn) {
            first
                .entry(change.path.clone())
                .or_insert_with(|| change.before.clone());
            last.insert(change.path.clone(), change.after.clone());
        }
        if first.is_empty() {
            return Err(invalid("No file was changed in those turns"));
        }
        for (path, expected) in &last {
            let (directory, inside) = self.place(path);
            if files::readText(directory.open(&inside)?)? != *expected {
                return Err(io::Error::other(format!(
                    "{} was changed outside the conversation",
                    path.display()
                )));
            }
        }
        let mut restored = Vec::new();
        for (path, before) in first {
            match before {
                Some(after) => {
                    let before = last.get(&path).cloned();
                    self.replaceFile(&files::Change {
                        path: path.clone(),
                        before,
                        after,
                    })?;
                }
                None => {
                    let (directory, inside) = self.place(&path);
                    directory.remove_file(&inside)?;
                    self.observed.remove(&path);
                }
            }
            restored.push(path);
        }
        self.changes.retain(|change| change.turn < turn);
        Ok(json!({"restored":restored}))
    }

    /// Lets the file tools reach another directory, and names it for them.
    pub fn addDirectory(&mut self, path: &Path) -> io::Result<Value> {
        let path = self.root.join(path).canonicalize()?;
        if path.starts_with(&self.root)
            || self
                .added
                .values()
                .any(|(added, _)| path.starts_with(added))
        {
            return Err(invalid("The directory is already part of the project"));
        }
        let name = path
            .file_name()
            .ok_or_else(|| invalid("The root of a file system cannot be added"))?
            .to_string_lossy()
            .into_owned();
        let name = (1..)
            .map(|number| match number {
                1 => format!("@{name}"),
                number => format!("@{name}-{number}"),
            })
            .find(|name| !self.added.contains_key(name) && !self.directory.exists(name))
            .ok_or_else(|| invalid("The directory has no free name"))?;
        let directory = Dir::open_ambient_dir(&path, ambient_authority())?;
        self.added.insert(name.clone(), (path.clone(), directory));
        Ok(json!({"directory":path,"name":name}))
    }

    /// The directory a tool path lies in, and the path inside it.
    pub(super) fn place(&self, path: &Path) -> (&Dir, PathBuf) {
        let mut parts = path.components();
        let added = parts
            .next()
            .and_then(|first| first.as_os_str().to_str())
            .and_then(|name| self.added.get(name));
        match added {
            Some((_, directory)) if parts.as_path().as_os_str().is_empty() => {
                (directory, PathBuf::from("."))
            }
            Some((_, directory)) => (directory, parts.as_path().to_owned()),
            None => (&self.directory, path.to_owned()),
        }
    }
}
