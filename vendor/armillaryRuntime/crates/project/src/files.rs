use super::*;
use cap_std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::Component;

pub(crate) const FILE_LIMIT: usize = 128 * 1024;

pub struct Change {
    pub path: PathBuf,
    pub before: Option<String>,
    pub after: String,
}

pub(super) fn projectPath(text: &str) -> io::Result<PathBuf> {
    let path = Path::new(text);
    if text.is_empty()
        || path
            .components()
            .any(|c| !matches!(c, Component::Normal(_) | Component::CurDir))
    {
        return Err(invalid("Expected a relative project file path"));
    }
    #[cfg(windows)]
    for part in text.split(['/', '\\']) {
        let device = part
            .split('.')
            .next()
            .expect("split always yields the first segment")
            .trim_end()
            .to_uppercase();
        if part.contains(':')
            || (part != "." && part.ends_with([' ', '.']))
            || matches!(
                device.as_str(),
                "NUL" | "CON" | "AUX" | "PRN" | "CONIN$" | "CONOUT$"
            )
            || (device.starts_with("COM") || device.starts_with("LPT"))
                && device.chars().count() == 4
        {
            return Err(invalid("Invalid Windows project file name"));
        }
    }
    Ok(path.to_owned())
}

pub(crate) fn readText(file: File) -> io::Result<String> {
    if !file.metadata()?.is_file() {
        return Err(invalid("Expected a regular file"));
    }
    let mut bytes = Vec::new();
    file.take(FILE_LIMIT as u64 + 1).read_to_end(&mut bytes)?;
    if bytes.len() > FILE_LIMIT {
        return Err(invalid("File exceeds the text limit"));
    }
    String::from_utf8(bytes).map_err(|_| invalid("Expected a UTF-8 file"))
}

impl Project {
    pub(super) fn readFile(&mut self, text: &str) -> io::Result<Value> {
        let path = projectPath(text)?;
        let (directory, inside) = self.place(&path);
        let content = readText(directory.open(&inside)?)?;
        self.touch(&path);
        self.observed.insert(path, hash(content.as_bytes()));
        Ok(json!({"path":text,"content":content}))
    }

    pub(super) fn prepareChange(&self, name: &str, args: &Value) -> io::Result<Change> {
        let path = projectPath(arg(args, "path")?)?;
        let (directory, inside) = self.place(&path);
        let before = match directory.open(&inside) {
            Ok(file) => Some(readText(file)?),
            Err(e) if e.kind() == io::ErrorKind::NotFound => None,
            Err(e) => return Err(e),
        };
        if let Some(old) = &before
            && self.observed.get(&path) != Some(&hash(old.as_bytes()))
        {
            return Err(invalid("Read the current file before changing it"));
        }
        let after = if name == "Write" {
            arg(args, "content")?.to_owned()
        } else if name == "NotebookEdit" {
            let original = before
                .as_deref()
                .ok_or_else(|| invalid("Notebook does not exist"))?;
            super::notebook::edit(&path, original, args)?
        } else {
            let old = arg(args, "oldText")?;
            let text = before
                .as_ref()
                .ok_or_else(|| invalid("Edit requires an existing file"))?;
            if old.is_empty() || text.matches(old).count() != 1 {
                return Err(invalid("Edit requires exactly one match"));
            }
            text.replacen(old, arg(args, "newText")?, 1)
        };
        if after.len() > FILE_LIMIT {
            return Err(invalid("Change exceeds the text limit"));
        }
        Ok(Change {
            path,
            before,
            after,
        })
    }

    pub(super) fn writeChange(&mut self, change: Change) -> io::Result<Value> {
        self.replaceFile(&change)?;
        let written = json!({"path":change.path,"written":change.after.len()});
        self.recordChange(change.path, change.before, change.after);
        Ok(written)
    }

    pub(super) fn replaceFile(&mut self, change: &Change) -> io::Result<()> {
        let (root, inside) = self.place(&change.path);
        let name = inside
            .file_name()
            .ok_or_else(|| invalid("Missing file name"))?;
        let parent = inside.parent().ok_or_else(|| invalid("Missing parent"))?;
        let parent = if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        };
        if change.before.is_none() {
            root.create_dir_all(parent)?;
        }
        let directory = root.open_dir(parent)?;
        let stage = format!(".armillary-{}.tmp", uuid::Uuid::new_v4());
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use cap_std::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = directory.open_with(&stage, &options)?;
        let result = (|| {
            file.write_all(change.after.as_bytes())?;
            if let Some(expected) = &change.before {
                let old = directory.open(name)?;
                file.set_permissions(old.metadata()?.permissions())?;
                if readText(old)? != *expected {
                    return Err(invalid("The file changed after the preview"));
                }
                file.sync_all()?;
                drop(file);
                directory.rename(&stage, &directory, name)?;
            } else {
                file.sync_all()?;
                drop(file);
                // Linking a staged file fails if another writer created the destination.
                directory.hard_link(&stage, &directory, name)?;
            }
            Ok(())
        })();
        let cleanup = directory.remove_file(&stage);
        result?;
        if let Err(e) = cleanup
            && e.kind() != io::ErrorKind::NotFound
        {
            return Err(e);
        }
        self.touch(&change.path);
        self.observed
            .insert(change.path.clone(), hash(change.after.as_bytes()));
        Ok(())
    }
}
