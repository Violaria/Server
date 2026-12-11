use super::*;
use cap_std::fs::{File, OpenOptions};
use std::io::{Read, Write};
use std::path::Component;

pub(crate) const FileLimit: usize = 128 * 1024;

pub struct Change {
    pub Path: PathBuf,
    pub Before: Option<String>,
    pub After: String,
}

pub(super) fn ProjectPath(Text: &str) -> io::Result<PathBuf> {
    let Path = Path::new(Text);
    if Text.is_empty()
        || Path
            .components()
            .any(|C| !matches!(C, Component::Normal(_) | Component::CurDir))
    {
        return Err(Invalid("Expected a relative project file path"));
    }
    #[cfg(windows)]
    for Part in Text.split(['/', '\\']) {
        let Device = Part
            .split('.')
            .next()
            .expect("split always yields the first segment")
            .trim_end()
            .to_uppercase();
        if Part.contains(':')
            || (Part != "." && Part.ends_with([' ', '.']))
            || matches!(
                Device.as_str(),
                "NUL" | "CON" | "AUX" | "PRN" | "CONIN$" | "CONOUT$"
            )
            || (Device.starts_with("COM") || Device.starts_with("LPT"))
                && Device.chars().count() == 4
        {
            return Err(Invalid("Invalid Windows project file name"));
        }
    }
    Ok(Path.to_owned())
}

pub(crate) fn ReadText(File: File) -> io::Result<String> {
    if !File.metadata()?.is_file() {
        return Err(Invalid("Expected a regular file"));
    }
    let mut Bytes = Vec::new();
    File.take(FileLimit as u64 + 1).read_to_end(&mut Bytes)?;
    if Bytes.len() > FileLimit {
        return Err(Invalid("File exceeds the text limit"));
    }
    String::from_utf8(Bytes).map_err(|_| Invalid("Expected a UTF-8 file"))
}

impl Project {
    pub(super) fn ReadFile(&mut self, Text: &str) -> io::Result<Value> {
        let Path = ProjectPath(Text)?;
        let Content = ReadText(self.Directory.open(&Path)?)?;
        self.Observed.insert(Path, Hash(Content.as_bytes()));
        Ok(json!({"Path":Text,"Content":Content}))
    }

    pub(super) fn PrepareChange(&self, Name: &str, Args: &Value) -> io::Result<Change> {
        let Path = ProjectPath(Arg(Args, "Path")?)?;
        let Before = match self.Directory.open(&Path) {
            Ok(File) => Some(ReadText(File)?),
            Err(E) if E.kind() == io::ErrorKind::NotFound => None,
            Err(E) => return Err(E),
        };
        if let Some(Old) = &Before
            && self.Observed.get(&Path) != Some(&Hash(Old.as_bytes()))
        {
            return Err(Invalid("Read the current file before changing it"));
        }
        let After = if Name == "Write" {
            Arg(Args, "Content")?.to_owned()
        } else if Name == "NotebookEdit" {
            let Original = Before
                .as_deref()
                .ok_or_else(|| Invalid("Notebook does not exist"))?;
            super::Notebook::Edit(&Path, Original, Args)?
        } else {
            let Old = Arg(Args, "OldText")?;
            let Text = Before
                .as_ref()
                .ok_or_else(|| Invalid("Edit requires an existing file"))?;
            if Old.is_empty() || Text.matches(Old).count() != 1 {
                return Err(Invalid("Edit requires exactly one match"));
            }
            Text.replacen(Old, Arg(Args, "NewText")?, 1)
        };
        if After.len() > FileLimit {
            return Err(Invalid("Change exceeds the text limit"));
        }
        Ok(Change {
            Path,
            Before,
            After,
        })
    }

    pub(super) fn WriteChange(&mut self, Change: Change) -> io::Result<Value> {
        self.ReplaceFile(&Change)?;
        Ok(json!({"Path":Change.Path,"Written":Change.After.len()}))
    }

    fn ReplaceFile(&mut self, Change: &Change) -> io::Result<()> {
        let Root = &self.Directory;
        let Name = Change
            .Path
            .file_name()
            .ok_or_else(|| Invalid("Missing file name"))?;
        let Parent = Change
            .Path
            .parent()
            .ok_or_else(|| Invalid("Missing parent"))?;
        let Parent = if Parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            Parent
        };
        if Change.Before.is_none() {
            Root.create_dir_all(Parent)?;
        }
        let Directory = Root.open_dir(Parent)?;
        let Stage = format!(".armillary-{}.tmp", uuid::Uuid::new_v4());
        let mut Options = OpenOptions::new();
        Options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use cap_std::fs::OpenOptionsExt;
            Options.mode(0o600);
        }
        let mut File = Directory.open_with(&Stage, &Options)?;
        let Result = (|| {
            File.write_all(Change.After.as_bytes())?;
            if let Some(Expected) = &Change.Before {
                let Old = Directory.open(Name)?;
                File.set_permissions(Old.metadata()?.permissions())?;
                if ReadText(Old)? != *Expected {
                    return Err(Invalid("The file changed after the preview"));
                }
                File.sync_all()?;
                drop(File);
                Directory.rename(&Stage, &Directory, Name)?;
            } else {
                File.sync_all()?;
                drop(File);
                // Linking a staged file fails if another writer created the destination.
                Directory.hard_link(&Stage, &Directory, Name)?;
            }
            Ok(())
        })();
        let Cleanup = Directory.remove_file(&Stage);
        Result?;
        if let Err(E) = Cleanup
            && E.kind() != io::ErrorKind::NotFound
        {
            return Err(E);
        }
        self.Observed
            .insert(Change.Path.clone(), Hash(Change.After.as_bytes()));
        Ok(())
    }
}
