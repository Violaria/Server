//! The folders whose instruction files a workspace supplies.
use std::path::{Path, PathBuf};

/// The folders read for a workspace's instruction files, outermost first, each
/// with the prefix that names its files relative to the workspace (`../` for the
/// parent, empty for the workspace). With `Ancestors`, the walk stops at the
/// nearest repository root, which is read, or before `Home` and the filesystem
/// root, which are not.
pub fn Folders(Root: &Path, Ancestors: bool, Home: Option<&Path>) -> Vec<(String, PathBuf)> {
    let mut Found = vec![(String::new(), Root.to_path_buf())];
    if Ancestors && !Root.join(".git").exists() {
        let mut Depth = 1;
        let mut Current = Root.parent();
        while let Some(Folder) = Current {
            if Folder.parent().is_none() || Home == Some(Folder) {
                break;
            }
            Found.push(("../".repeat(Depth), Folder.to_path_buf()));
            if Folder.join(".git").exists() {
                break;
            }
            Depth += 1;
            Current = Folder.parent();
        }
    }
    Found.reverse();
    Found
}

/// Whether `Name` names a file in a folder, without separators or dot segments.
pub fn PlainName(Name: &str) -> bool {
    !Name.is_empty() && !matches!(Name, "." | "..") && !Name.contains(['/', '\\', '\0'])
}

#[test]
fn AncestorsStopAtTheRepositoryOrBeforeHome() {
    let Dir = std::env::temp_dir().join(format!("ArmillaryProjectFiles{}", std::process::id()));
    let Home = Dir.join("home");
    let Work = Home.join("world").join("line");
    std::fs::create_dir_all(&Work).unwrap();
    let Labels = |Found: Vec<(String, PathBuf)>| {
        Found
            .into_iter()
            .map(|(Prefix, _)| Prefix)
            .collect::<Vec<_>>()
    };
    assert_eq!(Labels(Folders(&Work, true, Some(&Home))), ["../", ""]);
    assert_eq!(Labels(Folders(&Work, false, Some(&Home))), [""]);
    std::fs::create_dir(Home.join("world").join(".git")).unwrap();
    std::fs::create_dir(Home.join(".git")).unwrap();
    assert_eq!(Labels(Folders(&Work, true, None)), ["../", ""]);
    std::fs::remove_dir_all(&Dir).unwrap();
}
