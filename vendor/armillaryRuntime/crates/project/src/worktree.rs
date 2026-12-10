//! Moving the conversation into a Git worktree of the project, and back.
use super::*;

/// Where the conversation works while it is in a worktree, and where it came from.
pub struct Worktree {
    home: PathBuf,
    path: PathBuf,
    branch: String,
}
impl Worktree {
    pub fn path(&self) -> &Path {
        &self.path
    }
}

/// How a worktree is left.
#[derive(Clone, Copy)]
pub struct Leave {
    pub remove: bool,
    /// Whether removal may discard work.
    pub discard: bool,
}

fn validName(name: &str) -> bool {
    let bytes = name.as_bytes();
    (1..=48).contains(&bytes.len())
        && bytes[0].is_ascii_alphanumeric()
        && !name.contains("..")
        && !name.ends_with(['.', '-'])
        && !name.ends_with(".lock")
        && bytes
            .iter()
            .all(|byte| byte.is_ascii_alphanumeric() || b"._-".contains(byte))
}

impl Project {
    pub fn worktree(&self) -> Option<&Worktree> {
        self.worktree.as_ref()
    }
    /// The directory the conversation was opened in.
    pub fn origin(&self) -> &Path {
        match &self.worktree {
            Some(worktree) => &worktree.home,
            None => &self.root,
        }
    }
    /// The worktree name a call asks for; one without a name gets a new one.
    pub(super) fn worktreeName(&self, args: &Value) -> io::Result<String> {
        if self.worktree.is_some() {
            return Err(invalid("The conversation is already in a worktree"));
        }
        let name = match args.get("name") {
            Some(name) => name
                .as_str()
                .ok_or_else(|| invalid("Expected a worktree name"))?
                .to_owned(),
            None => format!("w-{:.8}", uuid::Uuid::new_v4().simple()),
        };
        if !validName(&name) {
            return Err(invalid(
                "A worktree name has up to 48 letters, digits, dots, dashes and underscores",
            ));
        }
        Ok(name)
    }
    pub(super) fn leaving(&self, args: &Value) -> io::Result<Leave> {
        if self.worktree.is_none() {
            return Err(invalid("The conversation is in no worktree"));
        }
        let remove = match arg(args, "action")? {
            "keep" => false,
            "remove" => true,
            _ => return Err(invalid("Expected keep or remove")),
        };
        Ok(Leave {
            remove,
            discard: args.get("discardChanges") == Some(&json!(true)),
        })
    }
    /// Makes the worktree `name`, or takes the one kept under that name.
    pub(super) async fn enterWorktree(&mut self, state: &Path, name: &str) -> io::Result<Value> {
        let top = self.git(&["rev-parse", "--show-toplevel"]).await?;
        let top = PathBuf::from(top.trim_end_matches(['\r', '\n'])).canonicalize()?;
        let inside = self
            .root
            .strip_prefix(&top)
            .map_err(io::Error::other)?
            .to_owned();
        let parent = state.join("worktrees").join(format!(
            "{:.16}",
            format!("{:x}", Sha256::digest(top.as_os_str().as_encoded_bytes()))
        ));
        std::fs::create_dir_all(&parent)?;
        let path = parent.join(name);
        let branch = format!("armillary/{name}");
        if path.exists() {
            let current = Project::open(&path)?
                .git(&["rev-parse", "--abbrev-ref", "HEAD"])
                .await?;
            if current.trim() != branch {
                return Err(io::Error::other(format!(
                    "{} is on the branch {}",
                    path.display(),
                    current.trim()
                )));
            }
        } else {
            let shown = path
                .to_str()
                .ok_or_else(|| invalid("The worktree path is not UTF-8"))?;
            let reference = format!("refs/heads/{branch}");
            // A branch kept after its worktree was removed is taken up again.
            let kept = self
                .git(&["rev-parse", "--verify", "--quiet", &reference])
                .await
                .is_ok();
            if kept {
                self.git(&["worktree", "add", "--quiet", shown, &branch])
                    .await?;
            } else {
                self.git(&["worktree", "add", "--quiet", "-b", &branch, shown, "HEAD"])
                    .await?;
            }
        }
        let path = path.canonicalize()?;
        let root = path.join(&inside);
        // A subdirectory the last commit does not hold is absent from the worktree.
        let root = if root.is_dir() { root } else { path.clone() };
        let home = self.root.clone();
        self.moveTo(root)?;
        self.worktree = Some(Worktree {
            home,
            path: path.clone(),
            branch: branch.clone(),
        });
        Ok(json!({"worktree":path,"branch":branch}))
    }
    pub(super) async fn leaveWorktree(&mut self, leave: Leave) -> io::Result<Value> {
        let worktree = self
            .worktree
            .as_ref()
            .ok_or_else(|| invalid("The conversation is in no worktree"))?;
        let (home, path, branch) = (
            worktree.home.clone(),
            worktree.path.clone(),
            worktree.branch.clone(),
        );
        if leave.remove && !leave.discard {
            let files = self.git(&["status", "--porcelain"]).await?.lines().count();
            // Commits that only this branch holds.
            let own = format!("--exclude={branch}");
            let commits = self
                .git(&[
                    "rev-list",
                    "--count",
                    "HEAD",
                    "--not",
                    &own,
                    "--branches",
                    "--remotes",
                    "--tags",
                ])
                .await?;
            let commits = commits.trim();
            if files > 0 || commits != "0" {
                return Err(io::Error::other(format!(
                    "The worktree holds {files} changed files and {commits} commits; confirm with the operator, then remove it with discardChanges"
                )));
            }
        }
        self.moveTo(home)?;
        self.worktree = None;
        if leave.remove {
            let shown = path
                .to_str()
                .ok_or_else(|| invalid("The worktree path is not UTF-8"))?;
            let mut remove = vec!["worktree", "remove"];
            if leave.discard {
                remove.push("--force");
            }
            remove.push(shown);
            self.git(&remove).await?;
            self.git(&["branch", "--quiet", "-D", &branch]).await?;
        }
        Ok(json!({"directory":self.root,"worktree":path,"branch":branch,"removed":leave.remove}))
    }
    /// Files read and changed in one directory say nothing about another.
    fn moveTo(&mut self, root: PathBuf) -> io::Result<()> {
        self.directory = Dir::open_ambient_dir(&root, ambient_authority())?;
        self.root = root;
        self.observed.clear();
        self.changes.clear();
        self.reload();
        Ok(())
    }
}

pub(super) fn definitions() -> [ModelCallTool; 2] {
    [
        activity::tool(
            "EnterWorktree",
            "Move this conversation into a new Git worktree of the project, or into the one kept under that name. Use it only when the operator asks to work in a worktree.",
            json!({"name":{"type":"string"}}),
            &[],
        ),
        activity::tool(
            "ExitWorktree",
            "Leave the worktree entered with EnterWorktree and return to the project's own directory. `remove` also deletes the worktree and its branch; with unmerged work it needs discardChanges, which the operator must confirm first.",
            json!({"action":{"enum":["keep","remove"]},"discardChanges":{"type":"boolean"}}),
            &["action"],
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    fn call(name: &str, arguments: Value) -> ToolCall {
        ToolCall {
            id: "one".into(),
            name: name.into(),
            arguments,
        }
    }
    #[tokio::test]
    async fn aWorktreeIsEnteredKeptTakenAgainAndRemoved() {
        let (root, state) = (tempfile::tempdir().unwrap(), tempfile::tempdir().unwrap());
        let mut project = Project::open(root.path()).unwrap();
        for command in [
            &["init", "--quiet"][..],
            &["config", "user.email", "test@localhost"],
            &["config", "user.name", "test"],
            &["commit", "--quiet", "--allow-empty", "-m", "one"],
        ] {
            project.git(command).await.unwrap();
        }
        let home = project.root.clone();
        let enter = call("EnterWorktree", json!({"name":"try"}));
        let keep = call("ExitWorktree", json!({"action":"keep"}));
        let remove = call("ExitWorktree", json!({"action":"remove"}));
        assert!(project.prepare(&keep).is_err());
        for _ in 0..2 {
            let action = project.prepare(&enter).unwrap();
            project.apply(state.path(), action).await.unwrap();
            assert_ne!(project.root, home);
            assert_eq!(project.origin(), home);
            assert!(project.prepare(&enter).is_err());
            std::fs::write(project.root.join("new.txt"), "x").unwrap();
            let action = project.prepare(&keep).unwrap();
            project.apply(state.path(), action).await.unwrap();
            assert_eq!(project.root, home);
        }
        let action = project.prepare(&enter).unwrap();
        project.apply(state.path(), action).await.unwrap();
        let path = project.root.clone();
        let action = project.prepare(&remove).unwrap();
        assert!(project.apply(state.path(), action).await.is_err());
        assert_eq!(project.root, path);
        let discard = call(
            "ExitWorktree",
            json!({"action":"remove","discardChanges":true}),
        );
        let action = project.prepare(&discard).unwrap();
        project.apply(state.path(), action).await.unwrap();
        assert!(!path.exists());
        assert!(
            project
                .git(&["rev-parse", "--verify", "armillary/try"])
                .await
                .is_err()
        );
        assert!(
            project
                .prepare(&call("EnterWorktree", json!({"name":"../x"})))
                .is_err()
        );
    }
}
