//! Configuration layers are inputs to one resolution. Project files have no authority fields.
use crate::*;

#[derive(Default)]
pub struct Project {
    pub Files: Vec<SettingsFile>,
    pub Instructions: Vec<SettingsInstruction>,
    pub Skills: BTreeMap<String, SkillDefinition>,
}

pub struct Layers {
    pub Global: Option<SettingsLayer>,
    pub User: Option<SettingsLayer>,
    pub Workspace: Option<SettingsLayer>,
    pub Project: Project,
    pub Session: String,
    pub Owner: String,
    pub Place: String,
}

#[derive(Default)]
struct Bindings {
    Values: BTreeMap<String, ConfigRef>,
    Sources: BTreeMap<String, String>,
}
impl Bindings {
    fn Apply(
        &mut self,
        Level: &str,
        Drop: Option<&Vec<String>>,
        Entries: Option<&BTreeMap<String, ConfigRef>>,
    ) {
        for Name in Drop.into_iter().flatten() {
            if Name == "*" {
                self.Values.clear();
                self.Sources.clear();
            } else {
                self.Values.remove(Name);
                self.Sources.remove(Name);
            }
        }
        for (Name, Reference) in Entries.into_iter().flatten() {
            self.Values.insert(Name.clone(), Reference.clone());
            self.Sources.insert(Name.clone(), Level.into());
        }
    }
}

fn Tighten(Policy: &mut PermissionPolicy, Restrictions: &SettingsPermissions) {
    let Denied = |Name: &String| {
        Restrictions
            .DeniedTools
            .as_ref()
            .is_some_and(|Tools| Tools.contains(Name))
    };
    Policy.AllowedTools.retain(|Name| !Denied(Name));
    Policy.RequireApproval.retain(|Name| !Denied(Name));
    if let Some(Deferred) = &mut Policy.DeferredTools {
        Deferred.retain(|Name| !Denied(Name));
    }
    if let Some(Native) = &mut Policy.NativeTools {
        Native.retain(|Entry| !Denied(&Entry.Tool));
    }
    for Name in Restrictions.RequireApproval.iter().flatten() {
        if Policy.AllowedTools.contains(Name) && !Policy.RequireApproval.contains(Name) {
            Policy.RequireApproval.push(Name.clone());
        }
    }
}

pub fn Instruction(Level: &str, Id: &str, Revision: u64, Content: String) -> SettingsInstruction {
    SettingsInstruction {
        Level: Level.into(),
        Prompt: PromptSnapshot {
            Reference: Some(PromptVersionRef {
                Id: Id.into(),
                Revision,
                Language: None,
            }),
            Parts: None,
            Sha256: Digest(Content.as_bytes()),
            Content,
            Variables: BTreeMap::new(),
        },
    }
}

pub fn RecordSession(Sources: &mut SettingsSnapshot, Id: &str, Settings: &SessionSettings) {
    if let Some(Level) = Sources
        .Levels
        .iter_mut()
        .find(|Item| Item.Level == "Session")
    {
        Level.Id = Id.to_owned();
        Level.Revision = Settings.Revision;
    }
    Sources.Instructions.retain(|Part| Part.Level != "Session");
    if let Some(Text) = &Settings.Instructions {
        if Settings.InstructionsMode == "Replace" {
            Sources.Instructions.clear();
        }
        Sources
            .Instructions
            .push(Instruction("Session", Id, Settings.Revision, Text.clone()));
    }
}

/// The instruction files a workspace supplies when no level chooses them.
pub const DefaultProjectFiles: [&str; 3] = ["AGENTS.md", "ARMILLARY.md", "ARMILLARY.local.md"];

/// A level's project file setting: `None` turns them off. The default reads
/// the default names in the workspace and its ancestors, as command-line
/// agents read theirs.
pub fn ProjectSetting(Value: &Value) -> Result<Option<ProjectFileRequest>> {
    match Value {
        Value::Bool(false) => Ok(None),
        Value::Bool(true) => Ok(Some(ProjectFileRequest {
            Names: DefaultProjectFiles.map(String::from).to_vec(),
            Ancestors: Some(true),
        })),
        Other => serde_json::from_value(Other.clone())
            .map(Some)
            .map_err(|Error| Fault::New("Config.Invalid", Error.to_string())),
    }
}

impl Layers {
    /// Reapply restrictions after folder adaptation adds device-specific tools.
    pub fn Restrict(&self, Snapshot: &mut SessionSnapshot) {
        for Policy in [&self.Global, &self.Workspace]
            .into_iter()
            .flatten()
            .filter_map(|Layer| Layer.Permissions.as_ref())
        {
            Tighten(&mut Snapshot.Recipe.Permissions, Policy);
            if let Some(Denied) = &Policy.DeniedTools {
                for Agent in Snapshot
                    .AgentDefinitions
                    .iter_mut()
                    .flat_map(|Entries| Entries.values_mut())
                {
                    Agent.Definition.Tools.retain(|Name| !Denied.contains(Name));
                    if let Some(Native) = &mut Agent.Definition.NativeTools {
                        Native.retain(|Entry| !Denied.contains(&Entry.Tool));
                    }
                }
            }
        }
    }

    /// The project files the latest level that sets them asks for: Global,
    /// User, then the Workspace. `None` turns them off.
    pub fn ProjectRequest(&self) -> Result<Option<ProjectFileRequest>> {
        let mut Request = ProjectSetting(&Value::Bool(true))?;
        for Setting in [
            self.Global
                .as_ref()
                .and_then(|Layer| Layer.ProjectFiles.as_ref()),
            self.User
                .as_ref()
                .and_then(|Layer| Layer.ProjectFiles.as_ref()),
            self.Workspace
                .as_ref()
                .and_then(|Layer| Layer.ProjectFiles.as_ref()),
        ]
        .into_iter()
        .flatten()
        {
            Request = ProjectSetting(Setting)?;
        }
        Ok(Request)
    }

    pub fn Merge(
        &self,
        Recipe: &mut AgentRecipe,
        Prompts: &mut BTreeMap<String, PromptSnapshot>,
    ) -> Result<SettingsSnapshot> {
        let mut Skills = Bindings::default();
        let mut Capabilities = Bindings::default();
        let mut Levels = Vec::new();
        let mut Instructions = Vec::new();
        let Original = Prompts.get("System").cloned();
        Recipe.ProjectFiles = Some(match self.ProjectRequest()? {
            Some(Request) => json!(Request),
            None => Value::Bool(false),
        });
        for (Level, Id, Layer) in [
            ("Global", "Global", self.Global.as_ref()),
            ("User", self.Owner.as_str(), self.User.as_ref()),
            ("Recipe", Recipe.Id.as_str(), None),
            ("Workspace", self.Place.as_str(), self.Workspace.as_ref()),
            ("Session", self.Session.as_str(), None),
        ] {
            let Revision = if Level == "Recipe" {
                Recipe.Revision
            } else {
                Layer.map_or(0, |Item| Item.Revision)
            };
            Levels.push(SettingsLevel {
                Level: Level.into(),
                Id: Id.into(),
                Revision,
            });
            let (Without, AddedSkills, AddedCapabilities) = if let Some(Layer) = Layer {
                if let Some(Policy) = &Layer.Permissions {
                    Tighten(&mut Recipe.Permissions, Policy);
                }
                if let Some(Text) = &Layer.Instructions {
                    Instructions.push(Instruction(Level, Id, Revision, Text.clone()));
                }
                (
                    &Layer.Without,
                    &Layer.SkillBindings,
                    &Layer.CapabilityBindings,
                )
            } else if Level == "Recipe" {
                if let Some(Prompt) = &Original {
                    Instructions.push(SettingsInstruction {
                        Level: Level.into(),
                        Prompt: Prompt.clone(),
                    });
                }
                (
                    &Recipe.Without,
                    &Recipe.SkillBindings,
                    &Recipe.CapabilityBindings,
                )
            } else {
                continue;
            };
            Skills.Apply(
                Level,
                Without.as_ref().and_then(|W| W.Skills.as_ref()),
                AddedSkills.as_ref(),
            );
            Capabilities.Apply(
                Level,
                Without.as_ref().and_then(|W| W.CapabilityBindings.as_ref()),
                AddedCapabilities.as_ref(),
            );
        }
        for Alias in self.Project.Skills.keys() {
            Skills.Values.remove(Alias);
            Skills.Sources.insert(Alias.clone(), "Workspace".into());
        }
        if Skills.Sources.len() > 32 || Capabilities.Sources.len() > 32 {
            return Err(Fault::New(
                "Config.Invalid",
                "Too many effective skill or capability bindings",
            ));
        }
        if Recipe.SkillBindings.is_some() || !Skills.Values.is_empty() {
            Recipe.SkillBindings = Some(Skills.Values);
        }
        if Recipe.CapabilityBindings.is_some() || !Capabilities.Values.is_empty() {
            Recipe.CapabilityBindings = Some(Capabilities.Values);
        }
        Instructions.extend(self.Project.Instructions.clone());
        // Preserve byte-for-byte prompt identity when no outer instructions are present.
        if Instructions.iter().any(|Part| Part.Level != "Recipe") {
            let mut System = match Original {
                Some(Explicit) => Explicit,
                // The first layer supplies the base prompt when no original exists.
                None => Instructions[0].Prompt.clone(),
            };
            System.Content = Instructions
                .iter()
                .map(|Part| {
                    let Label =
                        if Part.Level == "Workspace" && self.Project.Instructions.contains(Part) {
                            format!(
                                "Workspace project instructions ({})",
                                Part.Prompt.Reference.as_ref().map_or("", |R| R.Id.as_str())
                            )
                        } else {
                            format!("{} instructions", Part.Level)
                        };
                    format!("## {Label}\n\n{}", Part.Prompt.Content)
                })
                .collect::<Vec<_>>()
                .join("\n\n");
            System.Sha256 = Digest(System.Content.as_bytes());
            Prompts.insert("System".into(), System);
        }
        Ok(SettingsSnapshot {
            Levels,
            Files: self.Project.Files.clone(),
            Skills: Skills.Sources,
            CapabilityBindings: Capabilities.Sources,
            Instructions,
        })
    }
}

impl Project {
    /// Accepted work uses the actual captured bytes and never reopens a project path.
    pub fn Frozen(Settings: &SettingsSnapshot, Snapshot: &SessionSnapshot) -> Result<Self> {
        let mut Project = Self {
            Files: Settings.Files.clone(),
            ..Default::default()
        };
        let Missing = || {
            Fault::New(
                "Snapshot.Mismatch",
                "Project file is missing from the frozen settings",
            )
        };
        for File in &Settings.Files {
            if File.Error.is_some() {
                continue;
            }
            if let Some(Name) = &File.Skill {
                let Skill = Snapshot
                    .SkillDefinitions
                    .as_ref()
                    .and_then(|Skills| Skills.get(Name))
                    .ok_or_else(Missing)?;
                Skills::ValidateDefinition(Skill)?;
                Project.Skills.insert(Name.clone(), Skill.clone());
            } else {
                let Part = Settings
                    .Instructions
                    .iter()
                    .rev()
                    .find(|Part| {
                        Part.Level == "Workspace"
                            && Part
                                .Prompt
                                .Reference
                                .as_ref()
                                .is_some_and(|R| R.Id == File.Path)
                    })
                    .ok_or_else(Missing)?;
                if File.Sha256.as_ref() != Some(&Digest(Part.Prompt.Content.as_bytes())) {
                    return Err(Missing());
                }
                Project.Instructions.push(Part.clone());
            }
        }
        Ok(Project)
    }
}

#[test]
fn DropsPrecedeBindingsAndRestrictionsOnlyNarrowTheRecipe() {
    let mut Recipe: AgentRecipe = serde_json::from_value(json!({"Id":"r","Revision":1,"ModelRoute":{"Id":"b"},"Prompts":{"System":{"Mode":"None"}},"Permissions":{"AllowedTools":["Exec","Read"],"RequireApproval":["Exec"]},"Budget":{"MaxTurns":4,"MaxOutputTokens":2048,"TimeoutSeconds":30},"Without":{"Skills":["*"],"CapabilityBindings":["lost"]},"SkillBindings":{"review":{"Id":"Default"}},"CapabilityBindings":{"draw":{"Id":"Gemini"}}})).unwrap();
    let Layer = |Body| Some(serde_json::from_value(Body).unwrap());
    let Layers = Layers {
        Owner: "me".into(),
        Place: "Project".into(),
        Session: "s".into(),
        Project: Project::default(),
        Global: Layer(
            json!({"Id":"Global","Revision":2,"SkillBindings":{"old":{"Id":"Old"}},"CapabilityBindings":{"draw":{"Id":"GPT"},"speak":{"Id":"Voice"},"lost":{"Id":"Gone"}},"Permissions":{"RequireApproval":["Read","Other"]}}),
        ),
        User: Layer(
            json!({"Id":"me","Revision":3,"SkillBindings":{"personal":{"Id":"Mine"}},"CapabilityBindings":{"news":{"Id":"News"}}}),
        ),
        Workspace: Layer(
            json!({"Id":"Project","Revision":1,"SkillBindings":{"review":{"Id":"Local"}},"Permissions":{"DeniedTools":["Exec"],"RequireApproval":["Read","Exec"]}}),
        ),
    };
    let Sources = Layers.Merge(&mut Recipe, &mut BTreeMap::new()).unwrap();
    assert_eq!(json!(Sources.Skills), json!({"review":"Workspace"}));
    assert_eq!(Recipe.SkillBindings.unwrap()["review"].Id, "Local");
    assert_eq!(
        json!(Sources.CapabilityBindings),
        json!({"draw":"Recipe","speak":"Global","news":"User"})
    );
    assert_eq!(Recipe.CapabilityBindings.unwrap()["draw"].Id, "Gemini");
    assert_eq!(Recipe.Permissions.AllowedTools, ["Read"]);
    assert_eq!(Recipe.Permissions.RequireApproval, ["Read"]);
}
