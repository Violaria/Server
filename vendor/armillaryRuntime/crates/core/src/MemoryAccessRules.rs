//! Stable role grants and private execution identities, independent of transport.
use crate::*;

pub fn ValidateDefinition(Definition: &AgentDefinition) -> Result<()> {
    if let Some(Policy) = &Definition.SourceMemory {
        if Policy.Contributions.is_some() {
            return Err(crate::MemoryArchiveAccess::Invalid(
                "Transient contributions require a main Session submission, not an Agent role",
            ));
        }
        if Policy.Knowledge.is_some() {
            return Err(crate::MemoryArchiveAccess::Invalid(
                "Knowledge bases are recalled for a main Session's input, not for an Agent role",
            ));
        }
        ValidateDocument("SourceMemoryPolicy", &json!(Policy)).map_err(Agents::Invalid)?;
        let Recalls = Policy
            .Bindings
            .values()
            .any(|Binding| Binding.Recall.is_some());
        if Recalls != Policy.Context.is_some()
            || (Recalls && Definition.SourceMemoryPrompt.is_none())
        {
            return Err(Fault::New(
                "Memory.RolePolicy",
                "Role recall requires explicit context and prompt policy",
            ));
        }
    } else if Definition.SourceMemoryPrompt.is_some() {
        return Err(Fault::New(
            "Memory.RolePolicy",
            "Role prompt has no source memory policy",
        ));
    }
    Ok(())
}

/// Replace every inherited memory field before installing the explicit role.
pub fn Install(Snapshot: &mut SessionSnapshot, Resolved: &ResolvedAgentDefinition) -> Result<()> {
    let Definition = &Resolved.Definition;
    ValidateDefinition(Definition)?;
    Snapshot.Recipe.Memory = None;
    Snapshot.MemorySpaces = None;
    Snapshot.MemoryContext = None;
    Snapshot.Prompts.remove("Memory");
    Snapshot.Recipe.Prompts.remove("Memory");
    Snapshot.SourceMemoryContext = None;
    Snapshot.SourceMemoryExecution = None;
    Snapshot.SourceMemoryContributions = None;
    Snapshot.Prompts.remove("SourceMemory");
    Snapshot.Recipe.Prompts.remove("SourceMemory");
    Snapshot.Recipe.SourceMemory = Definition.SourceMemory.clone();
    Snapshot.MemoryArchives = Resolved.MemoryArchives.clone();
    if let Some(Binding) = &Definition.SourceMemoryPrompt {
        Snapshot
            .Recipe
            .Prompts
            .insert("SourceMemory".into(), Binding.clone());
        match (&Binding.Mode, &Resolved.SourceMemoryPrompt) {
            (PromptMode::None, None) => {}
            (PromptMode::Reference, Some(Prompt))
                if Binding.Reference.as_ref().is_some_and(|Reference| {
                    crate::Prompts::Names(Reference, &Prompt.Reference)
                }) && Prompt.Sha256 == Digest(Prompt.Content.as_bytes()) =>
            {
                Snapshot
                    .Prompts
                    .insert("SourceMemory".into(), Prompt.clone());
            }
            _ => {
                return Err(Fault::New(
                    "Memory.RolePrompt",
                    "Role memory prompt differs from its pinned reference",
                ));
            }
        }
    } else if Resolved.SourceMemoryPrompt.is_some() {
        return Err(Fault::New(
            "Memory.RolePrompt",
            "Role memory prompt is unbound",
        ));
    }
    MemoryCapture::ValidatePolicy(Snapshot, None, None)?;
    SourceContext::Policy(Snapshot)?;
    for Archive in Snapshot
        .MemoryArchives
        .as_ref()
        .into_iter()
        .flat_map(|Archives| Archives.values())
    {
        if Archive.Scope.Kind == MemoryScopeKind::AgentRole && Archive.Scope.Key != Definition.Id {
            return Err(Fault::New(
                "Memory.RoleScope",
                "Stable-role archive key differs from the Agent definition ID",
            ));
        }
    }
    Ok(())
}

pub fn ValidateExecution(Scope: &MemoryExecutionScope, Run: &str) -> Result<()> {
    ValidateDocument("MemoryExecutionScope", &json!(Scope)).map_err(Agents::Invalid)?;
    if let MemoryExecutionScope::Agent(Execution) = Scope
        && Execution.ExecutionId != Run
    {
        return Err(Fault::New(
            "Memory.ExecutionScope",
            "Private recall belongs to another Agent execution",
        ));
    }
    Ok(())
}

pub fn Identity(Session: &str, Run: &str, Scope: &MemoryExecutionScope) -> String {
    crate::StableJson::Digest(&json!([Session, Run, Scope]))
}

pub fn Agent(Snapshot: &mut SessionSnapshot, Id: &str, Execution: &str) {
    Snapshot.SourceMemoryExecution = Snapshot.Recipe.SourceMemory.as_ref().map(|_| {
        MemoryExecutionScope::Agent(AgentMemoryExecution {
            Kind: "Agent".into(),
            AgentId: Id.into(),
            ExecutionId: Execution.into(),
        })
    });
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn RoleScopeIsDefinitionOwnedAndUnboundChildInheritsNoParentMemory() {
        let mut Snapshot: SessionSnapshot =
            serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
        let mut Role = Snapshot.AgentDefinitions.as_ref().unwrap()["research"].clone();
        Role.Definition.SourceMemory=Some(serde_json::from_value(json!({"Bindings":{"role":{"Archive":{"Id":"a","Revision":1},"Policy":{"Revision":1,"VisibleMessages":true,"AssistantText":false,"ToolResults":true,"MaxRecordBytes":4096}}}})).unwrap());
        let mut Archive:MemoryArchiveDefinition=serde_json::from_value(json!({"Id":"a","Revision":1,"Identity":{"Authority":"host","SpaceId":"role"},"Scope":{"Kind":"AgentRole","Key":"other-role"},"WorkspaceIds":["w"],"MaxSourceBytes":4096,"MaxTotalBytes":65536,"MaxVersions":100})).unwrap();
        Role.MemoryArchives = Some(BTreeMap::from([("role".into(), Archive.clone())]));
        assert_eq!(
            Install(&mut Snapshot, &Role).unwrap_err().Code,
            "Memory.RoleScope"
        );
        Archive.Scope.Key = Role.Definition.Id.clone();
        Role.MemoryArchives = Some(BTreeMap::from([("role".into(), Archive)]));
        Install(&mut Snapshot, &Role).unwrap();
        Agent(&mut Snapshot, "private", "execution");
        assert!(Snapshot.SourceMemoryExecution.is_some());
        let Bare = Snapshot.AgentDefinitions.as_ref().unwrap()["research"].clone();
        Install(&mut Snapshot, &Bare).unwrap();
        assert!(
            Snapshot.Recipe.SourceMemory.is_none()
                && Snapshot.MemoryArchives.is_none()
                && Snapshot.SourceMemoryExecution.is_none()
        );
    }
    #[test]
    fn WorkflowQueriesDoNotAliasMainRunOtherStepsOrPrivateExecutions() {
        let Scope = |Path: &str| {
            MemoryExecutionScope::Workflow(WorkflowMemoryExecution {
                Kind: "Workflow".into(),
                JobId: "j".into(),
                StepPath: Path.into(),
            })
        };
        let First = Scope("a");
        let Second = Scope("b");
        let Queries = [
            SourceContext::ScopedOperation("s", "r", "role", None),
            SourceContext::ScopedOperation("s", "r", "role", Some(&First)),
            SourceContext::ScopedOperation("s", "r", "role", Some(&Second)),
        ];
        assert_eq!(
            Queries
                .into_iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            3
        );
        let Agent = MemoryExecutionScope::Agent(AgentMemoryExecution {
            Kind: "Agent".into(),
            AgentId: "a".into(),
            ExecutionId: "e".into(),
        });
        assert_eq!(
            ValidateExecution(&Agent, "other").unwrap_err().Code,
            "Memory.ExecutionScope"
        );
    }
}
