//! Stable role grants and private execution identities, independent of transport.
use crate::*;

pub fn validateDefinition(definition: &AgentDefinition) -> Result<()> {
    if let Some(policy) = &definition.sourceMemory {
        if policy.contributions.is_some() {
            return Err(crate::MemoryArchiveAccess::invalid(
                "Transient contributions require a main Session submission, not an Agent role",
            ));
        }
        if policy.knowledge.is_some() {
            return Err(crate::MemoryArchiveAccess::invalid(
                "Knowledge bases are recalled for a main Session's input, not for an Agent role",
            ));
        }
        ValidateDocument("SourceMemoryPolicy", &json!(policy)).map_err(Agents::invalid)?;
        let recalls = policy
            .bindings
            .values()
            .any(|binding| binding.recall.is_some());
        if recalls != policy.context.is_some()
            || (recalls && definition.sourceMemoryPrompt.is_none())
        {
            return Err(Fault::new(
                "memory.rolePolicy",
                "Role recall requires explicit context and prompt policy",
            ));
        }
    } else if definition.sourceMemoryPrompt.is_some() {
        return Err(Fault::new(
            "memory.rolePolicy",
            "Role prompt has no source memory policy",
        ));
    }
    Ok(())
}

/// Replace every inherited memory field before installing the explicit role.
pub fn install(snapshot: &mut SessionSnapshot, resolved: &ResolvedAgentDefinition) -> Result<()> {
    let definition = &resolved.definition;
    validateDefinition(definition)?;
    snapshot.recipe.memory = None;
    snapshot.memorySpaces = None;
    snapshot.memoryContext = None;
    snapshot.prompts.remove("memory");
    snapshot.recipe.prompts.remove("memory");
    snapshot.sourceMemoryContext = None;
    snapshot.sourceMemoryExecution = None;
    snapshot.sourceMemoryContributions = None;
    snapshot.prompts.remove("sourceMemory");
    snapshot.recipe.prompts.remove("sourceMemory");
    snapshot.recipe.sourceMemory = definition.sourceMemory.clone();
    snapshot.memoryArchives = resolved.memoryArchives.clone();
    if let Some(binding) = &definition.sourceMemoryPrompt {
        snapshot
            .recipe
            .prompts
            .insert("sourceMemory".into(), binding.clone());
        match (&binding.mode, &resolved.sourceMemoryPrompt) {
            (PromptMode::None, None) => {}
            (PromptMode::Reference, Some(prompt))
                if binding.reference.as_ref() == Some(&prompt.reference)
                    && prompt.sha256 == digest(prompt.content.as_bytes()) =>
            {
                snapshot
                    .prompts
                    .insert("sourceMemory".into(), prompt.clone());
            }
            _ => {
                return Err(Fault::new(
                    "memory.rolePrompt",
                    "Role memory prompt differs from its pinned reference",
                ));
            }
        }
    } else if resolved.sourceMemoryPrompt.is_some() {
        return Err(Fault::new(
            "memory.rolePrompt",
            "Role memory prompt is unbound",
        ));
    }
    MemoryCapture::validatePolicy(snapshot, None, None)?;
    SourceContext::policy(snapshot)?;
    for archive in snapshot
        .memoryArchives
        .as_ref()
        .into_iter()
        .flat_map(|archives| archives.values())
    {
        if archive.scope.kind == MemoryScopeKind::AgentRole && archive.scope.key != definition.id {
            return Err(Fault::new(
                "memory.roleScope",
                "Stable-role archive key differs from the Agent definition ID",
            ));
        }
    }
    Ok(())
}

pub fn validateExecution(scope: &MemoryExecutionScope, run: &str) -> Result<()> {
    ValidateDocument("MemoryExecutionScope", &json!(scope)).map_err(Agents::invalid)?;
    if let MemoryExecutionScope::Agent(execution) = scope
        && execution.executionId != run
    {
        return Err(Fault::new(
            "memory.executionScope",
            "Private recall belongs to another Agent execution",
        ));
    }
    Ok(())
}

pub fn identity(session: &str, run: &str, scope: &MemoryExecutionScope) -> String {
    crate::StableJson::digest(&json!([session, run, scope]))
}

pub fn agent(snapshot: &mut SessionSnapshot, id: &str, execution: &str) {
    snapshot.sourceMemoryExecution = snapshot.recipe.sourceMemory.as_ref().map(|_| {
        MemoryExecutionScope::Agent(AgentMemoryExecution {
            kind: "agent".into(),
            agentId: id.into(),
            executionId: execution.into(),
        })
    });
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn roleScopeIsDefinitionOwnedAndUnboundChildInheritsNoParentMemory() {
        let mut snapshot: SessionSnapshot =
            serde_json::from_str(include_str!("../../../fixtures/agents/session.json")).unwrap();
        let mut role = snapshot.agentDefinitions.as_ref().unwrap()["research"].clone();
        role.definition.sourceMemory=Some(serde_json::from_value(json!({"bindings":{"role":{"archive":{"id":"a","revision":1},"policy":{"revision":1,"visibleMessages":true,"assistantText":false,"toolResults":true,"maxRecordBytes":4096}}}})).unwrap());
        let mut archive:MemoryArchiveDefinition=serde_json::from_value(json!({"id":"a","revision":1,"identity":{"authority":"host","spaceId":"role"},"scope":{"kind":"agentRole","key":"other-role"},"workspaceIds":["w"],"maxSourceBytes":4096,"maxTotalBytes":65536,"maxVersions":100})).unwrap();
        role.memoryArchives = Some(BTreeMap::from([("role".into(), archive.clone())]));
        assert_eq!(
            install(&mut snapshot, &role).unwrap_err().code,
            "memory.roleScope"
        );
        archive.scope.key = role.definition.id.clone();
        role.memoryArchives = Some(BTreeMap::from([("role".into(), archive)]));
        install(&mut snapshot, &role).unwrap();
        agent(&mut snapshot, "private", "execution");
        assert!(snapshot.sourceMemoryExecution.is_some());
        let bare = snapshot.agentDefinitions.as_ref().unwrap()["research"].clone();
        install(&mut snapshot, &bare).unwrap();
        assert!(
            snapshot.recipe.sourceMemory.is_none()
                && snapshot.memoryArchives.is_none()
                && snapshot.sourceMemoryExecution.is_none()
        );
    }
    #[test]
    fn workflowQueriesDoNotAliasMainRunOtherStepsOrPrivateExecutions() {
        let scope = |path: &str| {
            MemoryExecutionScope::Workflow(WorkflowMemoryExecution {
                kind: "workflow".into(),
                jobId: "j".into(),
                stepPath: path.into(),
            })
        };
        let first = scope("a");
        let second = scope("b");
        let queries = [
            SourceContext::scopedOperation("s", "r", "role", None),
            SourceContext::scopedOperation("s", "r", "role", Some(&first)),
            SourceContext::scopedOperation("s", "r", "role", Some(&second)),
        ];
        assert_eq!(
            queries
                .into_iter()
                .collect::<std::collections::BTreeSet<_>>()
                .len(),
            3
        );
        let agent = MemoryExecutionScope::Agent(AgentMemoryExecution {
            kind: "agent".into(),
            agentId: "a".into(),
            executionId: "e".into(),
        });
        assert_eq!(
            validateExecution(&agent, "other").unwrap_err().code,
            "memory.executionScope"
        );
    }
}
