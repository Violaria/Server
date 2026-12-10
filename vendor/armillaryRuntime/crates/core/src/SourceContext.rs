//! Source-backed request projection; committed conversation bytes remain intact.
use crate::*;

/// The capability a knowledge base serves.
pub const RETRIEVAL: &str = "text.retrieve";

pub fn enabled(snapshot: &SessionSnapshot) -> bool {
    snapshot.recipe.sourceMemory.as_ref().is_some_and(|policy| {
        policy.contributions.is_some()
            || policy.knowledge.is_some()
            || policy
                .bindings
                .values()
                .any(|binding| binding.recall.is_some())
    })
}
pub fn policy(snapshot: &SessionSnapshot) -> Result<Option<&SourceMemoryContextPolicy>> {
    let enabled = enabled(snapshot);
    let configured = snapshot
        .recipe
        .sourceMemory
        .as_ref()
        .and_then(|policy| policy.context.as_ref());
    if enabled != configured.is_some()
        || (!enabled
            && (snapshot.sourceMemoryContext.is_some()
                || snapshot.sourceMemoryContributions.is_some()))
    {
        return Err(Fault::new(
            "memory.contextPolicy",
            "Recall and its explicit context policy must be configured together",
        ));
    }
    if !enabled {
        return Ok(None);
    }
    if !snapshot.recipe.prompts.contains_key("sourceMemory") {
        return Err(Fault::new(
            "memory.contextPrompt",
            "Recipe must explicitly bind or omit the sourceMemory prompt",
        ));
    }
    let policy = configured.expect("enabled policy");
    ValidateDocument("SourceMemoryContextPolicy", &json!(policy)).map_err(memoryQueryInvalid)?;
    let sourcePolicy = snapshot.recipe.sourceMemory.as_ref().expect("enabled");
    if let Some(contributions) = &sourcePolicy.contributions {
        ValidateDocument("SourceMemoryContributionPolicy", &json!(contributions))
            .map_err(memoryQueryInvalid)?;
        if contributions.maxBytes > policy.maxBytes || snapshot.sourceMemoryExecution.is_some() {
            return Err(memoryQueryInvalid(
                "Contribution policy exceeds context budget or uses a private execution",
            ));
        }
    } else if snapshot.sourceMemoryContributions.is_some() {
        return Err(memoryQueryInvalid("Unbound contribution references"));
    }
    if let Some(knowledge) = &sourcePolicy.knowledge {
        ValidateDocument("KnowledgeRecallPolicy", &json!(knowledge)).map_err(memoryQueryInvalid)?;
        let bound = |base: &String| {
            snapshot
                .capabilityBindings
                .as_ref()
                .is_some_and(|bindings| {
                    bindings
                        .get(base)
                        .is_some_and(|resolved| resolved.capability.id == RETRIEVAL)
                })
        };
        if knowledge.maxBytes > policy.maxBytes || !knowledge.bases.iter().all(bound) {
            return Err(Fault::new(
                "memory.contextPolicy",
                "Knowledge recall names a base the Recipe does not bind or exceeds the context budget",
            ));
        }
    }
    for binding in snapshot
        .recipe
        .sourceMemory
        .as_ref()
        .expect("enabled")
        .bindings
        .values()
    {
        if let Some(recall) = &binding.recall {
            MemoryQuery::validateRequest(&MemoryRecallRequest {
                operationId: "validation".into(),
                query: "validation".into(),
                plan: recall.plan.clone(),
                filter: None,
                excludeDigests: None,
            })?;
        }
    }
    Ok(Some(policy))
}
/// Evidence a ready recall withheld for the byte budget; an unavailable
/// recall states no count because it selected nothing.
pub fn withheld(recall: &SourceMemoryRecall) -> u64 {
    recall.withheld.unwrap_or(0)
}
/// A source context that freezes no contributions carries the empty list.
fn contributed<T>(contributions: &Option<Vec<T>>) -> &[T] {
    contributions.as_deref().unwrap_or_default()
}
fn memoryQueryInvalid(error: impl std::fmt::Display) -> Fault {
    Fault::new("memory.contextInvalid", error.to_string())
}
pub fn query(messages: &[Message]) -> Result<(String, String, bool)> {
    for message in messages
        .iter()
        .rev()
        .filter(|message| message.role == "user" && !message.id.starts_with("compaction:"))
    {
        let text = message
            .blocks
            .iter()
            .filter(|block| block.kind == "text")
            .filter_map(|block| block.text.as_deref())
            .collect::<Vec<_>>()
            .join("\n");
        if !text.trim().is_empty() {
            let mut end = text.len().min(8192);
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            return Ok((message.id.clone(), text[..end].to_owned(), end < text.len()));
        }
    }
    Err(Fault::new(
        "memory.contextQuery",
        "No visible user input is available for recall",
    ))
}
/// Digests of the originals that the conversation up to `messageId` already
/// shows, as capture would archive them: the newest ones up to the request's bound.
pub fn visible(messages: &[Message], messageId: &str) -> Vec<String> {
    let end = messages
        .iter()
        .position(|message| message.id == messageId)
        .map_or(messages.len(), |index| index + 1);
    let mut calls = std::collections::BTreeMap::new();
    let mut digests = Vec::new();
    for block in messages[..end].iter().flat_map(|message| &message.blocks) {
        if let Some(call) = &block.toolCall {
            calls.insert(&call.id, call);
        }
        if let Some(result) = &block.toolResult
            && let Some(call) = calls.get(&result.callId)
        {
            digests.push(crate::StableJson::digest(&MemoryCapture::toolGroup(
                call, result,
            )));
        }
        if block.kind == "text"
            && let Some(text) = &block.text
        {
            digests.push(digest(text.as_bytes()));
        }
    }
    let newest = digests
        .len()
        .saturating_sub(crate::Limits::MEMORY_EXCLUSIONS);
    digests.split_off(newest)
}
pub fn operation(session: &str, run: &str, alias: &str) -> String {
    format!(
        "context:{}",
        crate::StableJson::digest(&json!([session, run, alias]))
    )
}
pub fn scopedOperation(
    session: &str,
    run: &str,
    alias: &str,
    execution: Option<&MemoryExecutionScope>,
) -> String {
    match execution {
        None => operation(session, run, alias),
        Some(scope) => format!(
            "context:{}",
            crate::StableJson::digest(&json!([session, run, alias, scope]))
        ),
    }
}
pub fn validateContext(
    context: &SourceMemoryContext,
    snapshot: &SessionSnapshot,
    session: &str,
    run: &str,
) -> Result<()> {
    ValidateDocument("SourceMemoryContext", &json!(context)).map_err(memoryQueryInvalid)?;
    if context.execution != snapshot.sourceMemoryExecution {
        return Err(memoryQueryInvalid(
            "Source recall belongs to another execution scope",
        ));
    }
    if context.contributions != snapshot.sourceMemoryContributions {
        return Err(memoryQueryInvalid(
            "Contribution references differ from accepted Run",
        ));
    }
    if let Some(execution) = &context.execution {
        crate::MemoryAccessRules::validateExecution(execution, run)?;
    }
    let bases = snapshot
        .recipe
        .sourceMemory
        .as_ref()
        .and_then(|policy| policy.knowledge.as_ref())
        .map(|knowledge| knowledge.bases.as_slice())
        .unwrap_or_default();
    if context
        .knowledge
        .iter()
        .flatten()
        .any(|recall| !bases.contains(&recall.base))
    {
        return Err(memoryQueryInvalid("Knowledge recall uses an unbound base"));
    }
    let policy = policy(snapshot)?.ok_or_else(|| memoryQueryInvalid("Unbound source context"))?;
    MemoryCapture::validatePolicy(snapshot, None, None)?;
    let bindings = &snapshot
        .recipe
        .sourceMemory
        .as_ref()
        .expect("policy")
        .bindings;
    if context.sessionId != session
        || context.runId != run
        || context.recalls.len()
            != bindings
                .values()
                .filter(|binding| binding.recall.is_some())
                .count()
        || crate::StableJson::toVec(context)
            .map_err(memoryQueryInvalid)?
            .len()
            > policy.maxBytes as usize
    {
        return Err(memoryQueryInvalid(
            "Source context ownership, scope count or byte limit differs",
        ));
    }
    let total = context
        .recalls
        .iter()
        .flat_map(|recall| &recall.selections)
        .try_fold(0_u64, |total, selection| {
            total.checked_add(
                selection
                    .citation
                    .range
                    .end
                    .saturating_sub(selection.citation.range.start),
            )
        })
        .ok_or_else(|| memoryQueryInvalid("Selection byte count overflow"))?;
    if total > policy.maxBytes {
        return Err(memoryQueryInvalid("Selection text exceeds context budget"));
    }
    let mut seen = std::collections::BTreeSet::new();
    for recall in &context.recalls {
        let binding = bindings
            .get(&recall.memory)
            .filter(|binding| binding.recall.is_some())
            .ok_or_else(|| memoryQueryInvalid("Recall uses an unbound archive alias"))?;
        if !seen.insert(&recall.memory) || binding.archive != recall.archive {
            return Err(memoryQueryInvalid(
                "Recall binding differs from frozen recipe",
            ));
        }
        if recall.state == "ready" {
            if recall.queryId.is_none() || recall.reason.is_some() {
                return Err(memoryQueryInvalid(
                    "Ready recall lacks a query or has an error",
                ));
            }
        } else if binding.recall.as_ref().expect("recall").onUnavailable != "omit"
            || recall.reason.is_none()
            || !recall.selections.is_empty()
        {
            return Err(memoryQueryInvalid(
                "Missing recall is not authorized by its failure policy",
            ));
        }
        let archive = &snapshot
            .memoryArchives
            .as_ref()
            .expect("validated archives")[&recall.memory];
        for selection in &recall.selections {
            if selection.citation.source.space != archive.identity
                || selection.citation.range.end <= selection.citation.range.start
                || selection.citation.chunkId.is_none()
            {
                return Err(memoryQueryInvalid(
                    "Selected citation is outside its archive or byte range",
                ));
            }
        }
    }
    Ok(())
}
pub fn frame(evidence: &SourceMemoryEvidence, snapshot: &SessionSnapshot) -> Result<Message> {
    ValidateDocument("SourceMemoryEvidence", &json!(evidence)).map_err(memoryQueryInvalid)?;
    let policy = policy(snapshot)?.ok_or_else(|| memoryQueryInvalid("Unbound evidence"))?;
    let frozen = snapshot
        .sourceMemoryContext
        .as_ref()
        .ok_or_else(|| memoryQueryInvalid("Evidence has no frozen selection"))?;
    validateContext(
        &evidence.context,
        snapshot,
        &frozen.sessionId,
        &frozen.runId,
    )?;
    if evidence.context.queryMessageId != frozen.queryMessageId
        || evidence.context.queryDigest != frozen.queryDigest
        || evidence.context.knowledge != frozen.knowledge
    {
        return Err(memoryQueryInvalid("Evidence changed the frozen query"));
    }
    for recall in &evidence.context.recalls {
        let original = frozen
            .recalls
            .iter()
            .find(|existing| existing.memory == recall.memory)
            .ok_or_else(|| memoryQueryInvalid("Unknown evidence binding"))?;
        if recall.queryId != original.queryId
            || recall
                .selections
                .iter()
                .any(|selection| !original.selections.contains(selection))
        {
            return Err(memoryQueryInvalid(
                "Evidence resampled the frozen selection",
            ));
        }
    }
    for item in &evidence.items {
        let recall = evidence
            .context
            .recalls
            .iter()
            .find(|recall| recall.memory == item.memory)
            .ok_or_else(|| memoryQueryInvalid("Unbound evidence item"))?;
        if !recall.selections.iter().any(|selection| {
            selection.citation == item.evidence.citation
                && selection.expansion == item.evidence.expansion
        }) || item.evidence.citation.range.end - item.evidence.citation.range.start
            != item.evidence.content.len() as u64
        {
            return Err(memoryQueryInvalid(
                "Evidence content differs from selected byte range",
            ));
        }
    }
    let references = contributed(&frozen.contributions);
    let contributions = contributed(&evidence.contributions);
    if references.len() != contributions.len() {
        return Err(memoryQueryInvalid(
            "Contribution evidence does not cover its frozen references",
        ));
    }
    let contributionPolicy = snapshot
        .recipe
        .sourceMemory
        .as_ref()
        .and_then(|policy| policy.contributions.as_ref());
    let mut bytes = 0_u64;
    let mut count = 0_u64;
    for (reference, contribution) in references.iter().zip(contributions) {
        let policy = contributionPolicy
            .ok_or_else(|| memoryQueryInvalid("Unbound contribution evidence"))?;
        if &contribution.reference != reference {
            return Err(memoryQueryInvalid(
                "Contribution replaced its accepted reference",
            ));
        }
        if contribution.state == "unavailable" {
            if reference.disconnect != "omit"
                || policy.onUnavailable != "omit"
                || !contribution.documents.is_empty()
                || contribution.reason.is_none()
            {
                return Err(memoryQueryInvalid(
                    "Unavailable contribution violates its explicit policy",
                ));
            }
            continue;
        }
        if contribution.reason.is_some() || contribution.documents.len() != reference.sources.len()
        {
            return Err(memoryQueryInvalid(
                "Ready contribution has incomplete original evidence",
            ));
        }
        for (source, document) in reference.sources.iter().zip(&contribution.documents) {
            crate::MemoryArchiveAccess::verifyDocument(document)?;
            if source != &document.version.source {
                return Err(memoryQueryInvalid(
                    "Contribution original differs from accepted source",
                ));
            }
            bytes += document.version.bytes;
            count += 1;
        }
        if bytes > policy.maxBytes || count > policy.maxSources {
            return Err(Fault::new(
                "memory.contextBudget",
                "Contributions exceed configured original byte/source budget",
            ));
        }
    }
    let text = crate::StableJson::toString(&json!({"sourceMemory":evidence}))
        .map_err(memoryQueryInvalid)?;
    if text.len() > policy.maxBytes as usize {
        return Err(Fault::new(
            "memory.contextBudget",
            "Source evidence frame exceeds configured byte budget",
        ));
    }
    let mut message = textMessage("user", &text);
    message.id = format!("sourceMemory:{}", digest(text.as_bytes()));
    Ok(message)
}
/// The one rule that projects a conversation onto its context window.
///
/// Contract: the result is, in source order, every message of each retained
/// round and nothing else. A round is a group delimited by
/// `compaction::roundStarts`; the retained rounds are the `keepRecentRounds`
/// most recent ones and every round that holds a pinned message. A retained
/// message is returned unchanged, so it still carries its own native
/// continuation and a driver replays that round exactly. A dropped round
/// contributes neither messages nor native continuation data to the request.
///
/// Invariant drivers rely on: a native continuation describes only the
/// assistant message that carries it, so a projected history is a valid
/// history whose earlier rounds are absent, and every driver writes it as
/// explicit request input.
pub fn projectWindow(
    source: &[Message],
    policy: &SourceMemoryContextPolicy,
) -> Result<Vec<Message>> {
    let starts = Compaction::roundStarts(source)?;
    let tail = starts
        .len()
        .saturating_sub(policy.keepRecentRounds as usize);
    let mut keep: std::collections::BTreeSet<usize> = (tail..starts.len()).collect();
    let mut pins = policy.pinnedMessageIds.clone();
    if policy.preserveInitialUser
        && let Some(message) = source
            .iter()
            .find(|message| message.role == "user" && !message.id.starts_with("compaction:"))
    {
        pins.push(message.id.clone());
    }
    for pin in pins {
        let index = source
            .iter()
            .position(|message| message.id == pin)
            .ok_or_else(|| {
                Fault::new(
                    "memory.contextPin",
                    "Pinned message is not present in active conversation",
                )
            })?;
        let group = starts
            .partition_point(|start| *start <= index)
            .saturating_sub(1);
        keep.insert(group);
    }
    Ok(keep
        .into_iter()
        .flat_map(|groupIndex| {
            // The last group runs to the end of the source.
            source[starts[groupIndex]..starts.get(groupIndex + 1).copied().unwrap_or(source.len())]
                .iter()
                .cloned()
        })
        .collect())
}

impl Runtime {
    pub(crate) async fn prepareSourceMemory(
        &self,
        context: &mut SessionContext,
        journal: &dyn Journal,
        deadline: tokio::time::Instant,
    ) -> Result<()> {
        let messages = journal.messages().await?;
        if let Some(saved) = journal.sourceMemoryContext().await? {
            validateContext(
                &saved,
                &context.snapshot,
                &context.sessionId,
                &context.runId,
            )?;
            context.snapshot.sourceMemoryContext = Some(saved);
        }
        let loaded = self
            .within(
                context,
                deadline,
                self.tools.loadSourceMemory(context, &messages),
            )
            .await?
            .ok_or_else(|| {
                Fault::new(
                    "memory.contextUnsupported",
                    "Host has no source context provider",
                )
            })?;
        validateContext(
            &loaded,
            &context.snapshot,
            &context.sessionId,
            &context.runId,
        )?;
        loop {
            self.within(context, deadline, context.control.safePoint(journal))
                .await?;
            match journal.freezeSourceMemory(&loaded).await {
                Err(error) if error.code == "memory.paused" => continue,
                result => {
                    let frozen = result?;
                    validateContext(
                        &frozen,
                        &context.snapshot,
                        &context.sessionId,
                        &context.runId,
                    )?;
                    context.snapshot.sourceMemoryContext = Some(frozen);
                    return Ok(());
                }
            }
        }
    }
    pub(crate) async fn requestMessages(
        &self,
        context: &SessionContext,
        journal: &dyn Journal,
        source: &[Message],
        remaining: u64,
        requireFit: bool,
    ) -> Result<Vec<Message>> {
        let Some(policy) = policy(&context.snapshot)? else {
            return Ok(Skills::modelMessages(source));
        };
        let evidence = self
            .tools
            .sourceMemoryEvidence(context)
            .await?
            .ok_or_else(|| memoryQueryInvalid("Source context provider returned no evidence"))?;
        let frame = frame(&evidence, &context.snapshot)?;
        let project = |messages: &[Message]| {
            let mut out = vec![frame.clone()];
            out.extend(Skills::modelMessages(messages));
            out
        };
        let mut selected = source.to_vec();
        let mut messages = project(&selected);
        let full = self
            .model
            .measureOwned(
                crate::Inference::ModelRequest {
                    context,
                    messages: &messages,
                    tools: &context.snapshot.toolDefinitions,
                    remainingTokens: remaining,
                },
                journal,
            )
            .await?;
        let measurement = if !full.fits && policy.historyMode == "window" {
            selected = projectWindow(source, policy)?;
            messages = project(&selected);
            self.model
                .measureOwned(
                    crate::Inference::ModelRequest {
                        context,
                        messages: &messages,
                        tools: &context.snapshot.toolDefinitions,
                        remainingTokens: remaining,
                    },
                    journal,
                )
                .await?
        } else {
            full
        };
        if requireFit {
            crate::Context::requireFit(&measurement)?;
        }
        journal.emit("extension.sourceMemory.projection",json!({"runId":context.runId,"queryIds":evidence.context.recalls.iter().filter_map(|recall|recall.queryId.clone()).collect::<Vec<_>>(),"selectedMessageIds":selected.iter().map(|message|&message.id).collect::<Vec<_>>(),"omittedMessages":source.len()-selected.len(),"withheldEvidence":evidence.withheld,"evidenceBytes":frame.blocks[0].text.as_ref().expect("frame text").len(),"measurement":measurement})).await?;
        Ok(messages)
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn windowPreservesPinnedToolGroupsAndRefusesIncompletePairs() {
        let mut source = vec![
            textMessage("user", "initial constraints"),
            textMessage("assistant", "old answer"),
            textMessage("user", "old request"),
        ];
        let call = ToolCall {
            id: "call".into(),
            name: "Read".into(),
            arguments: json!({"path":"a"}),
        };
        let mut assistant = textMessage("assistant", "");
        assistant.blocks[0].kind = "toolCall".into();
        assistant.blocks[0].text = None;
        assistant.blocks[0].toolCall = Some(call);
        source.push(assistant);
        let mut result = textMessage("tool", "");
        result.blocks[0].kind = "toolResult".into();
        result.blocks[0].text = None;
        result.blocks[0].toolResult = Some(ToolResult {
            callId: "call".into(),
            name: "Read".into(),
            content: json!("proof"),
            isError: false,
            artifacts: vec![],
            receipt: None,
            skill: None,
        });
        source.push(result);
        source.extend([
            textMessage("user", "next"),
            textMessage("assistant", "next answer"),
            textMessage("user", "current task"),
        ]);
        let policy = SourceMemoryContextPolicy {
            maxBytes: 8192,
            historyMode: "window".into(),
            keepRecentRounds: 1,
            preserveInitialUser: true,
            pinnedMessageIds: vec![source[4].id.clone()],
        };
        let selected = projectWindow(&source, &policy).unwrap();
        assert_eq!(
            selected
                .iter()
                .map(|message| &message.id)
                .collect::<Vec<_>>(),
            [0, 3, 4, 5, 6, 7].map(|index| &source[index].id)
        );
        Compaction::roundStarts(&selected).unwrap();
        assert_eq!(source.len(), 8);
        assert_eq!(
            projectWindow(&source[..4], &policy).unwrap_err().code,
            "compaction.pairing"
        );
        let mut missing = policy;
        missing.pinnedMessageIds = vec!["missing".into()];
        assert_eq!(
            projectWindow(&source, &missing).unwrap_err().code,
            "memory.contextPin"
        );
    }
    /// An assistant answer that carries an exact native continuation.
    fn nativeAnswer(text: &str) -> Message {
        let mut message = textMessage("assistant", text);
        let origin = json!({"version":"1","driver":"vLLM","instance":{"id":"i","revision":1},"binding":{"id":"b","revision":1},"model":"m","profile":"agent","format":"openai.chat","runId":text});
        let projectionSha256 = crate::Native::projectionDigest(&message);
        message.native = Some(serde_json::from_value(json!({"origin":origin,"artifact":{"id":format!("artifact-{text}"),"owner":{"kind":"session","id":"s"},"sha256":digest(text.as_bytes()),"size":"1","mediaType":crate::Native::MEDIA_TYPE,"metadata":{"kind":"nativeModelResponse","origin":origin,"projectionSha256":projectionSha256}},"projectionSha256":projectionSha256,"replay":"exact"})).unwrap());
        crate::Native::validateMessage(&crate::sessionArtifacts("s"), &message).unwrap();
        message
    }
    fn nativeHistory() -> Vec<Message> {
        vec![
            textMessage("user", "initial task"),
            nativeAnswer("first"),
            textMessage("user", "second task"),
            nativeAnswer("second"),
            textMessage("user", "third task"),
            nativeAnswer("third"),
            textMessage("user", "current task"),
        ]
    }
    fn windowPolicy(rounds: u64, initial: bool) -> SourceMemoryContextPolicy {
        serde_json::from_value(json!({"maxBytes":8192,"historyMode":"window","keepRecentRounds":rounds,"preserveInitialUser":initial,"pinnedMessageIds":[]})).unwrap()
    }
    #[test]
    fn projectWindowKeepsNativeContinuationsOfRetainedRoundsOnly() {
        let source = nativeHistory();
        let original = source.clone();
        let selected = projectWindow(&source, &windowPolicy(1, true)).unwrap();
        assert_eq!(
            selected,
            [source[0].clone(), source[5].clone(), source[6].clone()]
        );
        let natives: Vec<_> = selected
            .iter()
            .filter_map(|message| message.native.as_ref())
            .map(|native| native.artifact.id.as_str())
            .collect();
        assert_eq!(natives, ["artifact-third"]);
        for message in &selected {
            crate::Native::validateMessage(&crate::sessionArtifacts("s"), message).unwrap();
        }
        assert_eq!(source, original);
    }
    #[test]
    fn projectWindowMayStartAtAnAssistantRoundAndKeepsPinnedNativeRounds() {
        let source = nativeHistory();
        let selected = projectWindow(&source, &windowPolicy(2, false)).unwrap();
        assert_eq!(selected, source[3..]);
        assert_eq!(selected[0].role, "assistant");
        let mut pinned = windowPolicy(1, false);
        pinned.pinnedMessageIds = vec![source[2].id.clone()];
        let selected = projectWindow(&source, &pinned).unwrap();
        assert_eq!(
            selected,
            [
                source[1].clone(),
                source[2].clone(),
                source[5].clone(),
                source[6].clone()
            ]
        );
        assert_eq!(
            selected
                .iter()
                .filter(|message| message.native.is_some())
                .count(),
            2
        );
    }
    #[test]
    fn longMultilingualQueriesAreBoundedWithoutRewritingTheMessage() {
        let text = "原文参数 7315 ".repeat(1000);
        let message = textMessage("user", &text);
        let (id, query, truncated) = query(std::slice::from_ref(&message)).unwrap();
        assert_eq!(id, message.id);
        assert!(truncated);
        assert!(query.len() <= 8192);
        assert!(text.starts_with(&query));
        assert_eq!(message.blocks[0].text.as_deref(), Some(text.as_str()));
    }
}
