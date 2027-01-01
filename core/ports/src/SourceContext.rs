//! Source-backed request projection; committed conversation bytes remain intact.
use crate::*;

/// The capability a knowledge base serves.
pub const Retrieval: &str = "Text.Retrieve";

pub fn Enabled(Snapshot: &SessionSnapshot) -> bool {
    Snapshot.Recipe.SourceMemory.as_ref().is_some_and(|Policy| {
        Policy.Contributions.is_some()
            || Policy.Knowledge.is_some()
            || Policy
                .Bindings
                .values()
                .any(|Binding| Binding.Recall.is_some())
    })
}
pub fn Policy(Snapshot: &SessionSnapshot) -> Result<Option<&SourceMemoryContextPolicy>> {
    let Enabled = Enabled(Snapshot);
    let Configured = Snapshot
        .Recipe
        .SourceMemory
        .as_ref()
        .and_then(|Policy| Policy.Context.as_ref());
    if Enabled != Configured.is_some()
        || (!Enabled
            && (Snapshot.SourceMemoryContext.is_some()
                || Snapshot.SourceMemoryContributions.is_some()))
    {
        return Err(Fault::New(
            "Memory.ContextPolicy",
            "Recall and its explicit context policy must be configured together",
        ));
    }
    if !Enabled {
        return Ok(None);
    }
    if !Snapshot.Recipe.Prompts.contains_key("SourceMemory") {
        return Err(Fault::New(
            "Memory.ContextPrompt",
            "Recipe must explicitly bind or omit the SourceMemory prompt",
        ));
    }
    let Policy = Configured.expect("enabled policy");
    ValidateDocument("SourceMemoryContextPolicy", &json!(Policy)).map_err(MemoryQueryInvalid)?;
    let SourcePolicy = Snapshot.Recipe.SourceMemory.as_ref().expect("enabled");
    if let Some(Contributions) = &SourcePolicy.Contributions {
        ValidateDocument("SourceMemoryContributionPolicy", &json!(Contributions))
            .map_err(MemoryQueryInvalid)?;
        if Contributions.MaxBytes > Policy.MaxBytes || Snapshot.SourceMemoryExecution.is_some() {
            return Err(MemoryQueryInvalid(
                "Contribution policy exceeds context budget or uses a private execution",
            ));
        }
    } else if Snapshot.SourceMemoryContributions.is_some() {
        return Err(MemoryQueryInvalid("Unbound contribution references"));
    }
    if let Some(Knowledge) = &SourcePolicy.Knowledge {
        ValidateDocument("KnowledgeRecallPolicy", &json!(Knowledge)).map_err(MemoryQueryInvalid)?;
        let Bound = |Base: &String| {
            Snapshot
                .CapabilityBindings
                .as_ref()
                .is_some_and(|Bindings| {
                    Bindings
                        .get(Base)
                        .is_some_and(|Resolved| Resolved.Capability.Id == Retrieval)
                })
        };
        if Knowledge.MaxBytes > Policy.MaxBytes || !Knowledge.Bases.iter().all(Bound) {
            return Err(Fault::New(
                "Memory.ContextPolicy",
                "Knowledge recall names a base the Recipe does not bind or exceeds the context budget",
            ));
        }
    }
    for Binding in Snapshot
        .Recipe
        .SourceMemory
        .as_ref()
        .expect("enabled")
        .Bindings
        .values()
    {
        if let Some(Recall) = &Binding.Recall {
            MemoryQuery::ValidateRequest(&MemoryRecallRequest {
                OperationId: "validation".into(),
                Query: "validation".into(),
                Plan: Recall.Plan.clone(),
                Filter: None,
                ExcludeDigests: None,
            })?;
        }
    }
    Ok(Some(Policy))
}
/// Evidence a ready recall withheld for the byte budget; an unavailable
/// recall states no count because it selected nothing.
pub fn Withheld(Recall: &SourceMemoryRecall) -> u64 {
    match Recall.Withheld {
        Some(Explicit) => Explicit,
        // An absent withheld count means nothing was withheld.
        None => 0,
    }
}
/// A source context that freezes no contributions carries the empty list.
fn Contributed<T>(Contributions: &Option<Vec<T>>) -> &[T] {
    Contributions.as_ref().map_or(&[][..], Vec::as_slice)
}
fn MemoryQueryInvalid(Error: impl std::fmt::Display) -> Fault {
    Fault::New("Memory.ContextInvalid", Error.to_string())
}
pub fn Query(Messages: &[Message]) -> Result<(String, String, bool)> {
    for Message in Messages
        .iter()
        .rev()
        .filter(|Message| Message.Role == "User" && !Message.Id.starts_with("compaction:"))
    {
        let Text = Message
            .Blocks
            .iter()
            .filter(|Block| Block.Kind == "Text")
            .filter_map(|Block| Block.Text.as_deref())
            .collect::<Vec<_>>()
            .join("\n");
        if !Text.trim().is_empty() {
            let mut End = Text.len().min(8192);
            while !Text.is_char_boundary(End) {
                End -= 1;
            }
            return Ok((Message.Id.clone(), Text[..End].to_owned(), End < Text.len()));
        }
    }
    Err(Fault::New(
        "Memory.ContextQuery",
        "No visible user input is available for recall",
    ))
}
/// Digests of the originals that the conversation up to `messageId` already
/// shows, as capture would archive them: the newest ones up to the request's bound.
pub fn Visible(Messages: &[Message], MessageId: &str) -> Vec<String> {
    let End = Messages
        .iter()
        .position(|Message| Message.Id == MessageId)
        .map_or(Messages.len(), |Index| Index + 1);
    let mut Calls = std::collections::BTreeMap::new();
    let mut Digests = Vec::new();
    for Block in Messages[..End].iter().flat_map(|Message| &Message.Blocks) {
        if let Some(Call) = &Block.ToolCall {
            Calls.insert(&Call.Id, Call);
        }
        if let Some(Result) = &Block.ToolResult
            && let Some(Call) = Calls.get(&Result.CallId)
        {
            Digests.push(crate::StableJson::Digest(&MemoryCapture::ToolGroup(
                Call, Result,
            )));
        }
        if Block.Kind == "Text"
            && let Some(Text) = &Block.Text
        {
            Digests.push(Digest(Text.as_bytes()));
        }
    }
    let Newest = Digests
        .len()
        .saturating_sub(crate::Limits::MemoryExclusions);
    Digests.split_off(Newest)
}
/// The archive revision the Session froze for the source memory alias `Alias`.
pub fn FrozenArchive(Snapshot: &SessionSnapshot, Alias: &str) -> Result<VersionRef> {
    Snapshot
        .MemoryArchives
        .as_ref()
        .and_then(|Archives| Archives.get(Alias))
        .map(|Archive| VersionRef {
            Id: Archive.Id.clone(),
            Revision: Archive.Revision,
        })
        .ok_or_else(|| MemoryQueryInvalid("Source archive alias is unresolved"))
}
pub fn Operation(Session: &str, Run: &str, Alias: &str) -> String {
    format!(
        "context:{}",
        crate::StableJson::Digest(&json!([Session, Run, Alias]))
    )
}
pub fn ScopedOperation(
    Session: &str,
    Run: &str,
    Alias: &str,
    Execution: Option<&MemoryExecutionScope>,
) -> String {
    match Execution {
        None => Operation(Session, Run, Alias),
        Some(Scope) => format!(
            "context:{}",
            crate::StableJson::Digest(&json!([Session, Run, Alias, Scope]))
        ),
    }
}
pub fn ValidateContext(
    Context: &SourceMemoryContext,
    Snapshot: &SessionSnapshot,
    Session: &str,
    Run: &str,
) -> Result<()> {
    ValidateDocument("SourceMemoryContext", &json!(Context)).map_err(MemoryQueryInvalid)?;
    if Context.Execution != Snapshot.SourceMemoryExecution {
        return Err(MemoryQueryInvalid(
            "Source recall belongs to another execution scope",
        ));
    }
    if Context.Contributions != Snapshot.SourceMemoryContributions {
        return Err(MemoryQueryInvalid(
            "Contribution references differ from accepted Run",
        ));
    }
    if let Some(Execution) = &Context.Execution {
        crate::MemoryAccessRules::ValidateExecution(Execution, Run)?;
    }
    let Bases = Snapshot
        .Recipe
        .SourceMemory
        .as_ref()
        .and_then(|Policy| Policy.Knowledge.as_ref())
        .map_or_else(Default::default, |Knowledge| Knowledge.Bases.as_slice());
    if Context
        .Knowledge
        .iter()
        .flatten()
        .any(|Recall| !Bases.contains(&Recall.Base))
    {
        return Err(MemoryQueryInvalid("Knowledge recall uses an unbound base"));
    }
    let Policy = Policy(Snapshot)?.ok_or_else(|| MemoryQueryInvalid("Unbound source context"))?;
    MemoryCapture::ValidatePolicy(Snapshot, None, None)?;
    let Bindings = &Snapshot
        .Recipe
        .SourceMemory
        .as_ref()
        .expect("policy")
        .Bindings;
    if Context.SessionId != Session
        || Context.RunId != Run
        || Context.Recalls.len()
            != Bindings
                .values()
                .filter(|Binding| Binding.Recall.is_some())
                .count()
        || crate::StableJson::ToVec(Context)
            .map_err(MemoryQueryInvalid)?
            .len()
            > Policy.MaxBytes as usize
    {
        return Err(MemoryQueryInvalid(
            "Source context ownership, scope count or byte limit differs",
        ));
    }
    let Total = Context
        .Recalls
        .iter()
        .flat_map(|Recall| &Recall.Selections)
        .try_fold(0_u64, |Total, Selection| {
            Total.checked_add(
                Selection
                    .Citation
                    .Range
                    .End
                    .saturating_sub(Selection.Citation.Range.Start),
            )
        })
        .ok_or_else(|| MemoryQueryInvalid("Selection byte count overflow"))?;
    if Total > Policy.MaxBytes {
        return Err(MemoryQueryInvalid("Selection text exceeds context budget"));
    }
    let mut Seen = std::collections::BTreeSet::new();
    for Recall in &Context.Recalls {
        let Binding = Bindings
            .get(&Recall.Memory)
            .filter(|Binding| Binding.Recall.is_some())
            .ok_or_else(|| MemoryQueryInvalid("Recall uses an unbound archive alias"))?;
        let Archive = Snapshot
            .MemoryArchives
            .as_ref()
            .and_then(|Archives| Archives.get(&Recall.Memory));
        if !Seen.insert(&Recall.Memory)
            || Binding.Archive.Id != Recall.Archive.Id
            || Archive.is_none_or(|Archive| {
                Archive.Id != Recall.Archive.Id || Archive.Revision != Recall.Archive.Revision
            })
        {
            return Err(MemoryQueryInvalid(
                "Recall binding differs from frozen recipe",
            ));
        }
        if Recall.State == "Ready" {
            if Recall.QueryId.is_none() || Recall.Reason.is_some() {
                return Err(MemoryQueryInvalid(
                    "Ready recall lacks a query or has an error",
                ));
            }
        } else if Binding.Recall.as_ref().expect("recall").OnUnavailable != "Omit"
            || Recall.Reason.is_none()
            || !Recall.Selections.is_empty()
        {
            return Err(MemoryQueryInvalid(
                "Missing recall is not authorized by its failure policy",
            ));
        }
        let Archive = &Snapshot
            .MemoryArchives
            .as_ref()
            .expect("validated archives")[&Recall.Memory];
        for Selection in &Recall.Selections {
            if Selection.Citation.Source.Space != Archive.Identity
                || Selection.Citation.Range.End <= Selection.Citation.Range.Start
                || Selection.Citation.ChunkId.is_none()
            {
                return Err(MemoryQueryInvalid(
                    "Selected citation is outside its archive or byte range",
                ));
            }
        }
    }
    Ok(())
}
pub fn Frame(Evidence: &SourceMemoryEvidence, Snapshot: &SessionSnapshot) -> Result<Message> {
    ValidateDocument("SourceMemoryEvidence", &json!(Evidence)).map_err(MemoryQueryInvalid)?;
    let Policy = Policy(Snapshot)?.ok_or_else(|| MemoryQueryInvalid("Unbound evidence"))?;
    let Frozen = Snapshot
        .SourceMemoryContext
        .as_ref()
        .ok_or_else(|| MemoryQueryInvalid("Evidence has no frozen selection"))?;
    ValidateContext(
        &Evidence.Context,
        Snapshot,
        &Frozen.SessionId,
        &Frozen.RunId,
    )?;
    if Evidence.Context.QueryMessageId != Frozen.QueryMessageId
        || Evidence.Context.QueryDigest != Frozen.QueryDigest
        || Evidence.Context.Knowledge != Frozen.Knowledge
    {
        return Err(MemoryQueryInvalid("Evidence changed the frozen query"));
    }
    for Recall in &Evidence.Context.Recalls {
        let Original = Frozen
            .Recalls
            .iter()
            .find(|Existing| Existing.Memory == Recall.Memory)
            .ok_or_else(|| MemoryQueryInvalid("Unknown evidence binding"))?;
        if Recall.QueryId != Original.QueryId
            || Recall
                .Selections
                .iter()
                .any(|Selection| !Original.Selections.contains(Selection))
        {
            return Err(MemoryQueryInvalid(
                "Evidence resampled the frozen selection",
            ));
        }
    }
    for Item in &Evidence.Items {
        let Recall = Evidence
            .Context
            .Recalls
            .iter()
            .find(|Recall| Recall.Memory == Item.Memory)
            .ok_or_else(|| MemoryQueryInvalid("Unbound evidence item"))?;
        if !Recall.Selections.iter().any(|Selection| {
            Selection.Citation == Item.Evidence.Citation
                && Selection.Expansion == Item.Evidence.Expansion
        }) || Item.Evidence.Citation.Range.End - Item.Evidence.Citation.Range.Start
            != Item.Evidence.Content.len() as u64
        {
            return Err(MemoryQueryInvalid(
                "Evidence content differs from selected byte range",
            ));
        }
    }
    let References = Contributed(&Frozen.Contributions);
    let Contributions = Contributed(&Evidence.Contributions);
    if References.len() != Contributions.len() {
        return Err(MemoryQueryInvalid(
            "Contribution evidence does not cover its frozen references",
        ));
    }
    let ContributionPolicy = Snapshot
        .Recipe
        .SourceMemory
        .as_ref()
        .and_then(|Policy| Policy.Contributions.as_ref());
    let mut Bytes = 0_u64;
    let mut Count = 0_u64;
    for (Reference, Contribution) in References.iter().zip(Contributions) {
        let Policy = ContributionPolicy
            .ok_or_else(|| MemoryQueryInvalid("Unbound contribution evidence"))?;
        if &Contribution.Reference != Reference {
            return Err(MemoryQueryInvalid(
                "Contribution replaced its accepted reference",
            ));
        }
        if Contribution.State == "Unavailable" {
            if Reference.Disconnect != "Omit"
                || Policy.OnUnavailable != "Omit"
                || !Contribution.Documents.is_empty()
                || Contribution.Reason.is_none()
            {
                return Err(MemoryQueryInvalid(
                    "Unavailable contribution violates its explicit policy",
                ));
            }
            continue;
        }
        if Contribution.Reason.is_some() || Contribution.Documents.len() != Reference.Sources.len()
        {
            return Err(MemoryQueryInvalid(
                "Ready contribution has incomplete original evidence",
            ));
        }
        for (Source, Document) in Reference.Sources.iter().zip(&Contribution.Documents) {
            crate::MemoryArchiveAccess::VerifyDocument(Document)?;
            if Source != &Document.Version.Source {
                return Err(MemoryQueryInvalid(
                    "Contribution original differs from accepted source",
                ));
            }
            Bytes += Document.Version.Bytes;
            Count += 1;
        }
        if Bytes > Policy.MaxBytes || Count > Policy.MaxSources {
            return Err(Fault::New(
                "Memory.ContextBudget",
                "Contributions exceed configured original byte/source budget",
            ));
        }
    }
    let Text = Rendered(Evidence, &Snapshot.Recipe.Id)?;
    if Text.len() > Policy.MaxBytes as usize {
        return Err(Fault::New(
            "Memory.ContextBudget",
            "Source evidence frame exceeds configured byte budget",
        ));
    }
    let mut Message = TextMessage("User", &Text);
    Message.Id = format!("sourceMemory:{}", Digest(Text.as_bytes()));
    Ok(Message)
}
/// What the model reads of `Evidence`, as the Agent of the Recipe `Reader`.
///
/// The Run, its query message and digest stay in the snapshot: the same
/// evidence renders the same text in every Run.
pub fn Rendered(Evidence: &SourceMemoryEvidence, Reader: &str) -> Result<String> {
    let mut Rendered = json!(Evidence);
    if let Some(Context) = Rendered["Context"].as_object_mut() {
        for Key in ["RunId", "QueryMessageId", "QueryDigest"] {
            Context.remove(Key);
        }
    }
    for (Index, Item) in Evidence.Items.iter().enumerate() {
        Rendered["Items"][Index]["Evidence"] = Spoken(&Item.Evidence, Reader);
    }
    if !Evidence.Items.is_empty() {
        Rendered["Speakers"] = json!(Speakers);
    }
    crate::StableJson::ToString(&json!({ "SourceMemory": Rendered })).map_err(MemoryQueryInvalid)
}
/// What `Speaker` states, for the model.
pub const Speakers: &str = "Speaker tells whose words a record holds: User is the person you work for; You is yourself in an earlier turn; Agent with a name is another Agent; Tool is the result of a tool; System is a notice of the Host; Delegated is a task one Agent gave another; External is other material.";
/// A record as the Agent of the Recipe `Reader` reads it: `Speaker` tells whose
/// words it holds.
pub fn Spoken(Evidence: &MemoryEvidenceSnippet, Reader: &str) -> serde_json::Value {
    let Speaker = match (&Evidence.Actor, &Evidence.Agent) {
        (MemorySourceActor::User, _) => "User".into(),
        (MemorySourceActor::Assistant, Some(Agent)) if Agent == Reader => "You".into(),
        (MemorySourceActor::Assistant, Some(Agent)) => format!("Agent {Agent}"),
        (MemorySourceActor::Assistant, None) => "Agent".into(),
        (MemorySourceActor::Tool, _) => "Tool".into(),
        (MemorySourceActor::System, _) => "System".into(),
        (MemorySourceActor::Derived, _) => "Delegated".into(),
        (MemorySourceActor::External, _) => String::from("External"),
    };
    let mut Record = json!(Evidence);
    if let Some(Record) = Record.as_object_mut() {
        Record.remove("Actor");
        Record.remove("Agent");
        Record.insert("Speaker".into(), json!(Speaker));
    }
    Record
}
/// `messages` with the frames of the current Run before its first message. A
/// first message the projection no longer holds was summarized, and what remains
/// belongs to the current Run.
pub fn Framed(mut Messages: Vec<Message>, Start: &RunStart, Frames: Vec<Message>) -> Vec<Message> {
    let At = match Start {
        RunStart::Conversation => 0,
        RunStart::Message(Id) => Messages
            .iter()
            .position(|Message| &Message.Id == Id)
            .unwrap_or(0),
        RunStart::End => Messages.len(),
    };
    Messages.splice(At..At, Frames);
    Messages
}
/// `messages` with each frame of an earlier Run before that Run's first
/// message. A Run whose first message the projection no longer holds keeps no frame.
pub fn Carried(Messages: Vec<Message>, Earlier: &[(String, Message)]) -> Vec<Message> {
    if Earlier.is_empty() {
        return Messages;
    }
    let mut Carried = Vec::with_capacity(Messages.len() + Earlier.len());
    for Message in Messages {
        if let Some((_, Frame)) = Earlier.iter().find(|(Start, _)| *Start == Message.Id) {
            Carried.push(Frame.clone());
        }
        Carried.push(Message);
    }
    Carried
}
/// The one rule that projects a conversation onto its context window.
///
/// Contract: the result is, in source order, every message of each retained
/// round and nothing else. A round is a group delimited by
/// `compaction::RoundStarts`; the retained rounds are the `keepRecentRounds`
/// most recent ones and every round that holds a pinned message. A retained
/// message is returned unchanged, so it still carries its own native
/// continuation and a driver replays that round exactly. A dropped round
/// contributes neither messages nor native continuation data to the request.
///
/// Invariant drivers rely on: a native continuation describes only the
/// assistant message that carries it, so a projected history is a valid
/// history whose earlier rounds are absent, and every driver writes it as
/// explicit request input.
pub fn ProjectWindow(
    Source: &[Message],
    Policy: &SourceMemoryContextPolicy,
) -> Result<Vec<Message>> {
    let Starts = Compaction::RoundStarts(Source)?;
    let Tail = Starts
        .len()
        .saturating_sub(Policy.KeepRecentRounds as usize);
    let mut Keep: std::collections::BTreeSet<usize> = (Tail..Starts.len()).collect();
    let mut Pins = Policy.PinnedMessageIds.clone();
    if Policy.PreserveInitialUser
        && let Some(Message) = Source
            .iter()
            .find(|Message| Message.Role == "User" && !Message.Id.starts_with("compaction:"))
    {
        Pins.push(Message.Id.clone());
    }
    for Pin in Pins {
        let Index = Source
            .iter()
            .position(|Message| Message.Id == Pin)
            .ok_or_else(|| {
                Fault::New(
                    "Memory.ContextPin",
                    "Pinned message is not present in active conversation",
                )
            })?;
        let Group = Starts
            .partition_point(|Start| *Start <= Index)
            .saturating_sub(1);
        Keep.insert(Group);
    }
    Ok(Keep
        .into_iter()
        .flat_map(|GroupIndex| {
            // The last group runs to the end of the source.
            Source[Starts[GroupIndex]
                ..Starts
                    .get(GroupIndex + 1)
                    .map_or(Source.len(), |Value| *Value)]
                .iter()
                .cloned()
        })
        .collect())
}

impl Runtime {
    pub async fn PrepareSourceMemory(
        &self,
        Context: &mut SessionContext,
        Journal: &dyn ContextJournal,
        Deadline: tokio::time::Instant,
    ) -> Result<()> {
        let Messages = Journal.Messages().await?;
        if let Some(Saved) = Journal.SourceMemoryContext().await? {
            ValidateContext(
                &Saved,
                &Context.Snapshot,
                &Context.SessionId,
                &Context.RunId,
            )?;
            Context.Snapshot.SourceMemoryContext = Some(Saved);
        }
        let Loaded = self
            .Within(
                Context,
                Deadline,
                self.Tools.LoadSourceMemory(Context, &Messages),
            )
            .await?
            .ok_or_else(|| {
                Fault::New(
                    "Memory.ContextUnsupported",
                    "Host has no source context provider",
                )
            })?;
        ValidateContext(
            &Loaded,
            &Context.Snapshot,
            &Context.SessionId,
            &Context.RunId,
        )?;
        loop {
            self.Within(Context, Deadline, Context.Control.SafePoint(Journal))
                .await?;
            match Journal.FreezeSourceMemory(&Loaded).await {
                Err(Error) if Error.Code == "Memory.Paused" => continue,
                Result => {
                    let Frozen = Result?;
                    ValidateContext(
                        &Frozen,
                        &Context.Snapshot,
                        &Context.SessionId,
                        &Context.RunId,
                    )?;
                    Context.Snapshot.SourceMemoryContext = Some(Frozen);
                    return Ok(());
                }
            }
        }
    }
    /// The frames of the Session's earlier Runs, each rendered from its own
    /// frozen selection under current authorization: unchanged evidence renders
    /// the same text, so the conversation before the current Run stays the same.
    /// Contributions end with their Run, and a frame that no longer renders is left out.
    async fn EarlierFrames(
        &self,
        Context: &SessionContext,
        Journal: &dyn ContextJournal,
    ) -> Result<Vec<(String, Message)>> {
        let mut Frames = vec![];
        for Run in Journal.EarlierRuns().await? {
            let mut Snapshot = Run.Snapshot;
            Snapshot.SourceMemoryContributions = None;
            if let Some(Frozen) = &mut Snapshot.SourceMemoryContext {
                Frozen.Contributions = None;
            }
            let Earlier = SessionContext {
                RunId: Run.RunId,
                Snapshot,
                ..Context.clone()
            };
            let Rendered = async {
                let Evidence = self
                    .Tools
                    .SourceMemoryEvidence(&Earlier)
                    .await?
                    .ok_or_else(|| MemoryQueryInvalid("Earlier Run has no evidence"))?;
                Frame(&Evidence, &Earlier.Snapshot)
            }
            .await;
            match Rendered {
                Ok(Frame) => Frames.push((Run.Start, Frame)),
                Err(Error) if Context.Control.Cancel.is_cancelled() => return Err(Error),
                Err(_) => {}
            }
        }
        Ok(Frames)
    }
    pub async fn RequestMessages(
        &self,
        Context: &SessionContext,
        Journal: &dyn ContextJournal,
        Source: &[Message],
        Remaining: u64,
        RequireFit: bool,
    ) -> Result<Vec<Message>> {
        let Start = Journal.RunStart().await?;
        let Some(Policy) = Policy(&Context.Snapshot)? else {
            return Ok(Framed(Skills::ModelMessages(Source), &Start, vec![]));
        };
        let Evidence = self
            .Tools
            .SourceMemoryEvidence(Context)
            .await?
            .ok_or_else(|| MemoryQueryInvalid("Source context provider returned no evidence"))?;
        let Frame = Frame(&Evidence, &Context.Snapshot)?;
        let Frames: Vec<Message> = vec![Frame.clone()];
        let Earlier = self.EarlierFrames(Context, Journal).await?;
        let Project = |Messages: &[Message]| {
            Carried(
                Framed(Skills::ModelMessages(Messages), &Start, Frames.clone()),
                &Earlier,
            )
        };
        // The tools the model will actually receive, so this reading also serves the request.
        let Tools = crate::DeferredTools::Visible(&Context.Snapshot, Source);
        let mut Selected = Source.to_vec();
        let mut Messages = Project(&Selected);
        let Full = self
            .Model
            .MeasureOwned(
                crate::Inference::ModelRequest {
                    Context,
                    Messages: &Messages,
                    Tools: &Tools,
                    RemainingTokens: Remaining,
                },
                Journal,
            )
            .await?;
        let Measurement = if !Full.Fits && Policy.HistoryMode == "Window" {
            Selected = ProjectWindow(Source, Policy)?;
            Messages = Project(&Selected);
            self.Model
                .MeasureOwned(
                    crate::Inference::ModelRequest {
                        Context,
                        Messages: &Messages,
                        Tools: &Tools,
                        RemainingTokens: Remaining,
                    },
                    Journal,
                )
                .await?
        } else {
            Full
        };
        if RequireFit {
            crate::Context::RequireFit(&Measurement)?;
        }
        Journal.Emit("Extension.SourceMemory.Projection",json!({"RunId":Context.RunId,"QueryIds":Evidence.Context.Recalls.iter().filter_map(|Recall|Recall.QueryId.clone()).collect::<Vec<_>>(),"SelectedMessageIds":Selected.iter().map(|Message|&Message.Id).collect::<Vec<_>>(),"OmittedMessages":Source.len()-Selected.len(),"WithheldEvidence":Evidence.Withheld,"EvidenceBytes":Frame.Blocks[0].Text.as_ref().expect("frame text").len(),"EarlierFrames":Earlier.len(),"Measurement":Measurement})).await?;
        Ok(Messages)
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn WindowPreservesPinnedToolGroupsAndRefusesIncompletePairs() {
        let mut Source = vec![
            TextMessage("User", "initial constraints"),
            TextMessage("Assistant", "old answer"),
            TextMessage("User", "old request"),
        ];
        let Call = ToolCall {
            Id: "Call".into(),
            Name: "Read".into(),
            Arguments: json!({"Path":"a"}),
        };
        let mut Assistant = TextMessage("Assistant", "");
        Assistant.Blocks[0].Kind = "ToolCall".into();
        Assistant.Blocks[0].Text = None;
        Assistant.Blocks[0].ToolCall = Some(Call);
        Source.push(Assistant);
        let mut Result = TextMessage("Tool", "");
        Result.Blocks[0].Kind = "ToolResult".into();
        Result.Blocks[0].Text = None;
        Result.Blocks[0].ToolResult = Some(ToolResult {
            CallId: "Call".into(),
            Name: "Read".into(),
            Content: json!("proof"),
            IsError: false,
            Artifacts: vec![],
            Receipt: None,
            Skill: None,
        });
        Source.push(Result);
        Source.extend([
            TextMessage("User", "Next"),
            TextMessage("Assistant", "next answer"),
            TextMessage("User", "current task"),
        ]);
        let Policy = SourceMemoryContextPolicy {
            MaxBytes: 8192,
            HistoryMode: "Window".into(),
            KeepRecentRounds: 1,
            PreserveInitialUser: true,
            PinnedMessageIds: vec![Source[4].Id.clone()],
        };
        let Selected = ProjectWindow(&Source, &Policy).unwrap();
        assert_eq!(
            Selected
                .iter()
                .map(|Message| &Message.Id)
                .collect::<Vec<_>>(),
            [0, 3, 4, 5, 6, 7].map(|Index| &Source[Index].Id)
        );
        Compaction::RoundStarts(&Selected).unwrap();
        assert_eq!(Source.len(), 8);
        assert_eq!(
            ProjectWindow(&Source[..4], &Policy).unwrap_err().Code,
            "Compaction.Pairing"
        );
        let mut Missing = Policy;
        Missing.PinnedMessageIds = vec!["missing".into()];
        assert_eq!(
            ProjectWindow(&Source, &Missing).unwrap_err().Code,
            "Memory.ContextPin"
        );
    }
    /// An assistant answer that carries an exact native continuation.
    fn NativeAnswer(Text: &str) -> Message {
        let mut Message = TextMessage("Assistant", Text);
        let Origin = json!({"Version":"1","Driver":"vLLM","Instance":{"Id":"i","Revision":1},"Binding":{"Id":"b","Revision":1},"Model":"m","Profile":"Agent","Format":"openai.chat","RunId":Text});
        let ProjectionSha256 = crate::Native::ProjectionDigest(&Message);
        Message.Native = Some(serde_json::from_value(json!({"Origin":Origin,"Artifact":{"Id":format!("artifact-{Text}"),"Owner":{"Kind":"Session","Id":"s"},"Sha256":Digest(Text.as_bytes()),"Size":"1","MediaType":crate::Native::ModelResponseMediaType,"Metadata":{"Kind":"NativeModelResponse","Origin":Origin,"ProjectionSha256":ProjectionSha256}},"ProjectionSha256":ProjectionSha256,"Replay":"Exact"})).unwrap());
        crate::Native::ValidateMessage(&crate::SessionArtifacts("s"), &Message).unwrap();
        Message
    }
    fn NativeHistory() -> Vec<Message> {
        vec![
            TextMessage("User", "initial task"),
            NativeAnswer("First"),
            TextMessage("User", "second task"),
            NativeAnswer("Second"),
            TextMessage("User", "third task"),
            NativeAnswer("third"),
            TextMessage("User", "current task"),
        ]
    }
    fn WindowPolicy(Rounds: u64, Initial: bool) -> SourceMemoryContextPolicy {
        serde_json::from_value(json!({"MaxBytes":8192,"HistoryMode":"Window","KeepRecentRounds":Rounds,"PreserveInitialUser":Initial,"PinnedMessageIds":[]})).unwrap()
    }
    #[test]
    fn ProjectWindowKeepsNativeContinuationsOfRetainedRoundsOnly() {
        let Source = NativeHistory();
        let Original = Source.clone();
        let Selected = ProjectWindow(&Source, &WindowPolicy(1, true)).unwrap();
        assert_eq!(
            Selected,
            [Source[0].clone(), Source[5].clone(), Source[6].clone()]
        );
        let Natives: Vec<_> = Selected
            .iter()
            .filter_map(|Message| Message.Native.as_ref())
            .map(|Native| Native.Artifact.Id.as_str())
            .collect();
        assert_eq!(Natives, ["artifact-third"]);
        for Message in &Selected {
            crate::Native::ValidateMessage(&crate::SessionArtifacts("s"), Message).unwrap();
        }
        assert_eq!(Source, Original);
    }
    #[test]
    fn ProjectWindowMayStartAtAnAssistantRoundAndKeepsPinnedNativeRounds() {
        let Source = NativeHistory();
        let Selected = ProjectWindow(&Source, &WindowPolicy(2, false)).unwrap();
        assert_eq!(Selected, Source[3..]);
        assert_eq!(Selected[0].Role, "Assistant");
        let mut Pinned = WindowPolicy(1, false);
        Pinned.PinnedMessageIds = vec![Source[2].Id.clone()];
        let Selected = ProjectWindow(&Source, &Pinned).unwrap();
        assert_eq!(
            Selected,
            [
                Source[1].clone(),
                Source[2].clone(),
                Source[5].clone(),
                Source[6].clone()
            ]
        );
        assert_eq!(
            Selected
                .iter()
                .filter(|Message| Message.Native.is_some())
                .count(),
            2
        );
    }
    #[test]
    fn LongMultilingualQueriesAreBoundedWithoutRewritingTheMessage() {
        let Text = "原文参数 7315 ".repeat(1000);
        let Message = TextMessage("User", &Text);
        let (Id, Query, Truncated) = Query(std::slice::from_ref(&Message)).unwrap();
        assert_eq!(Id, Message.Id);
        assert!(Truncated);
        assert!(Query.len() <= 8192);
        assert!(Text.starts_with(&Query));
        assert_eq!(Message.Blocks[0].Text.as_deref(), Some(Text.as_str()));
    }
}
