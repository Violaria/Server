//! At most one short-lived image per Run. The event stream carries only
//! frame metadata. Direct model calls, summaries and fallbacks cannot read it.
use super::*;
use std::{
    sync::Mutex,
    time::{Duration, Instant},
};

/// The tools whose answer carries one picture of a screen.
pub fn Shows(Tool: &str) -> bool {
    matches!(
        Tool,
        "PhoneObserve" | "ScreenObserve" | "ScreenOperate" | "ScreenDelete"
    )
}
/// The tools that permanently delete one thing. A person reviews each call.
pub fn Deletes(Tool: &str) -> bool {
    matches!(Tool, "PhoneDelete" | "ScreenDelete")
}

#[derive(Default)]
pub struct Inbox(Mutex<Option<Image>>);

pub struct Image {
    Session: String,
    Run: String,
    Call: String,
    Observation: String,
    Model: VersionRef,
    Until: Instant,
    Bytes: Vec<u8>,
}

impl Inbox {
    pub fn Clear(&self) {
        if let Ok(mut Slot) = self.0.lock() {
            *Slot = None;
        }
    }

    pub fn Offer(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Observation: &str,
        Bytes: Vec<u8>,
    ) -> bool {
        if Context.Control.Cancel.is_cancelled()
            || Context.Control.IsPaused()
            || Context.ModelTools != NativeTools::ModelToolMode::Authorized
            || !Shows(&Call.Name)
            || (Call.Name == "PhoneObserve"
                && Call.Arguments["Locate"].as_str().is_none()
                && Call.Arguments["Screen"] != true)
            || Bytes.is_empty()
            || Bytes.len() > 524288
        {
            return false;
        }
        let Binding = &Context.Snapshot.Binding;
        let Ok(mut Slot) = self.0.lock() else {
            return false;
        };
        *Slot = Some(Image {
            Session: Context.SessionId.clone(),
            Run: Context.RunId.clone(),
            Call: Call.Id.clone(),
            Observation: Observation.into(),
            Model: VersionRef {
                Id: Binding.Id.clone(),
                Revision: Binding.Revision,
            },
            Until: Instant::now() + Duration::from_secs(30),
            Bytes,
        });
        true
    }

    pub fn Take(&self, Context: &InferenceContext<'_>, Result: &ToolResult) -> Option<Vec<u8>> {
        let Owner = Context.Session()?;
        if Context.ModelTools != NativeTools::ModelToolMode::Authorized
            || Context.Control.IsPaused()
            || Context.Control.Cancel.is_cancelled()
            || !Context
                .Binding
                .Capabilities
                .iter()
                .any(|C| C == "ImageInput")
        {
            return None;
        }
        self.Read(
            &Owner.SessionId,
            &Owner.RunId,
            &Context.Binding.Id,
            Context.Binding.Revision,
            Result,
            Context.Measuring,
        )
    }

    /// The picture of a step for the client that decided it.
    pub fn Claim(&self, Context: &SessionContext, Result: &ToolResult) -> Option<Vec<u8>> {
        let Binding = &Context.Snapshot.Binding;
        self.Read(
            &Context.SessionId,
            &Context.RunId,
            &Binding.Id,
            Binding.Revision,
            Result,
            false,
        )
    }

    fn Read(
        &self,
        Session: &str,
        Run: &str,
        Model: &str,
        Revision: u64,
        Result: &ToolResult,
        Measuring: bool,
    ) -> Option<Vec<u8>> {
        let mut Slot = self.0.lock().ok()?;
        let Current = Slot.as_ref()?;
        if Instant::now() >= Current.Until {
            *Slot = None;
            return None;
        }
        if Session != Current.Session
            || Run != Current.Run
            || Model != Current.Model.Id
            || Revision != Current.Model.Revision
            || Result.CallId != Current.Call
            || Result.IsError
            || !Shows(&Result.Name)
            || Result.Content["ObservationId"] != Current.Observation
        {
            return None;
        }
        // The driver builds one request to check context size, and may
        // rebuild it after compaction. Only the inference encoding claims it.
        if Measuring {
            return Some(Current.Bytes.clone());
        }
        Some(Slot.take()?.Bytes)
    }
}

#[cfg(test)]
mod Tests {
    use super::*;
    #[test]
    fn OnlyTheIntendedModelCanReadOneMatchingToolImageOnce() {
        let Boxed = Inbox::default();
        let Put = |Until| {
            *Boxed.0.lock().unwrap() = Some(Image {
                Session: "s".into(),
                Run: "r".into(),
                Call: "c".into(),
                Model: VersionRef {
                    Id: "m".into(),
                    Revision: 2,
                },
                Observation: "page".into(),
                Until,
                Bytes: vec![1],
            });
        };
        let mut Reply = ToolResult {
            CallId: "c".into(),
            Name: "PhoneObserve".into(),
            Content: json!({"ObservationId":"page"}),
            IsError: false,
            Artifacts: vec![],
            Receipt: None,
            Skill: None,
        };
        Put(Instant::now() + Duration::from_secs(3));
        for (S, R, M, V) in [
            ("x", "r", "m", 2),
            ("s", "x", "m", 2),
            ("s", "r", "x", 2),
            ("s", "r", "m", 3),
        ] {
            assert!(Boxed.Read(S, R, M, V, &Reply, false).is_none());
        }
        let Read = |R: &ToolResult| Boxed.Read("s", "r", "m", 2, R, false);
        Reply.Content["ObservationId"] = json!("other");
        assert!(Read(&Reply).is_none());
        Reply.Content["ObservationId"] = json!("page");
        for _ in 0..2 {
            assert_eq!(Boxed.Read("s", "r", "m", 2, &Reply, true), Some(vec![1]));
            assert!(Boxed.Read("s", "r", "m", 3, &Reply, true).is_none());
        }
        assert_eq!(Read(&Reply), Some(vec![1]));
        assert!(Boxed.Read("s", "r", "m", 2, &Reply, true).is_none());
        assert!(Read(&Reply).is_none());
        Put(Instant::now());
        assert!(Read(&Reply).is_none());
        Put(Instant::now() + Duration::from_secs(3));
        Boxed.Clear();
        assert!(Read(&Reply).is_none());
    }
}
