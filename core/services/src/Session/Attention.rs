//! The attention view: what needs the caller and what finished, across the
//! Sessions and triggers its grants reach, and the caller's seen cursors.
use crate::Principals::Places;
use crate::*;
use ArmillaryServerPorts::Principals::{Caller, Resource};
use ArmillaryStore::AttentionPlace;

/// Whether the caller's grants reach the workspace and Recipe an item belongs to.
async fn Reaches(
    Identity: &IdentityService,
    Places: &Places,
    Caller: &Caller,
    Place: &AttentionPlace,
) -> bool {
    match (&Place.WorkspaceId, &Place.RecipeId) {
        (Some(Workspace), Some(Recipe)) => {
            if Places.Managed(Workspace) {
                let Some(Session) = &Place.SessionId else {
                    return false;
                };
                return Identity
                    .Reach(Caller, Session)
                    .await
                    .is_ok_and(|View| View.WorkspaceId == *Workspace && View.Recipe.Id == *Recipe);
            }
            Places.Allows(Caller, Workspace) && Caller.Allows(Resource::Recipes, Recipe)
        }
        // An item without a place belongs to no grant; only the local owner reaches it.
        _ => matches!(Caller, Caller::LocalOwner),
    }
}
/// One read of the attention events a caller may see.
pub struct AttentionBatch {
    pub Events: Vec<AttentionEvent>,
    /// The last sequence the read covered.
    pub Through: u64,
}
fn InvalidCursor() -> Fault {
    Fault::New("Events.InvalidCursor", "Cursor must be a decimal sequence")
}

impl SessionService {
    /// One page of the items the caller has not seen, highest rank first and
    /// then oldest first, with the attention sequence they reflect. `after` is
    /// the `next` of the previous page.
    pub async fn Attention(&self, Caller: &Caller, After: Option<&str>) -> Result<AttentionList> {
        let Skip = match After {
            Some(Text) => Text.parse::<usize>().map_err(|_| InvalidCursor())?,
            None => 0,
        };
        let Places = self.Identity.Places().await?;
        let (Entries, Sequence) = self.Store.AttentionItems(Caller.Owner()).await?;
        let mut Reached = Vec::new();
        for Entry in Entries {
            if Reaches(&self.Identity, &Places, Caller, &Entry.Place).await {
                Reached.push(Entry.Item);
            }
        }
        let Page =
            usize::try_from(ArmillaryProtocol::LimitAttentionPage).map_err(|_| InvalidCursor())?;
        let End = Skip.saturating_add(Page);
        Ok(AttentionList {
            Items: Reached.iter().skip(Skip).take(Page).cloned().collect(),
            Cursor: Sequence.to_string(),
            Next: (End < Reached.len()).then(|| End.to_string()),
        })
    }
    /// The attention events after `after` that the caller's grants reach,
    /// with the sequence the read went through: events the caller may not see
    /// still advance it, so a reader resumes after them.
    pub async fn AttentionEvents(&self, Caller: &Caller, After: u64) -> Result<AttentionBatch> {
        let Places = self.Identity.Places().await?;
        let Changes = self
            .Store
            .AttentionEvents(Caller.Owner(), After, ArmillaryProtocol::LimitEventPage)
            .await?;
        let Through = match Changes.last() {
            Some(Change) => Change
                .Event
                .Sequence
                .parse::<u64>()
                .map_err(|_| InvalidCursor())?,
            None => After,
        };
        let mut Events = Vec::new();
        for Change in Changes {
            if Reaches(&self.Identity, &Places, Caller, &Change.Place).await {
                Events.push(Change.Event);
            }
        }
        Ok(AttentionBatch { Events, Through })
    }
    /// A subscription that changes when an attention event is appended; read
    /// the events after the last cursor, then wait.
    pub async fn SubscribeAttention(&self) -> Result<ArmillaryStore::Subscription> {
        self.Store.Subscribe(ArmillaryStore::Topic::Attention).await
    }
    /// Moves the caller's seen cursor of a Session it reaches forward.
    pub async fn MarkSessionSeen(
        &self,
        Caller: &Caller,
        Session: &str,
        Request: &MarkSeenRequest,
    ) -> Result<SessionSeen> {
        self.Identity.Reach(Caller, Session).await?;
        let Cursor = Request.Cursor.parse::<u64>().map_err(|_| InvalidCursor())?;
        let Cursor = self
            .Store
            .MarkSessionSeen(Caller.Owner(), Session, Cursor)
            .await?;
        Ok(SessionSeen {
            SessionId: Session.into(),
            Cursor: Cursor.to_string(),
        })
    }
}
