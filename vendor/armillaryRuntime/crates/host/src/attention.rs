//! The attention view: what needs the caller and what finished, across the
//! Sessions and triggers its grants reach, and the caller's seen cursors.
use crate::folders::Places;
use crate::*;
use armillaryCore::principals::{Caller, Resource};
use armillaryStore::AttentionPlace;

/// Whether the caller's grants reach the workspace and Recipe an item belongs to.
fn reaches(places: &Places, caller: &Caller, place: &AttentionPlace) -> bool {
    match (&place.workspaceId, &place.recipeId) {
        (Some(workspace), Some(recipe)) => {
            places.allows(caller, workspace) && caller.allows(Resource::Recipes, recipe)
        }
        // An item without a place belongs to no grant; only the local owner reaches it.
        _ => matches!(caller, Caller::LocalOwner),
    }
}
/// One read of the attention events a caller may see.
pub struct AttentionBatch {
    pub events: Vec<AttentionEvent>,
    /// The last sequence the read covered.
    pub through: u64,
}
fn invalidCursor() -> Fault {
    Fault::new("events.invalidCursor", "Cursor must be a decimal sequence")
}

impl Host {
    /// One page of the items the caller has not seen, highest rank first and
    /// then oldest first, with the attention sequence they reflect. `after` is
    /// the `next` of the previous page.
    pub async fn attention(&self, caller: &Caller, after: Option<&str>) -> Result<AttentionList> {
        let skip = match after {
            Some(text) => text.parse::<usize>().map_err(|_| invalidCursor())?,
            None => 0,
        };
        let places = self.places().await?;
        let (entries, sequence) = self.store.attentionItems(caller.owner()).await?;
        let reached: Vec<AttentionItem> = entries
            .into_iter()
            .filter(|entry| reaches(&places, caller, &entry.place))
            .map(|entry| entry.item)
            .collect();
        let page = usize::try_from(armillaryProtocol::LIMIT_ATTENTION_PAGE)
            .map_err(|_| invalidCursor())?;
        let end = skip.saturating_add(page);
        Ok(AttentionList {
            items: reached.iter().skip(skip).take(page).cloned().collect(),
            cursor: sequence.to_string(),
            next: (end < reached.len()).then(|| end.to_string()),
        })
    }
    /// The attention events after `after` that the caller's grants reach,
    /// with the sequence the read went through: events the caller may not see
    /// still advance it, so a reader resumes after them.
    pub async fn attentionEvents(&self, caller: &Caller, after: u64) -> Result<AttentionBatch> {
        let places = self.places().await?;
        let changes = self
            .store
            .attentionEvents(caller.owner(), after, armillaryProtocol::LIMIT_EVENT_PAGE)
            .await?;
        let through = match changes.last() {
            Some(change) => change
                .event
                .sequence
                .parse::<u64>()
                .map_err(|_| invalidCursor())?,
            None => after,
        };
        Ok(AttentionBatch {
            events: changes
                .into_iter()
                .filter(|change| reaches(&places, caller, &change.place))
                .map(|change| change.event)
                .collect(),
            through,
        })
    }
    /// A subscription that changes when an attention event is appended; read
    /// the events after the last cursor, then wait.
    pub async fn subscribeAttention(&self) -> Result<armillaryStore::Subscription> {
        self.store.subscribe(armillaryStore::Topic::Attention).await
    }
    /// Moves the caller's seen cursor of a Session it reaches forward.
    pub async fn markSessionSeen(
        &self,
        caller: &Caller,
        session: &str,
        request: &MarkSeenRequest,
    ) -> Result<SessionSeen> {
        self.reach(caller, session).await?;
        let cursor = request.cursor.parse::<u64>().map_err(|_| invalidCursor())?;
        let cursor = self
            .store
            .markSessionSeen(caller.owner(), session, cursor)
            .await?;
        Ok(SessionSeen {
            sessionId: session.into(),
            cursor: cursor.to_string(),
        })
    }
}
