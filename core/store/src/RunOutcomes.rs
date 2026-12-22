//! What a finished Run left behind for reflection: its request, its last
//! reply, the tool calls that failed or whose outcome is unknown, and the
//! notes of its reconciliations.
use super::*;

/// A tool call of a Run that did not succeed.
pub struct CallOutcome {
    pub Name: String,
    pub Arguments: Value,
    /// The error the result carried; none for an unknown outcome.
    pub Error: Option<Value>,
}

pub struct RunOutcome {
    pub Input: String,
    pub Reply: Option<String>,
    pub Failed: Vec<CallOutcome>,
    pub Unknown: Vec<CallOutcome>,
    pub Reconciliations: Vec<Value>,
}

/// The text blocks of a committed message.
fn Text(Message: &Value) -> String {
    Message["Blocks"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|Block| Block["Text"].as_str())
        .collect::<Vec<_>>()
        .join("\n")
}

impl Store {
    /// The outcome of `Run` in `Session` from its events and calls.
    pub async fn RunOutcome(&self, Session: &str, Run: &str) -> Result<RunOutcome> {
        let Input = self.RunRequest(Session, Run).await?.Input;
        let Rows = sqlx::query(
            "SELECT Kind,Payload FROM Events WHERE SessionId=? AND RunId=? AND Kind IN ('Tool.Intent','Tool.Result','Message.Committed','Extension.Reconciliation') ORDER BY Sequence",
        )
        .bind(Session)
        .bind(Run)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        let mut Intents: BTreeMap<String, (String, Value)> = BTreeMap::new();
        let mut Outcome = RunOutcome {
            Input,
            Reply: None,
            Failed: vec![],
            Unknown: vec![],
            Reconciliations: vec![],
        };
        for Row in Rows {
            let Payload: Value = Decode(Row.get::<&str, _>("Payload"))?;
            match Row.get::<&str, _>("Kind") {
                "Tool.Intent" => {
                    let Call = &Payload["Call"];
                    if let (Some(Id), Some(Name)) = (Call["Id"].as_str(), Call["Name"].as_str()) {
                        Intents.insert(Id.into(), (Name.into(), Call["Arguments"].clone()));
                    }
                }
                "Tool.Result" if Payload["IsError"] == json!(true) => {
                    let Some(Name) = Payload["Name"].as_str().map(str::to_owned) else {
                        continue;
                    };
                    let Arguments = Payload["CallId"]
                        .as_str()
                        .and_then(|Id| Intents.get(Id))
                        .map_or(Value::Null, |(_, Arguments)| Arguments.clone());
                    Outcome.Failed.push(CallOutcome {
                        Name,
                        Arguments,
                        Error: Some(Payload["Content"]["Error"].clone()),
                    });
                }
                "Message.Committed" if Payload["Role"].as_str() != Some("User") => {
                    let Said = Text(&Payload);
                    if !Said.trim().is_empty() {
                        Outcome.Reply = Some(Said);
                    }
                }
                "Extension.Reconciliation" => Outcome.Reconciliations.push(Payload),
                _ => {}
            }
        }
        let Unknown: Vec<String> =
            sqlx::query_scalar("SELECT CallId FROM Calls WHERE RunId=? AND OutcomeUnknown=1")
                .bind(Run)
                .fetch_all(&self.Pool)
                .await
                .map_err(Database)?;
        for Id in Unknown {
            if let Some((Name, Arguments)) = Intents.get(&Id) {
                Outcome.Unknown.push(CallOutcome {
                    Name: Name.clone(),
                    Arguments: Arguments.clone(),
                    Error: None,
                });
            }
        }
        Ok(Outcome)
    }

    /// The active entries of `Archive` among `Ids`, with revision and text.
    pub async fn MemoryEntriesById(
        &self,
        Archive: &MemoryArchiveDefinition,
        Ids: &[String],
    ) -> Result<Vec<(String, u64, String)>> {
        let mut Entries = vec![];
        for Id in Ids {
            let Row: Option<(i64, Option<String>)> = sqlx::query_as(
                "SELECT v.Revision,v.Content FROM MemorySourceHeads h JOIN MemorySourceVersions v USING(Authority,SpaceId,SourceId,Revision)
                 WHERE h.Authority=? AND h.SpaceId=? AND h.SourceId=? AND h.Deleted=0",
            )
            .bind(&Archive.Identity.Authority)
            .bind(&Archive.Identity.SpaceId)
            .bind(Id)
            .fetch_optional(&self.Pool)
            .await
            .map_err(Database)?;
            if let Some((Revision, Some(Content))) = Row {
                Entries.push((Id.clone(), Revision as u64, Content));
            }
        }
        Ok(Entries)
    }
}
