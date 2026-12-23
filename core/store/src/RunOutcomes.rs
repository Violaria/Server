//! What a finished Run left behind for reflection: its request, its last
//! reply, the tool calls that failed or whose outcome is unknown, and the
//! notes of its reconciliations. Also the latest results of an execution,
//! which hooks read.
use super::*;

/// The bytes one recent result keeps, and all of them together.
const RecentResultBytes: usize = 8192;
const RecentBytes: usize = 32768;

/// `Text` cut to at most `Limit` bytes at a character boundary.
fn Cut(Text: &str, Limit: usize) -> String {
    let mut End = Text.len().min(Limit);
    while !Text.is_char_boundary(End) {
        End -= 1;
    }
    Text[..End].to_owned()
}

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

    /// The latest `Limit` tool results of `Run` in `Session`, newest first,
    /// without the result of `Except`. Content is text cut to 8 KiB, the list
    /// to 32 KiB.
    pub async fn RecentToolResults(
        &self,
        Session: &str,
        Run: &str,
        Except: Option<&str>,
        Limit: usize,
    ) -> Result<Vec<HookRecentResult>> {
        if Limit == 0 || Run.is_empty() {
            return Ok(vec![]);
        }
        let Rows = sqlx::query(
            "SELECT Kind,Payload FROM Events WHERE SessionId=? AND RunId=? AND Kind IN ('Tool.Intent','Tool.Result') ORDER BY Sequence DESC",
        )
        .bind(Session)
        .bind(Run)
        .fetch_all(&self.Pool)
        .await
        .map_err(Database)?;
        let mut Arguments: BTreeMap<String, Value> = BTreeMap::new();
        let mut Results: Vec<(String, Value)> = vec![];
        // Results are read newest first; the intent of a call comes before its result.
        for Row in Rows {
            let Payload: Value = Decode(Row.get::<&str, _>("Payload"))?;
            match Row.get::<&str, _>("Kind") {
                "Tool.Intent" => {
                    if let Some(Id) = Payload["Call"]["Id"].as_str() {
                        Arguments.insert(Id.into(), Payload["Call"]["Arguments"].clone());
                    }
                }
                _ if Results.len() < Limit => {
                    // A result without a call or a name is no tool result to show.
                    let (Some(Id), Some(_)) =
                        (Payload["CallId"].as_str(), Payload["Name"].as_str())
                    else {
                        continue;
                    };
                    if Some(Id) != Except {
                        Results.push((Id.to_owned(), Payload));
                    }
                }
                _ => {}
            }
        }
        let mut Budget = RecentBytes;
        let mut Recent = vec![];
        for (Id, Payload) in Results {
            let Content = match &Payload["Content"] {
                Value::String(Text) => Text.clone(),
                Other => Other.to_string(),
            };
            let Content = Cut(&Content, RecentResultBytes.min(Budget));
            Budget -= Content.len();
            Recent.push(HookRecentResult {
                Name: Payload["Name"]
                    .as_str()
                    .map_or_else(String::new, str::to_owned),
                Arguments: Arguments.remove(&Id),
                Content,
                IsError: Payload["IsError"] == json!(true),
            });
            if Budget == 0 {
                break;
            }
        }
        Ok(Recent)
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
