//! JMAP mail (RFC 8620, 8621): the mailbox of one account on a JMAP service.
//! An input names one operation: `Search`, `Read`, `Download`, `Identity`,
//! `Send` or `Changes`.
use super::*;
use base64::Engine;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

pub struct Jmap {
    pub Transport: Arc<HttpTransport>,
}

/// The capability a mailbox serves.
pub const MailCapability: &str = "Mail.Box";
const DriverId: &str = "JMAP";
const AnswerLimit: Duration = Duration::from_secs(30);
const AnswerBytes: usize = 8_388_608;
/// Redirects followed to the session resource.
const Redirects: usize = 3;
/// The largest attachment a read saves.
pub const AttachmentBytes: usize = 16_777_216;
/// Body text a read returns when it states no limit, and at most.
const BodyBytes: u64 = 32_768;
const MaxBodyBytes: u64 = 262_144;
const SearchLimit: u64 = 20;
const DefaultSearch: u64 = 10;
/// Changes read in one pass of a watch.
const ChangePages: usize = 8;
const Using: [&str; 3] = [
    "urn:ietf:params:jmap:core",
    "urn:ietf:params:jmap:mail",
    "urn:ietf:params:jmap:submission",
];
const MailScope: &str = "urn:ietf:params:jmap:mail";
const SummaryProperties: [&str; 10] = [
    "id",
    "threadId",
    "from",
    "to",
    "subject",
    "receivedAt",
    "keywords",
    "preview",
    "attachments",
    "mailboxIds",
];
const Operations: [&str; 6] = ["Search", "Read", "Download", "Identity", "Send", "Changes"];

/// The account a credential opens, from the service's session resource.
struct Account {
    Api: String,
    Download: String,
    Id: String,
    Username: String,
    Credential: String,
}

/// A folder of the account.
struct Folder {
    Id: String,
    Name: String,
    Role: Option<String>,
}

fn Missing(Message: &str) -> Fault {
    Fault::New("Mail.NotFound", Message)
}
fn Rejected(Message: String) -> Fault {
    Fault::New("Mail.Rejected", Message)
}
fn Encoded(Text: &str) -> String {
    Text.bytes()
        .map(|Byte| match Byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                (Byte as char).to_string()
            }
            _ => format!("%{Byte:02X}"),
        })
        .collect()
}
/// Addresses as the protocol names them: an email and, when given, a name.
fn Addresses(Value: &Value) -> Vec<Value> {
    Value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|Entry| {
            let Email = Entry["email"]
                .as_str()
                .filter(|Email| Email.contains('@'))?;
            let mut Address = json!({"Email": Email.chars().take(320).collect::<String>()});
            if let Some(Name) = Entry["name"]
                .as_str()
                .filter(|Name| !Name.trim().is_empty())
            {
                Address["Name"] = json!(Name.chars().take(256).collect::<String>());
            }
            Some(Address)
        })
        .collect()
}
fn Clipped(Value: &Value, Characters: usize) -> String {
    crate::OptionalText(&Value)
        .chars()
        .take(Characters)
        .collect()
}
/// A message as a search lists it.
fn Summary(Message: &Value) -> Value {
    json!({
        "Id": Clipped(&Message["id"], 256),
        "ThreadId": Clipped(&Message["threadId"], 256),
        "From": Addresses(&Message["from"]).into_iter().take(20).collect::<Vec<_>>(),
        "To": Addresses(&Message["to"]).into_iter().take(100).collect::<Vec<_>>(),
        "Subject": Clipped(&Message["subject"], 1024),
        "ReceivedAt": Clipped(&Message["receivedAt"], 64),
        "Unread": Message["keywords"]["$seen"] != true,
        "Preview": Clipped(&Message["preview"], 512),
        "Attachments": Message["attachments"].as_array().map_or(0, Vec::len).min(1000),
    })
}
/// Text cut to at most `limit` bytes on a character boundary.
fn Cut(Text: &str, Limit: usize) -> (&str, bool) {
    if Text.len() <= Limit {
        return (Text, false);
    }
    let mut End = Limit;
    while !Text.is_char_boundary(End) {
        End -= 1;
    }
    (&Text[..End], true)
}
fn Operation(Input: &Value) -> Result<(&str, &Value)> {
    let Entries = Input
        .as_object()
        .filter(|Entries| Entries.len() == 1)
        .ok_or_else(|| InvalidInput("A mailbox call names one operation"))?;
    let (Name, Value) = Entries.iter().next().expect("one entry");
    if !Operations.contains(&Name.as_str()) || !Value.is_object() {
        return Err(InvalidInput("Unknown mailbox operation"));
    }
    Ok((Name.as_str(), Value))
}
fn Output(Data: Value) -> CapabilityOutput {
    CapabilityOutput {
        Summary: json!({}),
        Data,
        Usage: json!({}),
        Artifacts: vec![],
    }
}

impl Jmap {
    fn Authorize(Request: reqwest::RequestBuilder, Credential: &str) -> reqwest::RequestBuilder {
        match Credential.split_once(':') {
            Some((User, Password)) => Request.basic_auth(User, Some(Password)),
            None => Request.bearer_auth(Credential),
        }
    }
    async fn Send(&self, Request: reqwest::RequestBuilder, Bytes: usize) -> Result<Vec<u8>> {
        let Response = Request.timeout(AnswerLimit).send().await.map_err(|Error| {
            crate::Transport::RequestFailure(
                Error,
                "Capability.Unavailable",
                "The mail service could not be reached",
            )
        })?;
        if !Response.status().is_success() {
            return Err(crate::Transport::ResponseFailure(
                &Response,
                &[401, 403, 429],
                "Capability.Http",
                "The mail service refused the request",
            ));
        }
        BoundedBody(Response, Bytes).await
    }
    /// The session resource at `/.well-known/jmap`, following the redirects a
    /// service gives to it within the same host.
    async fn SessionResource(
        &self,
        Instance: &BackendInstance,
        Credential: &str,
    ) -> Result<Vec<u8>> {
        let Unreadable = || InvalidOutput("The mail service redirected to an invalid address");
        let mut Address = url::Url::parse(&format!(
            "{}/.well-known/jmap",
            Instance.Endpoint.trim_end_matches('/')
        ))
        .map_err(|_| {
            Fault::New(
                "Instance.Endpoint",
                "A mailbox is the address of a JMAP service",
            )
        })?;
        for _ in 0..=Redirects {
            let Client = self.Transport.ClientFor(Address.as_str());
            let Response = Self::Authorize(Client.get(Address.as_str()), Credential)
                .timeout(AnswerLimit)
                .send()
                .await
                .map_err(|Error| {
                    crate::Transport::RequestFailure(
                        Error,
                        "Capability.Unavailable",
                        "The mail service could not be reached",
                    )
                })?;
            if !Response.status().is_redirection() {
                if !Response.status().is_success() {
                    return Err(crate::Transport::ResponseFailure(
                        &Response,
                        &[401, 403, 429],
                        "Capability.Http",
                        "The mail service refused the request",
                    ));
                }
                return BoundedBody(Response, AnswerBytes).await;
            }
            let Location = Response
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|Value| Value.to_str().ok())
                .ok_or_else(Unreadable)?;
            let mut Next = Address.join(Location).map_err(|_| Unreadable())?;
            if Next.scheme() != Address.scheme()
                || Next.host_str() != Address.host_str()
                || Next.port_or_known_default() != Address.port_or_known_default()
            {
                return Err(Unreadable());
            }
            // The credential goes in the header, never in the address.
            Next.set_username("").map_err(|_| Unreadable())?;
            Next.set_password(None).map_err(|_| Unreadable())?;
            Address = Next;
        }
        Err(InvalidOutput("The mail service redirected too many times"))
    }
    async fn Open(&self, Instance: &BackendInstance) -> Result<Account> {
        let Credential = self
            .Transport
            .Secret(Instance)
            .await?
            .filter(|Credential| !Credential.trim().is_empty())
            .ok_or_else(|| {
                Fault::New(
                    "Secret.Missing",
                    "A mailbox needs an address and password, or a token",
                )
            })?;
        let Bytes = self.SessionResource(Instance, &Credential).await?;
        let Session: Value = serde_json::from_slice(&Bytes)
            .map_err(|_| InvalidOutput("The mail service returned an invalid session"))?;
        let Text = |Key: &str| {
            Session[Key]
                .as_str()
                .filter(|Text| !Text.is_empty())
                .map(str::to_owned)
                .ok_or_else(|| InvalidOutput("The mail service returned an invalid session"))
        };
        Ok(Account {
            Api: Text("apiUrl")?,
            Download: Text("downloadUrl")?,
            Id: Session["primaryAccounts"][MailScope]
                .as_str()
                .map(str::to_owned)
                .ok_or_else(|| Fault::New("Mail.NoMailbox", "The account has no mailbox"))?,
            Username: crate::OptionalText(&Session["username"]).to_owned(),
            Credential,
        })
    }
    /// The responses of one request, in the order of its calls; a method error
    /// is a fault.
    async fn Call(&self, Account: &Account, Calls: Value) -> Result<Vec<Value>> {
        let Client = self.Transport.ClientFor(&Account.Api);
        let Request = Self::Authorize(Client.post(&Account.Api), &Account.Credential)
            .json(&json!({"using": Using, "methodCalls": Calls}));
        let Bytes = self.Send(Request, AnswerBytes).await?;
        let Answer: Value = serde_json::from_slice(&Bytes)
            .map_err(|_| InvalidOutput("The mail service returned invalid JSON"))?;
        let Responses = Answer["methodResponses"]
            .as_array()
            .ok_or_else(|| InvalidOutput("The mail service returned no responses"))?;
        let mut Out = Vec::new();
        for Response in Responses {
            if Response[0] == "error" {
                let Kind = crate::TextOr(&Response[1]["type"], "serverFail");
                return Err(Fault::New(
                    if Kind == "cannotCalculateChanges" {
                        "Mail.StateLost"
                    } else {
                        "Mail.Method"
                    },
                    format!("The mail service answered {Kind}"),
                )
                .Param("Type", Kind));
            }
            Out.push(Response[1].clone());
        }
        Ok(Out)
    }
    async fn Folders(&self, Account: &Account) -> Result<Vec<Folder>> {
        let Answer = self
            .Call(
                Account,
                json!([["Mailbox/get", {"accountId": Account.Id, "ids": null, "properties": ["id", "name", "role"]}, "f"]]),
            )
            .await?;
        Ok(Answer[0]["list"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|Entry| {
                Some(Folder {
                    Id: Entry["id"].as_str()?.to_owned(),
                    Name: crate::OptionalText(&Entry["name"]).to_owned(),
                    Role: Entry["role"].as_str().map(str::to_owned),
                })
            })
            .collect())
    }
    /// The folder a name or role such as `inbox` names.
    fn Find<'a>(Folders: &'a [Folder], Wanted: &str) -> Option<&'a Folder> {
        Folders
            .iter()
            .find(|Folder| {
                Folder
                    .Role
                    .as_deref()
                    .is_some_and(|Role| Role.eq_ignore_ascii_case(Wanted))
            })
            .or_else(|| {
                Folders
                    .iter()
                    .find(|Folder| Folder.Name.eq_ignore_ascii_case(Wanted))
            })
    }
    /// The folders a binding may read, or none for all of them.
    fn Allowed(Resolved: &ResolvedCapability, Folders: &[Folder]) -> Result<Option<Vec<String>>> {
        let Some(Names) = Resolved
            .Binding
            .Parameters
            .get("Mailboxes")
            .and_then(Value::as_array)
        else {
            return Ok(None);
        };
        Names
            .iter()
            .map(|Name| {
                let Name = crate::OptionalText(&Name);
                Self::Find(Folders, Name)
                    .map(|Folder| Folder.Id.clone())
                    .ok_or_else(|| {
                        Missing("A folder the mailbox reads does not exist").Param("Folder", Name)
                    })
            })
            .collect::<Result<Vec<_>>>()
            .map(Some)
    }
    async fn Search(&self, Resolved: &ResolvedCapability, Asked: &Value) -> Result<Value> {
        let Account = self.Open(&Resolved.Instance).await?;
        let Folders = self.Folders(&Account).await?;
        let Allowed = Self::Allowed(Resolved, &Folders)?;
        let mut Conditions = Vec::new();
        match Asked["Folder"].as_str() {
            Some(Wanted) => {
                let Folder = Self::Find(&Folders, Wanted)
                    .ok_or_else(|| Missing("No such folder").Param("Folder", Wanted))?;
                if Allowed
                    .as_ref()
                    .is_some_and(|Allowed| !Allowed.contains(&Folder.Id))
                {
                    return Err(
                        Missing("This mailbox does not read that folder").Param("Folder", Wanted)
                    );
                }
                Conditions.push(json!({"inMailbox": Folder.Id}));
            }
            None => {
                if let Some(Allowed) = &Allowed {
                    Conditions.push(json!({
                        "operator": "OR",
                        "conditions": Allowed.iter().map(|Id| json!({"inMailbox": Id})).collect::<Vec<_>>(),
                    }));
                }
            }
        }
        for (Key, Name) in [
            ("Text", "text"),
            ("From", "from"),
            ("To", "to"),
            ("After", "after"),
            ("Before", "before"),
        ] {
            if let Some(Text) = Asked[Key].as_str() {
                Conditions.push(json!({Name: Text}));
            }
        }
        match Asked["Unread"].as_bool() {
            Some(true) => Conditions.push(json!({"notKeyword": "$seen"})),
            Some(false) => Conditions.push(json!({"hasKeyword": "$seen"})),
            None => {}
        }
        let Limit = (match Asked["Limit"].as_u64() {
            Some(Explicit) => Explicit,
            // Apply the server limit when the caller did not request a smaller page.
            None => DefaultSearch,
        })
        .clamp(1, SearchLimit);
        let mut Query = json!({
            "accountId": Account.Id,
            "sort": [{"property": "receivedAt", "isAscending": false}],
            "limit": Limit,
        });
        match Conditions.len() {
            0 => {}
            1 => Query["filter"] = Conditions.remove(0),
            _ => Query["filter"] = json!({"operator": "AND", "conditions": Conditions}),
        }
        let Answer = self
            .Call(
                &Account,
                json!([
                    ["Email/query", Query, "q"],
                    ["Email/get", {
                        "accountId": Account.Id,
                        "#ids": {"resultOf": "q", "name": "Email/query", "path": "/ids"},
                        "properties": SummaryProperties,
                    }, "g"]
                ]),
            )
            .await?;
        let Messages: Vec<Value> = Answer
            .get(1)
            .and_then(|Got| Got["list"].as_array())
            .into_iter()
            .flatten()
            .map(Summary)
            .collect();
        Ok(json!({"Messages": Messages}))
    }
    async fn Read(&self, Resolved: &ResolvedCapability, Asked: &Value) -> Result<Value> {
        let Id = Text(&Asked["Id"])?;
        let Limit = (match Asked["MaxBytes"].as_u64() {
            Some(Explicit) => Explicit,
            // Apply the server limit when the caller did not request a smaller page.
            None => BodyBytes,
        })
        .clamp(1024, MaxBodyBytes);
        let Account = self.Open(&Resolved.Instance).await?;
        let Answer = self
            .Call(
                &Account,
                json!([["Email/get", {
                    "accountId": Account.Id,
                    "ids": [Id],
                    "properties": ["id", "threadId", "messageId", "inReplyTo", "references", "from", "to", "cc", "replyTo", "subject", "receivedAt", "mailboxIds", "textBody", "htmlBody", "attachments", "bodyValues"],
                    "fetchTextBodyValues": true,
                    "fetchHTMLBodyValues": true,
                    "maxBodyValueBytes": Limit,
                }, "g"]]),
            )
            .await?;
        let Message = Answer[0]["list"]
            .as_array()
            .and_then(|List| List.first())
            .cloned()
            .ok_or_else(|| Missing("No such message").Param("Id", Id))?;
        let Folders = self.Folders(&Account).await?;
        if let Some(Allowed) = Self::Allowed(Resolved, &Folders)?
            && !Message["mailboxIds"]
                .as_object()
                .is_some_and(|In| In.keys().any(|Folder| Allowed.contains(Folder)))
        {
            return Err(Missing("No such message").Param("Id", Id));
        }
        let Values = &Message["bodyValues"];
        let mut Truncated = false;
        let Parts = |Key: &str| {
            Message[Key]
                .as_array()
                .map_or_else(Default::default, Clone::clone)
        };
        let mut Chosen = Parts("textBody");
        if Chosen.is_empty() {
            Chosen = Parts("htmlBody");
        }
        let mut Pieces = Vec::new();
        for Part in &Chosen {
            let Some(Value) = Part["partId"].as_str().map(|Id| &Values[Id]) else {
                continue;
            };
            Truncated |= Value["isTruncated"] == true;
            let Raw = crate::OptionalText(&Value["value"]);
            if Part["type"]
                .as_str()
                .is_some_and(|Type| Type.eq_ignore_ascii_case("text/html"))
            {
                Pieces.push(super::ConfluenceSource::Prose(Raw));
            } else {
                Pieces.push(Raw.trim_end().to_owned());
            }
        }
        let Whole = Pieces.join("\n\n");
        let (Body, Cut) = Cut(&Whole, Limit as usize);
        Truncated |= Cut;
        let Attachments: Vec<Value> = Message["attachments"]
            .as_array()
            .into_iter()
            .flatten()
            .take(100)
            .map(|Part| {
                json!({
                    "Name": Clipped(&Part["name"], 256),
                    "Type": Clipped(&Part["type"], 256),
                    "Size": Part["size"].as_u64().unwrap_or(0),
                    "BlobId": Clipped(&Part["blobId"], 256),
                })
            })
            .collect();
        if Asked["Seen"] == true {
            self.Call(
                &Account,
                json!([["Email/set", {"accountId": Account.Id, "update": {Id: {"keywords/$seen": true}}}, "s"]]),
            )
            .await?;
        }
        let mut Data = json!({
            "Id": Clipped(&Message["id"], 256),
            "ThreadId": Clipped(&Message["threadId"], 256),
            "MessageId": crate::OptionalText(&Message["messageId"][0]),
            "InReplyTo": Message["inReplyTo"].as_array().map_or_else(Vec::new, Clone::clone),
            "References": Message["references"].as_array().map_or_else(Vec::new, Clone::clone),
            "ReplyTo": Addresses(&Message["replyTo"]),
            "From": Addresses(&Message["from"]).into_iter().take(20).collect::<Vec<_>>(),
            "To": Addresses(&Message["to"]).into_iter().take(100).collect::<Vec<_>>(),
            "Cc": Addresses(&Message["cc"]).into_iter().take(100).collect::<Vec<_>>(),
            "Subject": Clipped(&Message["subject"], 1024),
            "ReceivedAt": Clipped(&Message["receivedAt"], 64),
            "Text": Body,
            "Attachments": Attachments,
        });
        if Truncated {
            Data["Truncated"] = json!(true);
        }
        Ok(Data)
    }
    async fn Download(&self, Resolved: &ResolvedCapability, Asked: &Value) -> Result<Value> {
        let Blob = Text(&Asked["BlobId"])?;
        let Name = match Asked["Name"].as_str().filter(|Name| !Name.is_empty()) {
            Some(Explicit) => Explicit,
            // Unnamed or untyped attachments use generic MIME metadata.
            None => "attachment",
        };
        let Type = match Asked["Type"].as_str().filter(|Type| !Type.is_empty()) {
            Some(Explicit) => Explicit,
            // Unnamed or untyped attachments use generic MIME metadata.
            None => "application/octet-stream",
        };
        let Account = self.Open(&Resolved.Instance).await?;
        let Address = Account
            .Download
            .replace("{accountId}", &Encoded(&Account.Id))
            .replace("{blobId}", &Encoded(Blob))
            .replace("{name}", &Encoded(Name))
            .replace("{type}", &Encoded(Type));
        let Client = self.Transport.ClientFor(&Address);
        let Bytes = self
            .Send(
                Self::Authorize(Client.get(&Address), &Account.Credential),
                AttachmentBytes,
            )
            .await?;
        Ok(json!({"Base64": base64::engine::general_purpose::STANDARD.encode(Bytes)}))
    }
    /// The identity the binding sends from: its `Identity`, else the one of the
    /// account's own address, else the first.
    async fn Sender(
        &self,
        Resolved: &ResolvedCapability,
        Account: &Account,
    ) -> Result<(String, Value)> {
        let Answer = self
            .Call(
                Account,
                json!([["Identity/get", {"accountId": Account.Id, "ids": null}, "i"]]),
            )
            .await?;
        let Identities = Answer[0]["list"]
            .as_array()
            .map_or_else(Default::default, Clone::clone);
        let Wanted = Resolved
            .Binding
            .Parameters
            .get("Identity")
            .and_then(Value::as_str);
        let Matches = |Entry: &&Value, Email: &str| {
            Entry["email"]
                .as_str()
                .is_some_and(|Own| Own.eq_ignore_ascii_case(Email))
        };
        let Chosen = match Wanted {
            Some(Email) => Identities
                .iter()
                .find(|Entry| Matches(Entry, Email))
                .ok_or_else(|| {
                    Missing("The account has no such sending identity").Param("Identity", Email)
                })?,
            None => Identities
                .iter()
                .find(|Entry| Matches(Entry, &Account.Username))
                .or_else(|| Identities.first())
                .ok_or_else(|| Missing("The account has no sending identity"))?,
        };
        let mut From = json!({"Email": crate::OptionalText(&Chosen["email"])});
        if let Some(Name) = Chosen["name"]
            .as_str()
            .filter(|Name| !Name.trim().is_empty())
        {
            From["Name"] = json!(Name);
        }
        Ok((crate::OptionalText(&Chosen["id"]).to_owned(), From))
    }
    async fn Identity(&self, Resolved: &ResolvedCapability) -> Result<Value> {
        let Account = self.Open(&Resolved.Instance).await?;
        let (_, From) = self.Sender(Resolved, &Account).await?;
        Ok(json!({"From": From}))
    }
    async fn Submit(&self, Resolved: &ResolvedCapability, Asked: &Value) -> Result<Value> {
        let MessageId = Text(&Asked["MessageId"])?;
        let Body = Text(&Asked["Body"]).or_else(|_| {
            Asked["Body"]
                .as_str()
                .filter(|Body| !Body.is_empty())
                .ok_or_else(|| InvalidInput("A message needs a body"))
        })?;
        let List = |Key: &str| -> Vec<Value> {
            Asked[Key]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .map(|Email| json!({"email": Email}))
                .collect()
        };
        let (To, Cc) = (List("To"), List("Cc"));
        if To.is_empty() {
            return Err(InvalidInput("A message needs a recipient"));
        }
        let Account = self.Open(&Resolved.Instance).await?;
        let (Identity, From) = self.Sender(Resolved, &Account).await?;
        // A message this call already sent is found by its Message-ID.
        let Earlier = self
            .Call(
                &Account,
                json!([
                    ["Email/query", {
                        "accountId": Account.Id,
                        "filter": {"operator": "AND", "conditions": [
                            {"header": ["Message-ID", MessageId]},
                            {"notKeyword": "$draft"}
                        ]},
                        "limit": 1,
                    }, "q"],
                    ["Email/get", {
                        "accountId": Account.Id,
                        "#ids": {"resultOf": "q", "name": "Email/query", "path": "/ids"},
                        "properties": ["id", "threadId"],
                    }, "g"]
                ]),
            )
            .await?;
        if let Some(Found) = Earlier
            .get(1)
            .and_then(|Got| Got["list"].as_array())
            .and_then(|List| List.first())
        {
            return Ok(json!({
                "Id": Clipped(&Found["id"], 256),
                "ThreadId": Clipped(&Found["threadId"], 256),
                "MessageId": MessageId,
                "From": From,
                "Existing": true,
            }));
        }
        let Folders = self.Folders(&Account).await?;
        let Drafts = Self::Find(&Folders, "drafts")
            .ok_or_else(|| Missing("The account has no drafts folder"))?;
        let Sent = Self::Find(&Folders, "sent")
            .ok_or_else(|| Missing("The account has no sent folder"))?;
        let mut Sender = json!({"email": From["Email"]});
        if let Some(Name) = From["Name"].as_str() {
            Sender["name"] = json!(Name);
        }
        let mut Draft = json!({
            "mailboxIds": {Drafts.Id.as_str(): true},
            "keywords": {"$draft": true, "$seen": true},
            "from": [Sender],
            "to": To,
            "subject": crate::OptionalText(&Asked["Subject"]),
            "messageId": [MessageId],
            "bodyValues": {"b": {"value": Body}},
            "textBody": [{"partId": "b", "type": "text/plain"}],
        });
        if !Cc.is_empty() {
            Draft["cc"] = json!(Cc);
        }
        for (Key, Name) in [("InReplyTo", "inReplyTo"), ("References", "references")] {
            if let Some(Ids) = Asked[Key].as_array().filter(|Ids| !Ids.is_empty()) {
                Draft[Name] = json!(Ids);
            }
        }
        let Answer = self
            .Call(
                &Account,
                json!([
                    ["Email/set", {"accountId": Account.Id, "create": {"m": Draft}}, "c"],
                    ["EmailSubmission/set", {
                        "accountId": Account.Id,
                        "create": {"s": {"identityId": Identity, "emailId": "#m"}},
                        "onSuccessUpdateEmail": {"#s": {
                            format!("mailboxIds/{}", Drafts.Id): null,
                            format!("mailboxIds/{}", Sent.Id): true,
                            "keywords/$draft": null,
                        }},
                    }, "s"]
                ]),
            )
            .await?;
        let Created = &Answer[0]["created"]["m"];
        let Some(Id) = Created["id"].as_str() else {
            let Why = Answer[0]["notCreated"]["m"]["description"]
                .as_str()
                .or(Answer[0]["notCreated"]["m"]["type"].as_str())
                .unwrap_or("the message was not created");
            return Err(Rejected(format!(
                "The mail service refused the message: {Why}"
            )));
        };
        if Answer
            .get(1)
            .is_none_or(|Submission| Submission["created"]["s"].is_null())
        {
            let Why = Answer
                .get(1)
                .and_then(|Submission| {
                    Submission["notCreated"]["s"]["description"]
                        .as_str()
                        .or(Submission["notCreated"]["s"]["type"].as_str())
                })
                .unwrap_or("the message was not submitted")
                .to_owned();
            // The draft of a refused message is removed, so a retry sends anew.
            if self
                .Call(
                    &Account,
                    json!([["Email/set", {"accountId": Account.Id, "destroy": [Id]}, "d"]]),
                )
                .await
                .is_err()
            {
                eprintln!("Mail draft cleanup failed");
            }
            return Err(Rejected(format!(
                "The mail service did not send the message: {Why}"
            )));
        }
        Ok(json!({
            "Id": Id,
            "ThreadId": crate::OptionalText(&Created["threadId"]),
            "MessageId": MessageId,
            "From": From,
            "Existing": false,
        }))
    }
    /// The state of the inbox and the messages that arrived in it since `Since`.
    /// Without `Since`, only the state: what is already there is not new.
    async fn Changes(&self, Resolved: &ResolvedCapability, Asked: &Value) -> Result<Value> {
        let Account = self.Open(&Resolved.Instance).await?;
        let Baseline = || async {
            let Answer = self
                .Call(&Account, json!([["Email/get", {"accountId": Account.Id, "ids": [], "properties": ["id"]}, "g"]]))
                .await?;
            Ok::<_, Fault>(crate::OptionalText(&Answer[0]["state"]).to_owned())
        };
        let Some(mut Since) = Asked["Since"].as_str().map(str::to_owned) else {
            return Ok(json!({"State": Baseline().await?, "Messages": []}));
        };
        let mut Created: Vec<Value> = Vec::new();
        for _ in 0..ChangePages {
            let Answer = match self
                .Call(&Account, json!([["Email/changes", {"accountId": Account.Id, "sinceState": Since, "maxChanges": 256}, "c"]]))
                .await
            {
                Err(Error) if Error.Code == "Mail.StateLost" => {
                    return Ok(json!({"State": Baseline().await?, "Messages": [], "Reset": true}));
                }
                Answer => Answer?,
            };
            Created.extend(
                Answer[0]["created"]
                    .as_array()
                    .map_or_else(Default::default, Clone::clone),
            );
            Since = (match Answer[0]["newState"].as_str() {
                Some(Explicit) => Explicit,
                // An unchanged mailbox keeps its current cursor.
                None => &Since,
            })
            .to_owned();
            if Answer[0]["hasMoreChanges"] != true {
                break;
            }
        }
        if Created.is_empty() {
            return Ok(json!({"State": Since, "Messages": []}));
        }
        let Folders = self.Folders(&Account).await?;
        let Inbox =
            Self::Find(&Folders, "inbox").ok_or_else(|| Missing("The account has no inbox"))?;
        let Answer = self
            .Call(
                &Account,
                json!([["Email/get", {"accountId": Account.Id, "ids": Created, "properties": SummaryProperties}, "g"]]),
            )
            .await?;
        let Messages: Vec<Value> = Answer[0]["list"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|Message| Message["mailboxIds"][Inbox.Id.as_str()] == true)
            .map(Summary)
            .collect();
        Ok(json!({"State": Since, "Messages": Messages}))
    }
    async fn Answer(
        &self,
        Resolved: &ResolvedCapability,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        self.Validate(Resolved)?;
        let (Name, Asked) = Operation(Input)?;
        let Data = match Name {
            "Search" => self.Search(Resolved, Asked).await?,
            "Read" => self.Read(Resolved, Asked).await?,
            "Download" => self.Download(Resolved, Asked).await?,
            "Identity" => self.Identity(Resolved).await?,
            "Send" => self.Submit(Resolved, Asked).await?,
            _ => self.Changes(Resolved, Asked).await?,
        };
        Ok(Output(Data))
    }
}

#[async_trait::async_trait]
impl CapabilityDriver for Jmap {
    fn Service(&self) -> ArmillaryServerPorts::CapabilityService {
        ArmillaryServerPorts::CapabilityService::MailAccount
    }
    fn Manifest(&self) -> DriverManifest {
        DriverManifest {
            PromptCacheSeconds: None,
            NativeTools: None,
            ModelRecipes: None,
            Id: DriverId.into(),
            Family: Some(DriverId.into()),
            Version: "1.0.0".into(),
            Protocol: DriverId.into(),
            Capabilities: vec![MailCapability.into()],
            RemoteCancellation: false,
            InstanceParametersSchema: Some(crate::Configuration::InstanceParameters(&[])),
            ModelParametersSchema: None,
        }
    }
    fn ImplementationDigest(&self) -> String {
        Digest(format!("{DriverId}:armillaryCapabilities").as_bytes())
    }
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
        let Endpoint = Instance.Endpoint.trim();
        if !(Endpoint.starts_with("https://") || Endpoint.starts_with("http://")) {
            return Err(Fault::New(
                "Instance.Endpoint",
                "A mailbox is the address of a JMAP service",
            ));
        }
        Ok(())
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        self.ValidateInstance(Instance)?;
        let Account = self.Open(Instance).await?;
        let Answer = self
            .Call(
                &Account,
                json!([
                    ["Identity/get", {"accountId": Account.Id, "ids": null}, "i"],
                    ["Mailbox/get", {"accountId": Account.Id, "ids": null, "properties": ["id", "name", "role", "totalEmails", "unreadEmails"]}, "f"]
                ]),
            )
            .await?;
        let Identities: Vec<Value> = Answer[0]["list"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|Entry| {
                let mut Identity = json!({"Email": Entry["email"].as_str()?});
                if let Some(Name) = Entry["name"]
                    .as_str()
                    .filter(|Name| !Name.trim().is_empty())
                {
                    Identity["Name"] = json!(Name);
                }
                Some(Identity)
            })
            .collect();
        let Folders: Vec<Value> = Answer
            .get(1)
            .and_then(|Got| Got["list"].as_array())
            .into_iter()
            .flatten()
            .map(|Entry| {
                json!({
                    "Id": Entry["role"].as_str().or(Entry["name"].as_str()).unwrap_or_default(),
                    "Name": Entry["name"],
                    "Role": Entry["role"],
                    "Messages": Entry["totalEmails"],
                    "Unread": Entry["unreadEmails"],
                })
            })
            .collect();
        Ok(json!({
            "Reachable": true,
            "Models": [],
            "CapabilitiesVerified": false,
            "Driver": Instance.Driver,
            "Account": Account.Username,
            "Identities": Identities,
            "Collections": Folders,
        }))
    }
    fn Validate(&self, Resolved: &ResolvedCapability) -> Result<()> {
        self.ValidateInstance(&Resolved.Instance)?;
        if Resolved.Capability.Id != MailCapability
            || Resolved.Capability.Version != "1.0.0"
            || Resolved.Capability.Streaming
        {
            return Err(Fault::New(
                "Capability.Unsupported",
                "Driver does not implement this capability version or effect",
            ));
        }
        for (Key, Value) in Resolved
            .Binding
            .Parameters
            .as_object()
            .into_iter()
            .flatten()
        {
            let Valid = match Key.as_str() {
                "Description" => Value
                    .as_str()
                    .is_some_and(|Text| !Text.trim().is_empty() && Text.chars().count() <= 1024),
                "Identity" => Value
                    .as_str()
                    .is_some_and(|Email| Email.contains('@') && Email.len() <= 320),
                "Mailboxes" => Value.as_array().is_some_and(|Names| {
                    !Names.is_empty()
                        && Names.len() <= 64
                        && Names.iter().all(|Name| {
                            Name.as_str()
                                .is_some_and(|Name| !Name.trim().is_empty() && Name.len() <= 256)
                        })
                }),
                _ => false,
            };
            if !Valid {
                return Err(UnsupportedParameter(Key));
            }
        }
        Ok(())
    }
    fn Preflight(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<String> {
        self.Validate(Resolved)?;
        Operation(Input)?;
        Ok(ArmillaryServerPorts::StableJson::Digest(&json!({
            "Endpoint": Resolved.Instance.Endpoint,
            "Parameters": Resolved.Binding.Parameters,
            "Input": Input,
        })))
    }
    fn SupportsService(&self) -> bool {
        true
    }
    async fn Invoke(
        &self,
        Context: &ArmillaryServerPorts::SessionContext,
        Resolved: &ResolvedCapability,
        _CallId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        tokio::select! {
            biased;
            _ = Context.Control.Cancel.cancelled() => Err(Fault::Cancelled()),
            Answer = self.Answer(Resolved, Input) => Answer,
        }
    }
    async fn InvokeService(
        &self,
        Cancel: &CancellationToken,
        Resolved: &ResolvedCapability,
        _WorkId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        tokio::select! {
            biased;
            _ = Cancel.cancelled() => Err(Fault::Cancelled()),
            Answer = self.Answer(Resolved, Input) => Answer,
        }
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn AMessageListsItsAddressesAndWhetherItWasRead() {
        let Row = Summary(&json!({
            "id": "M1", "threadId": "T1",
            "from": [{"name": "Operator", "email": "operator@example.com"}, {"email": "broken"}],
            "to": [{"email": "sender@local.internal"}],
            "subject": "Hello", "receivedAt": "2026-12-12T10:00:00Z",
            "keywords": {"$seen": true}, "preview": "Hi", "attachments": [{}, {}],
        }));
        assert_eq!(
            Row["From"],
            json!([{"Email": "operator@example.com", "Name": "Operator"}])
        );
        assert_eq!(Row["Unread"], json!(false));
        assert_eq!(Row["Attachments"], json!(2));
    }

    #[test]
    fn TextIsCutOnACharacterBoundary() {
        assert_eq!(Cut("abc", 8), ("abc", false));
        assert_eq!(Cut("日本語", 4), ("日", true));
    }

    #[test]
    fn ACallNamesExactlyOneKnownOperation() {
        assert!(Operation(&json!({"Search": {}})).is_ok());
        assert!(Operation(&json!({"Search": {}, "Read": {}})).is_err());
        assert!(Operation(&json!({"Delete": {}})).is_err());
    }
}
