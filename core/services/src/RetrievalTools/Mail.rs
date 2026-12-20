//! MailSearch, MailRead and MailSend: the mailbox a Session's Recipe binds.
//! Every call reaches the mailbox through its capability binding; each step of
//! a call is a gateway operation of its own, so a replayed call reads the
//! answers it already had and sends at most one message.
use super::*;
use ArmillaryProtocol::{
    MailAddress, MailReadInput, MailSearchInput, MailSendInput, MailSendPreview, ToolPreview,
};

pub(super) const MailSearch: &str = "MailSearch";
pub(super) const MailRead: &str = "MailRead";
pub(super) const MailSend: &str = "MailSend";
pub(super) const MailNames: &[&str] = &[MailSearch, MailRead, MailSend];
/// The capability of a mailbox.
pub(crate) const MailCapability: &str = "Mail.Box";
/// The beginning of a body an approval shows.
const BodyPreview: usize = 4096;

/// The mailbox a Session's Recipe binds: its alias and binding.
pub(super) fn Mailbox(Snapshot: &SessionSnapshot) -> Option<(&String, &ResolvedCapability)> {
    Snapshot
        .CapabilityBindings
        .iter()
        .flatten()
        .find(|(_, Resolved)| Resolved.Capability.Id == MailCapability)
}
fn Address(Value: &Value) -> Option<MailAddress> {
    serde_json::from_value(Value.clone()).ok()
}
fn Emails(Value: &Value) -> Vec<String> {
    Value
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|Entry| Entry["Email"].as_str().map(str::to_owned))
        .collect()
}
fn Plain(Email: &str) -> MailAddress {
    MailAddress {
        Name: None,
        Email: Email.to_owned(),
    }
}
/// The subject of a reply to a message with `subject`.
fn Reply(Subject: &str) -> String {
    let Trimmed = Subject.trim();
    if Trimmed
        .get(..3)
        .is_some_and(|Head| Head.eq_ignore_ascii_case("re:"))
    {
        Trimmed.to_owned()
    } else {
        format!("Re: {Trimmed}")
    }
}

impl RetrievalTools {
    pub(super) fn MailSpec(
        &self,
        Snapshot: Option<&SessionSnapshot>,
        Name: &str,
    ) -> Option<ToolSpec> {
        let mut Description = self.Descriptions.get(Name)?.clone();
        if let Some(Snapshot) = Snapshot {
            let (_, Box) = Mailbox(Snapshot)?;
            if let Some(About) = Box.Binding.Parameters["Description"].as_str() {
                Description.push_str("\n\n");
                Description.push_str(About);
            }
        }
        let (Input, Effect, Approval, Side) = match Name {
            MailSearch => (
                "MailSearchInput",
                "Mail.Search",
                ArmillaryProtocol::ToolApprovalKind::Never,
                SideEffect::None,
            ),
            MailRead => (
                "MailReadInput",
                "Mail.Read",
                ArmillaryProtocol::ToolApprovalKind::Never,
                SideEffect::None,
            ),
            _ => (
                "MailSendInput",
                "Mail.Send",
                ArmillaryProtocol::ToolApprovalKind::Effect,
                SideEffect::Idempotent,
            ),
        };
        let Schema = serde_json::from_str::<Value>(ArmillaryProtocol::ProtocolSchema)
            .expect("JSON")["$defs"][Input]
            .clone();
        Some(ToolSpec {
            Freeform: None,
            Name: Name.into(),
            ImplementationDigest: Digest(
                &ArmillaryServerPorts::StableJson::ToVec(&json!({
                    "Version":"MailTools",
                    "Name":Name,
                    "Schema":Schema,
                    "Description":Description,
                }))
                .expect("JSON"),
            ),
            Description,
            InputSchema: Schema,
            OutputSchema: json!({"type":"object"}),
            SideEffect: Side,
            // What a mailbox holds is not collected into an archive.
            Attributes: ArmillaryServerPorts::ToolAttributePolicy::Declared(
                Effect,
                Approval,
                ArmillaryProtocol::ToolScope::Both,
            ),
        })
    }
    pub(super) fn MailValidated(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
    ) -> Result<ToolSpec> {
        let Spec = self
            .MailSpec(Some(&Context.Snapshot), &Call.Name)
            .ok_or_else(|| {
                Fault::New("Tool.Unavailable", "This Session's Recipe binds no mailbox")
            })?;
        let Name = match Call.Name.as_str() {
            MailSearch => "MailSearchInput",
            MailRead => "MailReadInput",
            _ => "MailSendInput",
        };
        ValidateDocument(Name, &Call.Arguments).map_err(Invalid)?;
        Ok(Spec)
    }
    /// One step of a call: the answer of the mailbox to `input`.
    async fn Ask(
        &self,
        Context: &SessionContext,
        Authority: &DispatchAuthority,
        Call: &ToolCall,
        Step: &str,
        Input: Value,
    ) -> Result<Value> {
        let (Name, Box) = Mailbox(&Context.Snapshot).ok_or_else(|| {
            Fault::New("Tool.Unavailable", "This Session's Recipe binds no mailbox")
        })?;
        let Operation = format!("{}.{Step}", Call.Id);
        let Output = self
            .Capabilities
            .CallGoverned(
                CapabilityRouting::CapabilityInvocation {
                    Context: Some(Context),
                    Consumer: CapabilityRouting::Consumer(&Authority.Owner)?,
                    Authority,
                    Operation: &Operation,
                    Fingerprint: None,
                },
                Box,
                &Input,
                &Context.Control.Cancel,
            )
            .await
            .map_err(|Error| Error.Param("Mailbox", Name.clone()))?;
        Ok(Output.Data)
    }
    /// What a `MailSend` call sends: the identity, the recipients a reply
    /// resolves to and the subject, with the beginning of the body.
    async fn Planned(
        &self,
        Context: &SessionContext,
        Authority: &DispatchAuthority,
        Call: &ToolCall,
    ) -> Result<(MailSendPreview, Option<Value>)> {
        let Input: MailSendInput = serde_json::from_value(Call.Arguments.clone())
            .map_err(|Error| Invalid(Error.to_string()))?;
        let (Name, _) = Mailbox(&Context.Snapshot).expect("validated");
        let Identity = self
            .Ask(Context, Authority, Call, "identity", json!({"Identity":{}}))
            .await?;
        let From = Address(&Identity["From"])
            .ok_or_else(|| Fault::New("Mail.NotFound", "The account has no sending identity"))?;
        let mut To = Input
            .To
            .as_ref()
            .map_or_else(Default::default, Clone::clone);
        let mut Subject = Input.Subject.clone();
        let Original = match &Input.ReplyTo {
            Some(Id) => {
                let Original = self
                    .Ask(
                        Context,
                        Authority,
                        Call,
                        "original",
                        json!({"Read":{"Id":Id,"MaxBytes":1024}}),
                    )
                    .await?;
                if To.is_empty() {
                    To = Emails(&Original["ReplyTo"]);
                    if To.is_empty() {
                        To = Emails(&Original["From"]);
                    }
                }
                Subject.get_or_insert_with(|| Reply(crate::MailText(&Original["Subject"])));
                Some(Original)
            }
            None => None,
        };
        if To.is_empty() {
            return Err(Invalid("MailSend needs a recipient".into()));
        }
        let Body: String = Input.Body.chars().take(BodyPreview).collect();
        let Truncated = Body.len() < Input.Body.len();
        Ok((
            MailSendPreview {
                Mailbox: Name.clone(),
                From,
                To: To.iter().map(|Email| Plain(Email)).collect(),
                Cc: Input
                    .Cc
                    .iter()
                    .flatten()
                    .map(|Email| Plain(Email))
                    .collect(),
                Subject: Subject.unwrap_or_default(),
                Body,
                Truncated: Truncated.then_some(true),
                ReplyTo: Input.ReplyTo.clone(),
            },
            Original,
        ))
    }
    fn MailAuthority(
        Context: &SessionContext,
        Events: Option<&dyn EventSink>,
    ) -> DispatchAuthority {
        Events
            .and_then(|Events| Events.ExecutionAuthority())
            .unwrap_or_else(|| DispatchAuthority {
                Owner: GatewayCallOwner::Run(GatewayRunOwner {
                    Kind: "Run".into(),
                    SessionId: Context.SessionId.clone(),
                    RunId: Context.RunId.clone(),
                    AgentExecutionId: None,
                }),
                Fence: None,
            })
    }
    pub(super) async fn MailPreview(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
    ) -> Result<Option<ToolPreview>> {
        self.MailValidated(Context, Call)?;
        if Call.Name != MailSend {
            return Ok(None);
        }
        let Authority = Self::MailAuthority(Context, None);
        let (Preview, _) = self.Planned(Context, &Authority, Call).await?;
        Ok(Some(ArmillaryServerPorts::MailPreview(Preview)))
    }
    pub(super) async fn MailInvoke(
        &self,
        Context: &SessionContext,
        Call: &ToolCall,
        Preview: Option<&ToolPreview>,
        Events: &dyn EventSink,
    ) -> Result<ToolResult> {
        self.MailValidated(Context, Call)?;
        if Context.Control.Cancel.is_cancelled() {
            return Err(Fault::Cancelled());
        }
        let Authority = Self::MailAuthority(Context, Some(Events));
        let (Name, _) = Mailbox(&Context.Snapshot).expect("validated");
        match Call.Name.as_str() {
            MailSearch => {
                let Input: MailSearchInput =
                    serde_json::from_value(Call.Arguments.clone()).expect("validated");
                let Found = self
                    .Ask(Context, &Authority, Call, "search", json!({"Search":Input}))
                    .await?;
                Ok(Result(
                    Call,
                    json!({"Mailbox":Name,"Messages":Found["Messages"],"Untrusted":true}),
                ))
            }
            MailRead => {
                let Input: MailReadInput =
                    serde_json::from_value(Call.Arguments.clone()).expect("validated");
                let mut Asked = json!({"Id":Input.Id,"Seen":true});
                if let Some(Bytes) = Input.MaxBytes {
                    Asked["MaxBytes"] = json!(Bytes);
                }
                let Message = self
                    .Ask(Context, &Authority, Call, "read", json!({"Read":Asked}))
                    .await?;
                let Attachments: Vec<Value> = Message["Attachments"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .map(
                        |Part| json!({"Name":Part["Name"],"Type":Part["Type"],"Size":Part["Size"]}),
                    )
                    .collect();
                let mut Read = json!({
                    "Mailbox":Name,
                    "Id":Message["Id"],
                    "ThreadId":Message["ThreadId"],
                    "From":Message["From"],
                    "To":Message["To"],
                    "Cc":Message["Cc"],
                    "Subject":Message["Subject"],
                    "ReceivedAt":Message["ReceivedAt"],
                    "Text":Message["Text"],
                    "Attachments":Attachments,
                    "Untrusted":true,
                });
                if let Some(Id) = Message["MessageId"].as_str().filter(|Id| !Id.is_empty()) {
                    Read["MessageId"] = json!(Id);
                }
                if Message["Truncated"] == true {
                    Read["Truncated"] = json!(true);
                }
                Ok(Result(Call, Read))
            }
            _ => {
                // The approved preview names what is sent; the steps it was
                // planned with are read again from the gateway's answers.
                let (Planned, Original) = self.Planned(Context, &Authority, Call).await?;
                if let Some(ToolPreview::Mail(Approved)) = Preview
                    && Approved.Mail != Planned
                {
                    return Err(Fault::New(
                        "Tool.PreviewChanged",
                        "The message differs from the approved one",
                    ));
                }
                let Input: MailSendInput =
                    serde_json::from_value(Call.Arguments.clone()).expect("validated");
                let MessageId = format!(
                    "call-{}@armillary",
                    &Digest(
                        &ArmillaryServerPorts::StableJson::ToVec(&json!({
                            "Session":Context.SessionId,
                            "Owner":Authority.Owner,
                            "Call":Call.Id,
                        }))
                        .expect("JSON")
                    )[..32]
                );
                let mut Message = json!({
                    "To": Planned.To.iter().map(|Address| &Address.Email).collect::<Vec<_>>(),
                    "Cc": Planned.Cc.iter().map(|Address| &Address.Email).collect::<Vec<_>>(),
                    "Subject": Planned.Subject,
                    "Body": Input.Body,
                    "MessageId": &MessageId,
                });
                if let Some(Original) = &Original
                    && let Some(Parent) = Original["MessageId"].as_str().filter(|Id| !Id.is_empty())
                {
                    let mut References: Vec<Value> = Original["References"]
                        .as_array()
                        .map_or_else(Default::default, Clone::clone);
                    References.push(json!(Parent));
                    Message["InReplyTo"] = json!([Parent]);
                    Message["References"] = json!(References);
                }
                let Sent = self
                    .Ask(Context, &Authority, Call, "send", json!({"Send":Message}))
                    .await?;
                let Id = crate::MailText(&Sent["Id"]);
                if Id.is_empty() {
                    return Err(Fault::New(
                        "Mail.Rejected",
                        "The mail service returned no message",
                    ));
                }
                // The receipt confirms the message the approval named.
                let Receipt = ArmillaryProtocol::MailReceipt {
                    Preview: ArmillaryServerPorts::MailPreview(Planned.clone()),
                    Id: Id.to_owned(),
                    ThreadId: Sent["ThreadId"].as_str().map(str::to_owned),
                    MessageId: MessageId.clone(),
                    Existing: (Sent["Existing"] == true).then_some(true),
                };
                let mut Done = Result(
                    Call,
                    json!({
                        "Mailbox":Name,
                        "Id":Sent["Id"],
                        "ThreadId":Sent["ThreadId"],
                        "MessageId":Sent["MessageId"],
                        "From":Planned.From,
                        "To":Planned.To,
                        "Cc":Planned.Cc,
                        "Subject":Planned.Subject,
                    }),
                );
                Done.Receipt = Some(Receipt.into());
                Ok(Done)
            }
        }
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    #[test]
    fn MailToolInputsStayWithinTheirBounds() {
        let Accepts = |Name: &str, Value: Value| ValidateDocument(Name, &Value).is_ok();
        let Many: Vec<String> = (0..21).map(|N| format!("a{N}@local.internal")).collect();
        assert!(Accepts(
            "MailSendInput",
            json!({"To":["a@local.internal"],"Body":"x"})
        ));
        assert!(Accepts("MailSendInput", json!({"ReplyTo":"m1","Body":"x"})));
        assert!(Accepts(
            "MailSendInput",
            json!({"To":&Many[..20],"Body":"x"})
        ));
        assert!(!Accepts("MailSendInput", json!({"To":Many,"Body":"x"})));
        assert!(!Accepts(
            "MailSendInput",
            json!({"To":["a@local.internal"]})
        ));
        assert!(!Accepts(
            "MailSendInput",
            json!({"To":["a@local.internal"],"Body":""})
        ));
        assert!(!Accepts(
            "MailSendInput",
            json!({"To":["Operator <a@b.c>"],"Body":"x"})
        ));
        assert!(!Accepts(
            "MailSendInput",
            json!({"To":["a@b.c"],"Body":"x".repeat(262_145)})
        ));
        assert!(!Accepts(
            "MailSendInput",
            json!({"To":["a@b.c"],"Body":"x","Bcc":["d@e.f"]})
        ));
        assert!(Accepts(
            "MailSearchInput",
            json!({"Folder":"inbox","Limit":20})
        ));
        assert!(!Accepts("MailSearchInput", json!({"Limit":21})));
        assert!(Accepts(
            "MailReadInput",
            json!({"Id":"m1","MaxBytes":262_144})
        ));
        assert!(!Accepts(
            "MailReadInput",
            json!({"Id":"m1","MaxBytes":262_145})
        ));
        assert!(!Accepts("MailReadInput", json!({"Id":"m1","MaxBytes":100})));
    }

    #[test]
    fn AReplyKeepsOneRePrefix() {
        assert_eq!(Reply("Hello"), "Re: Hello");
        assert_eq!(Reply("RE: Hello"), "RE: Hello");
        assert_eq!(Reply("  "), "Re: ");
    }
}
