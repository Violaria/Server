use super::Wire::{Decode, Read, Send};
use super::*;
use ArmillaryProtocol::ModelCallStatus::*;
use ArmillaryServerPorts::ModelOutcome;

fn Via<'a>(C: &'a InferenceContext<'_>) -> &'a [String] {
    match C.Owner {
        InferenceOwner::Call(Call) => &Call.Via,
        InferenceOwner::Session(_) => &[],
    }
}
fn Verify(C: &InferenceContext<'_>, Call: &ModelCall, Id: Option<&str>) -> Result<()> {
    if Id.is_some_and(|Id| Id != Call.Id)
        || Call.Model.Route.Id != C.Binding.ProviderModel
        || Call.Model.Route.Revision != Contract(C.Binding)?.Revision
    {
        return Err(Error("Unexpected remote call identity"));
    }
    Ok(())
}
fn Usage(Call: &ModelCall) -> GatewayUsage {
    let mut U = match &Call.Usage {
        Some(Usage) => Usage.clone(),
        None => GatewayUsage {
            Quantities: vec![],
            ReportedTier: None,
            Raw: None,
        },
    };
    // Raw provider fields are untrusted; only the remote ledger states a cost.
    U.Raw = Some(std::collections::BTreeMap::from([
        ("ArmillaryCost".into(), json!(Call.Cost)),
        ("ArmillaryCall".into(), json!(Call.Id)),
    ]));
    U
}
fn FailedCall(Call: &ModelCall) -> Fault {
    match Call.Error.as_ref().map(|E| E.Code.as_str()) {
        Some(Code @ ("Gateway.LoopDetected" | "Gateway.HopExceeded")) => {
            Fault::New(Code, "Remote forwarding chain rejected")
        }
        _ => Error("Remote call ended without a completed response"),
    }
}
// A direct API call has no Session journal to run cancellation cleanup.
struct CancelGuard<'a> {
    Context: &'a InferenceContext<'a>,
    Request: Option<reqwest::RequestBuilder>,
}
impl Drop for CancelGuard<'_> {
    fn drop(&mut self) {
        if self.Context.Control.Cancel.is_cancelled()
            && let Some(Request) = self.Request.take()
        {
            tokio::spawn(async move {
                if let Err(Failure) = Send(Request, std::time::Duration::from_secs(10)).await {
                    eprintln!("Direct remote cancellation failed: {}", Failure.Code)
                }
            });
        }
    }
}
impl ArmillaryDriver {
    async fn Fetch(&self, C: &InferenceContext<'_>, Id: &str, Cancel: bool) -> Result<ModelCall> {
        let mut Path = vec!["Calls", Id];
        if Cancel {
            Path.push("Cancel")
        }
        let R = self.Request(C.Instance, Via(C), &Path, Cancel).await?;
        let Limit = Idle(C)?;
        let Call = Decode("ModelCall", Read(Send(R, Limit).await?, Limit).await?)?;
        Verify(C, &Call, Some(Id))?;
        Ok(Call)
    }
    pub(super) async fn Reconcile(
        &self,
        C: &InferenceContext<'_>,
        O: &ModelOperationResult,
        Cancel: bool,
    ) -> Result<RemoteOperationResult> {
        if O.Origin != Origin(C, Format)? {
            return Err(Error("Unexpected remote operation origin"));
        }
        let Call = self.Fetch(C, &O.RemoteId, Cancel).await?;
        let Response = json!(Call).to_string();
        let Usage = Usage(&Call);
        let Origin = O.Origin.clone();
        let RemoteId = O.RemoteId.clone();
        Ok(match Call.Status {
            Queued | Running => RemoteOperationResult::Pending {
                Operation: O.clone(),
                Response,
            },
            Completed => RemoteOperationResult::Completed(Box::new(RemoteCompletion {
                Output: self.Output(C, &Call).await?,
                Receipt: RemoteTermination {
                    Origin,
                    RemoteId,
                    State: "Completed".into(),
                    Response,
                    Usage,
                },
            })),
            Failed | Cancelled => RemoteOperationResult::Terminated {
                Origin,
                RemoteId,
                State: if Call.Status == Cancelled {
                    "Cancelled"
                } else {
                    "Failed"
                }
                .into(),
                Response,
                Usage,
            },
            Unknown => return Err(FailedCall(&Call)),
        })
    }
    pub(super) async fn Create(
        &self,
        C: &InferenceContext<'_>,
        M: &[Message],
        Tools: &[ToolSpec],
        Remaining: u64,
        E: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        let Body = self.Body(C, M, Tools, Remaining).await?;
        let Key = E
            .AttemptId()
            .ok_or_else(|| Error("Missing gateway attempt identity"))?;
        let Request = self
            .Request(
                C.Instance,
                Via(C),
                &["Models", &C.Binding.ProviderModel, "Calls"],
                true,
            )
            .await?
            .header("Accept", "text/event-stream")
            .header("Idempotency-Key", Key)
            .json(&Body);
        let Limit = Idle(C)?;
        let mut Response = Send(Request, Limit).await?;
        let mut Parser = Stream::Sse::WithLimit(MaxBytes);
        let mut Operation = None::<ModelOperationResult>;
        let mut Cancel = CancelGuard {
            Context: C,
            Request: None,
        };
        let mut Received = 0;
        while let Ok(Ok(Some(Chunk))) = tokio::time::timeout(Limit, Response.chunk()).await {
            Received += Chunk.len();
            if Received > MaxBytes {
                break;
            }
            for Frame in Parser.Push(&Chunk)? {
                let Event: ModelCallEvent = Decode(
                    "ModelCallEvent",
                    serde_json::from_str(&Frame.Data).map_err(|_| Error("Invalid call event"))?,
                )?;
                if let Some(Call) = Event.Call {
                    Verify(C, &Call, Operation.as_ref().map(|O| O.RemoteId.as_str()))?;
                    if Operation.is_none() {
                        let O = ModelOperationResult {
                            Kind: "Operation".into(),
                            Origin: Origin(C, Format)?,
                            RemoteId: Call.Id.clone(),
                            State: "Running".into(),
                            Cursor: None,
                        };
                        if E.JournalsOperations() {
                            E.RemoteOperation(&O).await?
                        } else {
                            Cancel.Request = Some(
                                self.Request(
                                    C.Instance,
                                    Via(C),
                                    &["Calls", &Call.Id, "Cancel"],
                                    true,
                                )
                                .await?,
                            )
                        }
                        Operation = Some(O);
                    }
                    if !matches!(Call.Status, Queued | Running) {
                        Cancel.Request = None;
                        E.Usage(&Usage(&Call)).await?;
                        if Call.Status != Completed {
                            return Err(FailedCall(&Call));
                        }
                        return self.Output(C, &Call).await.map(Into::into);
                    }
                }
                if let Some(Delta) = Event.Delta
                    && let Some(Text) = Delta.Text
                {
                    let Kind = match Delta.Kind.as_str() {
                        "Text" => "Model.Text",
                        "Reasoning" => "Model.Reasoning",
                        _ => return Err(Error("Invalid delta kind")),
                    };
                    E.Emit(Kind, json!({"Text":Text})).await?;
                }
            }
        }
        let O = Operation.ok_or_else(|| Error("Remote stream closed before acknowledgement"))?;
        if E.JournalsOperations() {
            return Ok(ModelOutcome {
                Result: ArmillaryProtocol::ModelInferenceResult::Operation(O),
                OutputTokens: 0,
            });
        }
        // No second POST after a lost stream, even if the final GET fails.
        loop {
            let Call = self.Fetch(C, &O.RemoteId, false).await?;
            if !matches!(Call.Status, Queued | Running) {
                Cancel.Request = None;
                E.Usage(&Usage(&Call)).await?;
                if Call.Status != Completed {
                    return Err(FailedCall(&Call));
                }
                return self.Output(C, &Call).await.map(Into::into);
            }
            tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        }
    }
}
