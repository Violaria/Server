//! Stable evidence lives in Session artifacts; model-facing excerpts stay small.
use super::*;
use ArmillaryServerPorts::{
    ArtifactPublisher,
    Research::{PageOutput, SearchOutput},
};

pub(super) struct Source<'a> {
    pub Context: &'a SessionContext,
    pub Call: &'a ToolCall,
    pub RequestId: &'a str,
    pub Owner: ResearchCallOwner,
}
pub(super) struct Evidence {
    pub Reference: ArtifactRef,
    pub Artifacts: Vec<ArtifactRef>,
    pub Inline: Value,
    pub WireBytes: u64,
    pub DecodedBytes: u64,
    pub IsError: bool,
}
fn Now() -> u64 {
    chrono::Utc::now().timestamp_millis().max(0) as u64
}
fn Prefix(Text: &str, Max: usize) -> &str {
    let mut End = Text.len().min(Max);
    while !Text.is_char_boundary(End) {
        End -= 1;
    }
    &Text[..End]
}
impl ResearchTools {
    async fn PublishEvidence(
        &self,
        Source: &Source<'_>,
        Name: &str,
        Value: &Value,
    ) -> Result<ArtifactRef> {
        ValidateDocument(Name, Value).map_err(|Error| Fault::New("Research.Evidence", Error))?;
        let Bytes = StableJson::ToVec(Value).expect("JSON");
        if Bytes.len() > 20 * 1024 * 1024 {
            return Err(Fault::New(
                "Research.Evidence",
                "Research evidence exceeds its artifact limit",
            ));
        }
        self.Store.Publish(&ArmillaryServerPorts::SessionArtifacts(&Source.Context.SessionId), &Bytes, "application/json", json!({"Kind":Name,"RequestId":Source.RequestId,"CallId":Source.Call.Id,"Owner":Source.Owner})).await
    }
    pub(super) async fn SearchEvidence(
        &self,
        Source: &Source<'_>,
        Binding: &ResolvedWebSearch,
        Request: &ResearchSearchRequest,
        Output: SearchOutput,
    ) -> Result<Evidence> {
        if Output.WireBytes > Binding.Scope.MaxWireBytes
            || Output.Native.len() as u64 > Binding.Scope.MaxDecodedBytes
        {
            return Err(Fault::New(
                "Research.ByteLimit",
                "Search provider exceeded its response allowance",
            ));
        }
        let DecodedBytes = Output.Native.len() as u64;
        let Native = self.Store.Publish(&ArmillaryServerPorts::SessionArtifacts(&Source.Context.SessionId), &Output.Native, "application/json", json!({"Kind":"Research.Search.Native","RequestId":Source.RequestId,"Provider":Binding.Instance.Provider})).await?;
        let Evidence = ResearchSearchEvidence {
            Id: Source.RequestId.into(),
            SessionId: Source.Context.SessionId.clone(),
            CallId: Source.Call.Id.clone(),
            Instance: VersionRef {
                Id: Binding.Instance.Id.clone(),
                Revision: Binding.Instance.Revision,
            },
            Recipe: VersionRef {
                Id: Binding.Recipe.Id.clone(),
                Revision: Binding.Recipe.Revision,
            },
            Provider: Binding.Instance.Provider.clone(),
            Query: Request.Query.clone(),
            EffectiveParameters: serde_json::from_value(Output.EffectiveParameters).map_err(
                |_| Fault::New("Research.Evidence", "Search parameters must be an object"),
            )?,
            RetrievedAt: Now(),
            Results: Output.Results,
            PartialErrors: Output.PartialErrors,
            Native: Native.clone(),
            Truncated: Output.Truncated,
            Owner: Some(Source.Owner.clone()),
        };
        let Reference = self
            .PublishEvidence(Source, "ResearchSearchEvidence", &json!(Evidence))
            .await?;
        let Total = Evidence.Results.len();
        // Preserve complete native/error/parameter data in the evidence artifact.
        let mut Inline = json!({"Kind":"Search","Evidence":Reference,"Query":Evidence.Query,"Provider":Evidence.Provider,"Results":Evidence.Results,"TotalResults":Total,"PartialErrorCount":Evidence.PartialErrors.len(),"Truncated":Evidence.Truncated});
        while StableJson::ToVec(&Inline).expect("JSON").len() > crate::Limits::ResearchResultBytes {
            if Inline["Results"]
                .as_array_mut()
                .expect("results")
                .pop()
                .is_none()
            {
                return Err(Fault::New(
                    "Research.Evidence",
                    "Search metadata exceeds its inline limit",
                ));
            }
            Inline["Truncated"] = json!(true);
        }
        Inline["ReturnedResults"] = json!(Inline["Results"].as_array().expect("results").len());
        Ok(Evidence {
            Reference: Reference.clone(),
            Artifacts: vec![Native, Reference],
            Inline,
            WireBytes: Output.WireBytes,
            DecodedBytes,
            IsError: false,
        })
    }
    pub(super) async fn PageEvidence(
        &self,
        Source: &Source<'_>,
        Scope: &ResearchScope,
        Output: PageOutput,
    ) -> Result<Evidence> {
        if Output.WireBytes > Scope.MaxWireBytes
            || Output.DecodedBytes > Scope.MaxDecodedBytes
            || Output.Raw.len() as u64 > Scope.MaxWireBytes
            || Output.Text.len() as u64 > Scope.MaxTextBytes
        {
            return Err(Fault::New(
                "Research.ByteLimit",
                "Page reader exceeded its response allowance",
            ));
        }
        // Never serve fetched HTML as executable same-origin content.
        let Raw = self.Store.Publish(&ArmillaryServerPorts::SessionArtifacts(&Source.Context.SessionId), &Output.Raw, "application/octet-stream", json!({"Kind":"Research.Page.Raw","RequestId":Source.RequestId,"OriginalMediaType":Output.MediaType,"ContentEncoding":Output.ContentEncoding,"Url":Output.FinalUrl})).await?;
        let Text = self.Store.Publish(&ArmillaryServerPorts::SessionArtifacts(&Source.Context.SessionId), Output.Text.as_bytes(), "text/plain", json!({"Kind":"Research.Page.Text","RequestId":Source.RequestId,"Parser":Output.Parser})).await?;
        let Evidence = ResearchPageEvidence {
            Id: Source.RequestId.into(),
            SessionId: Source.Context.SessionId.clone(),
            CallId: Source.Call.Id.clone(),
            Scope: VersionRef {
                Id: Scope.Id.clone(),
                Revision: Scope.Revision,
            },
            OriginalUrl: Output.OriginalUrl,
            FinalUrl: Output.FinalUrl,
            Hops: Output.Hops,
            RetrievedAt: Now(),
            Status: Output.Status.into(),
            MediaType: Output.MediaType,
            Etag: Output.Etag,
            LastModified: Output.LastModified,
            Raw: Raw.clone(),
            TextArtifact: Some(Text.clone()),
            Parser: Output.Parser,
            Text: ResearchTextSpan {
                Start: 0,
                End: Output.Text.len() as u64,
                Text: Output.Text,
            },
            Truncated: Output.Truncated,
            UnsupportedReason: Output.UnsupportedReason,
            ContentEncoding: Output.ContentEncoding,
            Owner: Some(Source.Owner.clone()),
        };
        let Reference = self
            .PublishEvidence(Source, "ResearchPageEvidence", &json!(Evidence))
            .await?;
        // Escaped JSON can be up to six bytes per source byte.
        let Excerpt = Prefix(&Evidence.Text.Text, 8192);
        let Inline = json!({"Kind":"Page","Evidence":Reference,"Url":Evidence.FinalUrl,"Status":Evidence.Status,"MediaType":Evidence.MediaType,"RetrievedAt":Evidence.RetrievedAt,"Text":{"Start":0,"End":Excerpt.len(),"Text":Excerpt},"TotalTextBytes":Evidence.Text.End,"Truncated":Evidence.Truncated || Excerpt.len() < Evidence.Text.Text.len(),"UnsupportedReason":Evidence.UnsupportedReason});
        Ok(Evidence {
            Reference: Reference.clone(),
            Artifacts: vec![Raw, Text, Reference],
            Inline,
            WireBytes: Output.WireBytes,
            DecodedBytes: Output.DecodedBytes,
            IsError: Output.Status >= 400 || Evidence.UnsupportedReason.is_some(),
        })
    }
}

/// Include receipts and artifact metadata in the existing private-journal cap.
pub(super) fn BoundResult(Result: &mut ToolResult) -> Result<()> {
    while StableJson::ToVec(Result).expect("result").len() > crate::Limits::ResearchResultBytes {
        if let Some(Results) = Result
            .Content
            .get_mut("Results")
            .and_then(Value::as_array_mut)
        {
            if Results.pop().is_none() {
                return Err(Fault::New(
                    "Research.ResultLimit",
                    "Research metadata exceeds its journal allowance",
                ));
            }
            Result.Content["ReturnedResults"] = json!(Results.len());
        } else if let Some(Text) = Result.Content.pointer("/Text/Text").and_then(Value::as_str) {
            if Text.is_empty() {
                return Err(Fault::New(
                    "Research.ResultLimit",
                    "Research metadata exceeds its journal allowance",
                ));
            }
            let Shorter = Prefix(Text, Text.len() / 2).to_string();
            Result.Content["Text"]["End"] = json!(Shorter.len());
            Result.Content["Text"]["Text"] = json!(Shorter);
        } else {
            return Err(Fault::New(
                "Research.ResultLimit",
                "Research result has no bounded excerpt",
            ));
        }
        Result.Content["Truncated"] = json!(true);
    }
    Ok(())
}
