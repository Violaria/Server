//! Stable evidence lives in Session artifacts; model-facing excerpts stay small.
use super::*;
use ArmillaryCore::{
    ArtifactPublisher,
    Research::{PageOutput, SearchOutput},
};

pub(super) struct Source<'a> {
    pub context: &'a SessionContext,
    pub call: &'a ToolCall,
    pub requestId: &'a str,
    pub owner: ResearchCallOwner,
}
pub(super) struct Evidence {
    pub reference: ArtifactRef,
    pub artifacts: Vec<ArtifactRef>,
    pub inline: Value,
    pub wireBytes: u64,
    pub decodedBytes: u64,
    pub isError: bool,
}
fn now() -> u64 {
    chrono::Utc::now().timestamp_millis().max(0) as u64
}
fn prefix(text: &str, max: usize) -> &str {
    let mut end = text.len().min(max);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}
impl ResearchTools {
    async fn publishEvidence(
        &self,
        source: &Source<'_>,
        name: &str,
        value: &Value,
    ) -> Result<ArtifactRef> {
        ValidateDocument(name, value).map_err(|error| Fault::new("research.evidence", error))?;
        let bytes = StableJson::toVec(value).expect("JSON");
        if bytes.len() > 20 * 1024 * 1024 {
            return Err(Fault::new(
                "research.evidence",
                "Research evidence exceeds its artifact limit",
            ));
        }
        self.store.publish(&ArmillaryCore::sessionArtifacts(&source.context.sessionId), &bytes, "application/json", json!({"kind":name,"requestId":source.requestId,"callId":source.call.id,"owner":source.owner})).await
    }
    pub(super) async fn searchEvidence(
        &self,
        source: &Source<'_>,
        binding: &ResolvedWebSearch,
        request: &ResearchSearchRequest,
        output: SearchOutput,
    ) -> Result<Evidence> {
        if output.wireBytes > binding.scope.maxWireBytes
            || output.native.len() as u64 > binding.scope.maxDecodedBytes
        {
            return Err(Fault::new(
                "research.byteLimit",
                "Search provider exceeded its response allowance",
            ));
        }
        let decodedBytes = output.native.len() as u64;
        let native = self.store.publish(&ArmillaryCore::sessionArtifacts(&source.context.sessionId), &output.native, "application/json", json!({"kind":"research.search.native","requestId":source.requestId,"provider":binding.instance.provider})).await?;
        let evidence = ResearchSearchEvidence {
            id: source.requestId.into(),
            sessionId: source.context.sessionId.clone(),
            callId: source.call.id.clone(),
            instance: VersionRef {
                id: binding.instance.id.clone(),
                revision: binding.instance.revision,
            },
            recipe: VersionRef {
                id: binding.recipe.id.clone(),
                revision: binding.recipe.revision,
            },
            provider: binding.instance.provider.clone(),
            query: request.query.clone(),
            effectiveParameters: serde_json::from_value(output.effectiveParameters).map_err(
                |_| Fault::new("research.evidence", "Search parameters must be an object"),
            )?,
            retrievedAt: now(),
            results: output.results,
            partialErrors: output.partialErrors,
            native: native.clone(),
            truncated: output.truncated,
            owner: Some(source.owner.clone()),
        };
        let reference = self
            .publishEvidence(source, "ResearchSearchEvidence", &json!(evidence))
            .await?;
        let total = evidence.results.len();
        // Preserve complete native/error/parameter data in the evidence artifact.
        let mut inline = json!({"kind":"search","evidence":reference,"query":evidence.query,"provider":evidence.provider,"results":evidence.results,"totalResults":total,"partialErrorCount":evidence.partialErrors.len(),"truncated":evidence.truncated});
        while StableJson::toVec(&inline).expect("JSON").len() > crate::Limits::RESEARCH_RESULT_BYTES
        {
            if inline["results"]
                .as_array_mut()
                .expect("results")
                .pop()
                .is_none()
            {
                return Err(Fault::new(
                    "research.evidence",
                    "Search metadata exceeds its inline limit",
                ));
            }
            inline["truncated"] = json!(true);
        }
        inline["returnedResults"] = json!(inline["results"].as_array().expect("results").len());
        Ok(Evidence {
            reference: reference.clone(),
            artifacts: vec![native, reference],
            inline,
            wireBytes: output.wireBytes,
            decodedBytes,
            isError: false,
        })
    }
    pub(super) async fn pageEvidence(
        &self,
        source: &Source<'_>,
        scope: &ResearchScope,
        output: PageOutput,
    ) -> Result<Evidence> {
        if output.wireBytes > scope.maxWireBytes
            || output.decodedBytes > scope.maxDecodedBytes
            || output.raw.len() as u64 > scope.maxWireBytes
            || output.text.len() as u64 > scope.maxTextBytes
        {
            return Err(Fault::new(
                "research.byteLimit",
                "Page reader exceeded its response allowance",
            ));
        }
        // Never serve fetched HTML as executable same-origin content.
        let raw = self.store.publish(&ArmillaryCore::sessionArtifacts(&source.context.sessionId), &output.raw, "application/octet-stream", json!({"kind":"research.page.raw","requestId":source.requestId,"originalMediaType":output.mediaType,"contentEncoding":output.contentEncoding,"url":output.finalUrl})).await?;
        let text = self.store.publish(&ArmillaryCore::sessionArtifacts(&source.context.sessionId), output.text.as_bytes(), "text/plain", json!({"kind":"research.page.text","requestId":source.requestId,"parser":output.parser})).await?;
        let evidence = ResearchPageEvidence {
            id: source.requestId.into(),
            sessionId: source.context.sessionId.clone(),
            callId: source.call.id.clone(),
            scope: VersionRef {
                id: scope.id.clone(),
                revision: scope.revision,
            },
            originalUrl: output.originalUrl,
            finalUrl: output.finalUrl,
            hops: output.hops,
            retrievedAt: now(),
            status: output.status.into(),
            mediaType: output.mediaType,
            etag: output.etag,
            lastModified: output.lastModified,
            raw: raw.clone(),
            textArtifact: Some(text.clone()),
            parser: output.parser,
            text: ResearchTextSpan {
                start: 0,
                end: output.text.len() as u64,
                text: output.text,
            },
            truncated: output.truncated,
            unsupportedReason: output.unsupportedReason,
            contentEncoding: output.contentEncoding,
            owner: Some(source.owner.clone()),
        };
        let reference = self
            .publishEvidence(source, "ResearchPageEvidence", &json!(evidence))
            .await?;
        // Escaped JSON can be up to six bytes per source byte.
        let excerpt = prefix(&evidence.text.text, 8192);
        let inline = json!({"kind":"page","evidence":reference,"url":evidence.finalUrl,"status":evidence.status,"mediaType":evidence.mediaType,"retrievedAt":evidence.retrievedAt,"text":{"start":0,"end":excerpt.len(),"text":excerpt},"totalTextBytes":evidence.text.end,"truncated":evidence.truncated || excerpt.len() < evidence.text.text.len(),"unsupportedReason":evidence.unsupportedReason});
        Ok(Evidence {
            reference: reference.clone(),
            artifacts: vec![raw, text, reference],
            inline,
            wireBytes: output.wireBytes,
            decodedBytes: output.decodedBytes,
            isError: output.status >= 400 || evidence.unsupportedReason.is_some(),
        })
    }
}

/// Include receipts and artifact metadata in the existing private-journal cap.
pub(super) fn boundResult(result: &mut ToolResult) -> Result<()> {
    while StableJson::toVec(result).expect("result").len() > crate::Limits::RESEARCH_RESULT_BYTES {
        if let Some(results) = result
            .content
            .get_mut("results")
            .and_then(Value::as_array_mut)
        {
            if results.pop().is_none() {
                return Err(Fault::new(
                    "research.resultLimit",
                    "Research metadata exceeds its journal allowance",
                ));
            }
            result.content["returnedResults"] = json!(results.len());
        } else if let Some(text) = result.content.pointer("/text/text").and_then(Value::as_str) {
            if text.is_empty() {
                return Err(Fault::new(
                    "research.resultLimit",
                    "Research metadata exceeds its journal allowance",
                ));
            }
            let shorter = prefix(text, text.len() / 2).to_string();
            result.content["text"]["end"] = json!(shorter.len());
            result.content["text"]["text"] = json!(shorter);
        } else {
            return Err(Fault::new(
                "research.resultLimit",
                "Research result has no bounded excerpt",
            ));
        }
        result.content["truncated"] = json!(true);
    }
    Ok(())
}
