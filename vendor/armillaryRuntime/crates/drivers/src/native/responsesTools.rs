//! Hosted calls remain provider evidence; only function_call enters local execution.
use super::*;
use armillaryCore::modelControls::ControlValues;
use armillaryCore::native::NativeResponses;
use armillaryProtocol::{Message, ModelBinding, NativeResponsePayload};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::collections::BTreeSet;

pub(super) fn declarations(
    binding: &ModelBinding,
    controls: Option<&ControlValues>,
    parameters: &mut Value,
    context: Option<&InferenceContext<'_>>,
) -> Result<Vec<Value>> {
    let profile = binding
        .recipe
        .as_ref()
        .expect("validated recipe")
        .profile
        .as_str();
    if binding
        .recipe
        .as_ref()
        .is_some_and(|recipe| recipe.candidateSelection.is_some())
    {
        return Err(Fault::new(
            "model.profileUnsupported",
            "Responses profiles do not implement candidate selection",
        ));
    }
    // Controls may tune inference; provider tool identity and scope stay frozen.
    let recipe = binding.recipe.as_ref().expect("validated recipe");
    let compiled = armillaryCore::modelControls::compile(recipe.controls.as_ref(), controls)?;
    if compiled.contains_key("tools") {
        return Err(Fault::new(
            "model.toolAuthority",
            "Native tool declarations cannot be changed by a control",
        ));
    }
    let declared = parameters
        .as_object_mut()
        .expect("resolved object")
        .remove("tools");
    let mut tools = Vec::new();
    let mut types = BTreeSet::new();
    if let Some(declared) = declared {
        if !["nativeTools", "media", "background"].contains(&profile) {
            return Err(Fault::new(
                "model.parameterOwned",
                "Hosted tools require an explicit native tool profile",
            ));
        }
        for tool in declared
            .as_array()
            .filter(|items| items.len() <= 16)
            .ok_or_else(|| Fault::new("model.parameter", "Native tools must be a bounded array"))?
        {
            let kind = tool["type"]
                .as_str()
                .ok_or_else(|| Fault::new("model.parameter", "Native tool type is missing"))?;
            if ![
                "web_search",
                "web_search_preview",
                "file_search",
                "code_interpreter",
                "image_generation",
            ]
            .contains(&kind)
                || (kind == "image_generation" && !["media", "background"].contains(&profile))
            {
                return Err(Fault::new(
                    "model.profileUnsupported",
                    "Native tool has no executor in this profile",
                ));
            }
            if !types.insert(kind)
                || (types.contains("web_search") && types.contains("web_search_preview"))
            {
                return Err(Fault::new(
                    "model.parameter",
                    "Duplicate native tool declaration",
                ));
            }
            tools.push(tool.clone());
        }
    }
    if let Some(context) = context {
        if context.modelTools == armillaryCore::nativeTools::ModelToolMode::Disabled {
            // An explicit internal purpose restriction, never a client override.
            parameters["tool_choice"] = json!("none");
            return Ok(vec![]);
        }
        for tool in &tools {
            if !context.authorizesNativeTool(&context.instance.driver, &tool["type"]) {
                return Err(Fault::new(
                    "model.toolAuthority",
                    "Native tool is not authorized in this inference scope",
                ));
            }
        }
    }
    Ok(tools)
}

pub(super) fn validateItem(item: &Value, tools: &BTreeSet<String>) -> Result<()> {
    let kind = match item["type"].as_str() {
        Some("web_search_call") => {
            if tools.contains("web_search_preview") {
                "web_search_preview"
            } else {
                "web_search"
            }
        }
        Some("file_search_call") => "file_search",
        Some("code_interpreter_call") => "code_interpreter",
        Some("image_generation_call") => "image_generation",
        _ => return Err(error("Unsupported native tool result")),
    };
    if !tools.contains(kind)
        || item["id"]
            .as_str()
            .is_none_or(|text| text.is_empty() || text.len() > 256)
    {
        return Err(error(
            "Native tool result is outside the dispatched declarations",
        ));
    }
    if !matches!(
        item["status"].as_str(),
        Some("completed" | "failed" | "incomplete")
    ) {
        return Err(error("Native tool result has no terminal status"));
    }
    if kind == "image_generation" && item["status"] == "completed" {
        imageBytes(item)?;
    }
    Ok(())
}

fn imageBytes(item: &Value) -> Result<(Vec<u8>, &'static str)> {
    let encoded = item["result"]
        .as_str()
        .filter(|text| !text.is_empty() && text.len() <= MAX_BYTES)
        .ok_or_else(|| error("Generated image must be bounded base64 data"))?;
    let bytes = STANDARD
        .decode(encoded)
        .map_err(|_| error("Invalid generated image base64"))?;
    let mime = if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        "image/png"
    } else if bytes.starts_with(b"\xff\xd8\xff") {
        "image/jpeg"
    } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        "image/webp"
    } else {
        return Err(error("Generated image has an unsupported format"));
    };
    if let Some(format) = item.get("output_format").and_then(Value::as_str) {
        let expected = match format {
            "png" => "image/png",
            "jpeg" => "image/jpeg",
            "webp" => "image/webp",
            _ => return Err(error("Unsupported image output format")),
        };
        if mime != expected {
            return Err(error("Generated image differs from its declared format"));
        }
    }
    Ok((bytes, mime))
}

pub(super) async fn publishMedia(
    store: &NativeResponses,
    context: &InferenceContext<'_>,
    message: &mut Message,
    payload: &NativeResponsePayload,
) -> Result<()> {
    for item in payload.continuation["output"]
        .as_array()
        .expect("validated items")
    {
        if item["type"] == "image_generation_call" && item["status"] == "completed" {
            let (bytes, mime) = imageBytes(item)?;
            let artifact = store
                .publishMedia(context, &bytes, mime, super::responses::FORMAT, &item["id"])
                .await?;
            let block = message
                .blocks
                .iter_mut()
                .find(|block| block.kind == "artifact" && block.artifact.is_none())
                .ok_or_else(|| error("Media projection is missing its output position"))?;
            block.artifact = Some(artifact);
        }
    }
    Ok(())
}

/// A hosted tool call as a `nativeTool` block; image generation becomes an artifact instead.
pub(super) fn activity(item: &Value) -> Option<armillaryProtocol::ContentBlock> {
    let tool = match item["type"].as_str()? {
        "web_search_call" => "web_search",
        "file_search_call" => "file_search",
        "code_interpreter_call" => "code_interpreter",
        _ => return None,
    };
    let strings = |value: &Value| -> String {
        value
            .as_array()
            .map(|items| {
                items
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<Vec<_>>()
                    .join("; ")
            })
            .unwrap_or_default()
    };
    let action = &item["action"];
    let input = match tool {
        "web_search" => action["query"]
            .as_str()
            .or(action["url"].as_str())
            .map(str::to_owned)
            .unwrap_or_else(|| strings(&action["queries"])),
        "file_search" => strings(&item["queries"]),
        _ => item["code"].as_str().unwrap_or_default().to_owned(),
    };
    let mut sources: Vec<(String, String)> = action["sources"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|source| {
            Some((
                source["url"].as_str()?.to_owned(),
                source["title"].as_str().unwrap_or_default().to_owned(),
            ))
        })
        .collect();
    if tool == "file_search" {
        sources.extend(
            item["results"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|result| {
                    Some((
                        result["file_id"].as_str()?.to_owned(),
                        result["filename"].as_str().unwrap_or_default().to_owned(),
                    ))
                }),
        );
    }
    let output = item["outputs"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|output| output["logs"].as_str())
        .collect::<Vec<_>>()
        .join("\n");
    Some(super::hostedTools::activity(
        tool,
        item["id"].as_str().unwrap_or(tool),
        &input,
        item["status"] == "failed",
        sources,
        &output,
    ))
}
