//! Hosted calls remain provider evidence; only function_call enters local execution.
use super::*;
use ArmillaryProtocol::{Message, ModelBinding, NativeResponsePayload};
use ArmillaryServerPorts::ModelControls::ControlValues;
use ArmillaryServerPorts::Native::NativeResponses;
use base64::{Engine, engine::general_purpose::STANDARD};
use std::collections::BTreeSet;

pub(super) fn Declarations(
    Driver: &str,
    Binding: &ModelBinding,
    Controls: Option<&ControlValues>,
    Parameters: &mut Value,
    Context: Option<&InferenceContext<'_>>,
) -> Result<Vec<Value>> {
    let Profile = Binding
        .Recipe
        .as_ref()
        .expect("validated recipe")
        .Profile
        .as_str();
    if Binding
        .Recipe
        .as_ref()
        .is_some_and(|Recipe| Recipe.CandidateSelection.is_some())
    {
        return Err(Fault::New(
            "Model.ProfileUnsupported",
            "Responses profiles do not implement candidate selection",
        ));
    }
    // Controls may tune inference; provider tool identity and scope stay frozen.
    let Recipe = Binding.Recipe.as_ref().expect("validated recipe");
    let Compiled =
        ArmillaryServerPorts::ModelControls::Compile(Recipe.Controls.as_ref(), Controls)?;
    if Compiled.contains_key("tools") {
        return Err(Fault::New(
            "Model.ToolAuthority",
            "Native tool declarations cannot be changed by a control",
        ));
    }
    let Declared = Parameters
        .as_object_mut()
        .expect("resolved object")
        .remove("tools");
    let mut Tools = Vec::new();
    let mut Types = BTreeSet::new();
    if let Some(Declared) = Declared {
        if !["NativeTools", "Media", "Background"].contains(&Profile) {
            return Err(Fault::New(
                "Model.ParameterOwned",
                "Hosted tools require an explicit native tool profile",
            ));
        }
        for Tool in Declared
            .as_array()
            .filter(|Items| Items.len() <= 16)
            .ok_or_else(|| Fault::New("Model.Parameter", "Native tools must be a bounded array"))?
        {
            let Kind = Tool["type"]
                .as_str()
                .ok_or_else(|| Fault::New("Model.Parameter", "Native tool type is missing"))?;
            // `web_search_preview` stays accepted on existing bindings and is not offered.
            if !(super::ProviderTools::Known(Driver, Kind)
                || (Driver == "OpenAI" && Kind == "web_search_preview"))
                || (Kind == "image_generation" && !["Media", "Background"].contains(&Profile))
            {
                return Err(Fault::New(
                    "Model.ProfileUnsupported",
                    "Native tool has no executor in this profile",
                ));
            }
            if !Types.insert(Kind)
                || (Types.contains("web_search") && Types.contains("web_search_preview"))
            {
                return Err(Fault::New(
                    "Model.Parameter",
                    "Duplicate native tool declaration",
                ));
            }
            Tools.push(Tool.clone());
        }
    }
    if let Some(Context) = Context {
        if Context.ModelTools == ArmillaryServerPorts::NativeTools::ModelToolMode::Disabled {
            // An explicit internal purpose restriction, never a client override.
            Parameters["tool_choice"] = json!("none");
            return Ok(vec![]);
        }
        for Tool in &Tools {
            if !Context.AuthorizesNativeTool(&Context.Instance.Driver, &Tool["type"]) {
                return Err(Fault::New(
                    "Model.ToolAuthority",
                    "Native tool is not authorized in this inference scope",
                ));
            }
        }
    }
    Ok(Tools)
}

pub(super) fn ValidateItem(Item: &Value, Tools: &BTreeSet<String>) -> Result<()> {
    let Kind = match Item["type"].as_str() {
        Some("web_search_call") => {
            if Tools.contains("web_search_preview") {
                "web_search_preview"
            } else {
                "web_search"
            }
        }
        Some("file_search_call") => "file_search",
        Some("x_search_call") => "x_search",
        Some("code_execution_call" | "code_interpreter_call")
            if Tools.contains("code_execution") =>
        {
            "code_execution"
        }
        Some("code_interpreter_call") => "code_interpreter",
        Some("image_generation_call") => "image_generation",
        _ => return Err(Error("Unsupported native tool result")),
    };
    if !Tools.contains(Kind)
        || Item["id"]
            .as_str()
            .is_none_or(|Text| Text.is_empty() || Text.len() > 256)
    {
        return Err(Error(
            "Native tool result is outside the dispatched declarations",
        ));
    }
    if !matches!(
        Item["status"].as_str(),
        Some("completed" | "failed" | "incomplete")
    ) {
        return Err(Error("Native tool result has no terminal status"));
    }
    if Kind == "image_generation" && Item["status"] == "completed" {
        ImageBytes(Item)?;
    }
    Ok(())
}

fn ImageBytes(Item: &Value) -> Result<(Vec<u8>, &'static str)> {
    let Encoded = Item["result"]
        .as_str()
        .filter(|Text| !Text.is_empty() && Text.len() <= MaxBytes)
        .ok_or_else(|| Error("Generated image must be bounded base64 data"))?;
    let Bytes = STANDARD
        .decode(Encoded)
        .map_err(|_| Error("Invalid generated image base64"))?;
    let Mime = if Bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        "image/png"
    } else if Bytes.starts_with(b"\xff\xd8\xff") {
        "image/jpeg"
    } else if Bytes.starts_with(b"RIFF") && Bytes.get(8..12) == Some(b"WEBP") {
        "image/webp"
    } else {
        return Err(Error("Generated image has an unsupported format"));
    };
    if let Some(Format) = Item.get("output_format").and_then(Value::as_str) {
        let Expected = match Format {
            "png" => "image/png",
            "jpeg" => "image/jpeg",
            "webp" => "image/webp",
            _ => return Err(Error("Unsupported image output format")),
        };
        if Mime != Expected {
            return Err(Error("Generated image differs from its declared format"));
        }
    }
    Ok((Bytes, Mime))
}

pub(super) async fn PublishMedia(
    Store: &NativeResponses,
    Context: &InferenceContext<'_>,
    Message: &mut Message,
    Payload: &NativeResponsePayload,
) -> Result<()> {
    for Item in Payload.Continuation["output"]
        .as_array()
        .expect("validated items")
    {
        if Item["type"] == "image_generation_call" && Item["status"] == "completed" {
            let (Bytes, Mime) = ImageBytes(Item)?;
            let Artifact = Store
                .PublishMedia(
                    Context,
                    &Bytes,
                    Mime,
                    super::Responses::ResponseFormat,
                    &Item["id"],
                )
                .await?;
            let Block = Message
                .Blocks
                .iter_mut()
                .find(|Block| Block.Kind == "Artifact" && Block.Artifact.is_none())
                .ok_or_else(|| Error("Media projection is missing its output position"))?;
            Block.Artifact = Some(Artifact);
        }
    }
    Ok(())
}

/// A hosted tool call as a `nativeTool` block; image generation becomes an artifact instead.
pub(super) fn Activity(Item: &Value) -> Option<ArmillaryProtocol::ContentBlock> {
    let Tool = match Item["type"].as_str()? {
        "web_search_call" => "web_search",
        "file_search_call" => "file_search",
        "x_search_call" => "x_search",
        "code_execution_call" => "code_execution",
        "code_interpreter_call" => "code_interpreter",
        _ => return None,
    };
    let Strings = |Value: &Value| -> String {
        Value.as_array().map_or_else(Default::default, |Items| {
            Items
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join("; ")
        })
    };
    let Action = &Item["action"];
    let Input = match Tool {
        "web_search" | "x_search" => Action["query"]
            .as_str()
            .or(Action["url"].as_str())
            .map_or_else(|| Strings(&Action["queries"]), str::to_owned),
        "file_search" => Strings(&Item["queries"]),
        _ => crate::OptionalText(&Item["code"]).to_owned(),
    };
    let mut Sources: Vec<(String, String)> = Action["sources"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|Source| {
            Some((
                Source["url"].as_str()?.to_owned(),
                crate::OptionalText(&Source["title"]).to_owned(),
            ))
        })
        .collect();
    if Tool == "file_search" {
        Sources.extend(
            Item["results"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|Result| {
                    Some((
                        Result["file_id"].as_str()?.to_owned(),
                        crate::OptionalText(&Result["filename"]).to_owned(),
                    ))
                }),
        );
    }
    let Output = Item["outputs"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|Output| Output["logs"].as_str())
        .collect::<Vec<_>>()
        .join("\n");
    Some(super::HostedTools::Activity(
        Tool,
        crate::TextOr(&Item["id"], Tool),
        &Input,
        Item["status"] == "failed",
        Sources,
        &Output,
    ))
}
