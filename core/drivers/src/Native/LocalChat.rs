//! Existing local model servers sharing the Chat Completions wire.
use super::*;
use crate::{
    ModelDriver,
    Recipes::{FieldConstraint, OutputBudget},
};
use ArmillaryProtocol::{Message, ModelBinding};
use ArmillaryServerPorts::{
    ModelControls::ControlValues, ModelOutcome, Native::NativeResponses, ToolSpec,
};
use async_trait::async_trait;
use std::{marker::PhantomData, sync::Arc};

trait Engine: Send + Sync + 'static {
    const Id: &'static str;
    const Format: &'static str;
    const Digest: &'static str;
    const Media: &'static [&'static str];
    const Wire: History::ChatWire;
    const Offline: bool;
}

struct Local<E> {
    Transport: Arc<HttpTransport>,
    Responses: Arc<NativeResponses>,
    Engine: PhantomData<E>,
}

macro_rules! Servers {
    ($($Name:ident, $Id:literal, $Reasoning:literal, $Media:expr, $Offline:literal, $Digest:literal;)+) => {
        $(
        struct $Name;
        impl Engine for $Name {
            const Id: &'static str = $Id;
            const Format: &'static str = concat!(stringify!($Name), ".chat");
            const Offline: bool = $Offline;
            const Digest: &'static str = $Digest;
            const Media: &'static [&'static str] = $Media;
            const Wire: History::ChatWire = History::ChatWire {
                Reasoning: $Reasoning,
                ResponseReasoning: "reasoning",
                Calls: History::CallWire::Identified,
            };
        }
        )+
        pub(super) fn Drivers(Transport:&Arc<HttpTransport>,Responses:&Arc<NativeResponses>) -> Vec<Arc<dyn ModelDriver>> {
            vec![$(Arc::new(Local::<$Name>{
                Transport:Transport.clone(), Responses:Responses.clone(),Engine:PhantomData
            })),+]
        }
    };
}

Servers! {
    DeepInfer, "DeepInfer", "reasoning_content", &[], true, "069efb7a78d18ca8b94533e65290bb8864a6ede6d286221389f080c4b77f14a0";
    LlamaCpp, "llama.cpp", "reasoning_content", &["ImageInput"], false, "0d6d56a0dbde3fd6e757bac655e39165138c8cfca6ee0ece607169666159f023";
    MLX, "MLX", "reasoning", &[], false, "e14cec703b4e94de2f2fffc1ade74af6f8e0ca82734af1ac97de55532623169e";
    SGLang, "SGLang", "reasoning_content", &["ImageInput"], false, "8f63087eb87d4a158bf1452ddd71b675d736d3cad700920ed73419932c710586";
    LMStudio, "LMStudio", "reasoning_content", &["ImageInput"], false, "b19aaa60cf7e44692958d4a2c347a7efcd2f60f26ccb7016b1e0303c4a156b35";
}

fn Validate(P: &Value) -> Result<()> {
    for Name in ["n", "best_of", "beam_width"] {
        if P.get(Name).is_some_and(|V| V != 1) {
            return Err(Fault::New(
                "Model.ProfileUnsupported",
                "Local chat returns one candidate",
            )
            .Param("Path", Name));
        }
    }
    // Native aliases must not bypass the runtime's output limit or replace the prompt.
    for Name in [
        "n_predict",
        "max_new_tokens",
        "prompt",
        "prompt_embeds",
        "input_ids",
        "multi_modal_data",
        "functions",
        "function_call",
    ] {
        if P.get(Name).is_some_and(|V| !V.is_null()) {
            return Err(Fault::New(
                "Model.ParameterOwned",
                "Local chat input, tools and output limit are runtime-owned",
            )
            .Param("Path", Name));
        }
    }
    for Name in ["chat_template_kwargs", "template_kwargs"] {
        if ["messages", "tools", "functions"]
            .iter()
            .any(|Key| P[Name].get(*Key).is_some())
        {
            return Err(Fault::New(
                "Model.ParameterOwned",
                "Template arguments cannot replace history or tools",
            )
            .Param("Path", Name));
        }
    }
    if !P["max_completion_tokens"].is_null() && !P["max_tokens"].is_null() {
        return Err(Fault::New(
            "Model.BudgetConflict",
            "Specify only one output token limit",
        ));
    }
    Ok(())
}

#[async_trait]
impl<E: Engine> NativeApi for Local<E> {
    const Id: &'static str = E::Id;
    const Family: &'static str = "OpenAICompatible";
    const Protocol: &'static str = "chatCompletions";
    const ImplementationDigest: &'static str = E::Digest;
    const Format: &'static str = E::Format;
    const Media: &'static [&'static str] = E::Media;
    const Refusals: &'static [u16] = &[];

    fn Manifest(&self) -> DriverManifest {
        let mut M = Manifest(
            Self::Id,
            Self::Family,
            Self::Protocol,
            Self::Version,
            Self::Meters,
            Self::Profiles,
            Self::Media,
        );
        if E::Offline {
            M.Capabilities = vec!["Chat".into()];
        }
        M
    }
    fn Transport(&self) -> &HttpTransport {
        &self.Transport
    }
    fn Responses(&self) -> &NativeResponses {
        &self.Responses
    }
    fn NamedTools(&self, I: &BackendInstance, B: &ModelBinding) -> Result<Vec<String>> {
        ChatApi::NamedTools(self, I, B)
    }
    fn Prepare(
        &self,
        I: &BackendInstance,
        B: &ModelBinding,
        Controls: Option<&ControlValues>,
        Tools: &[ToolSpec],
        Remaining: u64,
        _Context: Option<&InferenceContext<'_>>,
    ) -> Result<EffectiveRequest> {
        let mut Recipe = ChatApi::Resolved(self, I, B, Controls, Tools)?;
        Validate(&Recipe.Parameters)?;
        // max_tokens is the common spelling, including servers that ignore max_completion_tokens.
        if let Some(Limit) = Recipe
            .Parameters
            .as_object_mut()
            .and_then(|Object| Object.remove("max_completion_tokens"))
            .filter(|V| !V.is_null())
        {
            Recipe.Parameters["max_tokens"] = Limit;
        }
        if E::Offline {
            if !Tools.is_empty()
                || B.Capabilities.iter().any(|Cap| Cap != "Chat")
                || Recipe.Parameters["stream"] == true
            {
                return Err(Fault::New(
                    "Model.ProfileUnsupported",
                    "The offline engine accepts only non-streamed text chat",
                ));
            }
            for Key in Recipe
                .Parameters
                .as_object()
                .ok_or_else(|| Error("Expected chat parameters"))?
                .keys()
            {
                if !matches!(
                    Key.as_str(),
                    "max_tokens" | "temperature" | "top_p" | "top_k" | "seed" | "stream"
                ) {
                    return Err(
                        Fault::New("Model.Parameter", "Unsupported offline parameter")
                            .Param("Path", Key.clone()),
                    );
                }
            }
            Recipe.Parameters["stream"] = json!(false);
        }
        let Stream = StreamParameter(&Recipe.Parameters);
        RequestStreamUsage(&mut Recipe.Parameters);
        Recipe.Finish(
            json!({"model":B.ProviderModel,"messages":[],"tools":History::Tools(Tools)}),
            &[FieldConstraint {
                Pointer: "/stream",
                Value: Stream,
            }],
            OutputBudget {
                Pointer: "/max_tokens",
                Maximum: B.MaxOutputTokens,
                Remaining,
            },
        )
    }
    fn ValidateHistory(&self, C: &InferenceContext<'_>, M: &[Message]) -> Result<()> {
        History::Validate(C, M, E::Format, &E::Wire)
    }
    async fn Encode(
        &self,
        C: &InferenceContext<'_>,
        M: &[Message],
        R: &mut EffectiveRequest,
    ) -> Result<()> {
        ChatApi::Encode(self, C, M, &E::Wire, R).await
    }
    async fn Send(
        &self,
        C: &InferenceContext<'_>,
        R: EffectiveRequest,
        Sink: &dyn EventSink,
    ) -> Result<ModelOutcome> {
        let Url = crate::ApiUrl(&C.Instance.Endpoint, "chat/completions");
        ChatApi::Send(self, C, &Url, &R, crate::Usage::Chat, &E::Wire, Sink).await
    }
    async fn Probe(&self, I: &BackendInstance) -> Result<Value> {
        self.Transport
            .ProbeModels(I, &crate::ApiUrl(&I.Endpoint, "models"))
            .await
    }
}
