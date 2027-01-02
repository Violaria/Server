//! Functions the speech model may call during a realtime session: how each
//! provider declares them, reports a call, and takes its answer.
use super::*;
use ArmillaryProtocol::RealtimeTool;

/// One function call the model asked for.
#[derive(Clone, Debug, PartialEq)]
pub struct Call {
    pub Id: String,
    pub Name: String,
    pub Arguments: Value,
}

/// Gemini names schema types in capitals.
fn Capitals(Schema: &Value) -> Value {
    match Schema {
        Value::Object(Fields) => Fields
            .iter()
            .map(|(Key, Value)| {
                let Value = match Value.as_str() {
                    Some(Type) if Key == "type" => json!(Type.to_ascii_uppercase()),
                    _ => Capitals(Value),
                };
                (Key.clone(), Value)
            })
            .collect(),
        Value::Array(Items) => Items.iter().map(Capitals).collect(),
        Other => Other.clone(),
    }
}

/// The value of `tools` in the message that opens a session.
pub fn Declared(Provider: Provider, Tools: &[RealtimeTool]) -> Value {
    match Provider {
        Provider::OpenAi => Tools
            .iter()
            .map(|Tool| json!({"type":"function","name":Tool.Name,"description":Tool.Description,"parameters":Tool.InputSchema}))
            .collect(),
        Provider::Gemini => {
            let Functions: Vec<Value> = Tools
                .iter()
                .map(|Tool| json!({"name":Tool.Name,"description":Tool.Description,"parameters":Capitals(&Tool.InputSchema)}))
                .collect();
            json!([{"functionDeclarations":Functions}])
        }
    }
}

/// The calls a provider message carries.
pub fn Requested(Provider: Provider, Message: &Value) -> Vec<Call> {
    let (Items, Id, Arguments) = match Provider {
        Provider::OpenAi => (&Message["response"]["output"], "call_id", "arguments"),
        Provider::Gemini => (&Message["toolCall"]["functionCalls"], "id", "args"),
    };
    Items
        .as_array()
        .into_iter()
        .flatten()
        .filter(|Item| {
            // A reply that was cut off leaves its call unfinished.
            Provider == Provider::Gemini
                || (Item["type"] == "function_call" && Item["status"] == "completed")
        })
        .filter_map(|Item| {
            Some(Call {
                Id: Item[Id].as_str()?.into(),
                Name: Item["name"].as_str()?.into(),
                // OpenAI sends the arguments as JSON text. What does not
                // parse is answered as a call without arguments.
                Arguments: match Item[Arguments].as_str() {
                    Some(Text) => match serde_json::from_str(Text) {
                        Ok(Given) => Given,
                        Err(_) => Value::Null,
                    },
                    None => Item[Arguments].clone(),
                },
            })
        })
        .collect()
}

/// The message that answers a call.
pub fn Answer(Provider: Provider, Id: &str, Name: &str, Output: &Value) -> Value {
    match Provider {
        Provider::OpenAi => {
            json!({"type":"conversation.item.create","item":{"type":"function_call_output","call_id":Id,"output":Output.to_string()}})
        }
        Provider::Gemini => {
            json!({"toolResponse":{"functionResponses":[{"id":Id,"name":Name,"response":Output}]}})
        }
    }
}

/// Puts a picture of the screen and its enlarged corners into an answer for
/// Gemini.
pub fn Illustrate(Message: &mut Value, Jpeg: &str, Time: &str) -> Result<()> {
    let Corners = super::super::ScreenImage::Corners(Jpeg)?;
    let Names = ["Screen", "TopLeft", "TopRight", "BottomLeft", "BottomRight"];
    let Answer = &mut Message["toolResponse"]["functionResponses"][0];
    Answer["response"]["Taken"] = json!(Time);
    let mut Parts = vec![];
    for (Name, Jpeg) in Names
        .into_iter()
        .zip(std::iter::once(Jpeg).chain(Corners.iter().map(String::as_str)))
    {
        let File = format!("{Name}.jpg");
        Answer["response"][Name] = json!({"$ref":File});
        Parts.push(json!({
            "inlineData":{"mimeType":"image/jpeg","displayName":File,"data":Jpeg},
            "mediaResolution":{"level":"MEDIA_RESOLUTION_HIGH"}
        }));
    }
    Answer["parts"] = json!(Parts);
    Ok(())
}

/// The messages that tell the model something nobody said and have it speak.
pub fn Announce(Provider: Provider, Text: &str) -> Vec<Value> {
    match Provider {
        Provider::OpenAi => vec![
            json!({"type":"conversation.item.create","item":{"type":"message","role":"system",
                "content":[{"type":"input_text","text":Text}]}}),
            json!({"type":"response.create"}),
        ],
        Provider::Gemini => vec![json!({"realtimeInput":{"text":Text}})],
    }
}

impl Session<'_> {
    pub(super) async fn Called(&mut self, Calls: Vec<Call>) {
        self.Calls += Calls.len();
        for Call in Calls {
            self.Tell(Outbound::Called {
                Id: Call.Id,
                Name: Call.Name,
                Arguments: Call.Arguments,
            })
            .await;
        }
    }

    /// Answers one call. After the last of them the model goes on speaking,
    /// unless every one of them was answered in silence.
    pub(super) async fn Return(
        &mut self,
        Id: &str,
        Name: &str,
        Output: &Value,
        Quiet: bool,
    ) -> Result<()> {
        let mut Message = Answer(self.Provider, Id, Name, Output);
        if Output["Shown"] == true
            && let Some((Picture, Time)) = self.Asked.take()
        {
            Illustrate(&mut Message, &Picture.Jpeg, &Time)?;
        }
        self.Send(Message).await?;
        self.Calls = self.Calls.saturating_sub(1);
        self.Speak |= !Quiet;
        if self.Calls > 0 {
            return Ok(());
        }
        // Gemini goes on by itself. With OpenAI a reply that began meanwhile
        // already knows the answer.
        let Speak = std::mem::take(&mut self.Speak);
        if self.Provider == Provider::OpenAi && !self.Responding {
            if Speak {
                self.Responding = true;
                self.Send(json!({"type":"response.create"})).await?;
            } else {
                if let Some(Turn) = self.Turns.back_mut() {
                    Turn.Done = true;
                }
                self.Settle(false).await;
            }
        }
        self.Flush().await
    }

    /// Says what waits to be said once nobody is speaking or being answered.
    pub(super) async fn Flush(&mut self) -> Result<()> {
        if self.Waiting.is_empty()
            || self.Responding
            || self.Hearing
            || self.Calls > 0
            || self.Turns.back().is_some_and(|Turn| !Turn.Done)
        {
            return Ok(());
        }
        let Text = std::mem::take(&mut self.Waiting).join("\n\n");
        self.Next += 1;
        // Nobody asked for this turn, so it waits for no words.
        self.Turns.push_back(Turn {
            Number: self.Next,
            Transcribed: true,
            ..Default::default()
        });
        self.Responding = self.Provider == Provider::OpenAi;
        for Message in Announce(self.Provider, &Text) {
            self.Send(Message).await?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod Tests;
