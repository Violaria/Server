//! Text.Decide through chat completions with log-probabilities. Each question
//! is one completion whose first token is the label of an answer; the
//! probabilities of the allowed labels among the returned top tokens are
//! normalized into the answer. A box is answered as coordinates.
use super::*;
use ArmillaryProtocol::{
    DecisionAnswer, DecisionBox, DecisionInput, DecisionKind, DecisionOutcome, DecisionProbability,
    DecisionQuestion, GatewayUsage, LimitMediaAttachmentBytes,
};
use ArmillaryServerPorts::Gateway::Ledger::CostBound;
use ArmillaryServerPorts::{SessionContext, SessionMediaPort};
use base64::{Engine, engine::general_purpose::STANDARD};
use std::collections::{BTreeMap, BTreeSet};

const Capability: &str = "Text.Decide";
/// Below this share of the probability on the allowed labels, the model is
/// taken to answer something else, and the question is refused.
const RefusalMass: f64 = 0.5;
/// Top tokens requested per answer: the largest count the OpenAI chat API accepts.
const TopTokens: u64 = 20;
/// Coordinates a box answer uses, from the top left corner of the image.
const BoxScale: f64 = 1000.0;
/// Output tokens a box answer may take.
const BoxTokens: u64 = 96;
/// Input tokens one image may take, above what any supported model spends.
const ImageTokens: u64 = 4096;
const ImageTypes: &[&str] = &["image/png", "image/jpeg"];
const ChoiceLabels: &[&str] = &[
    "A", "B", "C", "D", "E", "F", "G", "H", "I", "J", "K", "L", "M", "N", "O", "P",
];
const ScoreLabels: &[&str] = &["0", "1", "2", "3", "4", "5", "6", "7", "8", "9"];
const System: &str = "You answer one question about the state the user gives. Reply with only the label of your answer, exactly as the question lists it. When the state does not allow an answer, say so in words instead.";

/// How one provider serves decisions.
pub struct DecisionProfile {
    /// The implementation ID, which bindings resolve to.
    pub Id: &'static str,
    pub Family: &'static str,
    /// Whether the server restricts the answer to the allowed labels and
    /// reports log-probabilities before that restriction.
    pub Constrained: bool,
    /// Whether the server accepts images and answers box questions.
    pub Vision: bool,
    /// The request fields that make the model answer without reasoning first.
    pub Direct: fn() -> Value,
}

pub const VllmDecisions: DecisionProfile = DecisionProfile {
    Id: "vLLM-Decisions",
    Family: "vLLM",
    Constrained: true,
    Vision: true,
    Direct: || json!({"chat_template_kwargs":{"enable_thinking":false}}),
};
pub const DeepSeekDecisions: DecisionProfile = DecisionProfile {
    Id: "DeepSeek-Decisions",
    Family: "DeepSeek",
    Constrained: false,
    Vision: false,
    Direct: || json!({"thinking":{"type":"disabled"}}),
};

pub struct Decisions {
    pub Transport: Arc<HttpTransport>,
    pub Artifacts: Arc<dyn SessionMediaPort>,
    pub Profile: DecisionProfile,
}

/// The labels a question is answered with, in option order.
fn Labels(Question: &DecisionQuestion) -> Vec<&'static str> {
    let Count = Question.Options.as_ref().map_or(0, Vec::len);
    match Question.Kind {
        DecisionKind::Binary => vec!["Yes", "No"],
        DecisionKind::Choice => ChoiceLabels[..Count].to_vec(),
        DecisionKind::Score => ScoreLabels[..Count].to_vec(),
        DecisionKind::Box => vec![],
    }
}

/// The decoded input, with what the schema cannot state checked.
fn Parse(Profile: &DecisionProfile, Input: &Value) -> Result<DecisionInput> {
    let Input: DecisionInput = serde_json::from_value(Input.clone())
        .map_err(|_| InvalidInput("Invalid decision input"))?;
    let Images = Input.Images.as_ref().map_or(0, Vec::len);
    if Images > 0 && !Profile.Vision {
        return Err(InvalidInput("This model takes no images"));
    }
    let mut Names = BTreeSet::new();
    for Question in &Input.Questions {
        if !Names.insert(Question.Name.as_str()) {
            return Err(
                InvalidInput("Question names must be unique").Param("Name", Question.Name.clone())
            );
        }
        if let Some(Options) = &Question.Options {
            let Distinct: BTreeSet<_> = Options.iter().map(|Option| Option.Name.as_str()).collect();
            if Distinct.len() != Options.len() {
                return Err(InvalidInput("Option names must be unique")
                    .Param("Name", Question.Name.clone()));
            }
        }
        if Question.Kind == DecisionKind::Box {
            if !Profile.Vision {
                return Err(InvalidInput("This model answers no box questions"));
            }
            let Index = Question.Image.map_or(0, |Index| Index as usize);
            if Index >= Images {
                return Err(
                    InvalidInput("A box question names an image the state lacks")
                        .Param("Name", Question.Name.clone()),
                );
            }
        }
    }
    Ok(Input)
}

/// The user message text of one question.
fn Prompt(Input: &DecisionInput, Question: &DecisionQuestion) -> String {
    let mut Text = format!(
        "State:\n<<<\n{}\n>>>\n\nQuestion: {}\n",
        Input.State, Question.Question
    );
    let Labels = Labels(Question);
    match Question.Kind {
        DecisionKind::Binary => Text.push_str("Answer Yes or No."),
        DecisionKind::Box => Text.push_str(&format!(
            "Give the region the question asks for in the image as JSON {{\"Left\":x,\"Top\":y,\"Right\":x,\"Bottom\":y}}, with whole coordinates from 0 to {BoxScale} relative to the image width and height. When the image does not show it, answer {{\"None\":true}}."
        )),
        DecisionKind::Choice | DecisionKind::Score => {
            Text.push_str(if Question.Kind == DecisionKind::Score {
                "Levels from lowest to highest:\n"
            } else {
                "Options:\n"
            });
            for (Label, Option) in Labels.iter().zip(Question.Options.iter().flatten()) {
                match &Option.Description {
                    Some(Description) => {
                        Text.push_str(&format!("{Label}. {}: {Description}\n", Option.Name))
                    }
                    None => Text.push_str(&format!("{Label}. {}\n", Option.Name)),
                }
            }
            Text.push_str(&format!("Answer with one label: {}.", Labels.join(", ")));
        }
    }
    Text
}

impl Decisions {
    /// The completion request for one question.
    fn Body(
        &self,
        Model: &str,
        Input: &DecisionInput,
        Question: &DecisionQuestion,
        Images: &[String],
    ) -> Value {
        let mut Content: Vec<Value> = Images
            .iter()
            .map(|Uri| json!({"type":"image_url","image_url":{"url":Uri}}))
            .collect();
        Content.push(json!({"type":"text","text":Prompt(Input, Question)}));
        let Messages = json!([
            {"role":"system","content":System},
            {"role":"user","content":Content}
        ]);
        let mut Body = json!({"model":Model,"temperature":0,"messages":Messages});
        if Question.Kind == DecisionKind::Box {
            Body["max_tokens"] = json!(BoxTokens);
        } else {
            Body["max_tokens"] = json!(1);
            Body["logprobs"] = json!(true);
            Body["top_logprobs"] = json!(TopTokens);
        }
        if let (Value::Object(Body), Value::Object(Direct)) = (&mut Body, (self.Profile.Direct)()) {
            Body.extend(Direct);
        }
        if self.Profile.Constrained {
            Body["structured_outputs"] = if Question.Kind == DecisionKind::Box {
                json!({"json":BoxSchema()})
            } else {
                json!({"choice":Labels(Question)})
            };
        }
        Body
    }

    async fn Post(&self, Resolved: &ResolvedCapability, Body: &Value) -> Result<Value> {
        let Endpoint = crate::ApiUrl(&Resolved.Instance.Endpoint, "chat/completions");
        let mut Request = self
            .Transport
            .ClientFor(&Endpoint)
            .post(&Endpoint)
            .json(Body);
        if let Some(Secret) = self.Transport.Secret(&Resolved.Instance).await? {
            Request = Request.bearer_auth(Secret);
        }
        let Response = Request.send().await.map_err(|Error| {
            crate::Transport::RequestFailure(
                Error,
                "Capability.Unavailable",
                "Decision model could not be reached",
            )
        })?;
        if !Response.status().is_success() {
            return Err(crate::Transport::ResponseFailure(
                &Response,
                crate::Transport::OpenaiRefusals,
                "Capability.Http",
                "Decision model rejected the request",
            ));
        }
        let Bytes = BoundedBody(Response, Resolved.Binding.MaxOutputBytes as usize).await?;
        serde_json::from_slice(&Bytes)
            .map_err(|_| InvalidOutput("Decision model returned invalid JSON"))
    }

    /// The images of the state as data URIs, in order.
    async fn Images(&self, Context: &SessionContext, Input: &DecisionInput) -> Result<Vec<String>> {
        let mut Uris = Vec::new();
        for Id in Input.Images.iter().flatten() {
            let (Source, Bytes) = self
                .Artifacts
                .Read(&Context.SessionId, Id, LimitMediaAttachmentBytes as usize)
                .await?;
            crate::Media::Require(&Source, ImageTypes)?;
            Uris.push(format!(
                "data:{};base64,{}",
                Source.MediaType,
                STANDARD.encode(Bytes)
            ));
        }
        Ok(Uris)
    }
}

fn BoxSchema() -> Value {
    let Coordinate = json!({"type":"integer","minimum":0,"maximum":BoxScale as u64});
    json!({"anyOf":[
        {"type":"object","properties":{"Left":Coordinate,"Top":Coordinate,"Right":Coordinate,"Bottom":Coordinate},
         "required":["Left","Top","Right","Bottom"],"additionalProperties":false},
        {"type":"object","properties":{"None":{"const":true}},"required":["None"],"additionalProperties":false}
    ]})
}

/// The text of the single complete choice of a completion.
fn Choice(Body: &Value) -> Result<&Value> {
    Body["choices"]
        .as_array()
        .filter(|Choices| Choices.len() == 1)
        .and_then(|Choices| Choices.first())
        .filter(|Choice| Choice["message"]["role"] == "assistant")
        .ok_or_else(|| InvalidOutput("Decision model returned no single answer"))
}

/// The probability of each allowed label among the top tokens of the first
/// answer token, and the share of the whole distribution they hold.
pub fn LabelMass(TopLogprobs: &Value, Labels: &[&str]) -> Result<(Vec<f64>, f64)> {
    let Tokens = TopLogprobs
        .as_array()
        .filter(|Tokens| !Tokens.is_empty())
        .ok_or_else(|| InvalidOutput("Decision model returned no log-probabilities"))?;
    let mut Masses = vec![0.0; Labels.len()];
    for Token in Tokens {
        let Text = Token["token"]
            .as_str()
            .ok_or_else(|| InvalidOutput("Invalid log-probability token"))?
            .trim();
        let Logprob = Token["logprob"]
            .as_f64()
            .filter(|Value| Value.is_finite() && *Value <= 0.0)
            .ok_or_else(|| InvalidOutput("Invalid log-probability"))?;
        // Case variants of Yes and No are the same answer; letters and digits are exact.
        if let Some(Index) = Labels.iter().position(|Label| {
            *Label == Text || (Label.len() > 1 && Label.eq_ignore_ascii_case(Text))
        }) {
            Masses[Index] += Logprob.exp();
        }
    }
    let Total = Masses.iter().sum();
    Ok((Masses, Total))
}

/// The answer to a ranked question from its completion.
fn Ranked(Question: &DecisionQuestion, Body: &Value) -> Result<DecisionAnswer> {
    let Labels = Labels(Question);
    let First = &Choice(Body)?["logprobs"]["content"][0];
    let (Masses, Total) = LabelMass(&First["top_logprobs"], &Labels)?;
    let mut Answer = Answer(Question, DecisionOutcome::Refused);
    if Total < RefusalMass {
        return Ok(Answer);
    }
    Answer.Outcome = DecisionOutcome::Answered;
    let Shares: Vec<f64> = Masses.iter().map(|Mass| Mass / Total).collect();
    if Question.Kind == DecisionKind::Binary {
        Answer.Probability = Some(Shares[0]);
        return Ok(Answer);
    }
    let Options = Question
        .Options
        .as_ref()
        .expect("ranked question has options");
    let Best = Shares.iter().enumerate().fold(
        0,
        |Best, (Index, Share)| if *Share > Shares[Best] { Index } else { Best },
    );
    Answer.Choice = Some(Options[Best].Name.clone());
    Answer.Probabilities = Some(
        Options
            .iter()
            .zip(Shares)
            .map(|(Option, Probability)| DecisionProbability {
                Name: Option.Name.clone(),
                Probability,
            })
            .collect(),
    );
    Ok(Answer)
}

/// The answer to a box question from its completion.
pub fn Region(Question: &DecisionQuestion, Body: &Value) -> Result<DecisionAnswer> {
    let Choice = Choice(Body)?;
    let mut Answer = Answer(Question, DecisionOutcome::Refused);
    let Text = Choice["message"]["content"].as_str().map(str::trim);
    let Parsed = Text.and_then(|Text| {
        let Start = Text.find('{')?;
        let End = Text.rfind('}')?;
        serde_json::from_str::<Value>(Text.get(Start..=End)?).ok()
    });
    let Some(Parsed) = Parsed else {
        return Ok(Answer);
    };
    let Coordinate = |Key: &str| {
        Parsed[Key]
            .as_f64()
            .filter(|Value| (0.0..=BoxScale).contains(Value))
            .map(|Value| Value / BoxScale)
    };
    if let (Some(Left), Some(Top), Some(Right), Some(Bottom)) = (
        Coordinate("Left"),
        Coordinate("Top"),
        Coordinate("Right"),
        Coordinate("Bottom"),
    ) && Left < Right
        && Top < Bottom
    {
        Answer.Outcome = DecisionOutcome::Answered;
        Answer.Box = Some(DecisionBox {
            Left,
            Top,
            Right,
            Bottom,
        });
    }
    Ok(Answer)
}

fn Answer(Question: &DecisionQuestion, Outcome: DecisionOutcome) -> DecisionAnswer {
    DecisionAnswer {
        Name: Question.Name.clone(),
        Kind: Question.Kind.clone(),
        Outcome,
        Probability: None,
        Choice: None,
        Probabilities: None,
        Box: None,
    }
}

/// The tokens a completion reports, added to the running totals.
fn Tally(Totals: &mut BTreeMap<&'static str, u64>, Body: &Value) -> Result<()> {
    for Key in ["prompt_tokens", "completion_tokens"] {
        let Count = Body["usage"][Key]
            .as_u64()
            .ok_or_else(|| InvalidOutput("Decision model returned no token usage"))?;
        let Total = Totals.entry(Key).or_default();
        *Total = Total
            .checked_add(Count)
            .ok_or_else(|| InvalidOutput("Token usage overflowed"))?;
    }
    Ok(())
}

#[async_trait::async_trait]
impl CapabilityDriver for Decisions {
    fn Service(&self) -> ArmillaryServerPorts::CapabilityService {
        ArmillaryServerPorts::CapabilityService::SpecializedInference
    }
    fn Manifest(&self) -> DriverManifest {
        DriverManifest {
            PromptCacheSeconds: None,
            NativeTools: None,
            ModelRecipes: None,
            Id: self.Profile.Id.into(),
            Family: Some(self.Profile.Family.into()),
            Version: "1.0.0".into(),
            Protocol: self.Profile.Id.into(),
            Capabilities: vec![Capability.into()],
            RemoteCancellation: false,
            InstanceParametersSchema: Some(crate::Configuration::InstanceParameters(&[])),
            ModelParametersSchema: None,
        }
    }
    fn ImplementationDigest(&self) -> String {
        Digest(format!("{}:decisions", self.Profile.Id).as_bytes())
    }
    fn ValidateInstance(&self, Instance: &BackendInstance) -> Result<()> {
        if Instance.Driver != self.Profile.Id {
            return Err(Fault::New(
                "Driver.Missing",
                "Instance selects a different driver",
            ));
        }
        self.Transport.ValidateInstance(Instance, &[])
    }
    async fn Probe(&self, Instance: &BackendInstance) -> Result<Value> {
        self.ValidateInstance(Instance)?;
        self.Transport.Probe(Instance).await
    }
    fn Validate(&self, Resolved: &ResolvedCapability) -> Result<()> {
        self.ValidateInstance(&Resolved.Instance)?;
        if Resolved.Capability.Id != Capability
            || Resolved.Capability.Version != "1.0.0"
            || Resolved.Capability.Streaming
            || Resolved.Capability.SideEffect != SideEffect::None
        {
            return Err(Fault::New(
                "Capability.Unsupported",
                "Expected Text.Decide version 1",
            ));
        }
        if Resolved.Binding.Model.as_deref().is_none_or(str::is_empty) {
            return Err(Fault::New("Binding.Model", "This driver requires a model"));
        }
        if Resolved
            .Binding
            .Parameters
            .as_object()
            .is_none_or(|Parameters| !Parameters.is_empty())
        {
            return Err(Fault::New(
                "Binding.Parameters",
                "Decisions take no binding parameters",
            ));
        }
        Ok(())
    }
    fn Preflight(&self, Resolved: &ResolvedCapability, Input: &Value) -> Result<String> {
        self.Validate(Resolved)?;
        Parse(&self.Profile, Input)?;
        Ok(ArmillaryServerPorts::StableJson::Digest(&json!({
            "Driver":self.Profile.Id,"Endpoint":Resolved.Instance.Endpoint,
            "Model":Resolved.Binding.Model,"Input":Input
        })))
    }
    async fn ValidateSessionInput(
        &self,
        Context: Option<&SessionContext>,
        Input: &Value,
    ) -> Result<()> {
        let Input = Parse(&self.Profile, Input)?;
        let Some(Images) = &Input.Images else {
            return Ok(());
        };
        let Context = Context.ok_or_else(|| InvalidInput("Images need a Session"))?;
        for Id in Images {
            let Source = self.Artifacts.Describe(&Context.SessionId, Id).await?;
            crate::Media::Require(&Source, ImageTypes)?;
        }
        Ok(())
    }
    fn NativeUsage(&self, Usage: &Value) -> GatewayUsage {
        crate::Usage::Decisions(Usage)
    }
    fn CostBound(
        &self,
        _Resolved: &ResolvedCapability,
        Input: &Value,
    ) -> Result<Option<CostBound>> {
        let Input = Parse(&self.Profile, Input)?;
        let Questions = Input.Questions.len() as u64;
        let Images = Input.Images.as_ref().map_or(0, Vec::len) as u64;
        // No token is shorter than one byte; the margin covers the instructions
        // and the longest question with its options.
        let Text = Input.State.len() as u64 + 2048 + 16 * 1024;
        let Output = Input
            .Questions
            .iter()
            .map(|Question| {
                if Question.Kind == DecisionKind::Box {
                    BoxTokens
                } else {
                    1
                }
            })
            .sum();
        Ok(Some(CostBound {
            InputTokens: Questions * (Text + Images * ImageTokens),
            OutputTokens: Output,
            // A per-question price, when one is set, is bounded by the number of questions.
            Requests: BTreeMap::from([("Decisions".into(), Questions)]),
            ..Default::default()
        }))
    }
    async fn Invoke(
        &self,
        Context: &SessionContext,
        Resolved: &ResolvedCapability,
        _CallId: &str,
        Input: &Value,
    ) -> Result<CapabilityOutput> {
        self.Validate(Resolved)?;
        let Input = Parse(&self.Profile, Input)?;
        let Model = Resolved.Binding.Model.as_deref().expect("validated model");
        let Images = self.Images(Context, &Input).await?;
        let mut Totals = BTreeMap::new();
        let mut Answers = Vec::new();
        for Question in &Input.Questions {
            if Context.Control.Cancel.is_cancelled() {
                return Err(Fault::Cancelled());
            }
            let Shown: &[String] = match Question.Kind {
                DecisionKind::Box => {
                    let Index = Question.Image.map_or(0, |Index| Index as usize);
                    &Images[Index..=Index]
                }
                _ => &Images,
            };
            let Body = self
                .Post(Resolved, &self.Body(Model, &Input, Question, Shown))
                .await?;
            if Body
                .get("model")
                .is_some_and(|Returned| Returned.as_str() != Some(Model))
            {
                return Err(InvalidOutput("Backend returned a different model identity"));
            }
            Tally(&mut Totals, &Body)?;
            Answers.push(match Question.Kind {
                DecisionKind::Box => Region(Question, &Body)?,
                _ => Ranked(Question, &Body)?,
            });
        }
        let Refused = Answers
            .iter()
            .filter(|Answer| Answer.Outcome == DecisionOutcome::Refused)
            .count();
        let Usage = json!({
            "prompt_tokens":Totals.get("prompt_tokens"),
            "completion_tokens":Totals.get("completion_tokens"),
            "Questions":Answers.len()
        });
        Ok(CapabilityOutput {
            Summary: json!({"Questions":Answers.len(),"Refused":Refused}),
            Data: json!({"Answers":Answers}),
            Usage,
            Artifacts: vec![],
        })
    }
}

#[cfg(test)]
mod Tests {
    use super::*;

    fn Question(Kind: &str, Options: &[&str]) -> DecisionQuestion {
        serde_json::from_value(json!({
            "Name":"Q","Kind":Kind,"Question":"Which?",
            "Options":(!Options.is_empty()).then(|| Options.iter().map(|Name| json!({"Name":Name})).collect::<Vec<_>>())
        }))
        .expect("question")
    }
    fn Completion(Top: &[(&str, f64)]) -> Value {
        json!({"choices":[{"message":{"role":"assistant","content":Top[0].0},"logprobs":{"content":[{
            "token":Top[0].0,"logprob":Top[0].1,
            "top_logprobs":Top.iter().map(|(Token,Logprob)|json!({"token":Token,"logprob":Logprob})).collect::<Vec<_>>()
        }]}}]})
    }

    #[test]
    fn ChoiceProbabilitiesAreNormalizedOverTheAllowedLabels() {
        let Question = Question("Choice", &["Billing", "Shipping", "Other"]);
        let Answer = Ranked(
            &Question,
            &Completion(&[
                ("A", 0.6f64.ln()),
                ("B", 0.2f64.ln()),
                (" A", 0.1f64.ln()),
                ("The", 0.05f64.ln()),
            ]),
        )
        .expect("answer");
        assert_eq!(Answer.Outcome, DecisionOutcome::Answered);
        assert_eq!(Answer.Choice.as_deref(), Some("Billing"));
        let Shares = Answer.Probabilities.expect("probabilities");
        assert!((Shares[0].Probability - 0.7 / 0.9).abs() < 1e-9);
        assert!((Shares[1].Probability - 0.2 / 0.9).abs() < 1e-9);
        assert_eq!(Shares[2].Probability, 0.0);
    }

    #[test]
    fn BinaryCountsCaseVariantsAndReportsTheYesShare() {
        let Answer = Ranked(
            &Question("Binary", &[]),
            &Completion(&[
                ("Yes", 0.7f64.ln()),
                ("yes", 0.1f64.ln()),
                ("No", 0.2f64.ln()),
            ]),
        )
        .expect("answer");
        assert!((Answer.Probability.expect("probability") - 0.8).abs() < 1e-9);
    }

    #[test]
    fn MassOutsideTheLabelsRefusesTheQuestion() {
        let Answer = Ranked(
            &Question("Score", &["Low", "High"]),
            &Completion(&[("I", 0.8f64.ln()), ("1", 0.1f64.ln())]),
        )
        .expect("answer");
        assert_eq!(Answer.Outcome, DecisionOutcome::Refused);
        assert!(Answer.Probabilities.is_none());
    }

    #[test]
    fn MalformedLogprobsAreAFault() {
        let Body = json!({"choices":[{"message":{"role":"assistant","content":"A"},"logprobs":{"content":[{"top_logprobs":[{"token":"A","logprob":0.5}]}]}}]});
        assert!(Ranked(&Question("Binary", &[]), &Body).is_err());
        let Body = json!({"choices":[{"message":{"role":"assistant","content":"A"}}]});
        assert!(Ranked(&Question("Binary", &[]), &Body).is_err());
    }

    #[test]
    fn BoxesAreScaledAndEmptyOrInvertedRegionsAreRefused() {
        let Box = |Content: &str| {
            Region(
                &Question("Box", &[]),
                &json!({"choices":[{"message":{"role":"assistant","content":Content}}]}),
            )
            .expect("answer")
        };
        let Answer = Box("{\"Left\":100,\"Top\":200,\"Right\":500,\"Bottom\":900}");
        let Region = Answer.Box.expect("box");
        assert_eq!(
            (Region.Left, Region.Top, Region.Right, Region.Bottom),
            (0.1, 0.2, 0.5, 0.9)
        );
        for Content in [
            "{\"None\":true}",
            "{\"Left\":500,\"Top\":0,\"Right\":100,\"Bottom\":9}",
            "no",
            "{\"Left\":0,\"Top\":0,\"Right\":1001,\"Bottom\":9}",
        ] {
            assert_eq!(Box(Content).Outcome, DecisionOutcome::Refused, "{Content}");
        }
    }

    #[test]
    fn InputsTheProfileCannotServeAreRefusedBeforeDispatch() {
        let Input = json!({"State":"s","Images":["a"],"Questions":[{"Name":"Q","Kind":"Box","Question":"Face"}]});
        assert!(Parse(&VllmDecisions, &Input).is_ok());
        assert!(Parse(&DeepSeekDecisions, &Input).is_err());
        let Input = json!({"State":"s","Questions":[{"Name":"Q","Kind":"Box","Question":"Face"}]});
        assert!(Parse(&VllmDecisions, &Input).is_err());
        let Input = json!({"State":"s","Questions":[{"Name":"Q","Kind":"Binary","Question":"a"},{"Name":"Q","Kind":"Binary","Question":"b"}]});
        assert!(Parse(&VllmDecisions, &Input).is_err());
    }
}
