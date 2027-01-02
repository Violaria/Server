use super::*;
use ArmillaryServerPorts::ToolSpec;

/// The bytes a tool definition adds to every request, as the input composition counts them.
fn DefinitionBytes(Tool: &ToolSpec) -> usize {
    Tool.Name.len() + Tool.Description.len() + serde_json::to_vec(&Tool.InputSchema).unwrap().len()
}

/// Seventeen aliases over three capabilities: ten for embeddings, four for
/// reranking and three for features, as a Recipe binds one capability under
/// several names.
async fn ManyBindings(Fixture: &Fixture) -> SessionContext {
    let mut Recipe = Fixture.Host.Config("Recipes", "Agent", 1).await.unwrap();
    Recipe["Revision"] = json!(2);
    let mut Bindings = serde_json::Map::new();
    for Index in 0..17 {
        let (Alias, Binding) = match Index {
            0..=9 => (format!("embed{Index}"), ["a", "b", "ollama"][Index % 3]),
            10..=13 => (format!("rank{Index}"), "rank"),
            _ => (format!("features{Index}"), "custom"),
        };
        Bindings.insert(Alias, json!({"Id":Binding}));
    }
    Recipe["CapabilityBindings"] = Value::Object(Bindings);
    Fixture
        .Host
        .PublishConfig(
            &ArmillaryServerCore::Caller::LocalOwner,
            "Recipes",
            1,
            Recipe,
        )
        .await
        .unwrap();
    Fixture.SessionAt(2).await
}

fn Occurrences(Schema: &Value, Needle: &str) -> usize {
    serde_json::to_string(Schema)
        .unwrap()
        .matches(Needle)
        .count()
}

#[tokio::test]
async fn CapabilityToolsHoldEachInputSchemaOnce() {
    let Fixture = Fixture::New().await;
    let Session = ManyBindings(&Fixture).await;
    let Tool = |Name: &str| {
        Session
            .Snapshot
            .ToolDefinitions
            .iter()
            .find(|Tool| Tool.Name == Name)
            .unwrap()
            .clone()
    };
    let Call = Tool("CallCapability");
    let Start = Tool("StartJob");
    eprintln!(
        "toolSizes CallCapability={} StartJob={}",
        DefinitionBytes(&Call),
        DefinitionBytes(&Start)
    );
    // One branch per distinct schema, naming every binding that uses it.
    let Branches = Call.InputSchema["properties"]["Input"]["anyOf"]
        .as_array()
        .unwrap();
    assert_eq!(Branches.len(), 3);
    let Embedding = Branches
        .iter()
        .find(|Branch| Branch["properties"].get("Texts").is_some())
        .unwrap();
    for Index in 0..10 {
        assert!(
            Embedding["description"]
                .as_str()
                .unwrap()
                .contains(&format!("embed{Index}"))
        );
    }
    // Each property is defined once; `required` lists it once more.
    for Property in ["\"Texts\":", "\"Documents\":", "\"Values\":"] {
        assert_eq!(Occurrences(&Call.InputSchema, Property), 1, "{Property}");
        assert_eq!(Occurrences(&Start.InputSchema, Property), 0, "{Property}");
    }
    // Providers refuse a combinator at the top of a tool schema.
    for Tool in [&Call, &Start] {
        for Key in ["oneOf", "anyOf", "allOf"] {
            assert!(Tool.InputSchema.get(Key).is_none(), "{} {Key}", Tool.Name);
        }
    }
    let Payload = &Start.InputSchema["properties"]["Input"];
    let Capability = Payload["anyOf"].as_array().map_or(Payload, |Branches| {
        Branches
            .iter()
            .find(|Branch| Branch["properties"].get("Binding").is_some())
            .unwrap()
    });
    assert!(
        Capability["properties"]["Input"]["description"]
            .as_str()
            .unwrap()
            .contains("CallCapability")
    );
    assert!(DefinitionBytes(&Call) < 2_000, "{}", DefinitionBytes(&Call));
    assert!(
        DefinitionBytes(&Start) - serde_json::to_vec(Payload).unwrap().len()
            + serde_json::to_vec(Capability).unwrap().len()
            < 2_000,
        "{}",
        DefinitionBytes(&Start)
    );
}

/// Runs one tool call and returns its result block.
async fn ToolResult(
    Fixture: &Fixture,
    Session: &SessionContext,
    Tool: &str,
    Arguments: Value,
) -> Value {
    let Request = json!({"Tool":Tool,"Arguments":Arguments});
    let Run = Fixture
        .Host
        .StartRun(
            &ArmillaryServerCore::Caller::LocalOwner,
            &Session.SessionId,
            &Id(),
            RunRequest {
                TimeZone: None,
                CompactionWindow: None,
                Controls: None,
                Compaction: None,
                Skill: None,
                Workflow: None,
                Input: Request.to_string(),
                AttemptOf: None,
                Driven: None,
                Attachments: None,
            },
        )
        .await
        .unwrap();
    let Deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let Shared = Fixture
            .Host
            .Run(&ArmillaryServerCore::Caller::LocalOwner, &Run.Id)
            .await
            .unwrap()
            .State;
        if !matches!(Shared, RunState::Queued | RunState::Running) {
            break;
        }
        assert!(tokio::time::Instant::now() < Deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let Snapshot = Fixture
        .Host
        .Snapshot(&ArmillaryServerCore::Caller::LocalOwner, &Session.SessionId)
        .await
        .unwrap();
    Snapshot["Messages"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|Message| Message["Blocks"].as_array().unwrap())
        .rfind(|Block| Block["Kind"] == "ToolResult")
        .unwrap()["ToolResult"]
        .clone()
}

#[tokio::test]
async fn DispatchStillChecksTheInputOfTheChosenBinding() {
    let Fixture = Fixture::New().await;
    let Session = ManyBindings(&Fixture).await;
    // A reranking input under an embedding alias matches a branch of the
    // schema but not the alias's own.
    let Result = ToolResult(
        &Fixture,
        &Session,
        "CallCapability",
        json!({"Binding":"embed0","Input":{"Query":"q","Documents":["d"]}}),
    )
    .await;
    assert_eq!(Result["IsError"], true, "{Result}");
    assert_eq!(Result["Content"]["Error"]["Code"], "Capability.Input");
    // The job of an alias checks the same input before it asks for approval.
    let Result = ToolResult(
        &Fixture,
        &Session,
        "StartJob",
        json!({"Kind":"Capability","Input":{"Binding":"rank10","Input":{"Texts":["t"]}}}),
    )
    .await;
    assert_eq!(Result["IsError"], true, "{Result}");
    assert_eq!(Result["Content"]["Error"]["Code"], "Capability.Input");
    // A kind's input is checked against that kind's schema.
    let Result = ToolResult(
        &Fixture,
        &Session,
        "StartJob",
        json!({"Kind":"Capability","Input":{"Workflow":"x","Input":{}}}),
    )
    .await;
    assert_eq!(Result["IsError"], true, "{Result}");
    assert_eq!(Result["Content"]["Error"]["Code"], "Tool.InvalidArguments");
}
