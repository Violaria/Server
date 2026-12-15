use super::*;
use reqwest::Method;

async fn Publish(Host: &Fixture, Path: &str, Body: Value) -> Value {
    let Response = Host
        .Request(Method::POST, &format!("/Api/V3/{Path}"))
        .header("If-Match", "0")
        .json(&Body)
        .send()
        .await
        .unwrap();
    let Status = Response.status();
    let Result: Value = Response.json().await.unwrap();
    assert!(Status.is_success(), "{Path} {Status} {}", Result["Error"]);
    Result
}

#[tokio::test]
async fn NativeHostImportsOnlyGrantedRoutesAndResumesTheOriginalCall() {
    let Source = Fixture::New(false).await;
    Source.PublishPool().await;
    let Access = json!({"Scopes":["Models:Read","Calls:Read","Calls:Write"],"Grants":{"Models":{"Kind":"Ids","Ids":["pool"]},"Recipes":{"Kind":"Ids","Ids":[]},"Workspaces":{"Kind":"Ids","Ids":[]}}});
    Publish(
        &Source,
        "Principals",
        json!({"Id":"consumer","Name":"Consumer","Access":Access}),
    )
    .await;
    let Key = Source.Issue("consumer", &Access).await;
    for (Via, Code) in [
        (Source.Service.Host.HostId.as_str(), "Gateway.LoopDetected"),
        ("a,b,c,d,e", "Gateway.HopExceeded"),
        ("a,b,a", "Gateway.LoopDetected"),
    ] {
        let Response = Source
            .With(&Key, Method::GET, "/Api/V3/Models")
            .header("Armillary-Via", Via)
            .send()
            .await
            .unwrap();
        assert_eq!(ClientApi::Refusal(Response).await.1, Code);
    }
    let Local = Fixture::New(false).await;
    Publish(
        &Local,
        "Gateway/Credentials/Write",
        json!({"SecretRef":"managed:host","ExpectedRevision":0,"OperationId":"Create","Value":Key}),
    )
    .await;
    Publish(&Local,"Config/Instances",json!({"Id":"remote","Revision":1,"Driver":"Armillary","Endpoint":Source.Url,"SecretRef":"managed:host","ResourceGroup":"remote","MaxConcurrency":2,"Parameters":{}})).await;
    Publish(&Local,"Gateway/Configurations/Publish",json!({"OperationId":"Enable","ExpectedRevision":0,"Configuration":{"Kind":"InstancePolicies","Value":{"Id":"remote","Revision":1,"Instance":{"Id":"remote"},"Enabled":true}}})).await;
    let Probe = Publish(
        &Local,
        "Gateway/Instances/Probe",
        json!({"Instance":{"Id":"remote","Revision":1}}),
    )
    .await;
    assert_eq!(Probe["Observation"]["Models"], json!(["pool"]));
    let Contract = &Probe["Observation"]["ModelDetails"]["pool"]["Contract"];
    ValidateDocument("ModelContract", Contract).unwrap();
    assert!(Contract["Terms"].is_array());
    // Match JSON.stringify, which removes the fractional part of integral bounds.
    let mut Contract = Contract.clone();
    for Control in Contract["Controls"].as_object_mut().unwrap().values_mut() {
        for Field in ["Minimum", "Maximum"] {
            if let Some(Number) = Control[Field].as_f64()
                && Number.fract() == 0.0
            {
                Control[Field] = json!(Number as i64);
            }
        }
    }

    Publish(&Local,"Config/Bindings",json!({"Id":"relay","Revision":1,"Instance":{"Id":"remote"},"ProviderModel":"pool","Parameters":{"Contract":Contract},"Capabilities":Contract["Capabilities"],"ContextTokens":Contract["ContextTokens"],"MaxOutputTokens":Contract["MaxOutputTokens"],"Recipe":{"Version":"1","Profile":"Agent"}})).await;
    ModelRoutes::Single(&Local.Service.Host.Store, "relay", 1).await;
    let mut Body = json!({"Messages":[{"Role":"User","Blocks":[{"Kind":"Text","Text":"no-tool"}]}],"MaxOutputTokens":64});
    for Key in ["first", "second"] {
        let Stream = Local
            .Request(Method::POST, "/Api/V3/Models/relay/Calls")
            .header("Idempotency-Key", Key)
            .header(header::ACCEPT, "text/event-stream")
            .json(&Body)
            .send()
            .await
            .unwrap()
            .error_for_status()
            .unwrap()
            .text()
            .await
            .unwrap();
        let Last: Value = serde_json::from_str(
            Stream
                .lines()
                .rev()
                .find_map(|L| L.strip_prefix("data:"))
                .expect("terminal event"),
        )
        .unwrap();
        assert_eq!(Last["Kind"], "Call.Completed", "{Last}");
        Body["After"] = Last["Call"]["Id"].clone();
    }
    let Page: Value = Source
        .With(&Key, Method::GET, "/Api/V3/Calls")
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let Calls = Page["Items"].as_array().unwrap();
    assert_eq!(Calls.len(), 2);
    assert_eq!(Calls[0]["After"], Calls[1]["Id"]);
    assert_eq!(Source.Model.Requests.lock().await.len(), 2);
}
