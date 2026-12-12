use ArmillaryDrivers::{
    HttpTransport, Parameters,
    Recipes::{self, EffectiveRequest, FieldConstraint, OutputBudget},
};
use ArmillaryProtocol::{BackendInstance, DriverManifest, ModelBinding};
use ArmillaryServerPorts::ModelControls::ControlValues;
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn Manifest(Api: &str) -> DriverManifest {
    serde_json::from_value(json!({"Id":Api,"Version":"1.0.0","Protocol":"native-test","Capabilities":["Chat"],"RemoteCancellation":false,
        "ModelRecipes":{"Version":"1","Profiles":["Agent"],"Catalog":{"Id":Api,"Revision":"pinned-catalog","Parameters":Parameters::Catalog()["apis"][Api]["parameters"]}}})).unwrap()
}
fn Instance(Api: &str) -> BackendInstance {
    serde_json::from_value(json!({"Id":"i","Revision":1,"Driver":Api,"Endpoint":"http://127.0.0.1:1","ResourceGroup":"g","MaxConcurrency":1,"Parameters":{}})).unwrap()
}
fn Binding(Parameters: Value) -> ModelBinding {
    serde_json::from_value(json!({"Id":"b","Revision":1,"Instance":{"Id":"i","Revision":1},"ProviderModel":"opaque","ContextTokens":8192,"MaxOutputTokens":512,"Capabilities":["Chat"],"Parameters":Parameters,
        "Recipe":{"Version":"1","Profile":"Agent","CatalogRevision":"pinned-catalog","Controls":{
            "effort":{"Kind":"Enum","Values":["low","high"],"Default":"low","Native":{"low":{"reasoning":{"effort":"low"}},"high":{"reasoning":{"effort":"high"}}}},
            "futureCount":{"Kind":"Integer","Minimum":0,"Maximum":9,"Default":0,"Path":"/future/count"}}}})).unwrap()
}
fn Resolve(
    Api: &str,
    Instance: &BackendInstance,
    Binding: &ModelBinding,
    Controls: Option<&ControlValues>,
) -> ArmillaryServerPorts::Result<Recipes::ResolvedRecipe> {
    Recipes::Resolve(&Manifest(Api), Instance, Binding, Controls, |Plan| {
        Plan.Finish(&Default::default(), json!({}), vec![])
    })
}
fn Finish(
    Recipe: Recipes::ResolvedRecipe,
    Remaining: u64,
) -> ArmillaryServerPorts::Result<EffectiveRequest> {
    Recipe.Finish(json!({"model":"opaque","messages":[{"role":"user","content":"private transcript"}],"tools":[]}),
        &[FieldConstraint{Pointer:"/n",Value:json!(1)},FieldConstraint{Pointer:"/stream",Value:json!(true)}],
        OutputBudget{Pointer:"/max_tokens",Maximum:512,Remaining})
}

#[test]
fn NativeLayersKeepAllSevenProviderExtensionsAndRedactEvidence() {
    for Api in Parameters::Catalog()["apis"].as_object().unwrap().keys() {
        let mut Instance = Instance(Api);
        Instance.ModelDefaults = Some(serde_json::from_value(json!({"Parameters":{"future":{"private":"private config","other":9},"stop":["x"]},
            "RequestOptions":{"Headers":{"X-Custom":{"Value":"private header"}},"Query":[{"Name":"metadata","Value":{"Value":"private query"}}]}})).unwrap());
        let Binding = Binding(
            json!({"future":{"enabled":false,"count":0,"empty":[],"nil":null},"reasoning":{"effort":"low","summary":"auto"}}),
        );
        let Controls = serde_json::from_value(json!({"effort":"high","futureCount":2})).unwrap();
        let Request = Finish(
            Resolve(Api, &Instance, &Binding, Some(&Controls)).unwrap(),
            64,
        )
        .unwrap();
        assert_eq!(
            Request.Body["future"],
            json!({"private":"private config","other":9,"enabled":false,"count":2,"empty":[],"nil":null})
        );
        assert_eq!(
            Request.Body["reasoning"],
            json!({"effort":"high","summary":"auto"})
        );
        assert_eq!(Request.Body["stop"], json!(["x"]));
        assert!(Request.Body["future"]["count"].is_i64());
        assert_eq!(Request.Body["max_tokens"], 64);
        for Secret in [
            "private config",
            "private header",
            "private query",
            "private transcript",
        ] {
            assert!(!Request.Evidence.to_string().contains(Secret));
        }
        assert_eq!(Request.Evidence["OutputBudget"]["Explicit"], false);
        assert_eq!(
            Request.Evidence["Controls"],
            json!(["effort", "futureCount"])
        );
        assert_eq!(Request.Sources["/future/private"], "InstanceDefaults");
        assert_eq!(Request.Sources["/future/enabled"], "Recipe");
        assert_eq!(Request.Sources["/future/count"], "Control");
        assert_eq!(Request.Sources["/reasoning/effort"], "Control");
        assert_eq!(Request.Sources["/reasoning/summary"], "Recipe");
        assert_eq!(Request.Sources["/model"], "Runtime");
        assert_eq!(Request.Sources["/max_tokens"], "Runtime");
    }
}

#[test]
fn RecipeControlValuesOutsideTheirContractAreRejected() {
    let Binding = Binding(json!({}));
    // Names the Recipe does not declare are the Host's to admit; a candidate
    // applies them as standard controls or records them as unapplied.
    let Other: ControlValues = serde_json::from_value(json!({"model":"different"})).unwrap();
    Recipes::ValidateControls(&Binding, Some(&Other)).unwrap();
    for (Values, Code) in [
        (json!({"effort":"max"}), "Controls.Invalid"),
        (json!({"futureCount":1.5}), "Controls.Invalid"),
        (json!({"futureCount":10}), "Controls.Invalid"),
    ] {
        let Values: ControlValues = serde_json::from_value(Values).unwrap();
        assert_eq!(
            Recipes::ValidateControls(&Binding, Some(&Values))
                .unwrap_err()
                .Code,
            Code
        );
    }
    let Valid: ControlValues = serde_json::from_value(json!({"futureCount":3})).unwrap();
    Recipes::ValidateControls(&Binding, Some(&Valid)).unwrap();
}

#[test]
fn RecipeControlsThatWriteOwnedFieldsFailPublication() {
    let Api = "vLLM";
    let mut Binding = Binding(json!({}));
    Binding.Recipe.as_mut().unwrap().Controls = Some(
        serde_json::from_value(json!({"swap":{"Kind":"Boolean","Default":false,"WhenTrue":{"model":"other"},"WhenFalse":{}}})).unwrap(),
    );
    let Values: ControlValues = serde_json::from_value(json!({"swap":true})).unwrap();
    let Recipe = Resolve(Api, &Instance(Api), &Binding, Some(&Values)).unwrap();
    assert_eq!(
        Finish(Recipe, 512).err().unwrap().Code,
        "Model.ParameterOwned"
    );
}

#[test]
fn RuntimeAuthorityAndProfileConflictsAreNotOverwritten() {
    let Api = "vLLM";
    for Key in ["model", "messages", "tools"] {
        let Recipe = Resolve(Api, &Instance(Api), &Binding(json!({Key:[]})), None).unwrap();
        assert_eq!(
            Finish(Recipe, 512).err().unwrap().Code,
            "Model.ParameterOwned"
        );
    }
    for Params in [json!({"n":2}), json!({"stream":false})] {
        let Recipe = Resolve(Api, &Instance(Api), &Binding(Params), None).unwrap();
        assert_eq!(
            Finish(Recipe, 512).err().unwrap().Code,
            "Model.ProfileConflict"
        );
    }
    let mut Binding = Binding(json!({}));
    Binding.Recipe.as_mut().unwrap().Profile = "Background".into();
    assert_eq!(
        Resolve(Api, &Instance(Api), &Binding, None)
            .err()
            .unwrap()
            .Code,
        "Model.ProfileUnsupported"
    );
}

#[test]
fn ExplicitTokenLimitsFailInsteadOfBeingClamped() {
    let Api = "vLLM";
    for Value in [json!(65), json!(0), json!(-1), json!(null), json!("64")] {
        let Recipe = Resolve(
            Api,
            &Instance(Api),
            &Binding(json!({"max_tokens":Value})),
            None,
        )
        .unwrap();
        assert_eq!(
            Finish(Recipe, 64).err().unwrap().Code,
            "Model.BudgetConflict"
        );
    }
    let Request = Finish(
        Resolve(
            Api,
            &Instance(Api),
            &Binding(json!({"max_tokens":32})),
            None,
        )
        .unwrap(),
        64,
    )
    .unwrap();
    assert_eq!(Request.Body["max_tokens"], 32);
    assert_eq!(Request.Evidence["OutputBudget"]["Explicit"], true);
}

#[test]
fn AliasesRequirePinnedCatalogAndPendingAssemblyIsNeverLost() {
    let Api = "vLLM";
    let mut EnableThinkingBinding =
        Binding(json!({"chat_template_kwargs":{"enable_thinking":false}}));
    EnableThinkingBinding.Recipe.as_mut().unwrap().Aliases =
        Some(serde_json::from_value(json!({"enable_thinking":true})).unwrap());
    let Request = Resolve(Api, &Instance(Api), &EnableThinkingBinding, None).unwrap();
    assert_eq!(
        Request.Parameters["chat_template_kwargs"]["enable_thinking"],
        false
    );
    EnableThinkingBinding
        .Recipe
        .as_mut()
        .unwrap()
        .CatalogRevision = Some("different".into());
    assert_eq!(
        Resolve(Api, &Instance(Api), &EnableThinkingBinding, None)
            .err()
            .unwrap()
            .Code,
        "Model.CatalogRevision"
    );
    let Api = "OpenAI";
    let mut Binding = Binding(json!({}));
    Binding.Recipe.as_mut().unwrap().Aliases =
        Some(serde_json::from_value(json!({"include":[]})).unwrap());
    assert_eq!(
        Resolve(Api, &Instance(Api), &Binding, None)
            .err()
            .unwrap()
            .Code,
        "Model.ParameterAssembly"
    );
}

#[test]
fn OldDriverCannotSilentlyIgnoreRecipeFields() {
    let mut Driver = Manifest("vLLM");
    Driver.ModelRecipes = None;
    let mut Binding = Binding(json!({}));
    assert_eq!(
        Recipes::ValidateBinding(&Driver, &Instance(&Driver.Id), &Binding)
            .unwrap_err()
            .Code,
        "Model.RecipeUnsupported"
    );
    Binding.Recipe = None;
    Recipes::ValidateBinding(&Driver, &Instance(&Driver.Id), &Binding).unwrap();
    let mut Instance = Instance(&Driver.Id);
    Instance.ModelDefaults = Some(serde_json::from_value(json!({"Parameters":{}})).unwrap());
    assert_eq!(
        Recipes::ValidateBinding(&Driver, &Instance, &Binding)
            .unwrap_err()
            .Code,
        "Model.RecipeUnsupported"
    );
}

#[test]
fn CompactJsonCannotAmplifyParameterEvidenceWithoutBound() {
    let Fields: serde_json::Map<String, Value> = (0..10000)
        .map(|Index| (format!("k{Index}"), json!(0)))
        .collect();
    let Body = json!({"x".repeat(1000): Fields});
    assert!(
        ArmillaryServerPorts::StableJson::ToVec(&Body)
            .unwrap()
            .len()
            < 1_048_576
    );
    let Error = Resolve("vLLM", &Instance("vLLM"), &Binding(Body), None)
        .err()
        .unwrap();
    assert_eq!(Error.Code, "Model.RecipeLimit");
}

#[test]
fn BoundedEvidenceReportsTruncationWithoutTruncatingNativeParameters() {
    let Api = "vLLM";
    let Parameters: serde_json::Map<String, Value> = (0..600)
        .map(|Index| (format!("{}{Index}", "x".repeat(480)), json!(1)))
        .collect();
    let mut Defaults = Parameters.clone();
    for Value in Defaults.values_mut() {
        *Value = json!(0);
    }
    let mut Instance = Instance(Api);
    Instance.ModelDefaults = Some(serde_json::from_value(json!({"Parameters":Defaults})).unwrap());
    let Request = Finish(
        Resolve(Api, &Instance, &Binding(json!(Parameters)), None).unwrap(),
        64,
    )
    .unwrap();
    for (Key, Value) in Parameters {
        assert_eq!(Request.Body[&Key], Value);
    }
    assert_eq!(Request.Evidence["OverwrittenPathCount"], 600);
    assert_eq!(Request.Evidence["OverwrittenPathsTruncated"], true);
    assert_eq!(Request.Evidence["ParameterPathsTruncated"], true);
    assert!(
        ArmillaryServerPorts::StableJson::ToVec(&Request.Evidence)
            .unwrap()
            .len()
            < 300_000
    );
}

#[tokio::test]
async fn RequestOptionsMergeAndResolveReferencesWithoutLeakingValues() {
    let Api = "vLLM";
    let Directory = tempfile::tempdir().unwrap();
    let Path = Directory.path().join("secret");
    std::fs::write(&Path, "private-credential\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&Path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let Transport =
        HttpTransport::New(BTreeMap::from([("credential".into(), Path.clone())])).unwrap();
    let mut Instance = Instance(Api);
    Instance.ModelDefaults=Some(serde_json::from_value(json!({"Parameters":{},"RequestOptions":{"Headers":{"X-API-Version":{"Value":"old"},"x-remove":{"Value":"obsolete"}},"Query":[{"Name":"obsolete","Value":{"Value":"old"}}]}})).unwrap());
    let mut Binding = Binding(json!({}));
    Binding.Recipe.as_mut().unwrap().RequestOptions=Some(serde_json::from_value(json!({"Headers":{"x-api-version":{"Value":"new"},"Authorization":{"SecretRef":"credential","Prefix":"Bearer "}},"RemoveHeaders":["X-Remove"],"Query":[{"Name":"tag","Value":{"Value":"a"}},{"Name":"tag","Value":{"Value":"b"}},{"Name":"key","Value":{"SecretRef":"credential"}}]})).unwrap());
    let Effective = Finish(Resolve(Api, &Instance, &Binding, None).unwrap(), 64).unwrap();
    assert_eq!(Effective.Headers.len(), 2);
    let Request = reqwest::Client::new()
        .post("http://127.0.0.1:1/native")
        .json(&Effective.Body)
        .build()
        .unwrap();
    let Request = Transport
        .ApplyModelOptions(Request, &Effective)
        .await
        .unwrap();
    assert_eq!(
        Request.headers()["authorization"],
        "Bearer private-credential"
    );
    assert!(Request.headers()["authorization"].is_sensitive());
    assert_eq!(Request.headers()["x-api-version"], "new");
    assert_eq!(
        Request.url().query(),
        Some("tag=a&tag=b&key=private-credential")
    );
    assert!(!Effective.Evidence.to_string().contains("credential"));
    let Conflict = reqwest::Client::new()
        .post("http://127.0.0.1:1/native")
        .bearer_auth("adapter")
        .build()
        .unwrap();
    assert_eq!(
        Transport
            .ApplyModelOptions(Conflict, &Effective)
            .await
            .err()
            .unwrap()
            .Code,
        "Model.RequestHeader"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&Path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let Request = reqwest::Client::new()
            .post("http://127.0.0.1:1/native")
            .build()
            .unwrap();
        assert_eq!(
            Transport
                .ApplyModelOptions(Request, &Effective)
                .await
                .err()
                .unwrap()
                .Code,
            "Secret.Permissions"
        );
    }
}

#[test]
fn MalformedOrUnsafeRequestOptionsFailBeforeDispatch() {
    let Api = "vLLM";
    for Options in [
        json!({"Headers":{"X-Test":{"Value":"a"},"x-test":{"Value":"b"}}}),
        json!({"Headers":{"Authorization":{"Value":"private credential"}}}),
        json!({"Headers":{"Host":{"Value":"different"}}}),
        json!({"Headers":{"X-Test":{"Value":"private\r\ninjected"}}}),
        json!({"Query":[{"Name":"key","Value":{"Value":"private"}}]}),
    ] {
        let mut Binding = Binding(json!({}));
        Binding.Recipe.as_mut().unwrap().RequestOptions =
            Some(serde_json::from_value(Options).unwrap());
        let Error = Resolve(Api, &Instance(Api), &Binding, None).err().unwrap();
        assert!(!json!(Error).to_string().contains("private"));
    }
}
