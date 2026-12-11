use ArmillaryCore::ModelControls::ControlValues;
use ArmillaryDrivers::{
    HttpTransport, Parameters,
    Recipes::{self, EffectiveRequest, FieldConstraint, OutputBudget},
};
use ArmillaryProtocol::{BackendInstance, DriverManifest, ModelBinding};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn Manifest(Api: &str) -> DriverManifest {
    serde_json::from_value(json!({"id":Api,"version":"1.0.0","protocol":"native-test","capabilities":["chat"],"remoteCancellation":false,
        "modelRecipes":{"version":"1","profiles":["agent"],"catalog":{"id":Api,"revision":"pinned-catalog","parameters":Parameters::Catalog()["apis"][Api]["parameters"]}}})).unwrap()
}
fn Instance(Api: &str) -> BackendInstance {
    serde_json::from_value(json!({"id":"i","revision":1,"driver":Api,"endpoint":"http://127.0.0.1:1","resourceGroup":"g","maxConcurrency":1,"parameters":{}})).unwrap()
}
fn Binding(Parameters: Value) -> ModelBinding {
    serde_json::from_value(json!({"id":"b","revision":1,"instance":{"id":"i","revision":1},"providerModel":"opaque","contextTokens":8192,"maxOutputTokens":512,"capabilities":["chat"],"parameters":Parameters,
        "recipe":{"version":"1","profile":"agent","catalogRevision":"pinned-catalog","controls":{
            "effort":{"kind":"enum","values":["low","high"],"default":"low","native":{"low":{"reasoning":{"effort":"low"}},"high":{"reasoning":{"effort":"high"}}}},
            "futureCount":{"kind":"integer","minimum":0,"maximum":9,"default":0,"path":"/future/count"}}}})).unwrap()
}
fn Resolve(
    Api: &str,
    Instance: &BackendInstance,
    Binding: &ModelBinding,
    Controls: Option<&ControlValues>,
) -> ArmillaryCore::Result<Recipes::ResolvedRecipe> {
    Recipes::Resolve(&Manifest(Api), Instance, Binding, Controls, |Plan| {
        Plan.Finish(&Default::default(), json!({}), vec![])
    })
}
fn Finish(
    Recipe: Recipes::ResolvedRecipe,
    Remaining: u64,
) -> ArmillaryCore::Result<EffectiveRequest> {
    Recipe.Finish(json!({"model":"opaque","messages":[{"role":"user","content":"private transcript"}],"tools":[]}),
        &[FieldConstraint{Pointer:"/n",Value:json!(1)},FieldConstraint{Pointer:"/stream",Value:json!(true)}],
        OutputBudget{Pointer:"/max_tokens",Maximum:512,Remaining})
}

#[test]
fn NativeLayersKeepAllSevenProviderExtensionsAndRedactEvidence() {
    for Api in Parameters::Catalog()["apis"].as_object().unwrap().keys() {
        let mut Instance = Instance(Api);
        Instance.ModelDefaults = Some(serde_json::from_value(json!({"parameters":{"future":{"private":"private config","other":9},"stop":["x"]},
            "requestOptions":{"headers":{"X-Custom":{"value":"private header"}},"query":[{"name":"metadata","value":{"value":"private query"}}]}})).unwrap());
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
        assert_eq!(Request.Sources["/future/private"], "instanceDefaults");
        assert_eq!(Request.Sources["/future/enabled"], "recipe");
        assert_eq!(Request.Sources["/future/count"], "control");
        assert_eq!(Request.Sources["/reasoning/effort"], "control");
        assert_eq!(Request.Sources["/reasoning/summary"], "recipe");
        assert_eq!(Request.Sources["/model"], "runtime");
        assert_eq!(Request.Sources["/max_tokens"], "runtime");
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
        serde_json::from_value(json!({"swap":{"kind":"boolean","default":false,"whenTrue":{"model":"other"},"whenFalse":{}}})).unwrap(),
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
    Binding.Recipe.as_mut().unwrap().Profile = "background".into();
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
    Instance.ModelDefaults = Some(serde_json::from_value(json!({"parameters":{}})).unwrap());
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
    assert!(ArmillaryCore::StableJson::ToVec(&Body).unwrap().len() < 1_048_576);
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
    Instance.ModelDefaults = Some(serde_json::from_value(json!({"parameters":Defaults})).unwrap());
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
        ArmillaryCore::StableJson::ToVec(&Request.Evidence)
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
    Instance.ModelDefaults=Some(serde_json::from_value(json!({"parameters":{},"requestOptions":{"headers":{"X-API-Version":{"value":"old"},"x-remove":{"value":"obsolete"}},"query":[{"name":"obsolete","value":{"value":"old"}}]}})).unwrap());
    let mut Binding = Binding(json!({}));
    Binding.Recipe.as_mut().unwrap().RequestOptions=Some(serde_json::from_value(json!({"headers":{"x-api-version":{"value":"new"},"Authorization":{"secretRef":"credential","prefix":"Bearer "}},"removeHeaders":["X-Remove"],"query":[{"name":"tag","value":{"value":"a"}},{"name":"tag","value":{"value":"b"}},{"name":"key","value":{"secretRef":"credential"}}]})).unwrap());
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
        json!({"headers":{"X-Test":{"value":"a"},"x-test":{"value":"b"}}}),
        json!({"headers":{"Authorization":{"value":"private credential"}}}),
        json!({"headers":{"Host":{"value":"different"}}}),
        json!({"headers":{"X-Test":{"value":"private\r\ninjected"}}}),
        json!({"query":[{"name":"key","value":{"value":"private"}}]}),
    ] {
        let mut Binding = Binding(json!({}));
        Binding.Recipe.as_mut().unwrap().RequestOptions =
            Some(serde_json::from_value(Options).unwrap());
        let Error = Resolve(Api, &Instance(Api), &Binding, None).err().unwrap();
        assert!(!json!(Error).to_string().contains("private"));
    }
}
