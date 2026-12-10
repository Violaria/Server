use armillaryCore::modelControls::ControlValues;
use armillaryDrivers::{
    HttpTransport, parameters,
    recipes::{self, EffectiveRequest, FieldConstraint, OutputBudget},
};
use armillaryProtocol::{BackendInstance, DriverManifest, ModelBinding};
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn manifest(api: &str) -> DriverManifest {
    serde_json::from_value(json!({"id":api,"version":"1.0.0","protocol":"native-test","capabilities":["chat"],"remoteCancellation":false,
        "modelRecipes":{"version":"1","profiles":["agent"],"catalog":{"id":api,"revision":"pinned-catalog","parameters":parameters::catalog()["apis"][api]["parameters"]}}})).unwrap()
}
fn instance(api: &str) -> BackendInstance {
    serde_json::from_value(json!({"id":"i","revision":1,"driver":api,"endpoint":"http://127.0.0.1:1","resourceGroup":"g","maxConcurrency":1,"parameters":{}})).unwrap()
}
fn binding(parameters: Value) -> ModelBinding {
    serde_json::from_value(json!({"id":"b","revision":1,"instance":{"id":"i","revision":1},"providerModel":"opaque","contextTokens":8192,"maxOutputTokens":512,"capabilities":["chat"],"parameters":parameters,
        "recipe":{"version":"1","profile":"agent","catalogRevision":"pinned-catalog","controls":{
            "effort":{"kind":"enum","values":["low","high"],"default":"low","native":{"low":{"reasoning":{"effort":"low"}},"high":{"reasoning":{"effort":"high"}}}},
            "futureCount":{"kind":"integer","minimum":0,"maximum":9,"default":0,"path":"/future/count"}}}})).unwrap()
}
fn resolve(
    api: &str,
    instance: &BackendInstance,
    binding: &ModelBinding,
    controls: Option<&ControlValues>,
) -> armillaryCore::Result<recipes::ResolvedRecipe> {
    recipes::resolve(&manifest(api), instance, binding, controls, |plan| {
        plan.finish(&Default::default(), json!({}), vec![])
    })
}
fn finish(
    recipe: recipes::ResolvedRecipe,
    remaining: u64,
) -> armillaryCore::Result<EffectiveRequest> {
    recipe.finish(json!({"model":"opaque","messages":[{"role":"user","content":"private transcript"}],"tools":[]}),
        &[FieldConstraint{pointer:"/n",value:json!(1)},FieldConstraint{pointer:"/stream",value:json!(true)}],
        OutputBudget{pointer:"/max_tokens",maximum:512,remaining})
}

#[test]
fn nativeLayersKeepAllSevenProviderExtensionsAndRedactEvidence() {
    for api in parameters::catalog()["apis"].as_object().unwrap().keys() {
        let mut instance = instance(api);
        instance.modelDefaults = Some(serde_json::from_value(json!({"parameters":{"future":{"private":"private config","other":9},"stop":["x"]},
            "requestOptions":{"headers":{"X-Custom":{"value":"private header"}},"query":[{"name":"metadata","value":{"value":"private query"}}]}})).unwrap());
        let binding = binding(
            json!({"future":{"enabled":false,"count":0,"empty":[],"nil":null},"reasoning":{"effort":"low","summary":"auto"}}),
        );
        let controls = serde_json::from_value(json!({"effort":"high","futureCount":2})).unwrap();
        let request = finish(
            resolve(api, &instance, &binding, Some(&controls)).unwrap(),
            64,
        )
        .unwrap();
        assert_eq!(
            request.body["future"],
            json!({"private":"private config","other":9,"enabled":false,"count":2,"empty":[],"nil":null})
        );
        assert_eq!(
            request.body["reasoning"],
            json!({"effort":"high","summary":"auto"})
        );
        assert_eq!(request.body["stop"], json!(["x"]));
        assert!(request.body["future"]["count"].is_i64());
        assert_eq!(request.body["max_tokens"], 64);
        for secret in [
            "private config",
            "private header",
            "private query",
            "private transcript",
        ] {
            assert!(!request.evidence.to_string().contains(secret));
        }
        assert_eq!(request.evidence["outputBudget"]["explicit"], false);
        assert_eq!(
            request.evidence["controls"],
            json!(["effort", "futureCount"])
        );
        assert_eq!(request.sources["/future/private"], "instanceDefaults");
        assert_eq!(request.sources["/future/enabled"], "recipe");
        assert_eq!(request.sources["/future/count"], "control");
        assert_eq!(request.sources["/reasoning/effort"], "control");
        assert_eq!(request.sources["/reasoning/summary"], "recipe");
        assert_eq!(request.sources["/model"], "runtime");
        assert_eq!(request.sources["/max_tokens"], "runtime");
    }
}

#[test]
fn recipeControlValuesOutsideTheirContractAreRejected() {
    let binding = binding(json!({}));
    // Names the Recipe does not declare are the Host's to admit; a candidate
    // applies them as standard controls or records them as unapplied.
    let other: ControlValues = serde_json::from_value(json!({"model":"different"})).unwrap();
    recipes::validateControls(&binding, Some(&other)).unwrap();
    for (values, code) in [
        (json!({"effort":"max"}), "controls.invalid"),
        (json!({"futureCount":1.5}), "controls.invalid"),
        (json!({"futureCount":10}), "controls.invalid"),
    ] {
        let values: ControlValues = serde_json::from_value(values).unwrap();
        assert_eq!(
            recipes::validateControls(&binding, Some(&values))
                .unwrap_err()
                .code,
            code
        );
    }
    let valid: ControlValues = serde_json::from_value(json!({"futureCount":3})).unwrap();
    recipes::validateControls(&binding, Some(&valid)).unwrap();
}

#[test]
fn recipeControlsThatWriteOwnedFieldsFailPublication() {
    let api = "vLLM";
    let mut binding = binding(json!({}));
    binding.recipe.as_mut().unwrap().controls = Some(
        serde_json::from_value(json!({"swap":{"kind":"boolean","default":false,"whenTrue":{"model":"other"},"whenFalse":{}}})).unwrap(),
    );
    let values: ControlValues = serde_json::from_value(json!({"swap":true})).unwrap();
    let recipe = resolve(api, &instance(api), &binding, Some(&values)).unwrap();
    assert_eq!(
        finish(recipe, 512).err().unwrap().code,
        "model.parameterOwned"
    );
}

#[test]
fn runtimeAuthorityAndProfileConflictsAreNotOverwritten() {
    let api = "vLLM";
    for key in ["model", "messages", "tools"] {
        let recipe = resolve(api, &instance(api), &binding(json!({key:[]})), None).unwrap();
        assert_eq!(
            finish(recipe, 512).err().unwrap().code,
            "model.parameterOwned"
        );
    }
    for params in [json!({"n":2}), json!({"stream":false})] {
        let recipe = resolve(api, &instance(api), &binding(params), None).unwrap();
        assert_eq!(
            finish(recipe, 512).err().unwrap().code,
            "model.profileConflict"
        );
    }
    let mut binding = binding(json!({}));
    binding.recipe.as_mut().unwrap().profile = "background".into();
    assert_eq!(
        resolve(api, &instance(api), &binding, None)
            .err()
            .unwrap()
            .code,
        "model.profileUnsupported"
    );
}

#[test]
fn explicitTokenLimitsFailInsteadOfBeingClamped() {
    let api = "vLLM";
    for value in [json!(65), json!(0), json!(-1), json!(null), json!("64")] {
        let recipe = resolve(
            api,
            &instance(api),
            &binding(json!({"max_tokens":value})),
            None,
        )
        .unwrap();
        assert_eq!(
            finish(recipe, 64).err().unwrap().code,
            "model.budgetConflict"
        );
    }
    let request = finish(
        resolve(
            api,
            &instance(api),
            &binding(json!({"max_tokens":32})),
            None,
        )
        .unwrap(),
        64,
    )
    .unwrap();
    assert_eq!(request.body["max_tokens"], 32);
    assert_eq!(request.evidence["outputBudget"]["explicit"], true);
}

#[test]
fn aliasesRequirePinnedCatalogAndPendingAssemblyIsNeverLost() {
    let api = "vLLM";
    let mut enableThinkingBinding =
        binding(json!({"chat_template_kwargs":{"enable_thinking":false}}));
    enableThinkingBinding.recipe.as_mut().unwrap().aliases =
        Some(serde_json::from_value(json!({"enable_thinking":true})).unwrap());
    let request = resolve(api, &instance(api), &enableThinkingBinding, None).unwrap();
    assert_eq!(
        request.parameters["chat_template_kwargs"]["enable_thinking"],
        false
    );
    enableThinkingBinding
        .recipe
        .as_mut()
        .unwrap()
        .catalogRevision = Some("different".into());
    assert_eq!(
        resolve(api, &instance(api), &enableThinkingBinding, None)
            .err()
            .unwrap()
            .code,
        "model.catalogRevision"
    );
    let api = "OpenAI";
    let mut binding = binding(json!({}));
    binding.recipe.as_mut().unwrap().aliases =
        Some(serde_json::from_value(json!({"include":[]})).unwrap());
    assert_eq!(
        resolve(api, &instance(api), &binding, None)
            .err()
            .unwrap()
            .code,
        "model.parameterAssembly"
    );
}

#[test]
fn oldDriverCannotSilentlyIgnoreRecipeFields() {
    let mut driver = manifest("vLLM");
    driver.modelRecipes = None;
    let mut binding = binding(json!({}));
    assert_eq!(
        recipes::validateBinding(&driver, &instance(&driver.id), &binding)
            .unwrap_err()
            .code,
        "model.recipeUnsupported"
    );
    binding.recipe = None;
    recipes::validateBinding(&driver, &instance(&driver.id), &binding).unwrap();
    let mut instance = instance(&driver.id);
    instance.modelDefaults = Some(serde_json::from_value(json!({"parameters":{}})).unwrap());
    assert_eq!(
        recipes::validateBinding(&driver, &instance, &binding)
            .unwrap_err()
            .code,
        "model.recipeUnsupported"
    );
}

#[test]
fn compactJsonCannotAmplifyParameterEvidenceWithoutBound() {
    let fields: serde_json::Map<String, Value> = (0..10000)
        .map(|index| (format!("k{index}"), json!(0)))
        .collect();
    let body = json!({"x".repeat(1000): fields});
    assert!(armillaryCore::stableJson::toVec(&body).unwrap().len() < 1_048_576);
    let error = resolve("vLLM", &instance("vLLM"), &binding(body), None)
        .err()
        .unwrap();
    assert_eq!(error.code, "model.recipeLimit");
}

#[test]
fn boundedEvidenceReportsTruncationWithoutTruncatingNativeParameters() {
    let api = "vLLM";
    let parameters: serde_json::Map<String, Value> = (0..600)
        .map(|index| (format!("{}{index}", "x".repeat(480)), json!(1)))
        .collect();
    let mut defaults = parameters.clone();
    for value in defaults.values_mut() {
        *value = json!(0);
    }
    let mut instance = instance(api);
    instance.modelDefaults = Some(serde_json::from_value(json!({"parameters":defaults})).unwrap());
    let request = finish(
        resolve(api, &instance, &binding(json!(parameters)), None).unwrap(),
        64,
    )
    .unwrap();
    for (key, value) in parameters {
        assert_eq!(request.body[&key], value);
    }
    assert_eq!(request.evidence["overwrittenPathCount"], 600);
    assert_eq!(request.evidence["overwrittenPathsTruncated"], true);
    assert_eq!(request.evidence["parameterPathsTruncated"], true);
    assert!(
        armillaryCore::stableJson::toVec(&request.evidence)
            .unwrap()
            .len()
            < 300_000
    );
}

#[tokio::test]
async fn requestOptionsMergeAndResolveReferencesWithoutLeakingValues() {
    let api = "vLLM";
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("secret");
    std::fs::write(&path, "private-credential\n").unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    let transport =
        HttpTransport::new(BTreeMap::from([("credential".into(), path.clone())])).unwrap();
    let mut instance = instance(api);
    instance.modelDefaults=Some(serde_json::from_value(json!({"parameters":{},"requestOptions":{"headers":{"X-API-Version":{"value":"old"},"x-remove":{"value":"obsolete"}},"query":[{"name":"obsolete","value":{"value":"old"}}]}})).unwrap());
    let mut binding = binding(json!({}));
    binding.recipe.as_mut().unwrap().requestOptions=Some(serde_json::from_value(json!({"headers":{"x-api-version":{"value":"new"},"Authorization":{"secretRef":"credential","prefix":"Bearer "}},"removeHeaders":["X-Remove"],"query":[{"name":"tag","value":{"value":"a"}},{"name":"tag","value":{"value":"b"}},{"name":"key","value":{"secretRef":"credential"}}]})).unwrap());
    let effective = finish(resolve(api, &instance, &binding, None).unwrap(), 64).unwrap();
    assert_eq!(effective.headers.len(), 2);
    let request = reqwest::Client::new()
        .post("http://127.0.0.1:1/native")
        .json(&effective.body)
        .build()
        .unwrap();
    let request = transport
        .applyModelOptions(request, &effective)
        .await
        .unwrap();
    assert_eq!(
        request.headers()["authorization"],
        "Bearer private-credential"
    );
    assert!(request.headers()["authorization"].is_sensitive());
    assert_eq!(request.headers()["x-api-version"], "new");
    assert_eq!(
        request.url().query(),
        Some("tag=a&tag=b&key=private-credential")
    );
    assert!(!effective.evidence.to_string().contains("credential"));
    let conflict = reqwest::Client::new()
        .post("http://127.0.0.1:1/native")
        .bearer_auth("adapter")
        .build()
        .unwrap();
    assert_eq!(
        transport
            .applyModelOptions(conflict, &effective)
            .await
            .err()
            .unwrap()
            .code,
        "model.requestHeader"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        let request = reqwest::Client::new()
            .post("http://127.0.0.1:1/native")
            .build()
            .unwrap();
        assert_eq!(
            transport
                .applyModelOptions(request, &effective)
                .await
                .err()
                .unwrap()
                .code,
            "secret.permissions"
        );
    }
}

#[test]
fn malformedOrUnsafeRequestOptionsFailBeforeDispatch() {
    let api = "vLLM";
    for options in [
        json!({"headers":{"X-Test":{"value":"a"},"x-test":{"value":"b"}}}),
        json!({"headers":{"Authorization":{"value":"private credential"}}}),
        json!({"headers":{"Host":{"value":"different"}}}),
        json!({"headers":{"X-Test":{"value":"private\r\ninjected"}}}),
        json!({"query":[{"name":"key","value":{"value":"private"}}]}),
    ] {
        let mut binding = binding(json!({}));
        binding.recipe.as_mut().unwrap().requestOptions =
            Some(serde_json::from_value(options).unwrap());
        let error = resolve(api, &instance(api), &binding, None).err().unwrap();
        assert!(!json!(error).to_string().contains("private"));
    }
}
