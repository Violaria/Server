//! Selection and rendering of immutable prompt revisions.
use super::*;
use language_tags::LanguageTag;

pub fn normalizeLanguage(tag: &str) -> Result<String> {
    let invalid =
        || Fault::new("config.invalid", "Invalid prompt language tag").param("language", tag);
    if tag.split('-').any(|part| part.is_empty() || part.len() > 8) {
        return Err(invalid());
    }
    let parsed = LanguageTag::parse(tag).map_err(|_| invalid())?;
    parsed.validate().map_err(|_| invalid())?;
    Ok(parsed.into_string())
}

pub fn normalizeDefinition(prompt: &mut PromptDefinition) -> Result<()> {
    match (&prompt.content, &mut prompt.variants) {
        (Some(_), None) => Ok(()),
        (None, Some(variants)) if !variants.is_empty() => {
            let mut normalized = BTreeMap::new();
            for (tag, body) in variants.iter() {
                let language = normalizeLanguage(tag)?;
                if body.trim().is_empty() {
                    return Err(Fault::new("config.invalid", "Empty prompt language body")
                        .param("language", language));
                }
                interpolate(&prompt.variables, body, None)
                    .map_err(|e| e.param("language", language.clone()))?;
                if normalized.insert(language.clone(), body.clone()).is_some() {
                    return Err(Fault::new("config.invalid", "Duplicate prompt language")
                        .param("language", language));
                }
            }
            *variants = normalized;
            Ok(())
        }
        _ => Err(Fault::new(
            "config.invalid",
            "Supply content or a nonempty collection of language variants",
        )),
    }
}

pub fn select<'a>(
    prompt: &'a PromptDefinition,
    language: Option<&str>,
) -> Result<(Option<String>, &'a str)> {
    let language = language.map(normalizeLanguage).transpose()?;
    match (&prompt.content, &prompt.variants, &language) {
        (Some(body), None, None) => return Ok((None, body)),
        (None, Some(variants), Some(tag)) => {
            if let Some(body) = variants.get(tag) {
                return Ok((language, body));
            }
        }
        _ => {}
    }
    Err(Fault::new(
        "prompt.required",
        "Choose an available language of this prompt revision",
    )
    .param("prompt", prompt.id.clone())
    .param("revision", prompt.revision)
    .param("language", json!(language))
    .param(
        "available",
        json!(
            prompt
                .variants
                .iter()
                .flat_map(|v| v.keys())
                .collect::<Vec<_>>()
        ),
    ))
}

fn interpolate(
    variables: &[String],
    body: &str,
    values: Option<&BTreeMap<String, String>>,
) -> Result<(String, BTreeMap<String, String>)> {
    let mut content = String::new();
    let mut rest = body;
    let mut used = BTreeMap::new();
    while let Some(start) = rest.find("{{") {
        content.push_str(&rest[..start]);
        let tail = &rest[start + 2..];
        let end = tail
            .find("}}")
            .ok_or_else(|| Fault::new("prompt.invalidTemplate", "Unclosed prompt variable"))?;
        let name = tail[..end].trim();
        if !variables.iter().any(|variable| variable == name) {
            return Err(Fault::new(
                "prompt.undeclaredVariable",
                "Prompt variable was not declared",
            )
            .param("variable", name));
        }
        if let Some(values) = values {
            let value = values.get(name).ok_or_else(|| {
                Fault::new(
                    "prompt.missingVariable",
                    "Prompt variable has no supplied value",
                )
                .param("variable", name)
            })?;
            content.push_str(value);
            used.insert(name.into(), value.clone());
        }
        rest = &tail[end + 2..];
    }
    content.push_str(rest);
    Ok((content, used))
}

pub fn render(
    prompt: &PromptDefinition,
    language: Option<&str>,
    values: &BTreeMap<String, String>,
) -> Result<PromptSnapshot> {
    let (language, body) = select(prompt, language)?;
    let (content, variables) = interpolate(&prompt.variables, body, Some(values))?;
    Ok(PromptSnapshot {
        reference: PromptRef {
            id: prompt.id.clone(),
            revision: prompt.revision,
            language,
        },
        sha256: digest(content.as_bytes()),
        content,
        variables,
    })
}
