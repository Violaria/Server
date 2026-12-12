//! Selection and rendering of immutable prompt revisions.
use super::*;
use language_tags::LanguageTag;

pub fn NormalizeLanguage(Tag: &str) -> Result<String> {
    let Invalid =
        || Fault::New("Config.Invalid", "Invalid prompt language tag").Param("Language", Tag);
    if Tag.split('-').any(|Part| Part.is_empty() || Part.len() > 8) {
        return Err(Invalid());
    }
    let Parsed = LanguageTag::parse(Tag).map_err(|_| Invalid())?;
    Parsed.validate().map_err(|_| Invalid())?;
    Ok(Parsed.into_string())
}

pub fn NormalizeDefinition(Prompt: &mut PromptDefinition) -> Result<()> {
    match (&Prompt.Content, &mut Prompt.Variants) {
        (Some(_), None) => Ok(()),
        (None, Some(Variants)) if !Variants.is_empty() => {
            let mut Normalized = BTreeMap::new();
            for (Tag, Body) in Variants.iter() {
                let Language = NormalizeLanguage(Tag)?;
                if Body.trim().is_empty() {
                    return Err(Fault::New("Config.Invalid", "Empty prompt language body")
                        .Param("Language", Language));
                }
                Interpolate(&Prompt.Variables, Body, None)
                    .map_err(|E| E.Param("Language", Language.clone()))?;
                if Normalized.insert(Language.clone(), Body.clone()).is_some() {
                    return Err(Fault::New("Config.Invalid", "Duplicate prompt language")
                        .Param("Language", Language));
                }
            }
            *Variants = Normalized;
            Ok(())
        }
        _ => Err(Fault::New(
            "Config.Invalid",
            "Supply content or a nonempty collection of language variants",
        )),
    }
}

pub fn Select<'a>(
    Prompt: &'a PromptDefinition,
    Language: Option<&str>,
) -> Result<(Option<String>, &'a str)> {
    let Language = Language.map(NormalizeLanguage).transpose()?;
    match (&Prompt.Content, &Prompt.Variants, &Language) {
        (Some(Body), None, None) => return Ok((None, Body)),
        (None, Some(Variants), Some(Tag)) => {
            if let Some(Body) = Variants.get(Tag) {
                return Ok((Language, Body));
            }
        }
        // A reference that names no language takes the prompt's only language.
        (None, Some(Variants), None) if Variants.len() == 1 => {
            if let Some((Tag, Body)) = Variants.iter().next() {
                return Ok((Some(Tag.clone()), Body));
            }
        }
        _ => {}
    }
    Err(Fault::New(
        "Prompt.Required",
        "Choose an available language of this prompt revision",
    )
    .Param("Prompt", Prompt.Id.clone())
    .Param("Revision", Prompt.Revision)
    .Param("Language", json!(Language))
    .Param(
        "Available",
        json!(
            Prompt
                .Variants
                .iter()
                .flat_map(|V| V.keys())
                .collect::<Vec<_>>()
        ),
    ))
}

fn Interpolate(
    Variables: &[String],
    Body: &str,
    Values: Option<&BTreeMap<String, String>>,
) -> Result<(String, BTreeMap<String, String>)> {
    let mut Content = String::new();
    let mut Rest = Body;
    let mut Used = BTreeMap::new();
    while let Some(Start) = Rest.find("{{") {
        Content.push_str(&Rest[..Start]);
        let Tail = &Rest[Start + 2..];
        let End = Tail
            .find("}}")
            .ok_or_else(|| Fault::New("Prompt.InvalidTemplate", "Unclosed prompt variable"))?;
        let Name = Tail[..End].trim();
        if !Variables.iter().any(|Variable| Variable == Name) {
            return Err(Fault::New(
                "Prompt.UndeclaredVariable",
                "Prompt variable was not declared",
            )
            .Param("Variable", Name));
        }
        if let Some(Values) = Values {
            let Value = Values.get(Name).ok_or_else(|| {
                Fault::New(
                    "Prompt.MissingVariable",
                    "Prompt variable has no supplied value",
                )
                .Param("Variable", Name)
            })?;
            Content.push_str(Value);
            Used.insert(Name.into(), Value.clone());
        }
        Rest = &Tail[End + 2..];
    }
    Content.push_str(Rest);
    Ok((Content, Used))
}

/// Whether `Reference`, a prompt reference of a configuration, names the
/// rendered prompt `Prompt`: the same prompt in the same language.
pub fn Names(Reference: &PromptRef, Prompt: &PromptVersionRef) -> bool {
    Reference.Id == Prompt.Id && Reference.Language == Prompt.Language
}

pub fn Render(
    Prompt: &PromptDefinition,
    Language: Option<&str>,
    Values: &BTreeMap<String, String>,
) -> Result<PromptSnapshot> {
    let (Language, Body) = Select(Prompt, Language)?;
    let (Content, Variables) = Interpolate(&Prompt.Variables, Body, Some(Values))?;
    Ok(PromptSnapshot {
        Reference: PromptVersionRef {
            Id: Prompt.Id.clone(),
            Revision: Prompt.Revision,
            Language,
        },
        Sha256: Digest(Content.as_bytes()),
        Content,
        Variables,
    })
}
