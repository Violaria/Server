use crate::SkillInvocation;
/// Parse a session skill alias and its optional argument string.
pub fn ParseSkillCommand(Input: &str) -> Option<SkillInvocation> {
    let Input =
        Input.trim_matches(|C: char| (C.is_whitespace() && C != '\u{0085}') || C == '\u{feff}');
    let Tail = Input.strip_prefix('/')?;
    let (Alias, Args) = Tail.split_once(' ').unwrap_or((Tail, ""));
    if Alias.len() > 64
        || !Alias
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphabetic)
        || !Alias
            .bytes()
            .all(|B| B.is_ascii_alphanumeric() || B == b'_' || B == b'-')
    {
        return None;
    }
    Some(SkillInvocation {
        Skill: Alias.into(),
        Args: Some(Args.into()),
    })
}
#[cfg(test)]
mod Tests {
    #[test]
    fn SkillAliasExamples() {
        let Cases: serde_json::Value =
            serde_json::from_str(include_str!("../commands.json")).unwrap();
        for Case in Cases["Cases"].as_array().unwrap() {
            assert_eq!(
                serde_json::to_value(super::ParseSkillCommand(Case["Input"].as_str().unwrap()))
                    .unwrap(),
                Case["Expected"],
                "{Case}"
            );
        }
    }
}
