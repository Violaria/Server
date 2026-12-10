use crate::SkillInvocation;
/// Parse a session skill alias and its optional argument string.
pub fn ParseSkillCommand(input: &str) -> Option<SkillInvocation> {
    let input =
        input.trim_matches(|c: char| (c.is_whitespace() && c != '\u{0085}') || c == '\u{feff}');
    let tail = input.strip_prefix('/')?;
    let (alias, args) = tail.split_once(' ').unwrap_or((tail, ""));
    if alias.len() > 64
        || !alias
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_alphabetic)
        || !alias
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return None;
    }
    Some(SkillInvocation {
        skill: alias.into(),
        args: Some(args.into()),
    })
}
#[cfg(test)]
mod Tests {
    #[test]
    fn skillAliasExamples() {
        let cases: serde_json::Value =
            serde_json::from_str(include_str!("../commands.json")).unwrap();
        for case in cases["cases"].as_array().unwrap() {
            assert_eq!(
                serde_json::to_value(super::ParseSkillCommand(case["input"].as_str().unwrap()))
                    .unwrap(),
                case["expected"],
                "{case}"
            );
        }
    }
}
