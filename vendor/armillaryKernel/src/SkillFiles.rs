//! Shared parsing for project skill documents.
use std::collections::BTreeMap;

/// The fields before a text, between two rows of three dashes, and the text. A field has one value
/// on its row, a list in brackets or on rows of its own, or a text on the rows below it.
pub fn FrontMatter(Text: &str) -> (BTreeMap<String, Vec<String>>, &str) {
    let mut Fields: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let Text = Text.trim_start_matches('\u{feff}');
    let Some(Rest) = Text
        .strip_prefix("---\n")
        .or_else(|| Text.strip_prefix("---\r\n"))
    else {
        return (Fields, Text);
    };
    let mut Place = 0;
    let mut Last: Option<(String, bool)> = None;
    for Line in Rest.split_inclusive('\n') {
        Place += Line.len();
        let Row = Line.trim_end();
        if Row == "---" {
            return (Fields, &Rest[Place..]);
        }
        let Trimmed = Row.trim_start();
        if Trimmed.is_empty() || Trimmed.starts_with('#') {
            continue;
        }
        if Row.len() > Trimmed.len() || Trimmed.starts_with("- ") {
            // A row of the field above.
            let Some((Key, Block)) = &Last else { continue };
            let Some(Values) = Fields.get_mut(Key) else {
                continue;
            };
            match (Trimmed.strip_prefix("- "), Block, Values.last_mut()) {
                (Some(Item), false, _) => Values.push(Plain(Item)),
                (_, _, Some(Value)) => {
                    Value.push(' ');
                    Value.push_str(Trimmed);
                }
                (_, _, None) => Values.push(Trimmed.to_owned()),
            }
            continue;
        }
        let Some((Key, Value)) = Trimmed.split_once(':') else {
            Last = None;
            continue;
        };
        let Value = Value.trim();
        let Block = matches!(Value, "|" | ">" | "|-" | ">-" | "|+" | ">+");
        let Values = if Value.is_empty() || Block {
            Vec::new()
        } else if let Some(List) = Value
            .strip_prefix('[')
            .and_then(|List| List.strip_suffix(']'))
        {
            List.split(',').map(Plain).collect()
        } else {
            vec![Plain(Value)]
        };
        Last = Some((Key.trim().to_owned(), Block));
        Fields.insert(Key.trim().to_owned(), Values);
    }
    // The second row of dashes is missing, so these were no fields.
    (BTreeMap::new(), Text)
}
/// A value without its quotes.
fn Plain(Value: &str) -> String {
    let Value = Value.trim();
    for Quote in ['"', '\''] {
        if let Some(Inner) = Value
            .strip_prefix(Quote)
            .and_then(|Rest| Rest.strip_suffix(Quote))
        {
            return Inner.to_owned();
        }
    }
    Value.to_owned()
}
