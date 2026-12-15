//! What searches of wikis share: the words of a question, and the part of a
//! page that answers it.

/// Words of a question that name nothing. A wiki whose index requires every
/// word finds no page for a whole sentence; longer words come first.
const QuestionWords: &[&str] = &[
    "什么时候",
    "是什么",
    "为什么",
    "有哪些",
    "有什么",
    "怎么样",
    "有没有",
    "多少",
    "什么",
    "怎么",
    "怎样",
    "如何",
    "哪些",
    "哪个",
    "哪里",
    "哪位",
    "几个",
    "是否",
    "请问",
    "关于",
    "介绍",
    "的",
    "是",
    "吗",
    "呢",
    "和",
    "与",
    "及",
    "了",
    "谁",
    "有",
    "在",
];
const QuestionWordsLatin: &[&str] = &[
    "a", "an", "and", "are", "about", "did", "do", "does", "for", "how", "in", "is", "of", "on",
    "or", "the", "to", "was", "were", "what", "when", "where", "which", "who", "why",
];

/// The words of a question that say what it is about, when they differ from it.
pub(super) fn Terms(Query: &str) -> Option<String> {
    let mut Text: String = Query
        .chars()
        .map(|Character| {
            if Character.is_alphanumeric() || "-_'.".contains(Character) {
                Character
            } else {
                ' '
            }
        })
        .collect();
    for Word in QuestionWords {
        Text = Text.replace(Word, " ");
    }
    let Kept: Vec<&str> = Text
        .split_whitespace()
        .filter(|Word| !QuestionWordsLatin.contains(&Word.to_lowercase().as_str()))
        .collect();
    let Kept = Kept.join(" ");
    (!Kept.is_empty() && Kept != Query).then_some(Kept)
}
/// The part of a page that answers a query within a passage: its lead and the
/// sections that name what is asked, in the page's order. Also tells whether
/// anything was left out.
pub(super) fn Excerpt(Page: &str, Query: &str, Heading: fn(&str) -> bool) -> (String, bool) {
    let Limit = crate::Limits::PassageCharacters;
    let mut Sections: Vec<String> = vec![String::new()];
    for Line in Page.lines() {
        if Heading(Line) {
            Sections.push(String::new());
        }
        let Section = Sections.last_mut().expect("a section");
        Section.push_str(Line);
        Section.push('\n');
    }
    let Words: Vec<String> = (match Terms(Query) {
        Some(Explicit) => Explicit,
        // Use the original query when there are no extractable terms.
        None => Query.to_owned(),
    })
    .to_lowercase()
    .split_whitespace()
    .map(str::to_owned)
    .collect();
    let mut Order: Vec<usize> = (0..Sections.len()).collect();
    Order.sort_by_key(|&Index| {
        let Section = Sections[Index].to_lowercase();
        let Named = Words.iter().filter(|Word| Section.contains(*Word)).count();
        (Index != 0, std::cmp::Reverse(Named), Index)
    });
    let mut Left = Limit;
    let mut Kept = vec![];
    for Index in Order {
        let Length = Sections[Index].chars().count();
        if Length <= Left {
            Left -= Length;
            Kept.push(Index);
        } else if Kept.is_empty() {
            return (Sections[Index].clone(), true);
        }
    }
    let Partial = Kept.len() < Sections.len();
    Kept.sort_unstable();
    (
        Kept.into_iter()
            .map(|Index| Sections[Index].as_str())
            .collect(),
        Partial,
    )
}
