//! What searches of wikis share: the words of a question, and the part of a
//! page that answers it.

/// Words of a question that name nothing. A wiki whose index requires every
/// word finds no page for a whole sentence; longer words come first.
const QUESTION_WORDS: &[&str] = &[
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
const QUESTION_WORDS_LATIN: &[&str] = &[
    "a", "an", "and", "are", "about", "did", "do", "does", "for", "how", "in", "is", "of", "on",
    "or", "the", "to", "was", "were", "what", "when", "where", "which", "who", "why",
];

/// The words of a question that say what it is about, when they differ from it.
pub(super) fn terms(query: &str) -> Option<String> {
    let mut text: String = query
        .chars()
        .map(|character| {
            if character.is_alphanumeric() || "-_'.".contains(character) {
                character
            } else {
                ' '
            }
        })
        .collect();
    for word in QUESTION_WORDS {
        text = text.replace(word, " ");
    }
    let kept: Vec<&str> = text
        .split_whitespace()
        .filter(|word| !QUESTION_WORDS_LATIN.contains(&word.to_lowercase().as_str()))
        .collect();
    let kept = kept.join(" ");
    (!kept.is_empty() && kept != query).then_some(kept)
}
/// The part of a page that answers a query within a passage: its lead and the
/// sections that name what is asked, in the page's order. Also tells whether
/// anything was left out.
pub(super) fn excerpt(page: &str, query: &str, heading: fn(&str) -> bool) -> (String, bool) {
    let limit = crate::limits::PASSAGE_CHARACTERS;
    let mut sections: Vec<String> = vec![String::new()];
    for line in page.lines() {
        if heading(line) {
            sections.push(String::new());
        }
        let section = sections.last_mut().expect("a section");
        section.push_str(line);
        section.push('\n');
    }
    let words: Vec<String> = terms(query)
        .unwrap_or_else(|| query.to_owned())
        .to_lowercase()
        .split_whitespace()
        .map(str::to_owned)
        .collect();
    let mut order: Vec<usize> = (0..sections.len()).collect();
    order.sort_by_key(|&index| {
        let section = sections[index].to_lowercase();
        let named = words.iter().filter(|word| section.contains(*word)).count();
        (index != 0, std::cmp::Reverse(named), index)
    });
    let mut left = limit;
    let mut kept = vec![];
    for index in order {
        let length = sections[index].chars().count();
        if length <= left {
            left -= length;
            kept.push(index);
        } else if kept.is_empty() {
            return (sections[index].clone(), true);
        }
    }
    let partial = kept.len() < sections.len();
    kept.sort_unstable();
    (
        kept.into_iter()
            .map(|index| sections[index].as_str())
            .collect(),
        partial,
    )
}
