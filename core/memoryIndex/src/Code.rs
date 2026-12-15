//! The code chunker: a source file is cut at its definitions, as its syntax
//! tree gives them, with the symbols that enclose a span as its headings.
//! Neighbors too small to stand alone are gathered, spans too large are cut at
//! line ends, and every span addresses the original bytes.
use crate::Chunker::{ChunkUnits, Unit};
use ArmillaryProtocol::MemorySourceDocument;
use ArmillaryServerPorts::{
    MemoryChunks::{ChunkPlan, ChunkerIdentity, Chunking, SourceChunker},
    Result,
};
use std::ops::Range;
use tree_sitter::{Node, Parser};

/// The span algorithm of this chunker.
pub const Chunker: &str = "codeDefinitions";
/// The syntax library this crate is built against.
const Library: &str = "tree-sitter@0.27.2";

/// A language whose files are cut at their definitions.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CodeLanguage {
    Rust,
    Python,
    TypeScript,
    Tsx,
    JavaScript,
    Go,
    C,
    Cpp,
    Java,
    CSharp,
    Bash,
}
impl CodeLanguage {
    /// The language of a file, by its extension.
    pub fn OfPath(Path: &str) -> Option<Self> {
        let Name = Path
            .rsplit('/')
            .next()
            .expect("split always yields at least one field");
        let (_, Extension) = Name.rsplit_once('.')?;
        Some(match Extension.to_ascii_lowercase().as_str() {
            "rs" => Self::Rust,
            "py" | "pyi" => Self::Python,
            "ts" | "mts" | "cts" => Self::TypeScript,
            "tsx" => Self::Tsx,
            "js" | "mjs" | "cjs" | "jsx" => Self::JavaScript,
            "go" => Self::Go,
            "c" | "h" => Self::C,
            "cc" | "cpp" | "cxx" | "hpp" | "hh" | "hxx" => Self::Cpp,
            "java" => Self::Java,
            "cs" => Self::CSharp,
            "sh" | "bash" => Self::Bash,
            _ => return None,
        })
    }
    /// The grammar and its version.
    fn Grammar(self) -> (tree_sitter::Language, &'static str) {
        match self {
            Self::Rust => (tree_sitter_rust::LANGUAGE.into(), "rust@0.24.2"),
            Self::Python => (tree_sitter_python::LANGUAGE.into(), "python@0.25.0"),
            Self::TypeScript => (
                tree_sitter_typescript::LANGUAGE_TYPESCRIPT.into(),
                "typescript@0.23.2",
            ),
            Self::Tsx => (tree_sitter_typescript::LANGUAGE_TSX.into(), "tsx@0.23.2"),
            Self::JavaScript => (tree_sitter_javascript::LANGUAGE.into(), "javascript@0.25.0"),
            Self::Go => (tree_sitter_go::LANGUAGE.into(), "go@0.25.0"),
            Self::C => (tree_sitter_c::LANGUAGE.into(), "c@0.24.2"),
            Self::Cpp => (tree_sitter_cpp::LANGUAGE.into(), "cpp@0.23.4"),
            Self::Java => (tree_sitter_java::LANGUAGE.into(), "java@0.23.5"),
            Self::CSharp => (tree_sitter_c_sharp::LANGUAGE.into(), "csharp@0.24.0"),
            Self::Bash => (tree_sitter_bash::LANGUAGE.into(), "bash@0.25.1"),
        }
    }
    /// What a node of this kind is: a definition, one that holds definitions,
    /// a wrapper around one, or none of these.
    fn Role(self, Kind: &str) -> Role {
        use Role::*;
        match (self, Kind) {
            (
                Self::Rust,
                "function_item"
                | "function_signature_item"
                | "struct_item"
                | "enum_item"
                | "union_item"
                | "macro_definition"
                | "const_item"
                | "static_item"
                | "type_item",
            ) => Definition,
            (Self::Rust, "impl_item" | "trait_item" | "mod_item") => Container,
            (Self::Python, "function_definition") => Definition,
            (Self::Python, "class_definition") => Container,
            (Self::Python, "decorated_definition") => Wrapper,
            (
                Self::TypeScript | Self::Tsx | Self::JavaScript,
                "function_declaration"
                | "generator_function_declaration"
                | "method_definition"
                | "interface_declaration"
                | "type_alias_declaration"
                | "enum_declaration"
                | "lexical_declaration"
                | "public_field_definition",
            ) => Definition,
            (
                Self::TypeScript | Self::Tsx | Self::JavaScript,
                "class_declaration" | "abstract_class_declaration" | "internal_module" | "module",
            ) => Container,
            (Self::TypeScript | Self::Tsx | Self::JavaScript, "export_statement") => Wrapper,
            (
                Self::Go,
                "function_declaration"
                | "method_declaration"
                | "type_declaration"
                | "const_declaration"
                | "var_declaration",
            ) => Definition,
            (
                Self::C | Self::Cpp,
                "function_definition"
                | "type_definition"
                | "enum_specifier"
                | "preproc_function_def",
            ) => Definition,
            (Self::C, "struct_specifier" | "union_specifier") => Definition,
            (
                Self::Cpp,
                "class_specifier" | "struct_specifier" | "union_specifier" | "namespace_definition",
            ) => Container,
            (Self::Cpp, "template_declaration") => Wrapper,
            (
                Self::Java,
                "method_declaration" | "constructor_declaration" | "field_declaration",
            ) => Definition,
            (
                Self::Java,
                "class_declaration"
                | "interface_declaration"
                | "enum_declaration"
                | "record_declaration",
            ) => Container,
            (
                Self::CSharp,
                "method_declaration"
                | "constructor_declaration"
                | "property_declaration"
                | "enum_declaration"
                | "delegate_declaration",
            ) => Definition,
            (
                Self::CSharp,
                "class_declaration"
                | "struct_declaration"
                | "interface_declaration"
                | "record_declaration"
                | "namespace_declaration"
                | "file_scoped_namespace_declaration",
            ) => Container,
            (Self::Bash, "function_definition") => Definition,
            _ => Other,
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Role {
    Definition,
    Container,
    Wrapper,
    Other,
}

/// Cuts files of one language.
pub struct CodeChunker(pub CodeLanguage);
impl SourceChunker for CodeChunker {
    fn Identity(&self) -> ChunkerIdentity {
        ChunkerIdentity {
            Chunker: Chunker.into(),
            Parser: format!("{Library}/{}", self.0.Grammar().1),
        }
    }
    fn Chunk(&self, Document: &MemorySourceDocument, Config: &Chunking) -> Result<ChunkPlan> {
        let Text = &Document.Content;
        let Units = Units(self.0, Text).unwrap_or_else(|| {
            vec![Unit {
                Range: 0..Text.len(),
                Headings: vec![],
            }]
        });
        ChunkUnits(
            Document,
            Config,
            &Config.Fingerprint(&self.Identity()),
            Gather(Text, Units, Config.MaxBytes),
            true,
        )
    }
}

/// The units of a file: each definition with what stands before it, and the
/// code between them under the symbols that enclose it. None when the file
/// cannot be parsed.
fn Units(Language: CodeLanguage, Text: &str) -> Option<Vec<Unit>> {
    let mut Parser = Parser::new();
    Parser.set_language(&Language.Grammar().0).ok()?;
    let Tree = Parser.parse(Text, None)?;
    let mut Spans = Vec::new();
    Walk(
        Language,
        Text,
        Tree.root_node(),
        &mut Vec::new(),
        &mut Spans,
        0,
    );
    // Lines are kept whole and what lies between spans is filled in.
    let mut Units = Vec::new();
    let mut Cursor = 0;
    // Where each span starts, at the start of its line when only blank space
    // stands before it there.
    let Starts: Vec<usize> = Spans
        .iter()
        .map(|(Range, _)| LineStart(Text, Range.start))
        .collect();
    for (Index, (Range, Headings)) in Spans.into_iter().enumerate() {
        let Start = Starts[Index].max(Cursor);
        // A span that ends in the indentation of the next one leaves it to it.
        let Next = Starts
            .get(Index + 1)
            .copied()
            .filter(|&Next| Next == 0 || Text.as_bytes()[Next - 1] == b'\n')
            .unwrap_or(usize::MAX);
        let End = LineEnd(Text, Range.end).min(Next).max(Start);
        if Start > Cursor {
            Units.push(Unit {
                Range: Cursor..Start,
                Headings: Enclosing(&Headings),
            });
        }
        if End > Start {
            Units.push(Unit {
                Range: Start..End,
                Headings,
            });
        }
        Cursor = End;
    }
    if Cursor < Text.len() {
        Units.push(Unit {
            Range: Cursor..Text.len(),
            Headings: vec![],
        });
    }
    Some(Units)
}
/// The headings of what holds a definition.
fn Enclosing(Headings: &[String]) -> Vec<String> {
    Headings[..Headings.len().saturating_sub(1)].to_vec()
}
/// How deep definitions are followed.
const Depth: usize = 8;
/// Gathers the spans of the definitions below a node, in order.
fn Walk(
    Language: CodeLanguage,
    Text: &str,
    Node: Node,
    Path: &mut Vec<String>,
    Spans: &mut Vec<(Range<usize>, Vec<String>)>,
    Level: usize,
) {
    let mut Cursor = Node.walk();
    let Children: Vec<Node> = Node.named_children(&mut Cursor).collect();
    // Comments and attributes that stand right before a definition belong to it.
    let mut Leading: Option<usize> = None;
    for Child in Children {
        let Kind = Child.kind();
        if Kind.contains("comment") || Kind == "attribute_item" || Kind == "decorator" {
            Leading.get_or_insert(Child.start_byte());
            continue;
        }
        let Start = match Leading.take() {
            Some(Explicit) => Explicit,
            // Without a leading comment the unit starts at the declaration.
            None => Child.start_byte(),
        };
        let (Inner, Role) = Unwrapped(Language, Child);
        match Role {
            Role::Definition => {
                Path.push(Name(Text, Inner));
                Spans.push((Start..Child.end_byte(), Path.clone()));
                Path.pop();
            }
            Role::Container if Level < Depth => {
                Path.push(Name(Text, Inner));
                let Before = Spans.len();
                if let Some(Body) = Body(Inner) {
                    Walk(Language, Text, Body, Path, Spans, Level + 1);
                }
                let Held = Path.clone();
                Path.pop();
                // A container is its own span around the definitions it holds.
                let Inside: Vec<_> = Spans.drain(Before..).collect();
                let mut From = Start;
                for (Range, Headings) in Inside {
                    if Range.start > From {
                        Spans.push((From..Range.start, Held.clone()));
                    }
                    From = Range.end.max(From);
                    Spans.push((Range, Headings));
                }
                if Child.end_byte() > From {
                    Spans.push((From..Child.end_byte(), Held));
                }
            }
            Role::Container => {
                Path.push(Name(Text, Inner));
                Spans.push((Start..Child.end_byte(), Path.clone()));
                Path.pop();
            }
            Role::Wrapper | Role::Other => {
                // Code that is not a definition stays where it is.
                if Start < Child.start_byte() {
                    Spans.push((Start..Child.start_byte(), Path.clone()));
                }
            }
        }
    }
}
/// The definition a wrapper holds, and its role.
fn Unwrapped(Language: CodeLanguage, Node: Node) -> (Node, Role) {
    let mut Node = Node;
    for _ in 0..4 {
        match Language.Role(Node.kind()) {
            Role::Wrapper => {
                let Inner = Node
                    .child_by_field_name("definition")
                    .or_else(|| Node.child_by_field_name("declaration"))
                    .or_else(|| {
                        let Count = Node.named_child_count();
                        (Count > 0)
                            .then(|| Node.named_child((Count - 1) as u32))
                            .flatten()
                    });
                match Inner {
                    Some(Inner) => Node = Inner,
                    None => return (Node, Role::Definition),
                }
            }
            Role => return (Node, Role),
        }
    }
    (Node, Role::Other)
}
/// What holds the definitions of a container.
fn Body(Node: Node) -> Option<Node> {
    // A namespace of a whole file holds its definitions itself.
    Node.child_by_field_name("body")
        .or_else(|| (Node.kind() == "file_scoped_namespace_declaration").then_some(Node))
}
/// The name of a definition, as its source writes it.
fn Name(Text: &str, Node: Node) -> String {
    let Of = |Node: Node| Node.utf8_text(Text.as_bytes()).unwrap_or("").to_owned();
    let Named = match Node.kind() {
        "impl_item" => {
            let Type = Node
                .child_by_field_name("type")
                .map_or_else(Default::default, Of);
            match Node.child_by_field_name("trait").map(Of) {
                Some(Trait) => Some(format!("impl {Trait} for {Type}")),
                None => Some(format!("impl {Type}")),
            }
        }
        "lexical_declaration" | "var_declaration" | "const_declaration" | "field_declaration" => {
            let mut Cursor = Node.walk();
            let Found = Node
                .named_children(&mut Cursor)
                .find_map(|Child| Child.child_by_field_name("name").map(Of));
            Found
        }
        "type_declaration" => {
            let mut Cursor = Node.walk();
            let Found = Node
                .named_children(&mut Cursor)
                .find_map(|Child| Child.child_by_field_name("name").map(Of));
            Found
        }
        _ => Node.child_by_field_name("name").map(Of).or_else(|| {
            // C and C++ name a function inside its declarator.
            let mut Declarator = Node.child_by_field_name("declarator");
            while let Some(Inner) = Declarator {
                match Inner.child_by_field_name("declarator") {
                    Some(Deeper) => Declarator = Some(Deeper),
                    None => return Some(Of(Inner)),
                }
            }
            None
        }),
    };
    let Name = Named
        .filter(|Name| !Name.trim().is_empty())
        .unwrap_or_else(|| Of(Node).lines().next().unwrap_or("").to_owned());
    let Name: String = Name.split_whitespace().collect::<Vec<_>>().join(" ");
    ArmillaryServerPorts::Memory::BoundedIndex(&Name, 1, 4096)
}

fn LineStart(Text: &str, At: usize) -> usize {
    let Start = Text[..At].rfind('\n').map_or(0, |Line| Line + 1);
    if Text[Start..At].trim().is_empty() {
        Start
    } else {
        At
    }
}
fn LineEnd(Text: &str, At: usize) -> usize {
    match Text[At..].find('\n') {
        Some(Line) if Text[At..At + Line].trim().is_empty() => At + Line + 1,
        None if Text[At..].trim().is_empty() => Text.len(),
        _ => At,
    }
}

/// Gathers units: blank space joins what stands before it, units of the same
/// symbols join while they fit, and small neighbors join under the symbols
/// they share.
fn Gather(Text: &str, Units: Vec<Unit>, Limit: usize) -> Vec<Unit> {
    let mut Out: Vec<Unit> = Vec::new();
    for Unit in Units {
        let Size = Unit.Range.len();
        match Out.last_mut() {
            Some(Last) if Last.Range.end == Unit.Range.start => {
                let Joined = Unit.Range.end - Last.Range.start;
                let Blank = Text[Unit.Range.clone()].trim().is_empty();
                if Joined <= Limit
                    && (Blank
                        || Last.Headings == Unit.Headings
                        || Last.Range.len() <= Limit / 4 && Size <= Limit / 4)
                {
                    if Last.Headings != Unit.Headings && !Blank {
                        let Shared = Last
                            .Headings
                            .iter()
                            .zip(&Unit.Headings)
                            .take_while(|(A, B)| A == B)
                            .count();
                        Last.Headings.truncate(Shared);
                    }
                    Last.Range.end = Unit.Range.end;
                } else {
                    Out.push(Unit);
                }
            }
            _ => Out.push(Unit),
        }
    }
    Out
}

/// The words an identifier is made of, for those that join several:
/// `ParseRequest` and `parse_request` give `parse request`.
pub fn IdentifierWords(Text: &str, Limit: usize) -> String {
    let mut Seen = std::collections::BTreeSet::new();
    let mut Out = String::new();
    let Bytes = Text.as_bytes();
    let mut At = 0;
    while At < Bytes.len() {
        if !(Bytes[At].is_ascii_alphabetic() || Bytes[At] == b'_') {
            At += 1;
            continue;
        }
        let Start = At;
        while At < Bytes.len() && (Bytes[At].is_ascii_alphanumeric() || Bytes[At] == b'_') {
            At += 1;
        }
        let Word = &Text[Start..At];
        let Parts = Split(Word);
        if Parts.len() < 2 || !Seen.insert(Word.to_owned()) {
            continue;
        }
        let Phrase = Parts.join(" ");
        if Out.len() + Phrase.len() + 1 > Limit {
            break;
        }
        if !Out.is_empty() {
            Out.push(' ');
        }
        Out.push_str(&Phrase);
    }
    Out
}
fn Split(Word: &str) -> Vec<String> {
    let mut Parts: Vec<String> = Vec::new();
    for Piece in Word.split('_').filter(|Piece| !Piece.is_empty()) {
        let Characters: Vec<char> = Piece.chars().collect();
        let mut Current = String::new();
        for (Index, Character) in Characters.iter().enumerate() {
            let Boundary = Index > 0
                && Character.is_ascii_uppercase()
                && (Characters[Index - 1].is_ascii_lowercase()
                    || Characters[Index - 1].is_ascii_digit()
                    || Characters
                        .get(Index + 1)
                        .is_some_and(|Next| Next.is_ascii_lowercase())
                        && Characters[Index - 1].is_ascii_uppercase());
            if Boundary && !Current.is_empty() {
                Parts.push(std::mem::take(&mut Current).to_ascii_lowercase());
            }
            Current.push(*Character);
        }
        if !Current.is_empty() {
            Parts.push(Current.to_ascii_lowercase());
        }
    }
    Parts
}

#[cfg(test)]
mod Tests {
    use super::*;
    use serde_json::json;

    fn Document(Text: &str) -> MemorySourceDocument {
        serde_json::from_value(json!({"Version":{"Source":{"Space":{"Authority":"host","SpaceId":"space"},"SourceId":"file","Revision":1,"Epoch":1,"Digest":ArmillaryServerPorts::Digest(Text.as_bytes())},"State":"Active","Actor":"External","Provenance":{"Kind":"Document","RecordId":"file"},"MediaType":"text/plain","Bytes":Text.len()},"Content":Text})).unwrap()
    }
    fn Covered(Text: &str, Plan: &ChunkPlan) {
        let mut End = 0;
        for Chunk in &Plan.Chunks {
            assert!(Chunk.Reference.Range.Start as usize <= End);
            End = End.max(Chunk.Reference.Range.End as usize);
        }
        assert_eq!(End, Text.len());
    }

    #[test]
    fn RustIsCutAtItsDefinitionsUnderTheSymbolsThatHoldThem() {
        let Body = "    let x = 1;\n".repeat(60);
        let Text = format!(
            "use std::fmt;\n\n/// Says hello.\n#[inline]\nfn Hello() {{\n{Body}}}\n\nimpl Host {{\n    fn SyncNotes(&self) {{\n{Body}    }}\n}}\n"
        );
        let Plan = CodeChunker(CodeLanguage::Rust)
            .Chunk(&Document(&Text), &Chunking::default())
            .unwrap();
        Covered(&Text, &Plan);
        let Hello = Plan
            .Chunks
            .iter()
            .find(|Chunk| Chunk.Text.contains("/// Says hello."))
            .unwrap();
        assert_eq!(Hello.Reference.HeadingPath, ["Hello"]);
        assert!(
            Hello
                .Text
                .starts_with("/// Says hello.\n#[inline]\nfn Hello()")
        );
        assert!(Plan.Chunks.iter().any(|Chunk| {
            Chunk.Reference.HeadingPath == ["impl Host", "SyncNotes"]
                && Chunk.Text.contains("fn SyncNotes")
        }));
        // Spans cut inside a definition end at a line end.
        assert!(Plan.Chunks.iter().all(|Chunk| Chunk.Text.ends_with('\n')));
    }
    #[test]
    fn SmallNeighborsAreGatheredAndUnknownTextFallsBackToLines() {
        let Text = "def a():\n    return 1\n\ndef b():\n    return 2\n";
        let Plan = CodeChunker(CodeLanguage::Python)
            .Chunk(&Document(Text), &Chunking::default())
            .unwrap();
        Covered(Text, &Plan);
        assert_eq!(Plan.Chunks.len(), 1);
        assert_eq!(CodeLanguage::OfPath("src/a.tsx"), Some(CodeLanguage::Tsx));
        assert_eq!(CodeLanguage::OfPath("README"), None);
    }
    #[test]
    fn IdentifiersAreFoundByTheirWords() {
        assert_eq!(
            IdentifierWords("fn ParseRequest(raw_body: HTTPServer) { x }", 1024),
            "parse request raw body http server"
        );
        assert_eq!(IdentifierWords("plain words", 1024), "");
    }
}
