//! The section chunker: child spans gather the Markdown blocks or paragraphs
//! that stand together under one heading, or a whole tool result, up to the
//! chunk size, and always address the original bytes.
use ArmillaryProtocol::*;
use ArmillaryServerPorts::{
    Fault, MemoryArchiveAccess,
    MemoryChunks::{ChunkPlan, ChunkerIdentity, Chunking, SourceChunk, SourceChunker},
    Result,
};
use pulldown_cmark::{Event, Options, Parser, Tag, TagEnd};
use serde_json::json;
use std::ops::Range;

/// The span algorithm of this chunker.
pub const Chunker: &str = "sourceSections";
/// The CommonMark parser this crate is built against.
pub const Parser: &str = "pulldown-cmark@0.13.6";

/// Chunk identities digest this chunker's identity, so two builds agree on a
/// chunk only when both the span algorithm and the parser are the same.
pub struct StructureChunker;
impl SourceChunker for StructureChunker {
    fn Identity(&self) -> ChunkerIdentity {
        ChunkerIdentity {
            Chunker: Chunker.into(),
            Parser: Parser.into(),
        }
    }
    fn Chunk(&self, Document: &MemorySourceDocument, Config: &Chunking) -> Result<ChunkPlan> {
        ChunkSource(Document, Config, &Config.Fingerprint(&self.Identity()))
    }
}

#[derive(Clone)]
pub(crate) struct Unit {
    pub Range: Range<usize>,
    pub Headings: Vec<String>,
}

fn MarkdownUnits(Text: &str, Limit: usize) -> Result<Vec<Unit>> {
    let mut Units = Vec::new();
    let mut Depth = 0_usize;
    let mut Path: Vec<(u8, String)> = Vec::new();
    let mut Heading: Option<(u8, Range<usize>, String)> = None;
    let Options = Options::ENABLE_TABLES
        | Options::ENABLE_STRIKETHROUGH
        | Options::ENABLE_TASKLISTS
        | Options::ENABLE_FOOTNOTES;
    for (Event, Range) in Parser::new_ext(Text, Options).into_offset_iter() {
        match Event {
            Event::Start(Tag) => {
                if Depth == 0 {
                    if let Tag::Heading { level: Level, .. } = Tag {
                        Heading = Some((Level as u8, Range, String::new()));
                    } else {
                        Units.push(Unit {
                            Range,
                            Headings: Path.iter().map(|(_, Name)| Name.clone()).collect(),
                        });
                    }
                }
                Depth += 1;
            }
            Event::End(Tag) => {
                if Depth == 1
                    && matches!(Tag, TagEnd::Heading(_))
                    && let Some((Level, Range, Title)) = Heading.take()
                {
                    while Path.last().is_some_and(|(Prior, _)| *Prior >= Level) {
                        Path.pop();
                    }
                    let Label = ArmillaryServerPorts::Memory::BoundedIndex(&Title, 1, 4096);
                    Path.push((Level, Label));
                    Units.push(Unit {
                        Range,
                        Headings: Path.iter().map(|(_, Name)| Name.clone()).collect(),
                    });
                }
                Depth = Depth.saturating_sub(1);
            }
            Event::Text(Value) | Event::Code(Value) => {
                if let Some((_, _, Title)) = &mut Heading {
                    Title.push_str(&Value);
                } else if Depth == 0 {
                    Units.push(Unit {
                        Range,
                        Headings: Path.iter().map(|(_, Name)| Name.clone()).collect(),
                    });
                }
            }
            Event::SoftBreak | Event::HardBreak => {
                if let Some((_, _, Title)) = &mut Heading {
                    Title.push(' ');
                }
            }
            _ if Depth == 0 && !Range.is_empty() => Units.push(Unit {
                Range,
                Headings: Path.iter().map(|(_, Name)| Name.clone()).collect(),
            }),
            _ => {}
        }
        CheckCount(Units.len(), Limit)?;
    }
    Ok(Units)
}

fn PlainUnits(Text: &str, Limit: usize) -> Result<Vec<Unit>> {
    let mut Out = Vec::new();
    let mut Start = 0;
    let mut Offset = 0;
    for Line in Text.split_inclusive('\n') {
        Offset += Line.len();
        if Line.trim().is_empty() {
            Out.push(Unit {
                Range: Start..Offset,
                Headings: vec![],
            });
            Start = Offset;
            CheckCount(Out.len(), Limit)?;
        }
    }
    if Start < Text.len() {
        Out.push(Unit {
            Range: Start..Text.len(),
            Headings: vec![],
        });
    }
    CheckCount(Out.len(), Limit)?;
    Ok(Out)
}

/// Gathers neighbors under the same heading while they fit one chunk together,
/// so that a short line is found with what it belongs to.
fn Sections(Units: Vec<Unit>, Limit: usize) -> Vec<Unit> {
    let mut Out: Vec<Unit> = Vec::new();
    for Unit in Units {
        match Out.last_mut() {
            Some(Last)
                if Last.Headings == Unit.Headings && Unit.Range.end - Last.Range.start <= Limit =>
            {
                Last.Range.end = Unit.Range.end;
            }
            _ => Out.push(Unit),
        }
    }
    Out
}

fn CheckCount(Count: usize, Limit: usize) -> Result<()> {
    if Count > Limit {
        return Err(Fault::New(
            "Memory.ChunkLimit",
            "Source exceeds configured chunk count; original remains archived",
        ));
    }
    Ok(())
}

fn Reference(
    Source: &MemorySourceRef,
    Fingerprint: &str,
    Range: Range<usize>,
    Kind: &str,
    Parent: Option<&str>,
    Headings: Vec<String>,
    Group: Option<&str>,
) -> MemoryChunkRef {
    let Id = ArmillaryServerPorts::StableJson::Digest(&json!([
        Source,
        Fingerprint,
        Kind,
        Range.start,
        Range.end
    ]));
    MemoryChunkRef {
        Id,
        Source: Source.clone(),
        Range: MemorySourceRange {
            Start: Range.start as u64,
            End: Range.end as u64,
        },
        ParentId: Parent.map(str::to_owned),
        GroupId: Group.map(str::to_owned),
        HeadingPath: Headings,
    }
}

fn ChunkSource(
    Document: &MemorySourceDocument,
    Config: &Chunking,
    Fingerprint: &str,
) -> Result<ChunkPlan> {
    Config.Validate()?;
    let Text = &Document.Content;
    let Provenance = &Document.Version.Provenance;
    // Blocks are counted before they are gathered into sections.
    let Blocks = Config.MaxChunks.saturating_mul(16);
    let Units = if Provenance.Kind == MemorySourceKind::ToolResult {
        vec![Unit {
            Range: 0..Text.len(),
            Headings: vec![],
        }]
    } else if Document.Version.MediaType == "text/markdown" {
        MarkdownUnits(Text, Blocks)?
    } else {
        PlainUnits(Text, Blocks)?
    };
    // Include un-emitted raw spans such as link reference definitions and blank
    // separators. Parsing helps boundaries; it cannot silently discard evidence.
    let mut Covered = Vec::new();
    let mut Cursor = 0;
    let mut LastHeadings = Vec::new();
    for Unit in Units {
        if Unit.Range.start < Cursor
            || Unit.Range.end > Text.len()
            || Unit.Range.start > Unit.Range.end
        {
            return Err(Fault::New(
                "Memory.ChunkRanges",
                "Parser returned overlapping or invalid source spans",
            ));
        }
        if Cursor < Unit.Range.start {
            Covered.push(Unit {
                Range: Cursor..Unit.Range.start,
                Headings: LastHeadings.clone(),
            });
        }
        Cursor = Unit.Range.end;
        LastHeadings = Unit.Headings.clone();
        if !Unit.Range.is_empty() {
            Covered.push(Unit);
        }
    }
    if Cursor < Text.len() {
        Covered.push(Unit {
            Range: Cursor..Text.len(),
            Headings: LastHeadings,
        });
    }
    ChunkUnits(
        Document,
        Config,
        Fingerprint,
        Sections(Covered, Config.MaxBytes),
        false,
    )
}

/// The chunks of units that cover a source in order: each unit is a parent,
/// cut into chunks of at most the chunk size. With `Lines`, a cut ends at a
/// line end where one lies in the second half of the chunk.
pub(crate) fn ChunkUnits(
    Document: &MemorySourceDocument,
    Config: &Chunking,
    Fingerprint: &str,
    Units: Vec<Unit>,
    Lines: bool,
) -> Result<ChunkPlan> {
    Config.Validate()?;
    MemoryArchiveAccess::VerifyDocument(Document)?;
    let Text = &Document.Content;
    let Source = &Document.Version.Source;
    let mut Plan = ChunkPlan {
        Parents: vec![],
        Chunks: vec![],
    };
    if Text.is_empty() {
        return Ok(Plan);
    }
    let Provenance = &Document.Version.Provenance;
    let Group = Provenance.SessionId.as_ref().map(|Session| {
        ArmillaryServerPorts::StableJson::Digest(&json!([
            Session,
            Provenance.RunId,
            // Results of one tool call group by that call; any other record groups by itself.
            Provenance.CallId.as_ref().unwrap_or(&Provenance.RecordId)
        ]))
    });
    let Root = Reference(
        Source,
        Fingerprint,
        0..Text.len(),
        "root",
        None,
        vec![],
        Group.as_deref(),
    );
    let RootId = Root.Id.clone();
    Plan.Parents.push(Root);
    let mut Cursor = 0;
    for Unit in Units {
        if Unit.Range.start != Cursor || Unit.Range.end > Text.len() {
            return Err(Fault::New(
                "Memory.ChunkRanges",
                "Parser returned overlapping or invalid source spans",
            ));
        }
        Cursor = Unit.Range.end;
        let Parent = Reference(
            Source,
            Fingerprint,
            Unit.Range.clone(),
            "unit",
            Some(&RootId),
            Unit.Headings.clone(),
            Group.as_deref(),
        );
        let ParentId = Parent.Id.clone();
        Plan.Parents.push(Parent);
        let mut Start = Unit.Range.start;
        while Start < Unit.Range.end {
            if Plan.Chunks.len() >= Config.MaxChunks {
                return Err(Fault::New(
                    "Memory.ChunkLimit",
                    "Source exceeds configured chunk count; original remains archived",
                ));
            }
            let mut End = (Start + Config.MaxBytes).min(Unit.Range.end);
            while !Text.is_char_boundary(End) {
                End -= 1;
            }
            if Lines
                && End < Unit.Range.end
                && let Some(Offset) = Text[Start..End]
                    .rfind('\n')
                    .filter(|Offset| *Offset >= Config.MaxBytes / 2)
            {
                End = Start + Offset + 1;
            } else if End < Unit.Range.end
                && let Some((Offset, Character)) =
                    Text[Start..End]
                        .char_indices()
                        .rev()
                        .find(|(Offset, Character)| {
                            *Offset >= Config.MaxBytes / 2
                                && (Character.is_whitespace()
                                    || matches!(Character, '。' | '！' | '？' | ';'))
                        })
            {
                End = Start + Offset + Character.len_utf8();
            }
            let Chunk = Reference(
                Source,
                Fingerprint,
                Start..End,
                "chunk",
                Some(&ParentId),
                Unit.Headings.clone(),
                Group.as_deref(),
            );
            Plan.Chunks.push(SourceChunk {
                Reference: Chunk,
                Text: Text[Start..End].to_string(),
            });
            if End == Unit.Range.end {
                break;
            }
            let mut Next = End.saturating_sub(Config.OverlapBytes).max(Start + 1);
            while !Text.is_char_boundary(Next) {
                Next += 1;
            }
            // A cut of code starts again at the beginning of a line of the overlap.
            if Lines && let Some(Line) = Text[Next..End].find('\n') {
                Next += Line + 1;
            }
            Start = Next;
        }
    }
    if Cursor != Text.len() {
        return Err(Fault::New(
            "Memory.ChunkRanges",
            "Parser returned overlapping or invalid source spans",
        ));
    }
    Ok(Plan)
}

#[cfg(test)]
mod Tests {
    use super::*;
    fn Document(Text: &str, Markdown: bool) -> MemorySourceDocument {
        serde_json::from_value(json!({"Version":{"Source":{"Space":{"Authority":"host","SpaceId":"space"},"SourceId":"doc","Revision":1,"Epoch":1,"Digest":ArmillaryServerPorts::Digest(Text.as_bytes())},"State":"Active","Actor":"User","Provenance":{"Kind":"Document","RecordId":"original"},"MediaType":if Markdown{"text/markdown"}else{"text/plain"},"Bytes":Text.len()},"Content":Text})).unwrap()
    }
    fn CheckCoverage(Document: &MemorySourceDocument, Plan: &ChunkPlan, Config: &Chunking) {
        let mut Covered = vec![false; Document.Content.len()];
        for Chunk in &Plan.Chunks {
            let Span = &Chunk.Reference.Range;
            let Range = Span.Start as usize..Span.End as usize;
            assert_eq!(&Document.Content[Range.clone()], Chunk.Text);
            assert!(Chunk.Text.len() <= Config.MaxBytes);
            for Byte in Range {
                Covered[Byte] = true;
            }
            assert!(
                Plan.Parents
                    .iter()
                    .any(|Parent| Some(&Parent.Id) == Chunk.Reference.ParentId.as_ref())
            );
        }
        assert!(Covered.into_iter().all(|Flag| Flag));
    }
    #[test]
    fn TheChunkerDeclaresTheIdentityChunkIdentitiesAreDerivedFrom() {
        // Chunk identities digest this fingerprint: a silent change would make
        // every prepared row differ from its deterministic source plan.
        assert_eq!(
            Chunking::default().Fingerprint(&StructureChunker.Identity()),
            "8c04130799484a64db84e8be18f78c085b6af5cdb97fcdc567fe8fb4c7842de6"
        );
    }
    #[test]
    fn MarkdownHeadingsCodeListsTablesAndReferenceDefinitionsKeepOriginalOffsets() {
        let Text = "# 星环 **Armillary**\n\nPort 8642; Latin: memoria integra.\n\n## Code\n\n```rust\nlet 星 = 7341;\n```\n\n- first\n- second\n\n| key | value |\n| --- | --- |\n| port | 8642 |\n\n[link]: /original/path\n";
        let Doc = Document(Text, true);
        let Config = Chunking {
            MaxBytes: 64,
            OverlapBytes: 8,
            MaxChunks: 100,
        };
        let Plan = StructureChunker.Chunk(&Doc, &Config).unwrap();
        CheckCoverage(&Doc, &Plan, &Config);
        assert!(Plan.Chunks.iter().any(|Chunk| Chunk.Text.contains("let 星")
            && Chunk.Reference.HeadingPath == ["星环 Armillary", "Code"]));
        let Again = StructureChunker.Chunk(&Doc, &Config).unwrap();
        assert_eq!(
            Plan.Chunks
                .iter()
                .map(|Chunk| &Chunk.Reference.Id)
                .collect::<Vec<_>>(),
            Again
                .Chunks
                .iter()
                .map(|Chunk| &Chunk.Reference.Id)
                .collect::<Vec<_>>()
        );
    }
    #[test]
    fn ShortParagraphsUnderOneHeadingShareAChunk() {
        let Text = "# A\n\none\n\ntwo\n\n# B\n\nthree\n";
        let Plan = StructureChunker
            .Chunk(&Document(Text, true), &Chunking::default())
            .unwrap();
        let Chunks: Vec<_> = Plan
            .Chunks
            .iter()
            .map(|Chunk| (Chunk.Text.as_str(), Chunk.Reference.HeadingPath.clone()))
            .collect();
        assert_eq!(
            Chunks,
            [
                ("# A\n\none\n\ntwo\n\n", vec!["A".to_string()]),
                ("# B\n\nthree\n", vec!["B".to_string()]),
            ]
        );
        let Plain = StructureChunker
            .Chunk(
                &Document("one\n\ntwo\n\nthree", false),
                &Chunking::default(),
            )
            .unwrap();
        assert_eq!(Plain.Chunks.len(), 1);
    }
    #[test]
    fn UnicodeWindowsNeverSplitScalarsAndConfigurationChangesIdentity() {
        let Doc = Document(&"星月🌙 memoria 8642 ".repeat(80), false);
        let Config = Chunking {
            MaxBytes: 37,
            OverlapBytes: 12,
            MaxChunks: 300,
        };
        let Plan = StructureChunker.Chunk(&Doc, &Config).unwrap();
        CheckCoverage(&Doc, &Plan, &Config);
        let Changed = StructureChunker
            .Chunk(
                &Doc,
                &Chunking {
                    OverlapBytes: 0,
                    ..Config.clone()
                },
            )
            .unwrap();
        assert_ne!(Plan.Chunks[0].Reference.Id, Changed.Chunks[0].Reference.Id);
        let mut Other = Doc.clone();
        Other.Version.Source.SourceId = "another-source".into();
        assert_ne!(
            Plan.Chunks[0].Reference.Id,
            StructureChunker.Chunk(&Other, &Config).unwrap().Chunks[0]
                .Reference
                .Id
        );
    }
    #[test]
    fn OversizedToolGroupAndCodeRetainCompleteParentEnvelopes() {
        let mut Tool = Document(
            &json!({"call":{"id":"c","arguments":{"path":"a"}},"result":{"text":"星".repeat(80)}})
                .to_string(),
            false,
        );
        Tool.Version.Provenance.Kind = MemorySourceKind::ToolResult;
        Tool.Version.Provenance.SessionId = Some("s".into());
        Tool.Version.Provenance.RunId = Some("r".into());
        Tool.Version.Provenance.CallId = Some("c".into());
        let Config = Chunking {
            MaxBytes: 64,
            OverlapBytes: 8,
            MaxChunks: 100,
        };
        let Plan = StructureChunker.Chunk(&Tool, &Config).unwrap();
        CheckCoverage(&Tool, &Plan, &Config);
        assert_eq!(Plan.Parents.len(), 2);
        assert!(Plan.Chunks.len() > 1);
        assert!(
            Plan.Chunks
                .iter()
                .all(|Chunk| Chunk.Reference.GroupId.is_some())
        );
        let Code = Document(
            &format!("```rust\n{}\n```\n", "let x = 1;\n".repeat(100)),
            true,
        );
        let Plan = StructureChunker.Chunk(&Code, &Config).unwrap();
        CheckCoverage(&Code, &Plan, &Config);
        assert!(Plan.Parents.iter().any(|Parent| Parent.ParentId.is_some()
            && Parent.Range.Start == 0
            && Parent.Range.End as usize >= Code.Content.rfind("```").unwrap() + 3));
    }
    #[test]
    fn BadConfigAndChunkExhaustionFailWithoutSilentTruncation() {
        for Markdown in [false, true] {
            let Adversarial = Document(&"# H\n\n".repeat(10000), Markdown);
            assert_eq!(
                StructureChunker
                    .Chunk(
                        &Adversarial,
                        &Chunking {
                            MaxChunks: 4,
                            ..Chunking::default()
                        }
                    )
                    .unwrap_err()
                    .Code,
                "Memory.ChunkLimit"
            );
        }
        let Doc = Document(&"x".repeat(1000), false);
        assert!(
            StructureChunker
                .Chunk(
                    &Doc,
                    &Chunking {
                        MaxBytes: 32,
                        OverlapBytes: 32,
                        MaxChunks: 10
                    }
                )
                .is_err()
        );
        assert_eq!(
            StructureChunker
                .Chunk(
                    &Doc,
                    &Chunking {
                        MaxBytes: 32,
                        OverlapBytes: 0,
                        MaxChunks: 1
                    }
                )
                .unwrap_err()
                .Code,
            "Memory.ChunkLimit"
        );
        assert!(
            StructureChunker
                .Chunk(&Document("", true), &Chunking::default())
                .unwrap()
                .Chunks
                .is_empty()
        );
    }
}
