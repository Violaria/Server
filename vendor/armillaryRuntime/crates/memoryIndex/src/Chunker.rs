//! The section chunker: child spans gather the Markdown blocks or paragraphs
//! that stand together under one heading, or a whole tool result, up to the
//! chunk size, and always address the original bytes.
use ArmillaryCore::{
    Fault, Result, MemoryArchiveAccess,
    MemoryChunks::{ChunkPlan, ChunkerIdentity, Chunking, SourceChunk, SourceChunker},
};
use ArmillaryProtocol::*;
use pulldown_cmark::{Event, Options, Parser, Tag, TagEnd};
use serde_json::json;
use std::ops::Range;

/// The span algorithm of this chunker.
pub const CHUNKER: &str = "sourceSections";
/// The CommonMark parser this crate is built against.
pub const PARSER: &str = "pulldown-cmark@0.13.6";

/// Chunk identities digest this chunker's identity, so two builds agree on a
/// chunk only when both the span algorithm and the parser are the same.
pub struct StructureChunker;
impl SourceChunker for StructureChunker {
    fn identity(&self) -> ChunkerIdentity {
        ChunkerIdentity {
            chunker: CHUNKER.into(),
            parser: PARSER.into(),
        }
    }
    fn chunk(&self, document: &MemorySourceDocument, config: &Chunking) -> Result<ChunkPlan> {
        chunkSource(document, config, &config.fingerprint(&self.identity()))
    }
}

#[derive(Clone)]
struct Unit {
    range: Range<usize>,
    headings: Vec<String>,
}

fn markdownUnits(text: &str, limit: usize) -> Result<Vec<Unit>> {
    let mut units = Vec::new();
    let mut depth = 0_usize;
    let mut path: Vec<(u8, String)> = Vec::new();
    let mut heading: Option<(u8, Range<usize>, String)> = None;
    let options = Options::ENABLE_TABLES
        | Options::ENABLE_STRIKETHROUGH
        | Options::ENABLE_TASKLISTS
        | Options::ENABLE_FOOTNOTES;
    for (event, range) in Parser::new_ext(text, options).into_offset_iter() {
        match event {
            Event::Start(tag) => {
                if depth == 0 {
                    if let Tag::Heading { level, .. } = tag {
                        heading = Some((level as u8, range, String::new()));
                    } else {
                        units.push(Unit {
                            range,
                            headings: path.iter().map(|(_, name)| name.clone()).collect(),
                        });
                    }
                }
                depth += 1;
            }
            Event::End(tag) => {
                if depth == 1
                    && matches!(tag, TagEnd::Heading(_))
                    && let Some((level, range, title)) = heading.take()
                {
                    while path.last().is_some_and(|(prior, _)| *prior >= level) {
                        path.pop();
                    }
                    let label = ArmillaryCore::Memory::boundedIndex(&title, 1, 4096);
                    path.push((level, label));
                    units.push(Unit {
                        range,
                        headings: path.iter().map(|(_, name)| name.clone()).collect(),
                    });
                }
                depth = depth.saturating_sub(1);
            }
            Event::Text(value) | Event::Code(value) => {
                if let Some((_, _, title)) = &mut heading {
                    title.push_str(&value);
                } else if depth == 0 {
                    units.push(Unit {
                        range,
                        headings: path.iter().map(|(_, name)| name.clone()).collect(),
                    });
                }
            }
            Event::SoftBreak | Event::HardBreak => {
                if let Some((_, _, title)) = &mut heading {
                    title.push(' ');
                }
            }
            _ if depth == 0 && !range.is_empty() => units.push(Unit {
                range,
                headings: path.iter().map(|(_, name)| name.clone()).collect(),
            }),
            _ => {}
        }
        checkCount(units.len(), limit)?;
    }
    Ok(units)
}

fn plainUnits(text: &str, limit: usize) -> Result<Vec<Unit>> {
    let mut out = Vec::new();
    let mut start = 0;
    let mut offset = 0;
    for line in text.split_inclusive('\n') {
        offset += line.len();
        if line.trim().is_empty() {
            out.push(Unit {
                range: start..offset,
                headings: vec![],
            });
            start = offset;
            checkCount(out.len(), limit)?;
        }
    }
    if start < text.len() {
        out.push(Unit {
            range: start..text.len(),
            headings: vec![],
        });
    }
    checkCount(out.len(), limit)?;
    Ok(out)
}

/// Gathers neighbors under the same heading while they fit one chunk together,
/// so that a short line is found with what it belongs to.
fn sections(units: Vec<Unit>, limit: usize) -> Vec<Unit> {
    let mut out: Vec<Unit> = Vec::new();
    for unit in units {
        match out.last_mut() {
            Some(last)
                if last.headings == unit.headings && unit.range.end - last.range.start <= limit =>
            {
                last.range.end = unit.range.end;
            }
            _ => out.push(unit),
        }
    }
    out
}

fn checkCount(count: usize, limit: usize) -> Result<()> {
    if count > limit {
        return Err(Fault::new(
            "memory.chunkLimit",
            "Source exceeds configured chunk count; original remains archived",
        ));
    }
    Ok(())
}

fn reference(
    source: &MemorySourceRef,
    fingerprint: &str,
    range: Range<usize>,
    kind: &str,
    parent: Option<&str>,
    headings: Vec<String>,
    group: Option<&str>,
) -> MemoryChunkRef {
    let id = ArmillaryCore::StableJson::digest(&json!([
        source,
        fingerprint,
        kind,
        range.start,
        range.end
    ]));
    MemoryChunkRef {
        id,
        source: source.clone(),
        range: MemorySourceRange {
            start: range.start as u64,
            end: range.end as u64,
        },
        parentId: parent.map(str::to_owned),
        groupId: group.map(str::to_owned),
        headingPath: headings,
    }
}

fn chunkSource(
    document: &MemorySourceDocument,
    config: &Chunking,
    fingerprint: &str,
) -> Result<ChunkPlan> {
    config.validate()?;
    MemoryArchiveAccess::verifyDocument(document)?;
    let text = &document.content;
    let source = &document.version.source;
    let mut plan = ChunkPlan {
        parents: vec![],
        chunks: vec![],
    };
    if text.is_empty() {
        return Ok(plan);
    }
    let provenance = &document.version.provenance;
    let group = provenance.sessionId.as_ref().map(|session| {
        ArmillaryCore::StableJson::digest(&json!([
            session,
            provenance.runId,
            // Results of one tool call group by that call; any other record groups by itself.
            provenance.callId.as_ref().unwrap_or(&provenance.recordId)
        ]))
    });
    let root = reference(
        source,
        fingerprint,
        0..text.len(),
        "root",
        None,
        vec![],
        group.as_deref(),
    );
    let rootId = root.id.clone();
    plan.parents.push(root);
    // Blocks are counted before they are gathered into sections.
    let blocks = config.maxChunks.saturating_mul(16);
    let units = if provenance.kind == MemorySourceKind::ToolResult {
        vec![Unit {
            range: 0..text.len(),
            headings: vec![],
        }]
    } else if document.version.mediaType == "text/markdown" {
        markdownUnits(text, blocks)?
    } else {
        plainUnits(text, blocks)?
    };
    // Include un-emitted raw spans such as link reference definitions and blank
    // separators. Parsing helps boundaries; it cannot silently discard evidence.
    let mut covered = Vec::new();
    let mut cursor = 0;
    let mut lastHeadings = Vec::new();
    for unit in units {
        if unit.range.start < cursor
            || unit.range.end > text.len()
            || unit.range.start > unit.range.end
        {
            return Err(Fault::new(
                "memory.chunkRanges",
                "Parser returned overlapping or invalid source spans",
            ));
        }
        if cursor < unit.range.start {
            covered.push(Unit {
                range: cursor..unit.range.start,
                headings: lastHeadings.clone(),
            });
        }
        cursor = unit.range.end;
        lastHeadings = unit.headings.clone();
        if !unit.range.is_empty() {
            covered.push(unit);
        }
    }
    if cursor < text.len() {
        covered.push(Unit {
            range: cursor..text.len(),
            headings: lastHeadings,
        });
    }
    for unit in sections(covered, config.maxBytes) {
        let parent = reference(
            source,
            fingerprint,
            unit.range.clone(),
            "unit",
            Some(&rootId),
            unit.headings.clone(),
            group.as_deref(),
        );
        let parentId = parent.id.clone();
        plan.parents.push(parent);
        let mut start = unit.range.start;
        while start < unit.range.end {
            if plan.chunks.len() >= config.maxChunks {
                return Err(Fault::new(
                    "memory.chunkLimit",
                    "Source exceeds configured chunk count; original remains archived",
                ));
            }
            let mut end = (start + config.maxBytes).min(unit.range.end);
            while !text.is_char_boundary(end) {
                end -= 1;
            }
            if end < unit.range.end
                && let Some((offset, character)) =
                    text[start..end]
                        .char_indices()
                        .rev()
                        .find(|(offset, character)| {
                            *offset >= config.maxBytes / 2
                                && (character.is_whitespace()
                                    || matches!(character, '。' | '！' | '？' | ';'))
                        })
            {
                end = start + offset + character.len_utf8();
            }
            let chunk = reference(
                source,
                fingerprint,
                start..end,
                "chunk",
                Some(&parentId),
                unit.headings.clone(),
                group.as_deref(),
            );
            plan.chunks.push(SourceChunk {
                reference: chunk,
                text: text[start..end].to_string(),
            });
            if end == unit.range.end {
                break;
            }
            let mut next = end.saturating_sub(config.overlapBytes).max(start + 1);
            while !text.is_char_boundary(next) {
                next += 1;
            }
            start = next;
        }
    }
    Ok(plan)
}

#[cfg(test)]
mod Tests {
    use super::*;
    fn document(text: &str, markdown: bool) -> MemorySourceDocument {
        serde_json::from_value(json!({"version":{"source":{"space":{"authority":"host","spaceId":"space"},"sourceId":"doc","revision":1,"epoch":1,"digest":ArmillaryCore::digest(text.as_bytes())},"state":"active","actor":"user","provenance":{"kind":"document","recordId":"original"},"mediaType":if markdown{"text/markdown"}else{"text/plain"},"bytes":text.len()},"content":text})).unwrap()
    }
    fn checkCoverage(document: &MemorySourceDocument, plan: &ChunkPlan, config: &Chunking) {
        let mut covered = vec![false; document.content.len()];
        for chunk in &plan.chunks {
            let span = &chunk.reference.range;
            let range = span.start as usize..span.end as usize;
            assert_eq!(&document.content[range.clone()], chunk.text);
            assert!(chunk.text.len() <= config.maxBytes);
            for byte in range {
                covered[byte] = true;
            }
            assert!(
                plan.parents
                    .iter()
                    .any(|parent| Some(&parent.id) == chunk.reference.parentId.as_ref())
            );
        }
        assert!(covered.into_iter().all(|flag| flag));
    }
    #[test]
    fn theChunkerDeclaresTheIdentityChunkIdentitiesAreDerivedFrom() {
        // Chunk identities digest this fingerprint: a silent change would make
        // every prepared row differ from its deterministic source plan.
        assert_eq!(
            Chunking::default().fingerprint(&StructureChunker.identity()),
            "1199c96e7dc68832f8b8e7b05c6db826d7a56b64b2f7a99cf48bc6f1898c733a"
        );
    }
    #[test]
    fn markdownHeadingsCodeListsTablesAndReferenceDefinitionsKeepOriginalOffsets() {
        let text = "# 星环 **Armillary**\n\nPort 8642; Latin: memoria integra.\n\n## Code\n\n```rust\nlet 星 = 7341;\n```\n\n- first\n- second\n\n| key | value |\n| --- | --- |\n| port | 8642 |\n\n[link]: /original/path\n";
        let doc = document(text, true);
        let config = Chunking {
            maxBytes: 64,
            overlapBytes: 8,
            maxChunks: 100,
        };
        let plan = StructureChunker.chunk(&doc, &config).unwrap();
        checkCoverage(&doc, &plan, &config);
        assert!(plan.chunks.iter().any(|chunk| chunk.text.contains("let 星")
            && chunk.reference.headingPath == ["星环 Armillary", "Code"]));
        let again = StructureChunker.chunk(&doc, &config).unwrap();
        assert_eq!(
            plan.chunks
                .iter()
                .map(|chunk| &chunk.reference.id)
                .collect::<Vec<_>>(),
            again
                .chunks
                .iter()
                .map(|chunk| &chunk.reference.id)
                .collect::<Vec<_>>()
        );
    }
    #[test]
    fn shortParagraphsUnderOneHeadingShareAChunk() {
        let text = "# A\n\none\n\ntwo\n\n# B\n\nthree\n";
        let plan = StructureChunker
            .chunk(&document(text, true), &Chunking::default())
            .unwrap();
        let chunks: Vec<_> = plan
            .chunks
            .iter()
            .map(|chunk| (chunk.text.as_str(), chunk.reference.headingPath.clone()))
            .collect();
        assert_eq!(
            chunks,
            [
                ("# A\n\none\n\ntwo\n\n", vec!["A".to_string()]),
                ("# B\n\nthree\n", vec!["B".to_string()]),
            ]
        );
        let plain = StructureChunker
            .chunk(
                &document("one\n\ntwo\n\nthree", false),
                &Chunking::default(),
            )
            .unwrap();
        assert_eq!(plain.chunks.len(), 1);
    }
    #[test]
    fn unicodeWindowsNeverSplitScalarsAndConfigurationChangesIdentity() {
        let doc = document(&"星月🌙 memoria 8642 ".repeat(80), false);
        let config = Chunking {
            maxBytes: 37,
            overlapBytes: 12,
            maxChunks: 300,
        };
        let plan = StructureChunker.chunk(&doc, &config).unwrap();
        checkCoverage(&doc, &plan, &config);
        let changed = StructureChunker
            .chunk(
                &doc,
                &Chunking {
                    overlapBytes: 0,
                    ..config.clone()
                },
            )
            .unwrap();
        assert_ne!(plan.chunks[0].reference.id, changed.chunks[0].reference.id);
        let mut other = doc.clone();
        other.version.source.sourceId = "another-source".into();
        assert_ne!(
            plan.chunks[0].reference.id,
            StructureChunker.chunk(&other, &config).unwrap().chunks[0]
                .reference
                .id
        );
    }
    #[test]
    fn oversizedToolGroupAndCodeRetainCompleteParentEnvelopes() {
        let mut tool = document(
            &json!({"call":{"id":"c","arguments":{"path":"a"}},"result":{"text":"星".repeat(80)}})
                .to_string(),
            false,
        );
        tool.version.provenance.kind = MemorySourceKind::ToolResult;
        tool.version.provenance.sessionId = Some("s".into());
        tool.version.provenance.runId = Some("r".into());
        tool.version.provenance.callId = Some("c".into());
        let config = Chunking {
            maxBytes: 64,
            overlapBytes: 8,
            maxChunks: 100,
        };
        let plan = StructureChunker.chunk(&tool, &config).unwrap();
        checkCoverage(&tool, &plan, &config);
        assert_eq!(plan.parents.len(), 2);
        assert!(plan.chunks.len() > 1);
        assert!(
            plan.chunks
                .iter()
                .all(|chunk| chunk.reference.groupId.is_some())
        );
        let code = document(
            &format!("```rust\n{}\n```\n", "let x = 1;\n".repeat(100)),
            true,
        );
        let plan = StructureChunker.chunk(&code, &config).unwrap();
        checkCoverage(&code, &plan, &config);
        assert!(plan.parents.iter().any(|parent| parent.parentId.is_some()
            && parent.range.start == 0
            && parent.range.end as usize >= code.content.rfind("```").unwrap() + 3));
    }
    #[test]
    fn badConfigAndChunkExhaustionFailWithoutSilentTruncation() {
        for markdown in [false, true] {
            let adversarial = document(&"# H\n\n".repeat(10000), markdown);
            assert_eq!(
                StructureChunker
                    .chunk(
                        &adversarial,
                        &Chunking {
                            maxChunks: 4,
                            ..Chunking::default()
                        }
                    )
                    .unwrap_err()
                    .code,
                "memory.chunkLimit"
            );
        }
        let doc = document(&"x".repeat(1000), false);
        assert!(
            StructureChunker
                .chunk(
                    &doc,
                    &Chunking {
                        maxBytes: 32,
                        overlapBytes: 32,
                        maxChunks: 10
                    }
                )
                .is_err()
        );
        assert_eq!(
            StructureChunker
                .chunk(
                    &doc,
                    &Chunking {
                        maxBytes: 32,
                        overlapBytes: 0,
                        maxChunks: 1
                    }
                )
                .unwrap_err()
                .code,
            "memory.chunkLimit"
        );
        assert!(
            StructureChunker
                .chunk(&document("", true), &Chunking::default())
                .unwrap()
                .chunks
                .is_empty()
        );
    }
}
