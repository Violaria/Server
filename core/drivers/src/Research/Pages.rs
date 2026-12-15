use super::Network::{DocumentUrl, Egress, MinBodyBytes, Network, ParseUrl, Scope};
use ArmillaryProtocol::{ResearchRedirect, ResearchScope};
use ArmillaryServerPorts::{
    Fault,
    Research::{DispatchGuard, PageOutput, WebDocumentReader},
    Result,
};
use async_trait::async_trait;
use hyper::header::HeaderMap;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

pub struct PageReader {
    Networks: BTreeMap<String, Network>,
}
impl PageReader {
    pub fn New(
        Egress: &BTreeMap<String, Egress>,
        Secrets: BTreeMap<String, PathBuf>,
    ) -> Result<Self> {
        Ok(Self {
            Networks: Egress
                .iter()
                .map(|(Key, Value)| {
                    Ok((Key.clone(), Network::New(Value.clone(), Secrets.clone())?))
                })
                .collect::<Result<_>>()?,
        })
    }
    async fn Fetch(
        &self,
        Policy: &ResearchScope,
        Url: &str,
        Cancel: &CancellationToken,
        Dispatch: &dyn DispatchGuard,
        Deadline: Instant,
    ) -> Result<PageOutput> {
        let (OriginalUrl, mut Current) = DocumentUrl(Url)?;
        let Network = self.Networks.get(&Policy.EgressRef).ok_or_else(|| {
            Fault::New(
                "Research.EgressMissing",
                "Page network policy is not installed",
            )
        })?;
        let mut Hops = Vec::new();
        let mut TotalWire = 0;
        let mut TotalDecoded = 0;
        loop {
            // Scope and all DNS answers are checked anew for every redirect.
            let mut Remaining = Scope::from(Policy);
            Remaining.MaxWireBytes -= TotalWire;
            Remaining.MaxDecodedBytes -= TotalDecoded;
            // Earlier hops consumed the allowance; what is left cannot carry a request.
            if Remaining.MaxWireBytes < MinBodyBytes || Remaining.MaxDecodedBytes < MinBodyBytes {
                return Err(Fault::New(
                    "Research.RedirectLimit",
                    "Redirect exhausted the aggregate byte allowance",
                ));
            }
            let Response = Network
                .GetWithDispatch(&Current, &Remaining, HeaderMap::new(), Cancel, Dispatch)
                .await?;
            TotalWire += Response.Wire.len();
            TotalDecoded += Response.Decoded.len();
            if TotalWire > Policy.MaxWireBytes as usize
                || TotalDecoded > Policy.MaxDecodedBytes as usize
            {
                return Err(Fault::New(
                    "Research.RedirectLimit",
                    "Redirect bodies exceed the aggregate byte limit",
                ));
            }
            let Header = |Name: &str| -> Result<Option<String>> {
                Response
                    .Headers
                    .get(Name)
                    .map(|Value| {
                        Value.to_str().map(str::to_owned).map_err(|_| {
                            Fault::New(
                                "Research.Headers",
                                "Page contains an invalid response header",
                            )
                        })
                    })
                    .transpose()
            };
            let Location = Header("location")?;
            let Redirect = matches!(Response.Status, 301 | 302 | 303 | 307 | 308);
            let Destination = if Redirect {
                let Value = Location
                    .as_deref()
                    .ok_or_else(|| Fault::New("Research.Redirect", "Redirect lacks a location"))?;
                Some(
                    Current
                        .join(Value)
                        .map_err(|_| Fault::New("Research.Redirect", "Redirect URL is invalid"))?,
                )
            } else {
                None
            };
            Hops.push(ResearchRedirect {
                Url: Current.to_string(),
                Status: Response.Status as u64,
                Location: Destination.as_ref().map(ToString::to_string),
                Addresses: Response.Addresses.iter().map(ToString::to_string).collect(),
            });
            if let Some(Next) = Destination {
                if Hops.len() > Policy.MaxRedirects as usize {
                    return Err(Fault::New(
                        "Research.RedirectLimit",
                        "Page exceeded the redirect limit",
                    ));
                }
                // No HTTPS downgrade or credential-bearing redirect. A fragment
                // is local navigation and is removed before validating its URL.
                if Current.scheme() == "https" && Next.scheme() != "https" {
                    return Err(Fault::New(
                        "Research.Redirect",
                        "HTTPS downgrade is not authorized",
                    ));
                }
                let mut Next = Next;
                Next.set_fragment(None);
                Current = ParseUrl(Next.as_str())?;
                continue;
            }
            let ContentType =
                // RFC 9110: a response without Content-Type is treated as opaque bytes.
                match Header("content-type")? {Some(Explicit) => Explicit,
// An untyped response is binary data.
 None => "application/octet-stream".into(),};
            if ContentType.len() > 256 {
                return Err(Fault::New(
                    "Research.Headers",
                    "Page media type exceeds its limit",
                ));
            }
            let Etag = Header("etag")?;
            let LastModified = Header("last-modified")?;
            if Etag.as_ref().is_some_and(|Value| Value.len() > 2048)
                || LastModified.as_ref().is_some_and(|Value| Value.len() > 256)
            {
                return Err(Fault::New(
                    "Research.Headers",
                    "Page provenance header exceeds its limit",
                ));
            }
            // Parsing is CPU-bound over attacker-chosen bytes: it runs on the
            // blocking pool and ends itself at the request deadline.
            let Limit = Policy.MaxTextBytes as usize;
            let MediaType = ContentType.clone();
            let Decoded = Response.Decoded;
            let (Text, Parser, Truncated, Unsupported) =
                tokio::task::spawn_blocking(move || Extract(&Decoded, &MediaType, Limit, Deadline))
                    .await
                    .map_err(|_| Fault::New("Research.Extract", "Page text extraction failed"))??;
            return Ok(PageOutput {
                OriginalUrl,
                FinalUrl: Current.to_string(),
                Hops,
                Status: Response.Status,
                MediaType: ContentType,
                ContentEncoding: Header("content-encoding")?,
                Etag,
                LastModified,
                Raw: Response.Wire,
                WireBytes: TotalWire as u64,
                DecodedBytes: TotalDecoded as u64,
                Text,
                Parser,
                Truncated,
                UnsupportedReason: Unsupported,
            });
        }
    }
}
#[async_trait]
impl WebDocumentReader for PageReader {
    async fn ReadWithDispatch(
        &self,
        Scope: &ResearchScope,
        Url: &str,
        Cancel: &CancellationToken,
        Dispatch: &dyn DispatchGuard,
    ) -> Result<PageOutput> {
        ArmillaryProtocol::ValidateDocument(
            "ResearchScope",
            &serde_json::to_value(Scope).expect("scope"),
        )
        .map_err(|Error| Fault::New("Research.Scope", Error))?;
        let Limit = Duration::from_millis(Scope.TimeoutMs);
        tokio::select! {
            biased;
            _=Cancel.cancelled()=>Err(Fault::New("Research.Cancelled","Page request was cancelled")),
            Result=tokio::time::timeout(Limit,self.Fetch(Scope,Url,Cancel,Dispatch,Instant::now()+Limit))=>Result.map_err(|_|Fault::New("Research.Timeout","Page retrieval exceeded its total deadline"))?,
        }
    }
}
type Extraction = (String, String, bool, Option<String>);
/// Elements whose text is never page content.
const HiddenElements: &[&str] = &[
    "script", "style", "head", "template", "noscript", "iframe", "object", "svg", "canvas",
];
/// Nodes visited between two deadline checks.
const DeadlineStride: usize = 4096;

/// Markup handed to the tree builder between two deadline checks. Building
/// costs up to one walk of the open-element stack per tag, so the work done
/// after the deadline has passed is at most this many bytes of tags.
const ParseStrideBytes: usize = 1024;
fn Expired() -> Fault {
    Fault::New(
        "Research.Limits",
        "Page text extraction exceeded the request deadline",
    )
}
/// The same HTML5 tree `Html::parse_document` builds, fed in pieces so that
/// tree construction, which is not linear in nesting depth, ends at the deadline.
fn Parse(Markup: &str, Deadline: Instant) -> Result<scraper::Html> {
    use html5ever::tendril::TendrilSink;
    let mut Parser = html5ever::driver::parse_document(
        scraper::HtmlTreeSink::new(scraper::Html::new_document()),
        Default::default(),
    );
    let mut Rest = Markup;
    while !Rest.is_empty() {
        if Instant::now() >= Deadline {
            return Err(Expired());
        }
        let mut End = Rest.len().min(ParseStrideBytes);
        while !Rest.is_char_boundary(End) {
            End += 1;
        }
        let (Piece, Tail) = Rest.split_at(End);
        Parser.process(Piece.into());
        Rest = Tail;
    }
    Ok(Parser.finish())
}

fn Extract(Bytes: &[u8], ContentType: &str, Limit: usize, Deadline: Instant) -> Result<Extraction> {
    let Unsupported = |Reason: &str| {
        Ok((
            String::new(),
            "Unsupported".into(),
            false,
            Some(Reason.into()),
        ))
    };
    let mut Parts = ContentType.split(';');
    // `split` always yields a first piece; the fallback is unreachable.
    let Media = Parts
        .next()
        .expect("split always returns a field")
        .trim()
        .to_ascii_lowercase();
    if !matches!(
        Media.as_str(),
        "text/html" | "text/plain" | "text/markdown" | "application/json"
    ) {
        return Unsupported("Unsupported page media type; no text extractor was applied");
    }
    let Label = match Parts.find_map(|Part| {
        Part.trim()
            .split_once('=')
            .filter(|(Key, _)| Key.eq_ignore_ascii_case("charset"))
            .map(|(_, Value)| Value.trim().trim_matches(['\'', '"']))
    }) {
        Some(Explicit) => Explicit,
        // A media type without a charset parameter is decoded as UTF-8.
        None => "utf-8",
    };
    let Some(Encoding) = encoding_rs::Encoding::for_label(Label.as_bytes()) else {
        return Unsupported("Unsupported page character encoding");
    };
    let (Decoded, _, Replaced) = Encoding.decode(Bytes);
    if Replaced {
        return Unsupported("Page character encoding is invalid; original bytes are preserved");
    }
    let (mut Text, Parser) = if Media == "text/html" {
        let Document = Parse(&Decoded, Deadline)?;
        let mut Text = String::new();
        // One pass in document order. A hidden element is skipped with its whole
        // subtree, so no node ever walks back up to look for a hidden ancestor.
        let mut Next = Some(Document.tree.root());
        let mut Visited = 0_usize;
        while let Some(Node) = Next {
            if Visited.is_multiple_of(DeadlineStride) && Instant::now() >= Deadline {
                return Err(Expired());
            }
            Visited += 1;
            let Hidden = Node
                .value()
                .as_element()
                .is_some_and(|Element| HiddenElements.contains(&Element.name()));
            // HTML5 parsing resolves entities and malformed nesting. Returned
            // text is inert; no resource, script or linked image is fetched.
            if let Some(Value) = Node.value().as_text().map(|Text| Text.trim())
                && !Value.is_empty()
            {
                if !Text.is_empty() {
                    Text.push('\n');
                }
                Text.push_str(Value);
                if Text.len() > Limit {
                    break;
                }
            }
            Next = match Node.first_child().filter(|_| !Hidden) {
                Some(Child) => Some(Child),
                None => {
                    let mut Current = Node;
                    loop {
                        if let Some(Sibling) = Current.next_sibling() {
                            break Some(Sibling);
                        }
                        match Current.parent() {
                            Some(Parent) => Current = Parent,
                            None => break None,
                        }
                    }
                }
            };
        }
        (Text, "html5-text@scraper-0.24.0/1".into())
    } else {
        (
            Decoded.into_owned(),
            format!("text@encoding-rs-0.8/1:{Label}"),
        )
    };
    let Truncated = Text.len() > Limit;
    if Truncated {
        let mut End = Limit;
        while !Text.is_char_boundary(End) {
            End -= 1;
        }
        Text.truncate(End);
    }
    Ok((Text, Parser, Truncated, None))
}

#[cfg(test)]
mod Tests {
    use super::*;
    fn Far() -> Instant {
        Instant::now() + Duration::from_secs(60)
    }
    #[test]
    fn NestedHiddenSubtreesAreSkippedAndExtractionStopsAtItsDeadline() {
        let Depth = 2_000;
        let mut Page = String::from("<html><body>");
        for _ in 0..Depth {
            Page.push_str("<div>a<script>var hidden</script><svg><text>drawn</text></svg>");
        }
        Page.push_str("<div>tail</div>");
        let (Text, _, Truncated, _) =
            Extract(Page.as_bytes(), "text/html", 1 << 20, Far()).unwrap();
        assert_eq!(Text.lines().count(), Depth + 1);
        assert!(Text.ends_with("a\ntail") && !Text.contains("hidden") && !Text.contains("drawn"));
        assert!(!Truncated);
        assert_eq!(
            Extract(Page.as_bytes(), "text/html", 1 << 20, Instant::now())
                .unwrap_err()
                .Code,
            "Research.Limits"
        );
    }
    #[test]
    fn PiecewiseParsingBuildsTheSameTreeAsOnePass() {
        let Page = "<!doctype html><title>t</title><p>星月 &amp; <b>bold<i>both</b>tail</i><table><td>cell".repeat(200);
        assert_eq!(
            Parse(&Page, Far()).unwrap().html(),
            scraper::Html::parse_document(&Page).html()
        );
    }
    #[test]
    fn DeeplyNestedPageEndsWithResearchLimitsNearAShortDeadline() {
        // Tree construction walks the open-element stack for every tag: this
        // page needs hours in one pass and must instead stop at its deadline.
        let Page = "<div>a".repeat(1_000_000);
        let Limit = Duration::from_millis(200);
        let Started = Instant::now();
        let Fault = Extract(Page.as_bytes(), "text/html", 1 << 20, Started + Limit).unwrap_err();
        assert_eq!(Fault.Code, "Research.Limits");
        assert!(
            Started.elapsed() < Limit * 10,
            "returned after {:?}",
            Started.elapsed()
        );
    }
    #[test]
    fn HtmlExtractsInertTextPreservingEntitiesAndUtf8Boundaries() {
        let (Text,Parser,Truncated,Unsupported)=Extract(b"<html><head><title>private</title></head><body><p>Hello &amp; world<script>steal()</script><style>secret</style><img src='http://private/'><p>Next</body>","text/html",1000,Far()).unwrap();
        assert_eq!(Text, "Hello & world\nNext");
        assert!(Parser.contains("scraper"));
        assert!(!Truncated);
        assert!(Unsupported.is_none());
        let (Text, _, Truncated, _) =
            Extract("中文abc".as_bytes(), "text/plain", 4, Far()).unwrap();
        assert_eq!(Text, "中");
        assert!(Truncated);
        assert!(
            Extract(b"%PDF", "application/pdf", 1024, Far())
                .unwrap()
                .3
                .is_some()
        );
        assert!(
            Extract(&[0xff], "text/plain; charset=utf-8", 1024, Far())
                .unwrap()
                .3
                .is_some()
        );
        assert_eq!(
            Extract(&[0xe9], "text/plain; charset=windows-1252", 1024, Far())
                .unwrap()
                .0,
            "é"
        );
    }
}
