use super::Network::{Egress, MIN_BODY_BYTES, Network, Scope, documentUrl, parseUrl};
use ArmillaryCore::{
    Fault, Result,
    Research::{DispatchGuard, PageOutput, WebDocumentReader},
};
use ArmillaryProtocol::{ResearchRedirect, ResearchScope};
use async_trait::async_trait;
use hyper::header::HeaderMap;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

pub struct PageReader {
    networks: BTreeMap<String, Network>,
}
impl PageReader {
    pub fn new(
        egress: &BTreeMap<String, Egress>,
        secrets: BTreeMap<String, PathBuf>,
    ) -> Result<Self> {
        Ok(Self {
            networks: egress
                .iter()
                .map(|(key, value)| {
                    Ok((key.clone(), Network::new(value.clone(), secrets.clone())?))
                })
                .collect::<Result<_>>()?,
        })
    }
    async fn fetch(
        &self,
        policy: &ResearchScope,
        url: &str,
        cancel: &CancellationToken,
        dispatch: &dyn DispatchGuard,
        deadline: Instant,
    ) -> Result<PageOutput> {
        let (originalUrl, mut current) = documentUrl(url)?;
        let network = self.networks.get(&policy.egressRef).ok_or_else(|| {
            Fault::new(
                "research.egressMissing",
                "Page network policy is not installed",
            )
        })?;
        let mut hops = Vec::new();
        let mut totalWire = 0;
        let mut totalDecoded = 0;
        loop {
            // Scope and all DNS answers are checked anew for every redirect.
            let mut remaining = Scope::from(policy);
            remaining.maxWireBytes -= totalWire;
            remaining.maxDecodedBytes -= totalDecoded;
            // Earlier hops consumed the allowance; what is left cannot carry a request.
            if remaining.maxWireBytes < MIN_BODY_BYTES || remaining.maxDecodedBytes < MIN_BODY_BYTES
            {
                return Err(Fault::new(
                    "research.redirectLimit",
                    "Redirect exhausted the aggregate byte allowance",
                ));
            }
            let response = network
                .getWithDispatch(&current, &remaining, HeaderMap::new(), cancel, dispatch)
                .await?;
            totalWire += response.wire.len();
            totalDecoded += response.decoded.len();
            if totalWire > policy.maxWireBytes as usize
                || totalDecoded > policy.maxDecodedBytes as usize
            {
                return Err(Fault::new(
                    "research.redirectLimit",
                    "Redirect bodies exceed the aggregate byte limit",
                ));
            }
            let header = |name: &str| -> Result<Option<String>> {
                response
                    .headers
                    .get(name)
                    .map(|value| {
                        value.to_str().map(str::to_owned).map_err(|_| {
                            Fault::new(
                                "research.headers",
                                "Page contains an invalid response header",
                            )
                        })
                    })
                    .transpose()
            };
            let location = header("location")?;
            let redirect = matches!(response.status, 301 | 302 | 303 | 307 | 308);
            let destination = if redirect {
                let value = location
                    .as_deref()
                    .ok_or_else(|| Fault::new("research.redirect", "Redirect lacks a location"))?;
                Some(
                    current
                        .join(value)
                        .map_err(|_| Fault::new("research.redirect", "Redirect URL is invalid"))?,
                )
            } else {
                None
            };
            hops.push(ResearchRedirect {
                url: current.to_string(),
                status: response.status as u64,
                location: destination.as_ref().map(ToString::to_string),
                addresses: response.addresses.iter().map(ToString::to_string).collect(),
            });
            if let Some(next) = destination {
                if hops.len() > policy.maxRedirects as usize {
                    return Err(Fault::new(
                        "research.redirectLimit",
                        "Page exceeded the redirect limit",
                    ));
                }
                // No HTTPS downgrade or credential-bearing redirect. A fragment
                // is local navigation and is removed before validating its URL.
                if current.scheme() == "https" && next.scheme() != "https" {
                    return Err(Fault::new(
                        "research.redirect",
                        "HTTPS downgrade is not authorized",
                    ));
                }
                let mut next = next;
                next.set_fragment(None);
                current = parseUrl(next.as_str())?;
                continue;
            }
            let contentType =
                // RFC 9110: a response without Content-Type is treated as opaque bytes.
                header("content-type")?.unwrap_or_else(|| "application/octet-stream".into());
            if contentType.len() > 256 {
                return Err(Fault::new(
                    "research.headers",
                    "Page media type exceeds its limit",
                ));
            }
            let etag = header("etag")?;
            let lastModified = header("last-modified")?;
            if etag.as_ref().is_some_and(|value| value.len() > 2048)
                || lastModified.as_ref().is_some_and(|value| value.len() > 256)
            {
                return Err(Fault::new(
                    "research.headers",
                    "Page provenance header exceeds its limit",
                ));
            }
            // Parsing is CPU-bound over attacker-chosen bytes: it runs on the
            // blocking pool and ends itself at the request deadline.
            let limit = policy.maxTextBytes as usize;
            let mediaType = contentType.clone();
            let decoded = response.decoded;
            let (text, parser, truncated, unsupported) =
                tokio::task::spawn_blocking(move || extract(&decoded, &mediaType, limit, deadline))
                    .await
                    .map_err(|_| Fault::new("research.extract", "Page text extraction failed"))??;
            return Ok(PageOutput {
                originalUrl,
                finalUrl: current.to_string(),
                hops,
                status: response.status,
                mediaType: contentType,
                contentEncoding: header("content-encoding")?,
                etag,
                lastModified,
                raw: response.wire,
                wireBytes: totalWire as u64,
                decodedBytes: totalDecoded as u64,
                text,
                parser,
                truncated,
                unsupportedReason: unsupported,
            });
        }
    }
}
#[async_trait]
impl WebDocumentReader for PageReader {
    async fn readWithDispatch(
        &self,
        scope: &ResearchScope,
        url: &str,
        cancel: &CancellationToken,
        dispatch: &dyn DispatchGuard,
    ) -> Result<PageOutput> {
        ArmillaryProtocol::ValidateDocument(
            "ResearchScope",
            &serde_json::to_value(scope).expect("scope"),
        )
        .map_err(|error| Fault::new("research.scope", error))?;
        let limit = Duration::from_millis(scope.timeoutMs);
        tokio::select! {
            biased;
            _=cancel.cancelled()=>Err(Fault::new("research.cancelled","Page request was cancelled")),
            result=tokio::time::timeout(limit,self.fetch(scope,url,cancel,dispatch,Instant::now()+limit))=>result.map_err(|_|Fault::new("research.timeout","Page retrieval exceeded its total deadline"))?,
        }
    }
}
type Extraction = (String, String, bool, Option<String>);
/// Elements whose text is never page content.
const HIDDEN: &[&str] = &[
    "script", "style", "head", "template", "noscript", "iframe", "object", "svg", "canvas",
];
/// Nodes visited between two deadline checks.
const DEADLINE_STRIDE: usize = 4096;

/// Markup handed to the tree builder between two deadline checks. Building
/// costs up to one walk of the open-element stack per tag, so the work done
/// after the deadline has passed is at most this many bytes of tags.
const PARSE_STRIDE_BYTES: usize = 1024;
fn expired() -> Fault {
    Fault::new(
        "research.limits",
        "Page text extraction exceeded the request deadline",
    )
}
/// The same HTML5 tree `Html::parse_document` builds, fed in pieces so that
/// tree construction, which is not linear in nesting depth, ends at the deadline.
fn parse(markup: &str, deadline: Instant) -> Result<scraper::Html> {
    use html5ever::tendril::TendrilSink;
    let mut parser = html5ever::driver::parse_document(
        scraper::HtmlTreeSink::new(scraper::Html::new_document()),
        Default::default(),
    );
    let mut rest = markup;
    while !rest.is_empty() {
        if Instant::now() >= deadline {
            return Err(expired());
        }
        let mut end = rest.len().min(PARSE_STRIDE_BYTES);
        while !rest.is_char_boundary(end) {
            end += 1;
        }
        let (piece, tail) = rest.split_at(end);
        parser.process(piece.into());
        rest = tail;
    }
    Ok(parser.finish())
}

fn extract(bytes: &[u8], contentType: &str, limit: usize, deadline: Instant) -> Result<Extraction> {
    let unsupported = |reason: &str| {
        Ok((
            String::new(),
            "unsupported".into(),
            false,
            Some(reason.into()),
        ))
    };
    let mut parts = contentType.split(';');
    // `split` always yields a first piece; the fallback is unreachable.
    let media = parts.next().unwrap_or("").trim().to_ascii_lowercase();
    if !matches!(
        media.as_str(),
        "text/html" | "text/plain" | "text/markdown" | "application/json"
    ) {
        return unsupported("Unsupported page media type; no text extractor was applied");
    }
    let label = parts
        .find_map(|part| {
            part.trim()
                .split_once('=')
                .filter(|(key, _)| key.eq_ignore_ascii_case("charset"))
                .map(|(_, value)| value.trim().trim_matches(['\'', '"']))
        })
        // A media type without a charset parameter is decoded as UTF-8.
        .unwrap_or("utf-8");
    let Some(encoding) = encoding_rs::Encoding::for_label(label.as_bytes()) else {
        return unsupported("Unsupported page character encoding");
    };
    let (decoded, _, replaced) = encoding.decode(bytes);
    if replaced {
        return unsupported("Page character encoding is invalid; original bytes are preserved");
    }
    let (mut text, parser) = if media == "text/html" {
        let document = parse(&decoded, deadline)?;
        let mut text = String::new();
        // One pass in document order. A hidden element is skipped with its whole
        // subtree, so no node ever walks back up to look for a hidden ancestor.
        let mut next = Some(document.tree.root());
        let mut visited = 0_usize;
        while let Some(node) = next {
            if visited.is_multiple_of(DEADLINE_STRIDE) && Instant::now() >= deadline {
                return Err(expired());
            }
            visited += 1;
            let hidden = node
                .value()
                .as_element()
                .is_some_and(|element| HIDDEN.contains(&element.name()));
            // HTML5 parsing resolves entities and malformed nesting. Returned
            // text is inert; no resource, script or linked image is fetched.
            if let Some(value) = node.value().as_text().map(|text| text.trim())
                && !value.is_empty()
            {
                if !text.is_empty() {
                    text.push('\n');
                }
                text.push_str(value);
                if text.len() > limit {
                    break;
                }
            }
            next = match node.first_child().filter(|_| !hidden) {
                Some(child) => Some(child),
                None => {
                    let mut current = node;
                    loop {
                        if let Some(sibling) = current.next_sibling() {
                            break Some(sibling);
                        }
                        match current.parent() {
                            Some(parent) => current = parent,
                            None => break None,
                        }
                    }
                }
            };
        }
        (text, "html5-text@scraper-0.24.0/1".into())
    } else {
        (
            decoded.into_owned(),
            format!("text@encoding-rs-0.8/1:{label}"),
        )
    };
    let truncated = text.len() > limit;
    if truncated {
        let mut end = limit;
        while !text.is_char_boundary(end) {
            end -= 1;
        }
        text.truncate(end);
    }
    Ok((text, parser, truncated, None))
}

#[cfg(test)]
mod Tests {
    use super::*;
    fn far() -> Instant {
        Instant::now() + Duration::from_secs(60)
    }
    #[test]
    fn nestedHiddenSubtreesAreSkippedAndExtractionStopsAtItsDeadline() {
        let depth = 2_000;
        let mut page = String::from("<html><body>");
        for _ in 0..depth {
            page.push_str("<div>a<script>var hidden</script><svg><text>drawn</text></svg>");
        }
        page.push_str("<div>tail</div>");
        let (text, _, truncated, _) =
            extract(page.as_bytes(), "text/html", 1 << 20, far()).unwrap();
        assert_eq!(text.lines().count(), depth + 1);
        assert!(text.ends_with("a\ntail") && !text.contains("hidden") && !text.contains("drawn"));
        assert!(!truncated);
        assert_eq!(
            extract(page.as_bytes(), "text/html", 1 << 20, Instant::now())
                .unwrap_err()
                .code,
            "research.limits"
        );
    }
    #[test]
    fn piecewiseParsingBuildsTheSameTreeAsOnePass() {
        let page = "<!doctype html><title>t</title><p>星月 &amp; <b>bold<i>both</b>tail</i><table><td>cell".repeat(200);
        assert_eq!(
            parse(&page, far()).unwrap().html(),
            scraper::Html::parse_document(&page).html()
        );
    }
    #[test]
    fn deeplyNestedPageEndsWithResearchLimitsNearAShortDeadline() {
        // Tree construction walks the open-element stack for every tag: this
        // page needs hours in one pass and must instead stop at its deadline.
        let page = "<div>a".repeat(1_000_000);
        let limit = Duration::from_millis(200);
        let started = Instant::now();
        let fault = extract(page.as_bytes(), "text/html", 1 << 20, started + limit).unwrap_err();
        assert_eq!(fault.code, "research.limits");
        assert!(
            started.elapsed() < limit * 10,
            "returned after {:?}",
            started.elapsed()
        );
    }
    #[test]
    fn htmlExtractsInertTextPreservingEntitiesAndUtf8Boundaries() {
        let (text,parser,truncated,unsupported)=extract(b"<html><head><title>private</title></head><body><p>Hello &amp; world<script>steal()</script><style>secret</style><img src='http://private/'><p>Next</body>","text/html",1000,far()).unwrap();
        assert_eq!(text, "Hello & world\nNext");
        assert!(parser.contains("scraper"));
        assert!(!truncated);
        assert!(unsupported.is_none());
        let (text, _, truncated, _) =
            extract("中文abc".as_bytes(), "text/plain", 4, far()).unwrap();
        assert_eq!(text, "中");
        assert!(truncated);
        assert!(
            extract(b"%PDF", "application/pdf", 1024, far())
                .unwrap()
                .3
                .is_some()
        );
        assert!(
            extract(&[0xff], "text/plain; charset=utf-8", 1024, far())
                .unwrap()
                .3
                .is_some()
        );
        assert_eq!(
            extract(&[0xe9], "text/plain; charset=windows-1252", 1024, far())
                .unwrap()
                .0,
            "é"
        );
    }
}
