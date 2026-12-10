//! Explicit, read-only deployment probe. All destinations and credential paths
//! come from a private operator file; ordinary tests never contact the network.
use armillaryCore::research::WebDocumentReader;
use armillaryDrivers::research::{PageReader, builtIn, network::Egress};
use armillaryProtocol::{ResearchScope, ResearchSearchRequest, ResolvedWebSearch};
use serde::Deserialize;
use serde_json::json;
use std::{collections::BTreeMap, path::PathBuf};
use tokio_util::sync::CancellationToken;
#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Probe {
    egress: BTreeMap<String, Egress>,
    secrets: BTreeMap<String, PathBuf>,
    search: ResolvedWebSearch,
    query: String,
    fetchScope: ResearchScope,
    url: String,
}
#[tokio::main]
async fn main() {
    if let Err(error) = run().await {
        eprintln!("research probe failed: {}", error.code);
        std::process::exit(1);
    }
}
async fn run() -> armillaryCore::Result<()> {
    let path = std::env::args()
        .nth(1)
        .expect("private probe configuration file required");
    let probe: Probe =
        serde_json::from_slice(&std::fs::read(path).expect("read probe configuration"))
            .expect("valid probe configuration");
    let search = builtIn(&probe.egress, &probe.secrets)?
        .into_iter()
        .find(|provider| provider.id() == probe.search.instance.provider)
        .expect("unsupported probe provider");
    let reader = PageReader::new(&probe.egress, probe.secrets)?;
    let output = search
        .search(
            &probe.search,
            &ResearchSearchRequest {
                binding: "web".into(),
                query: probe.query,
                nativeOverrides: BTreeMap::new(),
            },
            &CancellationToken::new(),
        )
        .await?;
    println!(
        "{}",
        json!({"kind":"search","provider":search.id(),"resultCount":output.results.len(),"partialErrors":output.partialErrors,"nativeDigest":armillaryCore::digest(&output.native),"wireBytes":output.wireBytes,"truncated":output.truncated})
    );
    let page = reader
        .read(&probe.fetchScope, &probe.url, &CancellationToken::new())
        .await?;
    println!(
        "{}",
        json!({"kind":"page","status":page.status,"hops":page.hops,"mediaType":page.mediaType,"parser":page.parser,"textBytes":page.text.len(),"rawDigest":armillaryCore::digest(&page.raw),"truncated":page.truncated,"unsupported":page.unsupportedReason})
    );
    Ok(())
}
