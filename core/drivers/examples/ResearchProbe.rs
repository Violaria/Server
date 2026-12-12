//! Explicit, read-only deployment probe. All destinations and credential paths
//! come from a private operator file; ordinary tests never contact the network.
use ArmillaryDrivers::Research::{BuiltIn, Network::Egress, PageReader};
use ArmillaryProtocol::{ResearchScope, ResearchSearchRequest, ResolvedWebSearch};
use ArmillaryServerPorts::Research::WebDocumentReader;
use serde::Deserialize;
use serde_json::json;
use std::{collections::BTreeMap, path::PathBuf};
use tokio_util::sync::CancellationToken;
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Probe {
    Egress: BTreeMap<String, Egress>,
    Secrets: BTreeMap<String, PathBuf>,
    Search: ResolvedWebSearch,
    Query: String,
    FetchScope: ResearchScope,
    Url: String,
}
#[tokio::main]
async fn main() {
    if let Err(Error) = Run().await {
        eprintln!("research probe failed: {}", Error.Code);
        std::process::exit(1);
    }
}
async fn Run() -> ArmillaryServerPorts::Result<()> {
    let Path = std::env::args()
        .nth(1)
        .expect("private probe configuration file required");
    let Probe: Probe =
        serde_json::from_slice(&std::fs::read(Path).expect("read probe configuration"))
            .expect("valid probe configuration");
    let Search = BuiltIn(&Probe.Egress, &Probe.Secrets)?
        .into_iter()
        .find(|Provider| Provider.Id() == Probe.Search.Instance.Provider)
        .expect("unsupported probe provider");
    let Reader = PageReader::New(&Probe.Egress, Probe.Secrets)?;
    let Output = Search
        .Search(
            &Probe.Search,
            &ResearchSearchRequest {
                Binding: "web".into(),
                Query: Probe.Query,
                NativeOverrides: BTreeMap::new(),
            },
            &CancellationToken::new(),
        )
        .await?;
    println!(
        "{}",
        json!({"kind":"search","provider":Search.Id(),"resultCount":Output.Results.len(),"partialErrors":Output.PartialErrors,"nativeDigest":ArmillaryServerPorts::Digest(&Output.Native),"wireBytes":Output.WireBytes,"truncated":Output.Truncated})
    );
    let Page = Reader
        .Read(&Probe.FetchScope, &Probe.Url, &CancellationToken::new())
        .await?;
    println!(
        "{}",
        json!({"kind":"page","status":Page.Status,"hops":Page.Hops,"mediaType":Page.MediaType,"parser":Page.Parser,"textBytes":Page.Text.len(),"rawDigest":ArmillaryServerPorts::Digest(&Page.Raw),"truncated":Page.Truncated,"unsupported":Page.UnsupportedReason})
    );
    Ok(())
}
