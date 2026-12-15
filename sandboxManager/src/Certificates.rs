use super::*;
use tokio_rustls::rustls::{
    ClientConfig, RootCertStore, ServerConfig,
    client::Resumption,
    crypto::ring::default_provider,
    pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    server::WebPkiClientVerifier,
    version::TLS13,
};

pub(super) const Protocol: &[u8] = b"armillary-sandbox/1";
/// Carries one guest device channel after a single request frame.
pub(super) const RelayProtocol: &[u8] = b"armillary-sandbox-relay/1";

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Credentials {
    pub Authority: PathBuf,
    pub Certificate: PathBuf,
    pub PrivateKey: PathBuf,
    pub PeerSha256: String,
}

struct Keys {
    Roots: RootCertStore,
    Chain: Vec<CertificateDer<'static>>,
    Key: PrivateKeyDer<'static>,
}

impl Credentials {
    fn Load(&self) -> Result<Keys> {
        if self.PeerSha256.len() != 64
            || !self
                .PeerSha256
                .bytes()
                .all(|B| B.is_ascii_digit() || matches!(B, b'a'..=b'f'))
        {
            return Err(Invalid());
        }
        let Files = [&self.Authority, &self.Certificate, &self.PrivateKey];
        for File in Files {
            let Meta = File.symlink_metadata().map_err(|_| Unavailable())?;
            if !File.is_absolute() || !Meta.is_file() || Meta.len() > LimitSandboxManagerFrameBytes
            {
                return Err(Invalid());
            }
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if File == &self.PrivateKey && Meta.permissions().mode() & 0o077 != 0 {
                    return Err(Invalid());
                }
            }
        }
        let mut Roots = RootCertStore::empty();
        for Cert in CertificateDer::pem_file_iter(&self.Authority).map_err(|_| Invalid())? {
            Roots
                .add(Cert.map_err(|_| Invalid())?)
                .map_err(|_| Invalid())?;
        }
        if Roots.is_empty() {
            return Err(Invalid());
        }
        let Chain = CertificateDer::pem_file_iter(&self.Certificate)
            .map_err(|_| Invalid())?
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|_| Invalid())?;
        let Key = PrivateKeyDer::from_pem_file(&self.PrivateKey).map_err(|_| Invalid())?;
        Ok(Keys { Roots, Chain, Key })
    }

    pub(super) fn Acceptor(&self) -> Result<TlsAcceptor> {
        let Keys = self.Load()?;
        let Provider = Arc::new(default_provider());
        let Clients =
            WebPkiClientVerifier::builder_with_provider(Arc::new(Keys.Roots), Provider.clone())
                .build()
                .map_err(|_| Invalid())?;
        let mut Config = ServerConfig::builder_with_provider(Provider)
            .with_protocol_versions(&[&TLS13])
            .map_err(|_| Invalid())?
            .with_client_cert_verifier(Clients)
            .with_single_cert(Keys.Chain, Keys.Key)
            .map_err(|_| Invalid())?;
        Config.alpn_protocols = vec![Protocol.to_vec(), RelayProtocol.to_vec()];
        Config.send_tls13_tickets = 0;
        Config.max_early_data_size = 0;
        Ok(TlsAcceptor::from(Arc::new(Config)))
    }
    pub(super) fn Connector(&self, Alpn: &[u8]) -> Result<TlsConnector> {
        let Keys = self.Load()?;
        let mut Config = ClientConfig::builder_with_provider(Arc::new(default_provider()))
            .with_protocol_versions(&[&TLS13])
            .map_err(|_| Invalid())?
            .with_root_certificates(Keys.Roots)
            .with_client_auth_cert(Keys.Chain, Keys.Key)
            .map_err(|_| Invalid())?;
        Config.alpn_protocols = vec![Alpn.to_vec()];
        Config.resumption = Resumption::disabled();
        Config.enable_early_data = false;
        Ok(TlsConnector::from(Arc::new(Config)))
    }
}

pub(super) fn Verify(
    State: &tokio_rustls::rustls::CommonState,
    Pin: &str,
    Alpn: &[u8],
) -> Result<()> {
    let Leaf = State
        .peer_certificates()
        .and_then(|Chain| Chain.first())
        .ok_or_else(Unavailable)?;
    if State.alpn_protocol() != Some(Alpn) || Digest(Leaf.as_ref()) != Pin {
        return Err(Unavailable());
    }
    Ok(())
}
