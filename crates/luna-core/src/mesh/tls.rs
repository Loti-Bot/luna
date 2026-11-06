//! Optional TLS for links that cross untrusted networks.
//!
//! Every worker both listens and dials, so each needs a certificate and key (one certificate
//! with every host in its SANs works) plus the CA that signed its peers' certificates.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio_rustls::{TlsAcceptor, TlsConnector};

use super::MeshError;

#[derive(Debug, Clone)]
pub struct TlsFiles {
    pub cert: PathBuf,
    pub key: PathBuf,
    pub ca: PathBuf,
}

#[derive(Clone)]
pub(crate) struct Tls {
    pub acceptor: TlsAcceptor,
    pub connector: TlsConnector,
}

impl std::fmt::Debug for Tls {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Tls").finish_non_exhaustive()
    }
}

fn certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, MeshError> {
    let certs = CertificateDer::pem_file_iter(path)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(|e| MeshError::Config(format!("{}: {e}", path.display())))?;
    if certs.is_empty() {
        return Err(MeshError::Config(format!("{}: no certificates", path.display())));
    }
    Ok(certs)
}

impl Tls {
    pub(crate) fn load(files: &TlsFiles) -> Result<Self, MeshError> {
        crate::install_crypto_provider();
        let chain = certs(&files.cert)?;
        let key = PrivateKeyDer::from_pem_file(&files.key)
            .map_err(|e| MeshError::Config(format!("{}: {e}", files.key.display())))?;
        let server = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .map_err(|e| MeshError::Config(format!("TLS certificate: {e}")))?;
        let mut roots = rustls::RootCertStore::empty();
        for ca in certs(&files.ca)? {
            roots.add(ca).map_err(|e| MeshError::Config(format!("{}: {e}", files.ca.display())))?;
        }
        let client = rustls::ClientConfig::builder().with_root_certificates(roots).with_no_client_auth();
        Ok(Self { acceptor: TlsAcceptor::from(Arc::new(server)), connector: TlsConnector::from(Arc::new(client)) })
    }
}

/// The name a peer's certificate must match: the host part of its advertised address.
pub(crate) fn server_name(addr: &str) -> Result<ServerName<'static>, MeshError> {
    let host = match addr.rsplit_once(':') {
        Some((h, _)) => h.trim_start_matches('[').trim_end_matches(']'),
        None => addr,
    };
    ServerName::try_from(host.to_owned())
        .map_err(|_| MeshError::Config(format!("{host:?} is not a valid TLS server name")))
}
