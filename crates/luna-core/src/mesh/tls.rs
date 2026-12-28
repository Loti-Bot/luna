//! Optional TLS for links that cross untrusted networks. Every worker both listens and dials, so each needs a
//! certificate, its key, and the CA that signed its peers' certificates.

use std::path::{Path, PathBuf};
use std::sync::Arc;

use rustls::crypto::CryptoProvider;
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
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("Tls").finish_non_exhaustive()
    }
}

fn file_error(path: &Path, error: impl std::fmt::Display) -> MeshError {
    MeshError::Config(format!("{}: {error}", path.display()))
}

fn read_certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>, MeshError> {
    let certificates = CertificateDer::pem_file_iter(path)
        .and_then(Iterator::collect::<Result<Vec<_>, _>>)
        .map_err(|error| file_error(path, error))?;
    if certificates.is_empty() {
        return Err(file_error(path, "no certificates"));
    }

    Ok(certificates)
}

impl Tls {
    pub(crate) fn load(files: &TlsFiles) -> Result<Self, MeshError> {
        crate::install_crypto_provider();
        let provider = CryptoProvider::get_default()
            .ok_or_else(|| MeshError::Config("no TLS provider is installed".to_owned()))?;
        let version_error = |error| MeshError::Config(format!("TLS versions: {error}"));

        let chain = read_certificates(&files.cert)?;
        let key = PrivateKeyDer::from_pem_file(&files.key).map_err(|error| file_error(&files.key, error))?;
        let server = rustls::ServerConfig::builder_with_provider(Arc::clone(provider))
            .with_safe_default_protocol_versions()
            .map_err(version_error)?
            .with_no_client_auth()
            .with_single_cert(chain, key)
            .map_err(|error| MeshError::Config(format!("TLS certificate: {error}")))?;

        let mut roots = rustls::RootCertStore::empty();
        for authority in read_certificates(&files.ca)? {
            roots.add(authority).map_err(|error| file_error(&files.ca, error))?;
        }
        let client = rustls::ClientConfig::builder_with_provider(Arc::clone(provider))
            .with_safe_default_protocol_versions()
            .map_err(version_error)?
            .with_root_certificates(roots)
            .with_no_client_auth();

        Ok(Self { acceptor: TlsAcceptor::from(Arc::new(server)), connector: TlsConnector::from(Arc::new(client)) })
    }
}

/// The name a peer's certificate must match: the host part of its advertised address.
pub(crate) fn server_name(addr: &str) -> Result<ServerName<'static>, MeshError> {
    let host = addr.rsplit_once(':').map_or(addr, |(host, _)| host.trim_start_matches('[').trim_end_matches(']'));

    ServerName::try_from(host.to_owned())
        .map_err(|_| MeshError::Config(format!("{host:?} is not a valid TLS server name")))
}
