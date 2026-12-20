use crate::identity::{fingerprint_cert, DeviceIdentity};
use anyhow::{Context, Result};
use mesh_proto::ALPN;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{verify_tls12_signature, verify_tls13_signature, WebPkiSupportedAlgorithms};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::{DigitallySignedStruct, DistinguishedName, Error as TlsError, SignatureScheme};
use std::sync::Arc;
use std::time::Duration;

#[allow(deprecated)]
fn crypto_provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// Self-signed peer certificate verifier for decentralized LAN mTLS.
/// Cryptographic TLS 1.3 handshake signatures are strictly verified; CA chains are skipped
/// because peer identity is pinned by BLAKE3 certificate fingerprint in TrustStore.
#[derive(Debug)]
struct FingerprintPeerVerifier {
    supported: WebPkiSupportedAlgorithms,
}

impl FingerprintPeerVerifier {
    fn new(provider: &rustls::crypto::CryptoProvider) -> Self {
        Self {
            supported: provider.signature_verification_algorithms,
        }
    }
}

impl ServerCertVerifier for FingerprintPeerVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, TlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, TlsError> {
        verify_tls12_signature(message, cert, dss, &self.supported)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, TlsError> {
        verify_tls13_signature(message, cert, dss, &self.supported)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.supported.supported_schemes()
    }
}

impl ClientCertVerifier for FingerprintPeerVerifier {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> std::result::Result<ClientCertVerified, TlsError> {
        Ok(ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, TlsError> {
        verify_tls12_signature(message, cert, dss, &self.supported)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> std::result::Result<HandshakeSignatureValid, TlsError> {
        verify_tls13_signature(message, cert, dss, &self.supported)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.supported.supported_schemes()
    }

    fn offer_client_auth(&self) -> bool {
        true
    }

    fn client_auth_mandatory(&self) -> bool {
        true
    }
}

pub fn build_transport_config() -> Arc<quinn::TransportConfig> {
    let mut cfg = quinn::TransportConfig::default();
    cfg.keep_alive_interval(Some(Duration::from_secs(5)));
    cfg.max_idle_timeout(Some(Duration::from_secs(60).try_into().unwrap()));
    // High-throughput LAN tuning (64 MiB stream window, 256 MiB connection window)
    cfg.stream_receive_window((64u32 * 1024 * 1024).into());
    cfg.receive_window((256u32 * 1024 * 1024).into());
    cfg.send_window(64 * 1024 * 1024);
    Arc::new(cfg)
}

pub fn build_server_config(identity: &DeviceIdentity) -> Result<quinn::ServerConfig> {
    let provider = crypto_provider();
    let verifier = Arc::new(FingerprintPeerVerifier::new(&provider));
    let mut tls = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("failed to select TLS protocol versions")?
        .with_client_cert_verifier(verifier)
        .with_single_cert(vec![identity.rustls_cert()], identity.rustls_key())
        .context("failed to build rustls ServerConfig")?;
    tls.alpn_protocols = vec![ALPN.to_vec()];

    let quic_tls = quinn::crypto::rustls::QuicServerConfig::try_from(tls)
        .context("failed to convert rustls ServerConfig to QUIC config")?;
    let mut server_cfg = quinn::ServerConfig::with_crypto(Arc::new(quic_tls));
    server_cfg.transport_config(build_transport_config());
    Ok(server_cfg)
}

pub fn build_client_config(identity: &DeviceIdentity) -> Result<quinn::ClientConfig> {
    let provider = crypto_provider();
    let verifier = Arc::new(FingerprintPeerVerifier::new(&provider));
    let mut tls = rustls::ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .context("failed to select TLS protocol versions")?
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_client_auth_cert(vec![identity.rustls_cert()], identity.rustls_key())
        .context("failed to build rustls ClientConfig")?;
    tls.alpn_protocols = vec![ALPN.to_vec()];

    let quic_tls = quinn::crypto::rustls::QuicClientConfig::try_from(tls)
        .context("failed to convert rustls ClientConfig to QUIC config")?;
    let mut client_cfg = quinn::ClientConfig::new(Arc::new(quic_tls));
    client_cfg.transport_config(build_transport_config());
    Ok(client_cfg)
}

/// Extracts the verified BLAKE3 device ID from an active QUIC connection's peer TLS certificate.
pub fn peer_device_id(conn: &quinn::Connection) -> Option<String> {
    let any = conn.peer_identity()?;
    let certs = any.downcast_ref::<Vec<CertificateDer<'static>>>()?;
    let leaf = certs.first()?;
    Some(fingerprint_cert(leaf.as_ref()))
}
