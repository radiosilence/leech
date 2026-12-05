//! TLS between two leech instances that already trust a shared channel.
//!
//! Each side makes a throwaway self-signed certificate per transfer and sends
//! its SHA-256 fingerprint over the authenticated control channel (SSH). Both
//! sides then accept exactly the other's certificate, so the connection is
//! mutually authenticated without any certificate authority.

use std::sync::Arc;

use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer, ServerName, UnixTime};
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls::{DigitallySignedStruct, DistinguishedName, SignatureScheme};
use sha2::{Digest, Sha256};

pub type Fingerprint = [u8; 32];

pub const ALPN: &[u8] = b"leech/1";
/// The name certificates are issued for. Never checked: the pin is.
pub const SERVER_NAME: &str = "leech";

pub fn fingerprint(cert: &[u8]) -> Fingerprint {
    Sha256::digest(cert).into()
}

pub struct Identity {
    cert: CertificateDer<'static>,
    key: Vec<u8>,
}

impl Identity {
    pub fn generate() -> Result<Identity, rcgen::Error> {
        let ck = rcgen::generate_simple_self_signed(vec![SERVER_NAME.to_string()])?;
        Ok(Identity {
            cert: ck.cert.der().clone(),
            key: ck.signing_key.serialize_der(),
        })
    }

    pub fn fingerprint(&self) -> Fingerprint {
        fingerprint(&self.cert)
    }

    fn key(&self) -> PrivateKeyDer<'static> {
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(self.key.clone()))
    }
}

/// Client and server configurations that present `identity` and accept only
/// a peer whose certificate has `peer` as its fingerprint.
pub struct Pinned {
    pub client: Arc<rustls::ClientConfig>,
    pub server: Arc<rustls::ServerConfig>,
}

impl Pinned {
    pub fn new(identity: &Identity, peer: Fingerprint) -> Result<Pinned, rustls::Error> {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let verifier = Arc::new(PinVerifier {
            pin: peer,
            provider: provider.clone(),
        });

        let mut client = rustls::ClientConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .dangerous()
            .with_custom_certificate_verifier(verifier.clone())
            .with_client_auth_cert(vec![identity.cert.clone()], identity.key())?;
        client.alpn_protocols = vec![ALPN.to_vec()];

        let mut server = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])?
            .with_client_cert_verifier(verifier)
            .with_single_cert(vec![identity.cert.clone()], identity.key())?;
        server.alpn_protocols = vec![ALPN.to_vec()];

        Ok(Pinned {
            client: Arc::new(client),
            server: Arc::new(server),
        })
    }

    pub fn server_name() -> ServerName<'static> {
        ServerName::try_from(SERVER_NAME).expect("static name is valid")
    }
}

#[derive(Debug)]
struct PinVerifier {
    pin: Fingerprint,
    provider: Arc<CryptoProvider>,
}

impl PinVerifier {
    fn check(&self, cert: &CertificateDer<'_>) -> Result<(), rustls::Error> {
        if fingerprint(cert) == self.pin {
            Ok(())
        } else {
            Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::ApplicationVerificationFailure,
            ))
        }
    }
}

impl ServerCertVerifier for PinVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        self.check(end_entity).map(|_| ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, dss, &self.provider.signature_verification_algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, dss, &self.provider.signature_verification_algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider.signature_verification_algorithms.supported_schemes()
    }
}

impl ClientCertVerifier for PinVerifier {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        self.check(end_entity).map(|_| ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(message, cert, dss, &self.provider.signature_verification_algorithms)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, dss, &self.provider.signature_verification_algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider.signature_verification_algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    async fn handshake(server_pin: Fingerprint, client_pin: Fingerprint) -> std::io::Result<Vec<u8>> {
        let (a, b) = (Identity::generate().unwrap(), Identity::generate().unwrap());
        let server_pin = if server_pin == [0; 32] {
            b.fingerprint()
        } else {
            server_pin
        };
        let client_pin = if client_pin == [0; 32] {
            a.fingerprint()
        } else {
            client_pin
        };
        let srv = Pinned::new(&a, server_pin).unwrap();
        let cli = Pinned::new(&b, client_pin).unwrap();
        let (c, s) = tokio::io::duplex(1 << 16);
        let acceptor = tokio_rustls::TlsAcceptor::from(srv.server);
        let connector = tokio_rustls::TlsConnector::from(cli.client);
        let server = tokio::spawn(async move {
            let mut s = acceptor.accept(s).await?;
            s.write_all(b"pong").await?;
            s.flush().await?;
            std::io::Result::Ok(())
        });
        let mut c = connector.connect(Pinned::server_name(), c).await?;
        let mut buf = vec![0; 4];
        c.read_exact(&mut buf).await?;
        server.await.unwrap()?;
        Ok(buf)
    }

    #[tokio::test]
    async fn pinned_peers_connect() {
        assert_eq!(handshake([0; 32], [0; 32]).await.unwrap(), b"pong");
    }

    #[tokio::test]
    async fn wrong_pins_are_refused() {
        assert!(handshake([1; 32], [0; 32]).await.is_err());
        assert!(handshake([0; 32], [1; 32]).await.is_err());
    }
}
