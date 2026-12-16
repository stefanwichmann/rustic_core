//! Takes one certificate a user has accepted for a server, such as a NAS's
//! self-signed one.
//!
//! A platform's verifier judges also a certificate given as a trust anchor
//! by the rules for certificates others issue: Apple's refuses one that is
//! valid for more than 825 days or names no extended key usage for servers,
//! and every one refuses an expired certificate. Those rules add nothing to a
//! certificate the user vouches for, so the verifier here takes exactly that
//! one by its bytes and checks only that it names the host. The server still
//! proves in the handshake that it holds the certificate's key.

use std::sync::Arc;

use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, Error, SignatureScheme,
    client::{
        danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
        verify_server_name,
    },
    crypto::CryptoProvider,
    pki_types::{CertificateDer, ServerName, UnixTime, pem::PemObject},
    server::ParsedCertificate,
};
use rustls_platform_verifier::Verifier;

/// Takes `accepted` from a server it names, and leaves every other
/// certificate to the platform, with `accepted` as a trust anchor.
#[derive(Debug)]
struct AcceptedCertVerifier {
    accepted: CertificateDer<'static>,
    platform: Verifier,
}

impl ServerCertVerifier for AcceptedCertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, Error> {
        if *end_entity == self.accepted {
            verify_server_name(&ParsedCertificate::try_from(end_entity)?, server_name)?;
            return Ok(ServerCertVerified::assertion());
        }
        self.platform
            .verify_server_cert(end_entity, intermediates, server_name, ocsp_response, now)
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.platform.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, Error> {
        self.platform.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.platform.supported_verify_schemes()
    }
}

/// The verifier that takes the certificate in `pem`.
fn verifier(pem: &[u8], provider: Arc<CryptoProvider>) -> Result<AcceptedCertVerifier, Error> {
    let accepted = CertificateDer::from_pem_slice(pem)
        .map_err(|_| Error::InvalidCertificate(CertificateError::BadEncoding))?;
    Ok(AcceptedCertVerifier {
        platform: Verifier::new_with_extra_roots([accepted.clone()], provider)?,
        accepted,
    })
}

/// The TLS configuration of a client that takes the certificate in `pem`,
/// otherwise as `reqwest` builds its own.
pub(crate) fn client_config(pem: &[u8]) -> Result<ClientConfig, Error> {
    let provider = CryptoProvider::get_default()
        .cloned()
        .unwrap_or_else(|| Arc::new(rustls::crypto::aws_lc_rs::default_provider()));
    let mut config = ClientConfig::builder_with_provider(provider.clone())
        .with_safe_default_protocol_versions()?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(verifier(pem, provider)?))
        .with_no_client_auth();
    config.alpn_protocols = vec![b"http/1.1".to_vec()];
    Ok(config)
}

#[cfg(test)]
mod tests {
    use std::{collections::BTreeMap, time::Duration};

    use rstest::rstest;

    use super::*;

    /// Self-signed for ten years from 2026-12-16, without an extended key
    /// usage, naming `127.0.0.1` and `nas.example`.
    const TRUSTED: &[u8] = include_bytes!("../tests/fixtures/tls/trusted.pem");
    /// The same subject, issuer and names over another key.
    const LOOKALIKE: &[u8] = include_bytes!("../tests/fixtures/tls/lookalike.pem");

    /// 2027-01-15, while both are valid, and 2040-01-01, once both expired.
    const VALID: u64 = 1_800_000_000;
    const EXPIRED: u64 = 2_208_988_800;

    fn judged(presented: &[u8], host: &'static str, at: u64) -> Result<(), Error> {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        verifier(TRUSTED, provider)?
            .verify_server_cert(
                &CertificateDer::from_pem_slice(presented).unwrap(),
                &[],
                &ServerName::try_from(host).unwrap(),
                &[],
                UnixTime::since_unix_epoch(Duration::from_secs(at)),
            )
            .map(|_| ())
    }

    #[rstest]
    fn the_accepted_certificate_is_taken_whatever_its_dates(
        #[values("127.0.0.1", "nas.example")] host: &'static str,
        #[values(VALID, EXPIRED)] at: u64,
    ) {
        judged(TRUSTED, host, at).unwrap();
    }

    #[rstest]
    fn the_accepted_certificate_must_name_the_host(
        #[values("127.0.0.2", "other.example")] host: &'static str,
    ) {
        let error = judged(TRUSTED, host, VALID).unwrap_err();
        assert!(
            matches!(
                error,
                Error::InvalidCertificate(CertificateError::NotValidForNameContext { .. })
            ),
            "{error:?}"
        );
    }

    #[test]
    fn another_certificate_is_left_to_the_platform() {
        let error = judged(LOOKALIKE, "127.0.0.1", VALID).unwrap_err();
        assert!(matches!(error, Error::InvalidCertificate(_)), "{error:?}");
    }

    #[rstest]
    fn a_server_cert_excludes_the_other_tls_options(
        #[values("http-cacert", "http-tls-client-cert", "http-insecure-tls")] other: &str,
    ) {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/tests/fixtures/tls/trusted.pem"
        );
        let mut options = BTreeMap::from([("http-server-cert".to_string(), path.to_string())]);
        _ = crate::reqwest::reqwest_client(&options).unwrap();
        _ = options.insert(other.to_string(), "true".to_string());
        assert!(crate::reqwest::reqwest_client(&options).is_err());
    }
}
