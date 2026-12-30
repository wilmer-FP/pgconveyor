//! Connecting to PostgreSQL.
//!
//! The URL usually comes from an application that also gives it to the Go or Python client, so it means the
//! same here: `sslmode` follows libpq, where only `verify-full` checks the server's certificate.

use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use percent_encoding::percent_decode_str;
use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, aws_lc_rs, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use tokio_postgres::Client;
use tokio_postgres_rustls::MakeRustlsConnect;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);

/// Where to connect and how. Building it does not connect.
#[derive(Clone)]
pub struct Database {
    config: tokio_postgres::Config,
    tls: MakeRustlsConnect,
}

impl Database {
    pub fn new(url: &str) -> Result<Self> {
        let (url, verification) = split_verification(url)?;
        let mut config = tokio_postgres::Config::from_str(&url)?;
        config.application_name("conveyorctl");
        if config.get_connect_timeout().is_none() {
            config.connect_timeout(CONNECT_TIMEOUT);
        }
        Ok(Self {
            config,
            tls: MakeRustlsConnect::new(tls_config(verification)?),
        })
    }

    pub async fn connect(&self) -> Result<Client> {
        let (client, connection) = self
            .config
            .connect(self.tls.clone())
            .await
            .context("cannot connect to the database")?;
        // It ends when the client is dropped; if it fails before that, the client's next query reports it.
        tokio::spawn(connection);
        client.batch_execute("SET TIME ZONE 'UTC'").await?;
        Ok(client)
    }
}

/// How to check the server's certificate.
#[derive(Clone, Debug, PartialEq)]
enum Verification {
    None,
    SystemRoots,
    RootFile(PathBuf),
}

/// Takes out of the URL what `tokio_postgres` does not understand: `sslmode=verify-full`, `sslrootcert`, and the
/// driver that SQLAlchemy adds to the scheme (`postgresql+psycopg://`).
fn split_verification(url: &str) -> Result<(String, Verification)> {
    let Some((scheme, rest)) = url.split_once("://") else {
        return Ok((url.to_owned(), Verification::None)); // "host=... dbname=..."
    };
    let scheme = scheme.split('+').next().unwrap_or(scheme);
    let (address, query) = rest.split_once('?').unwrap_or((rest, ""));

    let mut verification = Verification::None;
    let mut params = Vec::new();
    for param in query.split('&').filter(|param| !param.is_empty()) {
        match param.split_once('=') {
            Some(("sslmode", "verify-full")) => {
                params.push("sslmode=require");
                if verification == Verification::None {
                    verification = Verification::SystemRoots;
                }
            }
            Some(("sslmode", "verify-ca")) => {
                bail!("sslmode=verify-ca is not supported; use verify-full, which also checks the host name")
            }
            Some(("sslrootcert", "system")) => verification = Verification::SystemRoots,
            Some(("sslrootcert", path)) => {
                let path = percent_decode_str(path)
                    .decode_utf8()
                    .context("sslrootcert is not valid UTF-8")?;
                verification = Verification::RootFile(PathBuf::from(path.as_ref()));
            }
            _ => params.push(param),
        }
    }
    let separator = if params.is_empty() { "" } else { "?" };
    Ok((
        format!("{scheme}://{address}{separator}{}", params.join("&")),
        verification,
    ))
}

fn tls_config(verification: Verification) -> Result<ClientConfig> {
    let provider = Arc::new(aws_lc_rs::default_provider());
    let verifier: Arc<dyn ServerCertVerifier> = match verification {
        Verification::None => Arc::new(AcceptAnyCertificate(provider.clone())),
        Verification::SystemRoots => {
            let mut roots = RootCertStore::empty();
            roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
            WebPkiServerVerifier::builder_with_provider(roots.into(), provider.clone())
                .build()
                .context("this system has no trusted root certificates; pass sslrootcert")?
        }
        Verification::RootFile(path) => {
            let mut roots = RootCertStore::empty();
            let unreadable = || format!("cannot read sslrootcert {}", path.display());
            for certificate in CertificateDer::pem_file_iter(&path).with_context(unreadable)? {
                roots.add(certificate.with_context(unreadable)?)?;
            }
            WebPkiServerVerifier::builder_with_provider(roots.into(), provider.clone())
                .build()
                .with_context(unreadable)?
        }
    };
    Ok(ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .dangerous()
        .with_custom_certificate_verifier(verifier)
        .with_no_client_auth())
}

/// Encrypts without checking who the server is, as `sslmode=prefer` and `require` do in every client based on
/// libpq. `verify-full` never uses it.
#[derive(Debug)]
struct AcceptAnyCertificate(Arc<CryptoProvider>);

impl ServerCertVerifier for AcceptAnyCertificate {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            certificate,
            signature,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        certificate: &CertificateDer<'_>,
        signature: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            certificate,
            signature,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn split(url: &str) -> (String, Verification) {
        split_verification(url).unwrap()
    }

    #[test]
    fn an_ordinary_url_is_left_alone() {
        for url in [
            "postgres://u:p@h:5432/db?sslmode=require&connect_timeout=3",
            "postgresql://h/db",
            "host=h dbname=db",
        ] {
            assert_eq!(split(url), (url.to_owned(), Verification::None));
        }
    }

    #[test]
    fn a_sqlalchemy_driver_is_dropped() {
        assert_eq!(
            split("postgresql+psycopg://u:a+b@h/db").0,
            "postgresql://u:a+b@h/db"
        );
    }

    #[test]
    fn verify_full_requires_tls_and_checks_the_certificate() {
        assert_eq!(
            split("postgres://h/db?sslmode=verify-full&connect_timeout=3"),
            (
                "postgres://h/db?sslmode=require&connect_timeout=3".to_owned(),
                Verification::SystemRoots
            )
        );
        let root = Verification::RootFile(PathBuf::from("/etc/my ca.pem"));
        for url in [
            "postgres://h/db?sslmode=verify-full&sslrootcert=/etc/my%20ca.pem",
            "postgres://h/db?sslrootcert=/etc/my%20ca.pem&sslmode=verify-full",
        ] {
            assert_eq!(
                split(url),
                ("postgres://h/db?sslmode=require".to_owned(), root.clone())
            );
        }
    }

    #[test]
    fn verify_ca_is_rejected_instead_of_checking_less() {
        assert!(split_verification("postgres://h/db?sslmode=verify-ca").is_err());
    }

    #[test]
    fn errors_do_not_show_the_password() {
        let error = Database::new("postgres://user:hunter2@host:badport/db")
            .err()
            .unwrap();
        assert!(!format!("{error:#}").contains("hunter2"), "{error:#}");
    }
}
