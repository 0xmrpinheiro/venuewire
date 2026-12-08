//! TLS settings for `wss://` connections: rustls with the `aws-lc-rs` provider
//! and the Mozilla root certificates.

use crate::error::{Error, Result};
use rustls::crypto::aws_lc_rs::default_provider;
use rustls::pki_types::{CertificateDer, pem::PemObject};
use rustls::{ClientConfig, RootCertStore};
use std::path::Path;
use std::sync::Arc;

/// Make `aws-lc-rs` the process-wide rustls provider.
///
/// venuewire names its provider explicitly and does not need this. It helps
/// other rustls users in the same process that rely on the process default,
/// which panics when none is installed.
pub fn install_crypto_provider() {
    // An error only means that a provider is already installed.
    let _ = default_provider().install_default();
}

/// TLS settings that trust the Mozilla roots, plus the certificates in
/// `extra_ca` (a PEM file) when it is given, such as a corporate proxy's CA.
pub fn client_config(extra_ca: Option<&Path>) -> Result<ClientConfig> {
    Ok(ClientConfig::builder_with_provider(Arc::new(default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(|e| Error::Tls(e.to_string()))?
        .with_root_certificates(trusted_roots(extra_ca)?)
        .with_no_client_auth())
}

fn trusted_roots(extra_ca: Option<&Path>) -> Result<RootCertStore> {
    let mut roots = RootCertStore { roots: webpki_roots::TLS_SERVER_ROOTS.to_vec() };

    if let Some(path) = extra_ca {
        let error =
            |e: &dyn std::fmt::Display| Error::Tls(format!("cannot read {}: {e}", path.display()));
        let mut added = 0;
        for certificate in CertificateDer::pem_file_iter(path).map_err(|e| error(&e))? {
            roots.add(certificate.map_err(|e| error(&e))?).map_err(|e| error(&e))?;
            added += 1;
        }
        if added == 0 {
            return Err(Error::Tls(format!("no certificate found in {}", path.display())));
        }
    }

    Ok(roots)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_without_a_process_default_provider() {
        assert!(client_config(None).is_ok());
    }

    #[test]
    fn extra_certificates_are_added_to_the_built_in_ones() {
        let path = std::env::temp_dir().join(format!("venuewire-ca-{}.pem", std::process::id()));
        let extra = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        std::fs::write(&path, extra.cert.pem()).unwrap();

        let roots = trusted_roots(Some(&path)).unwrap();

        std::fs::remove_file(&path).unwrap();
        assert_eq!(roots.len(), webpki_roots::TLS_SERVER_ROOTS.len() + 1);
    }

    #[test]
    fn reports_a_missing_ca_file() {
        let error = client_config(Some(Path::new("does-not-exist.pem"))).unwrap_err();
        assert!(error.to_string().contains("does-not-exist.pem"), "{error}");
    }

    #[test]
    fn reports_a_file_without_certificates() {
        let path = std::env::temp_dir().join(format!("venuewire-empty-{}.pem", std::process::id()));
        std::fs::write(&path, "not a certificate\n").unwrap();
        let error = client_config(Some(&path)).unwrap_err();
        std::fs::remove_file(&path).unwrap();
        assert!(error.to_string().contains("no certificate"), "{error}");
    }
}
