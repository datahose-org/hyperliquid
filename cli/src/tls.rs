//! Encryption rules for everything that listens off this machine.
//!
//! On this machine (loopback), plain `ws://` and `http://` are fine. On any other address the
//! program serves `wss://` and `https://`: nobody knows what a router forwards, so a plain port
//! may be reachable from anywhere. `--insecure-plain` switches that off; the program then warns
//! at every start.

use rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use std::{net::IpAddr, sync::Arc};
use tokio_rustls::TlsAcceptor;

const LOG: &str = "datahose.hyperliquid.tls";

/// This machine: `localhost` or a loopback address (127.0.0.0/8, ::1).
pub fn is_loopback(host: &str) -> bool {
    host == "localhost"
        || host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// Refuse to serve unencrypted on an address that isn't this machine.
pub fn check_listen(host: &str, encrypted: bool, insecure_plain: bool) -> Result<(), String> {
    if encrypted || is_loopback(host) {
        return Ok(());
    }
    if !insecure_plain {
        return Err(format!(
            "can't serve unencrypted on {host}: anyone who can reach that port could read or change the data. \
             Give a certificate and key (--tls-cert and --tls-key) to serve wss://, \
             or add --insecure-plain to serve unencrypted anyway"
        ));
    }
    log::warn!(target: LOG, "INSECURE: serving on {host} without encryption (--insecure-plain); anyone who can reach it can read and change the data");
    Ok(())
}

/// What serves `wss://` and `https://` with this certificate and key (PEM files).
pub fn acceptor(cert: &str, key: &str) -> Result<TlsAcceptor, String> {
    let fail = |e: &dyn std::fmt::Display| {
        format!("can't use the certificate {cert} with the key {key}: {e}")
    };
    let certs = CertificateDer::pem_file_iter(cert)
        .and_then(|certs| certs.collect::<Result<Vec<_>, _>>())
        .map_err(|e| fail(&e))?;
    let key_der = PrivateKeyDer::from_pem_file(key).map_err(|e| fail(&e))?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| fail(&e))?
        .with_no_client_auth()
        .with_single_cert(certs, key_der)
        .map_err(|e| fail(&e))?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

/// A TLS handshake or a request head that doesn't come within this is given up: a client that
/// stalls holds nothing (the Python front door's `TIMEOUT_S`).
pub const HANDSHAKE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(15);

/// The HTTP/1 server settings of the proxy and the cache: the request head within
/// [`HANDSHAKE_TIMEOUT`] (hyper needs a timer to keep it).
pub fn http1_builder() -> hyper::server::conn::http1::Builder {
    let mut builder = hyper::server::conn::http1::Builder::new();
    builder
        .timer(hyper_util::rt::TokioTimer::new())
        .header_read_timeout(HANDSHAKE_TIMEOUT);
    builder
}

/// The server side of a TLS handshake, within [`HANDSHAKE_TIMEOUT`].
pub async fn accept(
    tls: &tokio_rustls::TlsAcceptor,
    tcp: tokio::net::TcpStream,
) -> std::io::Result<tokio_rustls::server::TlsStream<tokio::net::TcpStream>> {
    tokio::time::timeout(HANDSHAKE_TIMEOUT, tls.accept(tcp))
        .await
        .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "TLS handshake timed out"))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn loopback() {
        for host in ["localhost", "127.0.0.1", "127.1.2.3", "::1", "[::1]"] {
            assert!(is_loopback(host), "{host}");
        }
        for host in ["0.0.0.0", "192.168.1.2", "example.com", "::"] {
            assert!(!is_loopback(host), "{host}");
        }
    }

    #[test]
    fn plain_off_this_machine_is_refused() {
        assert!(check_listen("127.0.0.1", false, false).is_ok());
        assert!(check_listen("0.0.0.0", true, false).is_ok());
        assert!(check_listen("0.0.0.0", false, true).is_ok());
        let refused = check_listen("0.0.0.0", false, false).unwrap_err();
        assert!(refused.contains("--tls-cert"), "{refused}");
    }
}
