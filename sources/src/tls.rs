//! Encryption rules for everything that connects off this machine: on this machine (loopback),
//! plain `ws://` and `http://` are fine; anywhere else only with `insecure_plain`, which warns.

use crate::error::Error;
use rustls::ClientConfig;
use rustls_platform_verifier::BuilderVerifierExt;
use std::{
    net::IpAddr,
    sync::{Arc, OnceLock},
};

const LOG: &str = "datahose.hyperliquid.tls";

/// This machine: `localhost` or a loopback address (127.0.0.0/8, ::1).
pub(crate) fn is_loopback(host: &str) -> bool {
    host == "localhost"
        || host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

/// Refuse a `ws://` or `http://` address that isn't on this machine.
pub(crate) fn check_url(url: &str, insecure_plain: bool) -> Result<(), Error> {
    // the address isn't repeated: it may hold a password
    let parsed =
        url::Url::parse(url).map_err(|e| Error::ValueError(format!("not an address ({e})")))?;
    if parsed.port() == Some(0) {
        // Python's websockets would take it for 443: refused in both
        return Err(Error::ValueError("port 0 in the address".into()));
    }
    let scheme = parsed.scheme();
    let host = parsed.host_str().unwrap_or("");
    if !matches!(scheme, "ws" | "http") || is_loopback(host) {
        return Ok(());
    }
    if !insecure_plain {
        let secure = if scheme == "ws" { "wss" } else { "https" };
        return Err(Error::ValueError(format!(
            "{scheme}://{host} is not encrypted and not on this machine: use {secure}://, or add \
             --insecure-plain (insecure_plain: true) to send everything unencrypted anyway"
        )));
    }
    log::warn!(target: LOG, "INSECURE: talking to {scheme}://{host} without encryption (--insecure-plain)");
    Ok(())
}

/// The TLS settings of every connection: the system's trust store.
/// Our TLS settings for connecting: the platform's trust store.
#[doc(hidden)]
pub fn client_config() -> Result<Arc<ClientConfig>, Error> {
    static CONFIG: OnceLock<Result<Arc<ClientConfig>, String>> = OnceLock::new();
    CONFIG
        .get_or_init(|| {
            let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            let config = ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .map_err(|e| e.to_string())?
                .with_platform_verifier()
                .map_err(|e| e.to_string())?
                .with_no_client_auth();
            Ok(Arc::new(config))
        })
        .clone()
        .map_err(|e| Error::ValueError(format!("can't set up TLS: {e}")))
}
