pub mod client;
pub mod discovery;

use {
    std::time::Duration,
    tonic::transport::{ClientTlsConfig, Endpoint},
};

const TCP_KEEPALIVE: Duration = Duration::from_secs(60);

/// Build a tonic [`Endpoint`] matching upstream Jito's `tonic_endpoint::endpoint_from_url`:
/// configures TCP keepalive and enables system/webpki TLS roots for `https://` URLs.
pub fn endpoint_from_url(url: &str) -> Result<Endpoint, tonic::transport::Error> {
    let mut endpoint = Endpoint::from_shared(url.to_owned())?.tcp_keepalive(Some(TCP_KEEPALIVE));
    if url.starts_with("https") {
        endpoint = endpoint.tls_config(ClientTlsConfig::new().with_enabled_roots())?;
    }
    Ok(endpoint)
}
