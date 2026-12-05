use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};

const METADATA_HOSTS: &[&str] = &[
    "metadata.google.internal",
    "metadata.goog",
    "metadata",
    "instance-data",
];

pub fn block_private_sinks() -> bool {
    std::env::var("RUSTFLUX_BLOCK_PRIVATE_SINKS").as_deref() == Ok("1")
}

pub fn authorities(urls: &[String]) -> Vec<String> {
    urls.iter()
        .filter_map(|raw| reqwest::Url::parse(raw).ok())
        .filter_map(|url| authority(&url))
        .collect()
}

fn authority(url: &reqwest::Url) -> Option<String> {
    let host = url.host_str()?.to_ascii_lowercase();
    let port = url.port_or_known_default()?;
    Some(format!("{host}:{port}"))
}

pub fn validate_http_sink_url(
    raw: &str,
    blocked_authorities: &[String],
) -> Result<(), &'static str> {
    let url = reqwest::Url::parse(raw).map_err(|_| "invalid sink destination")?;
    if !matches!(url.scheme(), "http" | "https")
        || url.host().is_none()
        || !url.username().is_empty()
        || url.password().is_some()
        || url.fragment().is_some()
    {
        return Err("invalid sink destination");
    }
    let host = url
        .host_str()
        .ok_or("invalid sink destination")?
        .trim_end_matches('.')
        .to_ascii_lowercase();
    if METADATA_HOSTS.contains(&host.as_str()) {
        return Err("sink destination points to a blocked metadata host");
    }
    let block_private = block_private_sinks();
    if block_private && (host == "localhost" || host.ends_with(".localhost")) {
        return Err("sink destination points to a blocked private host");
    }
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = bare.parse::<IpAddr>()
        && is_blocked_ip(ip, block_private)
    {
        return Err("sink destination points to a blocked IP address");
    }
    if let Some(target) = authority(&url)
        && blocked_authorities.iter().any(|blocked| blocked == &target)
    {
        return Err("sink destination cannot target a RustFlux control endpoint");
    }
    Ok(())
}

pub fn is_blocked_ip(ip: IpAddr, block_private: bool) -> bool {
    match ip {
        IpAddr::V4(v4) => is_blocked_v4(v4, block_private),
        IpAddr::V6(v6) => is_blocked_v6(v6, block_private),
    }
}

fn is_blocked_v4(ip: Ipv4Addr, block_private: bool) -> bool {
    let octets = ip.octets();
    let cgnat = octets[0] == 100 && (octets[1] & 0b1100_0000) == 64;
    let this_network = octets[0] == 0;
    let reserved = octets[0] >= 240;
    if this_network
        || reserved
        || ip.is_link_local()
        || ip.is_unspecified()
        || ip.is_broadcast()
        || ip.is_multicast()
        || ip.is_documentation()
    {
        return true;
    }
    block_private && (ip.is_loopback() || ip.is_private() || cgnat)
}

fn is_blocked_v6(ip: Ipv6Addr, block_private: bool) -> bool {
    if let Some(v4) = ip.to_ipv4_mapped() {
        return is_blocked_v4(v4, block_private);
    }
    let segments = ip.segments();
    // NAT64 well-known prefix 64:ff9b::/96 embeds an IPv4 address in the low 32 bits.
    if segments[0] == 0x0064
        && segments[1] == 0xff9b
        && segments[2] == 0
        && segments[3] == 0
        && segments[4] == 0
        && segments[5] == 0
    {
        let v4 = Ipv4Addr::from(((segments[6] as u32) << 16) | (segments[7] as u32));
        return is_blocked_v4(v4, block_private);
    }
    let link_local = (segments[0] & 0xffc0) == 0xfe80;
    let aws_imds_v6 = ip == Ipv6Addr::new(0xfd00, 0x0ec2, 0, 0, 0, 0, 0, 0x0254);
    let unique_local = (segments[0] & 0xfe00) == 0xfc00;
    if ip.is_unspecified() || ip.is_multicast() || link_local || aws_imds_v6 {
        return true;
    }
    block_private && (ip.is_loopback() || unique_local)
}

pub struct SafeDnsResolver {
    block_private: bool,
}

impl SafeDnsResolver {
    pub fn new(block_private: bool) -> Self {
        Self { block_private }
    }
}

impl Resolve for SafeDnsResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let host = name.as_str().to_owned();
        let block_private = self.block_private;
        Box::pin(async move {
            let resolved = tokio::time::timeout(
                Duration::from_secs(3),
                tokio::net::lookup_host((host.as_str(), 0)),
            )
            .await
            .map_err(|_| {
                Box::new(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "sink destination DNS resolution timed out",
                )) as Box<dyn std::error::Error + Send + Sync>
            })??;
            let addrs: Vec<SocketAddr> = resolved
                .filter(|addr| !is_blocked_ip(addr.ip(), block_private))
                .collect();
            if addrs.is_empty() {
                return Err(Box::new(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "sink destination resolved to a blocked IP address",
                ))
                    as Box<dyn std::error::Error + Send + Sync>);
            }
            let iter: Addrs = Box::new(addrs.into_iter());
            Ok(iter)
        })
    }
}

pub fn sink_client() -> Result<reqwest::Client> {
    Ok(reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(3))
        .pool_idle_timeout(Duration::from_secs(60))
        .tcp_keepalive(Duration::from_secs(30))
        .dns_resolver(Arc::new(SafeDnsResolver::new(block_private_sinks())))
        .build()?)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn blocks_imds_and_control_plane_endpoints() {
        let blocked = authorities(&["http://control-0.internal:8080".to_owned()]);
        assert!(
            validate_http_sink_url("http://169.254.169.254/latest/meta-data", &blocked).is_err()
        );
        assert!(
            validate_http_sink_url("http://[fd00:ec2::254]/latest/meta-data", &blocked).is_err()
        );
        assert!(
            validate_http_sink_url("http://metadata.google.internal/computeMetadata", &blocked)
                .is_err()
        );
        assert!(
            validate_http_sink_url("http://control-0.internal:8080/_control", &blocked).is_err()
        );
        assert!(validate_http_sink_url("http://127.0.0.1:9999/webhook", &blocked).is_ok());
        assert!(is_blocked_ip(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)), true));
        assert!(!is_blocked_ip(
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
            false
        ));
        assert!(is_blocked_ip(IpAddr::V4(Ipv4Addr::new(0, 1, 2, 3)), false));
        assert!(is_blocked_ip(
            IpAddr::V4(Ipv4Addr::new(240, 0, 0, 1)),
            false
        ));
        assert!(is_blocked_ip(
            IpAddr::V6("64:ff9b::169.254.169.254".parse().unwrap()),
            false
        ));
        assert!(is_blocked_ip(
            IpAddr::V6("64:ff9b::10.0.0.1".parse().unwrap()),
            true
        ));
        assert!(!is_blocked_ip(
            IpAddr::V6("64:ff9b::10.0.0.1".parse().unwrap()),
            false
        ));
    }
}
