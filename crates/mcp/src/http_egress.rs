use std::future::Future;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use url::Url;

pub(crate) fn client_builder(
    timeout_seconds: u64,
    deny_private_ips: bool,
) -> reqwest::ClientBuilder {
    egress_client_builder(deny_private_ips).timeout(Duration::from_secs(timeout_seconds))
}

pub(crate) fn egress_client_builder(deny_private_ips: bool) -> reqwest::ClientBuilder {
    let builder = reqwest::Client::builder();
    if deny_private_ips {
        // A proxy could resolve the destination itself, and a reused connection
        // would skip resolution on a new hop. Neither can enforce this policy.
        builder
            .no_proxy()
            .pool_max_idle_per_host(0)
            .dns_resolver(GlobalDns(system_dns))
    } else {
        builder
    }
}

// The resolver is the connector's only source of addresses: it validates the
// complete answer before yielding any of it. No check/use DNS gap, and the
// original URL (including Host and TLS server name) is unchanged.
pub(crate) struct GlobalDns<F>(pub(crate) F);

impl<F, Fut> Resolve for GlobalDns<F>
where
    F: Fn(String) -> Fut + Send + Sync,
    Fut: Future<Output = io::Result<Vec<SocketAddr>>> + Send + 'static,
{
    fn resolve(&self, name: Name) -> Resolving {
        let lookup = (self.0)(name.as_str().to_owned());
        Box::pin(async move {
            let addrs = lookup.await?;
            if addrs.is_empty() {
                return Err(
                    io::Error::new(io::ErrorKind::NotFound, "DNS returned no addresses").into(),
                );
            }
            for addr in &addrs {
                check_ip(addr.ip())?;
            }
            Ok(Box::new(addrs.into_iter()) as Addrs)
        })
    }
}

async fn system_dns(host: String) -> io::Result<Vec<SocketAddr>> {
    // Port zero lets the connector use the original URL's port.
    Ok(tokio::net::lookup_host((host.as_str(), 0)).await?.collect())
}

// The connector itself bypasses DNS for literals, so check those before send.
pub(crate) fn check_ip_literal(url: &Url) -> io::Result<()> {
    policy::ip_literal(url).map_or(Ok(()), check_ip)
}

fn check_ip(ip: IpAddr) -> io::Result<()> {
    if policy::ip_is_denied_when_opted_in(&ip) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("IP `{ip}` is not globally reachable (MCP deny_private_ips)"),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[tokio::test]
    async fn connector_gets_the_exact_checked_dns_snapshot() {
        let calls = AtomicUsize::new(0);
        let public: [SocketAddr; 2] = [
            "8.8.8.8:0".parse().unwrap(),
            "[2606:4700::1]:0".parse().unwrap(),
        ];
        let resolver = GlobalDns(|name: String| {
            assert_eq!(name, "mcp.test");
            let answer = match calls.fetch_add(1, Ordering::Relaxed) {
                0 => Ok(public.to_vec()),
                // The same name now has a mixed A/AAAA response. No addresses may escape.
                1 => Ok(vec![public[0], "[fe80::1]:0".parse().unwrap()]),
                2 => Ok(vec!["[2001:10::1]:0".parse().unwrap()]),
                3 => Err(io::Error::new(io::ErrorKind::TimedOut, "DNS failed")),
                _ => Ok(vec![]),
            };
            std::future::ready(answer)
        });
        let resolve = || resolver.resolve("mcp.test".parse().unwrap());
        assert_eq!(resolve().await.unwrap().collect::<Vec<_>>(), public);
        assert_eq!(calls.load(Ordering::Relaxed), 1);
        for kind in [
            io::ErrorKind::PermissionDenied,
            io::ErrorKind::PermissionDenied,
            io::ErrorKind::TimedOut,
            io::ErrorKind::NotFound,
        ] {
            let Err(error) = resolve().await else {
                panic!("unsafe DNS response was accepted")
            };
            assert_eq!(error.downcast::<io::Error>().unwrap().kind(), kind);
        }
    }
}
