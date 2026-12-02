use std::net::IpAddr;
use url::{Host, Url};

/// Extract a canonical IP literal, including bracketed IPv6 URL hosts.
pub fn ip_literal(url: &Url) -> Option<IpAddr> {
    match url.host()? {
        Host::Ipv4(v4) => Some(v4.into()),
        Host::Ipv6(v6) => Some(v6.into()),
        Host::Domain(_) => None,
    }
}

/// A non-globally-reachable address is denied when the opt-in is on.
/// Stable-only octet/segment matching (no nightly `is_global`): loopback,
/// private, link-local, shared, documentation, benchmark, discard-only,
/// dummy, local-use translation, SRv6 SIDs, multicast, unspecified,
/// broadcast, and listed reserved ranges are denied. This is an address
/// classification, not a guarantee of public routing.
pub fn ip_is_denied_when_opted_in(ip: &IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => {
            let o = v4.octets();
            o[0] == 0
                || o[0] == 10
                || o[0] == 127
                || (o[0] == 169 && o[1] == 254)
                || (o[0] == 172 && (16..=31).contains(&o[1]))
                || (o[0] == 192 && o[1] == 168)
                || (o[0] == 192 && o[1] == 0 && o[2] == 2)
                || (o[0] == 198 && o[1] == 51 && o[2] == 100)
                || (o[0] == 203 && o[1] == 0 && o[2] == 113)
                || (o[0] == 100 && (64..=127).contains(&o[1]))
                || (o[0] == 198 && (18..=19).contains(&o[1]))
                || (o[0] == 192 && o[1] == 0 && o[2] == 0)
                || o[0] >= 224
        }
        IpAddr::V6(v6) => {
            // IPv4-embedded (`::ffff:10.0.0.1` mapped and `::10.0.0.5`
            // compat) must face the same deny set as plain IPv4: an
            // attacker literal or AAAA must not slip the V6 branch.
            // `to_ipv4` covers both forms; `::1 -> 0.0.0.1` and
            // `:: -> 0.0.0.0` stay denied via the V4 table.
            if let Some(mapped) = v6.to_ipv4() {
                return ip_is_denied_when_opted_in(&IpAddr::V4(mapped));
            }
            let s = v6.segments();
            // Transition mechanisms embed an IPv4 address outside
            // `to_ipv4` (6to4 `2002:V4::/48`, Teredo `2001::/32` with
            // bit-flipped client, well-known NAT64 `64:ff9b::/96`).
            // Unwrap-then-V4-table keeps public embeddings usable while
            // a private embedding faces the same deny set as plain IPv4.
            // Only the well-known NAT64 /96 is unwrapped; RFC 6052
            // network-specific prefixes need explicit configuration.
            if s[0] == 0x2002 {
                let embedded = std::net::Ipv4Addr::new(
                    (s[1] >> 8) as u8,
                    (s[1] & 0xff) as u8,
                    (s[2] >> 8) as u8,
                    (s[2] & 0xff) as u8,
                );
                return ip_is_denied_when_opted_in(&IpAddr::V4(embedded));
            }
            if s[0] == 0x0064 && s[1] == 0xff9b && s[2] == 0 && s[3] == 0 && s[4] == 0 && s[5] == 0
            {
                let o = v6.octets();
                let embedded = std::net::Ipv4Addr::new(o[12], o[13], o[14], o[15]);
                return ip_is_denied_when_opted_in(&IpAddr::V4(embedded));
            }
            if s[0] == 0x2001 && s[1] == 0x0000 {
                let o = v6.octets();
                let server = std::net::Ipv4Addr::new(o[4], o[5], o[6], o[7]);
                let client =
                    std::net::Ipv4Addr::new(o[12] ^ 0xff, o[13] ^ 0xff, o[14] ^ 0xff, o[15] ^ 0xff);
                return ip_is_denied_when_opted_in(&IpAddr::V4(server))
                    || ip_is_denied_when_opted_in(&IpAddr::V4(client));
            }
            v6.is_loopback()
                || v6.is_unspecified()
                || v6.is_multicast()
                || (s[0] & 0xffc0) == 0xfe80 // link-local
                || (s[0] & 0xffc0) == 0xfec0 // deprecated site-local (RFC 3879)
                || (s[0] & 0xfe00) == 0xfc00
                || (s[0] == 0x2001 && s[1] == 0x0db8)
                // The deprecated ORCHIDv1 allocation is not globally reachable.
                || (s[0] == 0x2001 && (s[1] & 0xfff0) == 0x0010)
                // IANA non-global special ranges (Globally Reachable=False):
                // local-use translation, discard-only, dummy, benchmarking,
                // documentation, and SRv6 SIDs. No blanket 2001::/23 deny:
                // global exceptions like 2001:1::1 and 2001:3::/32 stay
                // reachable below.
                || (s[0] == 0x0064 && s[1] == 0xff9b && s[2] == 0x0001)
                || (s[0] == 0x0100 && s[1] == 0 && s[2] == 0 && s[3] == 0)
                || (s[0] == 0x0100 && s[1] == 0 && s[2] == 0 && s[3] == 0x0001)
                || (s[0] == 0x2001 && s[1] == 0x0002 && s[2] == 0x0000)
                || (s[0] == 0x3fff && (s[1] & 0xf000) == 0)
                || s[0] == 0x5f00
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ip_is_denied_when_opted_in;
    use std::net::IpAddr;

    fn ip(address: &str) -> IpAddr {
        address.parse().expect("valid IP address")
    }

    #[test]
    fn deprecated_orchid_v1_is_denied_without_blocking_global_orchid_v2() {
        for address in ["2001:10::1", "2001:1f:ffff:ffff:ffff:ffff:ffff:ffff"] {
            assert!(ip_is_denied_when_opted_in(&ip(address)), "{address}");
        }
        for address in ["2001:1::1", "2001:3::1", "2001:20::1"] {
            assert!(!ip_is_denied_when_opted_in(&ip(address)), "{address}");
        }
    }
}
