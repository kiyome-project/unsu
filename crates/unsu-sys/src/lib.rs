//! OS glue; see `docs/spec/03-architecture.md` section 2.

use std::collections::BTreeSet;
use std::io;
use std::net::Ipv4Addr;

use nix::ifaddrs::getifaddrs;
use nix::net::if_::InterfaceFlags;

/// The private IPv4 addresses of this host's interfaces that are up (`IFF_UP`, so also one
/// without a link), sorted, each once: RFC 1918 and `100.64.0.0/10` (config.md §9.10).
///
/// # Errors
/// When the system does not list its interfaces.
pub fn private_ipv4() -> io::Result<Vec<Ipv4Addr>> {
    let all = getifaddrs()?.filter_map(|i| {
        let ip = i.address?.as_sockaddr_in()?.ip();
        Some((i.flags.contains(InterfaceFlags::IFF_UP), ip))
    });
    Ok(private(all))
}

/// The private ones of `addrs`, each with whether its interface is up.
fn private(addrs: impl Iterator<Item = (bool, Ipv4Addr)>) -> Vec<Ipv4Addr> {
    let private = |ip: &Ipv4Addr| {
        // RFC 6598: 100.64.0.0/10
        ip.is_private() || matches!(ip.octets(), [100, 64..=127, ..])
    };
    let found: BTreeSet<Ipv4Addr> = addrs
        .filter_map(|(up, ip)| (up && private(&ip)).then_some(ip))
        .collect();
    found.into_iter().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: AGT-001
    #[test]
    fn private_addresses_of_interfaces_that_are_up() {
        let ip = |s: &str| s.parse::<Ipv4Addr>().unwrap();
        let found = [
            (true, "192.168.1.5"),
            (true, "10.89.250.60"),
            // On two interfaces.
            (true, "10.89.250.60"),
            (false, "10.0.0.1"),
            (true, "127.0.0.1"),
            (true, "169.254.1.1"),
            (true, "203.0.113.60"),
            // The ends of each range, and the addresses beside them.
            (true, "100.63.255.255"),
            (true, "100.64.0.0"),
            (true, "100.127.255.255"),
            (true, "100.128.0.0"),
            (true, "172.15.255.255"),
            (true, "172.16.0.0"),
            (true, "172.31.255.255"),
            (true, "172.32.0.0"),
        ];
        assert_eq!(
            private(found.into_iter().map(|(up, s)| (up, ip(s)))),
            [
                "10.89.250.60",
                "100.64.0.0",
                "100.127.255.255",
                "172.16.0.0",
                "172.31.255.255",
                "192.168.1.5",
            ]
            .map(ip)
        );
    }

    // req: AGT-001
    #[test]
    fn this_host_lists_its_interfaces() {
        // Which addresses it has differs, so only their kind and order are known.
        let got = private_ipv4().unwrap();
        assert_eq!(private(got.iter().map(|ip| (true, *ip))), got);
    }
}
