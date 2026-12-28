//! OS glue; see `docs/spec/03-architecture.md` section 2.

mod host;

pub use host::{Cpu, Disk, Host, HostInfo, Memory, host};

use std::collections::BTreeSet;
use std::io;
use std::net::{Ipv4Addr, SocketAddr, UdpSocket};
use std::os::fd::{AsFd, AsRawFd as _};

use nix::ifaddrs::{InterfaceAddress, getifaddrs};
use nix::net::if_::InterfaceFlags;
use nix::sys::resource::{Resource, getrlimit, setrlimit};
use nix::sys::socket::{
    AddressFamily, SockFlag, SockType, SockaddrStorage, bind, setsockopt, socket, sockopt,
};

/// The private IPv4 addresses of this host's interfaces that are up (`IFF_UP`, so also one
/// without a link), sorted, each once: RFC 1918 and `100.64.0.0/10` (config.md §9.10).
///
/// # Errors
/// When the system does not list its interfaces.
pub fn private_ipv4() -> io::Result<Vec<Ipv4Addr>> {
    Ok(private(getifaddrs()?.filter_map(|i| ipv4(&i))))
}

/// Asks for a kernel receive buffer of `bytes` for `socket`. The system gives less, without an
/// error, when its own limit is lower.
///
/// # Errors
/// When the system refuses.
pub fn receive_buffer(socket: &impl AsFd, bytes: usize) -> io::Result<()> {
    Ok(setsockopt(socket, sockopt::RcvBuf, &bytes)?)
}

/// Keeps the IPv6 `socket` from taking IPv4 connections too. Before it is bound.
///
/// # Errors
/// When the system refuses.
pub fn v6_only(socket: &impl AsFd) -> io::Result<()> {
    Ok(setsockopt(socket, sockopt::Ipv6V6Only, &true)?)
}

/// A UDP socket on the IPv6 `addr` that takes no IPv4 packets, for an async runtime: it does not
/// block. `std` binds before the option can be set.
///
/// # Errors
/// When the system refuses.
pub fn udp_v6_only(addr: SocketAddr) -> io::Result<UdpSocket> {
    let flags = SockFlag::SOCK_CLOEXEC | SockFlag::SOCK_NONBLOCK;
    let fd = socket(AddressFamily::Inet6, SockType::Datagram, flags, None)?;
    v6_only(&fd)?;
    bind(fd.as_raw_fd(), &SockaddrStorage::from(addr))?;
    Ok(fd.into())
}

/// Raises this process's limit of open files, sockets included, to the most it may have.
///
/// # Errors
/// When the system refuses.
pub fn raise_open_files() -> io::Result<()> {
    let (_, hard) = getrlimit(Resource::RLIMIT_NOFILE)?;
    Ok(setrlimit(Resource::RLIMIT_NOFILE, hard, hard)?)
}

/// The number of files, sockets included, this process may have open: its soft limit.
///
/// # Errors
/// When the system refuses.
pub fn open_files() -> io::Result<u64> {
    Ok(getrlimit(Resource::RLIMIT_NOFILE)?.0)
}

/// The IPv4 address `i` stands for, if any, and whether its interface is up.
fn ipv4(i: &InterfaceAddress) -> Option<(bool, Ipv4Addr)> {
    let ip = i.address.as_ref()?.as_sockaddr_in()?.ip();
    Some((i.flags.contains(InterfaceFlags::IFF_UP), ip))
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
    use std::net::{IpAddr, Ipv6Addr};

    use nix::sys::socket::getsockopt;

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
    fn the_receive_buffer_is_as_asked_for() {
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        for bytes in [8 << 10, 16 << 10] {
            receive_buffer(&socket, bytes).unwrap();
            // Linux doubles it for its own bookkeeping.
            assert_eq!(getsockopt(&socket, sockopt::RcvBuf).unwrap(), 2 * bytes);
        }
    }

    // req: AGT-001
    #[test]
    fn an_ipv6_socket_can_leave_ipv4_alone() {
        let (v6, tcp) = (AddressFamily::Inet6, SockType::Stream);
        let socket = super::socket(v6, tcp, SockFlag::empty(), None).unwrap();
        // Else a host whose own default it is would show nothing.
        setsockopt(&socket, sockopt::Ipv6V6Only, &false).unwrap();
        v6_only(&socket).unwrap();
        assert!(getsockopt(&socket, sockopt::Ipv6V6Only).unwrap());
    }

    // req: DNS-006
    #[test]
    fn a_udp_socket_leaves_ipv4_alone() {
        let any_port = SocketAddr::new(Ipv6Addr::LOCALHOST.into(), 0);
        let checked = udp_v6_only(any_port).map(|socket| {
            assert!(getsockopt(&socket, sockopt::Ipv6V6Only).unwrap());
            // As tokio needs it.
            let empty = socket.recv(&mut [0]).unwrap_err();
            assert_eq!(empty.kind(), io::ErrorKind::WouldBlock);
            let taken = udp_v6_only(socket.local_addr().unwrap()).unwrap_err();
            assert_eq!(taken.kind(), io::ErrorKind::AddrInUse);
        });
        // This host may have no IPv6.
        assert_eq!(checked.is_ok(), UdpSocket::bind(any_port).is_ok());
    }

    // req: ARC-6
    #[test]
    fn the_limit_of_open_files_is_raised_to_the_hard_one() {
        let nofile = Resource::RLIMIT_NOFILE;
        let (_, hard) = getrlimit(nofile).unwrap();
        for soft in [hard / 2, hard] {
            setrlimit(nofile, soft, hard).unwrap();
            assert_eq!(open_files().unwrap(), soft);
            raise_open_files().unwrap();
            assert_eq!(getrlimit(nofile).unwrap(), (hard, hard));
        }
    }

    // req: AGT-001
    #[test]
    fn this_host_lists_its_interfaces() {
        // Which addresses it has differs, but loopback is always one.
        let all: Vec<_> = getifaddrs().unwrap().filter_map(|i| ipv4(&i)).collect();
        assert!(all.contains(&(true, Ipv4Addr::LOCALHOST)), "{all:?}");
        assert_eq!(private_ipv4().unwrap(), private(all.into_iter()));
    }

    // req: AGT-001
    #[test]
    fn an_entry_gives_its_ipv4_address_and_whether_it_is_up() {
        let entry = |flags, address: Option<SockaddrStorage>| InterfaceAddress {
            interface_name: "eth0".into(),
            flags,
            address,
            netmask: None,
            broadcast: None,
            destination: None,
        };
        let address = |ip: IpAddr| Some(SockaddrStorage::from(SocketAddr::new(ip, 0)));
        let ip = Ipv4Addr::new(10, 0, 0, 1);
        let (v4, v6) = (address(ip.into()), address(Ipv6Addr::LOCALHOST.into()));
        // Up without a link is up.
        let (up, down) = (InterfaceFlags::IFF_UP, InterfaceFlags::IFF_RUNNING);
        assert_eq!(ipv4(&entry(up, v4)), Some((true, ip)));
        assert_eq!(ipv4(&entry(down, v4)), Some((false, ip)));
        assert_eq!(ipv4(&entry(up, v6)), None);
        assert_eq!(ipv4(&entry(up, None)), None);
    }
}
