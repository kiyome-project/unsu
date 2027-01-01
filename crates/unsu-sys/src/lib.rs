//! OS glue; see `docs/spec/03-architecture.md` section 2.

mod host;

pub use host::{Cpu, Disk, Host, HostInfo, Memory, host, host_name, resident_memory};

use std::collections::BTreeSet;
use std::io::{self, IoSlice, IoSliceMut};
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::os::fd::{AsFd, AsRawFd as _};
use std::time::Duration;

use nix::cmsg_space;
use nix::ifaddrs::{InterfaceAddress, getifaddrs};
use nix::libc::{in_addr, in_pktinfo, in6_addr, in6_pktinfo};
use nix::net::if_::InterfaceFlags;
use nix::sys::resource::{Resource, getrlimit, setrlimit};
use nix::sys::socket::{
    AddressFamily, ControlMessage, ControlMessageOwned, MsgFlags, SockFlag, SockType,
    SockaddrStorage, bind, getsockname, recvmsg, sendmsg, setsockopt, socket, sockopt,
};
use nix::time::{ClockId, clock_gettime};

/// The private IPv4 addresses of this host's interfaces that are up (`IFF_UP`, so also one
/// without a link), sorted, each once: RFC 1918 and `100.64.0.0/10` (config.md §9.10).
///
/// # Errors
/// When the system does not list its interfaces.
pub fn private_ipv4() -> io::Result<Vec<Ipv4Addr>> {
    Ok(private(getifaddrs()?.filter_map(|i| ipv4(&i))))
}

/// Whether an interface of this host has `ip`. Not if the system does not list them.
#[must_use]
pub fn is_own(ip: IpAddr) -> bool {
    let is_it = |i: InterfaceAddress| {
        let Some(address) = i.address else {
            return false;
        };
        let v4 = address.as_sockaddr_in().map(|a| a.ip().into());
        let v6 = || address.as_sockaddr_in6().map(|a| a.ip().into());
        v4.or_else(v6) == Some(ip)
    };
    getifaddrs().is_ok_and(|mut all| all.any(is_it))
}

/// The time since the start of this host. Unlike `std::time::Instant` it goes on while the host sleeps
/// (`CLOCK_BOOTTIME`).
///
/// # Errors
/// When the system has no such clock.
pub fn since_boot() -> io::Result<Duration> {
    Ok(clock_gettime(ClockId::CLOCK_BOOTTIME)?.into())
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

/// Asks the system for the local address of each packet, which [`receive_at`] gives. Before the first
/// is received.
///
/// # Errors
/// When the system refuses.
pub fn local_addresses(socket: &impl AsFd) -> io::Result<()> {
    let on = getsockname::<SockaddrStorage>(socket.as_fd().as_raw_fd())?;
    let asked = if on.as_sockaddr_in6().is_some() {
        // For IPv4 too, as the mapped address.
        setsockopt(socket, sockopt::Ipv6RecvPacketInfo, &true)
    } else {
        setsockopt(socket, sockopt::Ipv4PacketInfo, &true)
    };
    Ok(asked?)
}

/// Receives a packet: its length, its sender and the local address it was sent to, if that can be
/// the source of a reply. What `buf` has no room for is lost.
///
/// # Errors
/// When the system has none, or fails.
pub fn receive_at(
    socket: &impl AsFd,
    buf: &mut [u8],
) -> io::Result<(usize, SocketAddr, Option<IpAddr>)> {
    let mut control = cmsg_space!(in6_pktinfo);
    let mut parts = [IoSliceMut::new(buf)];
    let fd = socket.as_fd().as_raw_fd();
    let got = recvmsg::<SockaddrStorage>(fd, &mut parts, Some(&mut control), MsgFlags::empty())?;
    let sender = got.address.as_ref().and_then(|a| {
        let v6 = || a.as_sockaddr_in6().map(|a| SocketAddr::from(*a));
        a.as_sockaddr_in().map(|a| SocketAddr::from(*a)).or_else(v6)
    });
    let sender = sender.ok_or(io::ErrorKind::InvalidData)?;
    let local = got
        .cmsgs()
        .ok()
        .and_then(|mut all| all.find_map(|m| local(&m)));
    Ok((got.bytes, sender, local))
}

/// Sends a packet from the local address `from`, or from the one that the system picks.
///
/// # Errors
/// When the system cannot take it at once, or fails, as when no interface has `from`.
pub fn send_from(
    socket: &impl AsFd,
    bytes: &[u8],
    to: SocketAddr,
    from: Option<IpAddr>,
) -> io::Result<usize> {
    let (v4, v6);
    let control = match from {
        Some(IpAddr::V4(ip)) => {
            v4 = info_v4(ip);
            Some(ControlMessage::Ipv4PacketInfo(&v4))
        }
        Some(IpAddr::V6(ip)) => {
            v6 = info_v6(ip);
            Some(ControlMessage::Ipv6PacketInfo(&v6))
        }
        None => None,
    };
    let to = SockaddrStorage::from(to);
    let (fd, parts) = (socket.as_fd().as_raw_fd(), [IoSlice::new(bytes)]);
    let flags = MsgFlags::empty();
    Ok(sendmsg(fd, &parts, control.as_slice(), flags, Some(&to))?)
}

/// `ip` as the source of a packet. The interface, 0, is that of the route, or of the scope of the
/// receiver.
fn info_v4(ip: Ipv4Addr) -> in_pktinfo {
    in_pktinfo {
        ipi_ifindex: 0,
        ipi_spec_dst: in_addr {
            s_addr: ip.to_bits().to_be(),
        },
        ipi_addr: in_addr { s_addr: 0 },
    }
}

fn info_v6(ip: Ipv6Addr) -> in6_pktinfo {
    in6_pktinfo {
        ipi6_addr: in6_addr {
            s6_addr: ip.octets(),
        },
        ipi6_ifindex: 0,
    }
}

/// The local address in a control message, if a packet can come from there. The broadcast address of
/// a network passes for one on an IPv6 socket, where nothing tells: a reply from there fails.
fn local(message: &ControlMessageOwned) -> Option<IpAddr> {
    let ip: IpAddr = match message {
        // Not `ipi_addr`, which is that of the packet and can be a broadcast (ip(7)).
        ControlMessageOwned::Ipv4PacketInfo(i) => {
            Ipv4Addr::from_bits(u32::from_be(i.ipi_spec_dst.s_addr)).into()
        }
        ControlMessageOwned::Ipv6PacketInfo(i) => Ipv6Addr::from_octets(i.ipi6_addr.s6_addr).into(),
        _ => return None,
    };
    let one = ip.to_canonical();
    let is_of_many = one.is_multicast() || one == IpAddr::V4(Ipv4Addr::BROADCAST);
    (!one.is_unspecified() && !is_of_many).then_some(ip)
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
    use nix::sys::socket::getsockopt;

    use super::*;

    // req: LOCK-001
    #[test]
    fn the_time_since_the_start_goes_on() {
        let before = since_boot().unwrap();
        std::thread::sleep(Duration::from_millis(20));
        let took = since_boot().unwrap().saturating_sub(before);
        assert!(took >= Duration::from_millis(20), "{took:?}");
    }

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

    // req: DNS-006
    #[test]
    fn a_packet_tells_its_local_address() {
        // ruling: M6-Q24
        for (on, asked, seen) in [
            ("0.0.0.0:0", "127.0.0.2:0", "127.0.0.2"),
            // A broadcast: the address of this host that is nearest.
            ("0.0.0.0:0", "127.255.255.255:0", "127.0.0.1"),
            ("[::]:0", "[::1]:0", "::1"),
            ("[::]:0", "127.0.0.2:0", "::ffff:127.0.0.2"),
        ] {
            let Ok(server) = UdpSocket::bind(on) else {
                // This host may have no IPv6.
                assert!(on.starts_with('['));
                continue;
            };
            server.set_nonblocking(true).unwrap();
            let mut asked: SocketAddr = asked.parse().unwrap();
            asked.set_port(server.local_addr().unwrap().port());
            let own = if asked.is_ipv6() {
                "[::1]:0"
            } else {
                "127.0.0.1:0"
            };
            let client = UdpSocket::bind(own).unwrap();
            client.set_broadcast(true).unwrap();
            let mut buf = [0; 4];
            let mut received = || {
                client.send_to(b"packet", asked).unwrap();
                receive_at(&server, &mut buf).unwrap()
            };
            // Nobody asked for the address yet.
            assert_eq!(received().2, None);
            local_addresses(&server).unwrap();
            let (len, sender, local) = received();
            // Cut to the buffer.
            assert_eq!(len, 4);
            assert_eq!(sender.port(), client.local_addr().unwrap().port());
            assert_eq!(local, Some(seen.parse().unwrap()), "{on} {asked}");
            assert_eq!(&buf, b"pack");
            let none = receive_at(&server, &mut buf).unwrap_err();
            assert_eq!(none.kind(), io::ErrorKind::WouldBlock);

            for from in [local, None] {
                assert_eq!(send_from(&server, b"reply", sender, from).unwrap(), 5);
                let (len, from_there) = client.recv_from(&mut [0; 8]).unwrap();
                assert_eq!(len, 5);
                if let Some(from) = from {
                    assert_eq!(from_there.ip(), from.to_canonical());
                }
            }
            // An address that this host has not, as one that went away.
            let gone = if on.starts_with('[') {
                "2001:db8::1"
            } else {
                "192.0.2.1"
            };
            assert!(send_from(&server, b"reply", sender, Some(gone.parse().unwrap())).is_err());
        }
    }

    // req: DNS-006, SEC-007
    #[test]
    fn a_reply_does_not_come_from_an_address_of_many() {
        let can = |ip: &str| {
            let ip: IpAddr = ip.parse().unwrap();
            let message = match ip {
                IpAddr::V4(ip) => ControlMessageOwned::Ipv4PacketInfo(info_v4(ip)),
                IpAddr::V6(ip) => ControlMessageOwned::Ipv6PacketInfo(info_v6(ip)),
            };
            let local = local(&message);
            assert!(local.is_none_or(|l| l == ip));
            local.is_some()
        };
        for ip in ["10.9.0.1", "127.0.0.1", "::1", "fe80::1", "::ffff:10.9.0.1"] {
            assert!(can(ip), "{ip}");
        }
        for ip in [
            "0.0.0.0",
            "255.255.255.255",
            "224.0.0.251",
            "::",
            "ff02::fb",
            "::ffff:0.0.0.0",
            "::ffff:224.0.0.251",
            "::ffff:255.255.255.255",
        ] {
            assert!(!can(ip), "{ip}");
        }
    }

    // req: SEC-002
    #[test]
    fn an_address_of_this_host_is_known() {
        assert!(is_own(Ipv4Addr::LOCALHOST.into()));
        // RFC 5737 and RFC 3849: nobody has them.
        for ip in ["192.0.2.1", "2001:db8::1"] {
            assert!(!is_own(ip.parse().unwrap()), "{ip}");
        }
        for own in getifaddrs().unwrap().filter_map(|i| ipv4(&i)) {
            assert!(is_own(own.1.into()), "{own:?}");
        }
    }

    // req: DNS-006
    #[test]
    fn a_link_local_sender_keeps_its_interface() {
        let any = |i: &InterfaceAddress| {
            let ip = SocketAddr::from(*i.address.as_ref()?.as_sockaddr_in6()?);
            matches!(ip.ip(), IpAddr::V6(v6) if v6.is_unicast_link_local()).then_some(ip)
        };
        // Only a host with a network has one.
        for own in getifaddrs().unwrap().filter_map(|i| any(&i)) {
            let (Ok(server), Ok(client)) = (UdpSocket::bind("[::]:0"), UdpSocket::bind(own)) else {
                continue;
            };
            local_addresses(&server).unwrap();
            let mut to = own;
            to.set_port(server.local_addr().unwrap().port());
            client.send_to(b"packet", to).unwrap();
            let (_, sender, local) = receive_at(&server, &mut [0; 8]).unwrap();
            assert_eq!(
                (sender, local),
                (client.local_addr().unwrap(), Some(own.ip()))
            );
            send_from(&server, b"reply", sender, local).unwrap();
            assert_eq!(client.recv_from(&mut [0; 8]).unwrap(), (5, to));
        }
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
