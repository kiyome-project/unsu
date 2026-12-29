//! What the start of an agent would only find later: checks of a whole config, for `unsu validate`
//! and `unsu agent` alike. They look, but create, write and bind nothing.

use std::net::{IpAddr, SocketAddr};

use kiyome_gotypes::quote;

use crate::config::Config;
use crate::error::{ConfigError, in_line};

/// Refuses two listeners of this agent that cannot both have their port. `::` beside an IPv4 address
/// of another listener passes: whether they share it depends on the system.
pub(crate) fn check_listeners(c: &Config) -> Result<(), ConfigError> {
    let p = c.ports;
    let (lan, wan) = (
        [c.serf_lan.unwrap_or(c.bind_addr)],
        [c.serf_wan.unwrap_or(c.bind_addr)],
    );
    // `f16-validate` has DNS before HTTP; the other names are unsu text.
    let all: [(&str, i32, &[IpAddr]); 6] = [
        ("DNS", p.dns, &c.addresses.dns),
        ("HTTP", p.http, &c.addresses.http),
        ("HTTPS", p.https, &c.addresses.https),
        // Those of a server alone.
        (
            "server RPC",
            if c.server { p.server } else { 0 },
            &[c.bind_addr],
        ),
        ("Serf LAN", p.serf_lan, &lan),
        ("Serf WAN", if c.server { p.serf_wan } else { 0 }, &wan),
    ];
    let mut seen: Vec<(&str, SocketAddr)> = Vec::new();
    for (name, port, ips) in all {
        // 0 and below: off, or any free port.
        let Some(port) = u16::try_from(port).ok().filter(|p| *p > 0) else {
            continue;
        };
        for ip in ips {
            let addr = SocketAddr::new(ip.to_canonical(), port);
            if let Some((other, _)) = seen.iter().find(|(_, a)| overlap(*a, addr)) {
                // cli.md §6.10
                return Err(ConfigError::Invalid(format!(
                    "{name} address {addr} already configured for {other}"
                )));
            }
            seen.push((name, addr));
        }
    }
    Ok(())
}

fn overlap(a: SocketAddr, b: SocketAddr) -> bool {
    let any = a.ip().is_unspecified() || b.ip().is_unspecified();
    a == b || a.port() == b.port() && a.is_ipv4() == b.is_ipv4() && any
}

/// Refuses a `data_dir` that is no directory, or that can never be one. One that is not there yet is
/// made at the start; `-dev` does not use it.
pub(crate) fn check_data_dir(c: &Config) -> Result<(), ConfigError> {
    let Some(dir) = c.data_dir.as_deref().filter(|_| !c.dev) else {
        return Ok(());
    };
    let shown = dir.display().to_string();
    // `f16-validate`
    let problem = match std::fs::metadata(dir) {
        Ok(meta) if meta.is_dir() => return Ok(()),
        Ok(_) => format!("data_dir {} is not a directory", quote(&shown)),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => {
            let e = e.to_string().to_lowercase();
            let e = e.split(" (os error").next().unwrap_or_default();
            format!(
                "Error getting info on data_dir: stat {}: {e}",
                in_line(&shown)
            )
        }
    };
    Err(ConfigError::Invalid(problem))
}

/// Refuses a config that turns ACLs on or sets a policy other than `allow`: unsu has no ACLs yet, so
/// it would serve data the operator meant to protect (ruling M4c-Q75 (amended), fail closed: an
/// allow-list).
///
/// # Errors
/// [`ConfigError::Invalid`], which names the key.
pub fn check_acls(c: &Config) -> Result<(), ConfigError> {
    let set = if c.acl_enabled {
        "acl.enabled = true".to_owned()
    } else if c.acl_default_policy != "allow" {
        format!("acl.default_policy = {}", quote(&c.acl_default_policy))
    } else {
        return Ok(());
    };
    // ruling: M4c-Q75 (amended). unsu text
    Err(ConfigError::Invalid(format!(
        "{set} is set, but unsu has no ACLs yet: remove it to start"
    )))
}
