//! Which address a node advertises when its bind address is unspecified (config.md §9.10).

use std::net::Ipv4Addr;

use crate::config::{Config, check_recursors};
use crate::error::ConfigError;

/// Sets `advertise_addr` of a `cfg` that binds to `0.0.0.0` and has none to the one address in
/// `private`, the host's private IPv4 addresses (`unsu_sys::private_ipv4`), each once. It does
/// nothing when `advertise_addr` is set or `bind_addr` is specified (ruling M4d-Q103).
///
/// # Errors
/// [`ConfigError::Invalid`] for several addresses, [`ConfigError::Unspecified`] for none and for
/// a `cfg` that binds to `::`. The first, too, when one of `recursors` is this agent at the address
/// found (ruling REC-Q6).
pub fn resolve_advertise(cfg: &mut Config, private: &[Ipv4Addr]) -> Result<(), ConfigError> {
    // `::ffff:0.0.0.0` is `0.0.0.0` to the system.
    let bind = cfg.bind_addr.to_canonical();
    if cfg.advertise_addr.is_some() || !bind.is_unspecified() {
        return Ok(());
    }
    match private {
        [ip] if bind.is_ipv4() => cfg.advertise_addr = Some((*ip).into()),
        [_, _, ..] if bind.is_ipv4() => {
            // config.md §9.10, d1 to d3
            return Err(ConfigError::Invalid(
                "Multiple private IPv4 addresses found. Please configure one with 'bind' and/or 'advertise'."
                    .to_owned(),
            ));
        }
        _ => {
            return Err(ConfigError::Unspecified {
                key: "bind_addr",
                ip: cfg.bind_addr,
            });
        }
    }
    check_recursors(cfg)
}
