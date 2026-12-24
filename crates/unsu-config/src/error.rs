//! Config errors. `Display` is the innermost Consul message (ruling: M4c-Q35);
//! the `Config validation failed: ...` wrappers are the CLI's.

use std::net::IpAddr;
use std::path::PathBuf;

/// Why a config could not be loaded. No variant carries a secret value.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    /// A key that is not known, as a dotted path (config.md §2, §9.2).
    #[error("invalid config key {0}")]
    UnknownKey(String),
    /// A value of the wrong type (config.md §2).
    #[error("'{path}' expected type '{want}', got unconvertible type '{got}'")]
    WrongType {
        /// Dotted path of the key.
        path: String,
        /// The type the key takes.
        want: &'static str,
        /// The type found.
        got: &'static str,
    },
    /// A file or fragment that does not parse. Only the position is kept, as
    /// the parser's text can quote the input.
    #[error("failed to parse {source_name}: {detail}")]
    Parse {
        /// The file path or `-hcl`.
        source_name: String,
        /// Where it failed.
        detail: String,
    },
    /// A key of one file or fragment that is unknown or of the wrong type. `Display` leaves the
    /// source out (ruling M4c-Q35).
    #[error("{error}")]
    Key {
        /// The file path or `-hcl`.
        source_name: String,
        /// The [`ConfigError::UnknownKey`] or [`ConfigError::WrongType`].
        error: Box<ConfigError>,
    },
    /// A file that could not be read. unsu text: Consul's was not recorded.
    #[error("Error reading {}: {message}", path.display())]
    Read {
        /// The file or directory.
        path: PathBuf,
        /// The I/O error text.
        message: String,
    },
    /// A file whose format is unknown (config.md §3).
    #[error("file {} has unknown extension; must be .hcl or .json, or config format must be set", .0.display())]
    UnknownExtension(PathBuf),
    /// A value that fails validation; the text is Consul's where observed
    /// (config.md §9.2, §9.8).
    #[error("{0}")]
    Invalid(String),
    /// The address others would reach this node at is unspecified (rulings M4c-Q50, M4d-Q103).
    // unsu text
    #[error(
        "{key} {ip} is unspecified: set advertise_addr to the address other servers reach this one at"
    )]
    Unspecified {
        /// The key that sets the address.
        key: &'static str,
        /// The address.
        ip: IpAddr,
    },
}
