//! Config errors. `Display` is the innermost Consul message (ruling: M4c-Q35);
//! the `Config validation failed: ...` wrappers are the CLI's.

use std::net::IpAddr;
use std::path::PathBuf;

/// A key with escapes for the characters that would begin a line or a column of their own. Whoever
/// prints a text escapes all others, but cannot know that these are not its own.
pub(crate) fn in_line(key: &str) -> String {
    key.replace('\n', "\\n").replace('\t', "\\t")
}

/// Why a config could not be loaded. No variant carries a secret value.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    /// A key that is not known, as a dotted path (config.md §2, §9.2).
    #[error("invalid config key {}", in_line(.0))]
    UnknownKey(String),
    /// A value of the wrong type (config.md §2).
    #[error(
        "'{}' expected type '{want}', got unconvertible type '{got}'",
        in_line(path)
    )]
    WrongType {
        /// Dotted path of the key.
        path: String,
        /// The type the key takes.
        want: &'static str,
        /// The type found.
        got: &'static str,
    },
    /// A value where a list or a block belongs, in the texts of config.md §3.1.
    #[error("'{}' {why}", in_line(path))]
    WrongShape {
        /// Dotted path of the key.
        path: String,
        /// What it takes, and what was found.
        why: String,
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
        /// The [`ConfigError::UnknownKey`], [`ConfigError::WrongType`] or
        /// [`ConfigError::WrongShape`].
        error: Box<ConfigError>,
    },
    /// A file that could not be read. unsu text: Consul's was not recorded.
    #[error("Error reading {}: {error}", path.display())]
    Read {
        /// The file or directory.
        path: PathBuf,
        /// The error of the system, or unsu's own.
        error: std::io::Error,
    },
    /// A file whose format is unknown (config.md §3).
    #[error("file {} has unknown extension; must be .hcl or .json, or config format must be set", .0.display())]
    UnknownExtension(PathBuf),
    /// A value that fails validation; the text is Consul's where observed
    /// (config.md §9.2, §9.8).
    #[error("{0}")]
    Invalid(String),
    /// The same, for an address, a network or a port: Consul gives these as a list of errors
    /// (config.md §5.8; cli.md §6.10).
    #[error("{0}")]
    BadValue(String),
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

impl ConfigError {
    /// The text with its file, in the wrapper of config.md §9.8 for an unknown key and of §3.1 for a
    /// wrong type (ruling M4c-Q35), as `unsu agent` and `unsu validate` print it.
    #[must_use]
    pub fn refusal(&self) -> String {
        match self {
            Self::Key { source_name, error } => match **error {
                Self::WrongType { .. } | Self::WrongShape { .. } => format!(
                    "failed to parse {source_name}: decoding failed due to the following error(s):\n\n{error}"
                ),
                _ => format!("failed to parse {source_name}: 1 error occurred:\n\t* {error}\n\n"),
            },
            Self::BadValue(why) => format!("1 error occurred:\n\t* {why}\n\n"),
            _ => self.to_string(),
        }
    }
}
