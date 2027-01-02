//! Agent configuration; see `docs/spec/03-architecture.md` section 2.
//!
//! [`load`] reads HCL and JSON files, directories and `-hcl` fragments,
//! merges them with the agent flags (config.md §9.4), checks every key
//! against the known-key table (ruling M4c-Q23), validates the result and
//! returns the typed [`Config`].

mod advertise;
mod checks;
mod config;
mod error;
mod flags;
mod hcl1;
mod keys;
mod live;
mod merge;
#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic, clippy::indexing_slicing)]
mod recorded;
mod runtime;
mod secret;
mod services;
mod tls;
mod tree;

use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

use zeroize::Zeroizing;

use crate::keys::Report;
use crate::merge::{Lists, merge};
use crate::tree::Map;

pub use advertise::resolve_advertise;
pub use checks::check_acls;
pub use config::{
    Addresses, Autopilot, CHECK_OUTPUT_CEILING, Cidr, Config, Dns, HttpConfig, LOG_FILE_MIN,
    Limits, LogFileKeys, Performance, Ports, RECURSION_TIME, RESTORE_DECODED_CEILING,
    RESTORE_MAX_BYTES_CEILING, RESTORE_MAX_ELEMENTS_CEILING, RESTORE_USER_MAX_BYTES,
    RecursorStrategy, Soa, Telemetry, Tls, TlsKeys,
};
pub use error::ConfigError;
pub use flags::Flags;
pub use live::Live;
pub use runtime::{RaftTimings, RestoreSettings, raft_timings};
pub use secret::Secret;
pub use services::{CheckDefinition, Definition, InFile, Services, WatchInFile, services};
pub use tls::{ChecksTls, RpcKeys, RpcTls, checks_tls, https_tls, no_own_certificate, rpc_tls};

/// One config source, in command-line order (config.md §3). `Debug` prints
/// only the length of an `-hcl` fragment, which may hold `encrypt` (SEC-004).
#[derive(Clone)]
pub enum Source {
    /// `-config-file`.
    File(PathBuf),
    /// `-config-dir`.
    Dir(PathBuf),
    /// `-hcl`.
    Hcl(String),
}

impl std::fmt::Debug for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Source::File(p) => f.debug_tuple("File").field(p).finish(),
            Source::Dir(p) => f.debug_tuple("Dir").field(p).finish(),
            Source::Hcl(text) => write!(f, "Hcl(<{} bytes>)", text.len()),
        }
    }
}

/// `-config-format` (config.md §3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// `hcl`.
    Hcl,
    /// `json`.
    Json,
}

impl std::str::FromStr for Format {
    type Err = &'static str;

    fn from_str(v: &str) -> Result<Self, Self::Err> {
        match v {
            "hcl" => Ok(Self::Hcl),
            "json" => Ok(Self::Json),
            _ => Err("must be 'hcl' or 'json'"),
        }
    }
}

/// Everything `load` reads.
#[derive(Debug, Clone, Default)]
pub struct Sources {
    /// Files, directories and `-hcl` fragments in command-line order.
    pub sources: Vec<Source>,
    /// `-config-format`, if given.
    pub format: Option<Format>,
    /// The other agent flags.
    pub flags: Flags,
}

/// A loaded config.
#[derive(Debug, Clone)]
pub struct Loaded {
    /// The config.
    pub config: Config,
    /// Warnings, as `consul validate` prints them.
    pub warnings: Vec<String>,
    /// Known keys that have no effect in unsu, as dotted paths (ruling M4c-Q23).
    pub ignored: Vec<String>,
    /// The services and checks in the files, in the order in which they are read.
    pub definitions: Vec<InFile>,
    /// The watches in them.
    pub watches: Vec<WatchInFile>,
    /// The secrets that every user of this host can read, never a key itself: one line for the
    /// command line, one per config file and one per TLS key file.
    pub exposed: Vec<String>,
}

/// Loads, merges and validates `s`: files and directories in command-line
/// order, then the flags, then the `-hcl` fragments (config.md §9.4).
///
/// # Errors
/// The first problem found, as [`ConfigError`].
pub fn load(s: &Sources) -> Result<Loaded, ConfigError> {
    let (tree, mut report) = merged(s)?;
    let config = config::build(tree, s.flags.dev, &mut report.warnings)?;
    config::check_response_headers(&config.http_config)?;
    config::check_recursors(&config)?;
    checks::check_listeners(&config)?;
    checks::check_acls(&config)?;
    tls::check_pairs(&config)?;
    checks::check_data_dir(&config)?;
    let (rpc, https) = (
        &config.tls.internal_rpc.key_file,
        &config.tls.https.key_file,
    );
    if let Some(key) = rpc {
        expose(key, "the TLS key of the RPC port", &mut report);
    }
    if let Some(key) = https
        && https != rpc
    {
        expose(key, "the TLS key of the HTTPS port", &mut report);
    }
    Ok(Loaded {
        config,
        warnings: report.warnings,
        ignored: report.ignored.into_iter().collect(),
        definitions: report.definitions,
        watches: report.watches,
        exposed: report.exposed,
    })
}

/// Reports `path`, which holds `what`, when its mode lets others read it.
fn expose(path: &Path, what: &str, report: &mut Report) {
    let open = |m: std::fs::Metadata| m.permissions().mode() & 0o004 != 0;
    if std::fs::metadata(path).is_ok_and(open) {
        // unsu text
        report.exposed.push(format!(
            "every user of this host can read {}, which holds {what}: give it mode 0600",
            path.display()
        ));
    }
}

/// The sources of `s`, each key-checked, as one tree.
fn merged(s: &Sources) -> Result<(Map, Report), ConfigError> {
    let mut report = Report::default();
    let mut tree = if s.flags.dev {
        flags::dev_defaults()
    } else {
        Map::new()
    };
    // Whether the source sets the gossip key, and the token of a definition.
    let mut add = |mut later: Map, name: &str, lists: Lists, report: &mut Report| {
        let found = keys::check(&mut later, "", report).and_then(|()| services::take(&mut later));
        let found = found.map_err(|e| ConfigError::Key {
            source_name: name.to_owned(),
            error: Box::new(e),
        })?;
        let watches = services::take_watches(&mut later, name);
        let token = found.iter().any(Definition::has_token)
            || watches.iter().any(|w| w.params.contains_key("token"));
        report.watches.extend(watches);
        report
            .definitions
            .extend(found.into_iter().map(|def| InFile {
                file: name.to_owned(),
                def,
            }));
        let key = later.contains_key("encrypt");
        merge(&mut tree, later, lists);
        Ok::<_, ConfigError>((key, token))
    };
    let mut file = |path: &Path, format: Format, report: &mut Report| {
        let name = path.display().to_string();
        let (key, token) = add(read(path, &name, format)?, &name, Lists::Append, report)?;
        let secrets = match (key, token) {
            (true, true) => "the gossip key (encrypt) and the token of a service, check or watch",
            (true, false) => "the gossip key (encrypt)",
            (false, true) => "the token of a service, check or watch",
            (false, false) => return Ok(()),
        };
        expose(path, secrets, report);
        Ok::<_, ConfigError>(())
    };
    for source in &s.sources {
        match source {
            Source::File(path) => {
                let format = format_of(path, s.format)
                    .ok_or_else(|| ConfigError::UnknownExtension(path.clone()))?;
                file(path, format, &mut report)?;
            }
            Source::Dir(dir) => {
                for path in dir_files(dir)? {
                    if let Some(format) = format_of(&path, s.format) {
                        file(&path, format, &mut report)?;
                    } else {
                        // config.md §3, observed
                        report.warnings.push(format!(
                            "skipping file {}, extension must be .hcl or .json, or config format must be set",
                            path.display()
                        ));
                    }
                }
            }
            Source::Hcl(_) => {}
        }
    }
    let (mut key, mut token) = add(s.flags.tree(), "flags", Lists::Prepend, &mut report)?;
    for source in &s.sources {
        if let Source::Hcl(text) = source {
            let tree = tree::parse_hcl(text, "-hcl")?;
            let found = add(tree, "-hcl", Lists::Append, &mut report)?;
            key |= found.0;
            token |= found.1;
        }
    }
    if key {
        // unsu text
        report.exposed.push(
            "every user of this host can read the command line, which holds the gossip key \
             (-encrypt or -hcl): set encrypt in a file with mode 0600"
                .to_owned(),
        );
    }
    if token {
        // unsu text
        report.exposed.push(
            "every user of this host can read the command line, which holds the token of a service \
             or check (-hcl): define it in a file with mode 0600"
                .to_owned(),
        );
    }
    Ok((tree, report))
}

/// The format of `path`: `forced`, else by extension (config.md §3).
fn format_of(path: &Path, forced: Option<Format>) -> Option<Format> {
    forced.or_else(|| match path.extension()?.to_str()? {
        "hcl" => Some(Format::Hcl),
        "json" => Some(Format::Json),
        _ => None,
    })
}

fn read_error(path: &Path, error: std::io::Error) -> ConfigError {
    ConfigError::Read {
        path: path.to_owned(),
        error,
    }
}

/// The largest config file read. It bounds the memory of a file made to be bad: the tree took up
/// to 325 bytes for a byte of text (block labels of one letter), 1.3 GiB here.
// ruling: unsu limit; Consul states none.
const MAX_FILE_BYTES: u64 = 4 << 20;

/// The files of `dir` in name order, symlinks followed; subdirectories and
/// other non-regular entries are not read.
fn dir_files(dir: &Path) -> Result<Vec<PathBuf>, ConfigError> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir).map_err(|e| read_error(dir, e))? {
        let path = entry.map_err(|e| read_error(dir, e))?.path();
        if std::fs::metadata(&path)
            .map_err(|e| read_error(&path, e))?
            .is_file()
        {
            files.push(path);
        }
    }
    files.sort();
    Ok(files)
}

/// A file failure in unsu's words (unsu text).
fn refuse(path: &Path, message: String) -> ConfigError {
    read_error(path, std::io::Error::other(message))
}

/// `path` as bytes: a regular file of at most [`MAX_FILE_BYTES`]. A FIFO or
/// device is refused before it is opened, so reading cannot block.
fn read_bytes(path: &Path) -> Result<Zeroizing<Vec<u8>>, ConfigError> {
    use std::io::Read as _;
    let meta = std::fs::metadata(path).map_err(|e| read_error(path, e))?;
    if !meta.is_file() {
        return Err(refuse(path, "not a regular file".to_owned()));
    }
    let too_big = || refuse(path, format!("larger than {MAX_FILE_BYTES} bytes"));
    if meta.len() > MAX_FILE_BYTES {
        return Err(too_big());
    }
    // The bytes may hold `encrypt` or a key; they are zeroized when dropped.
    // Sized up front so `read_to_end` does not reallocate, which would leave
    // unzeroized copies (bounded: `len` is at most `MAX_FILE_BYTES` here).
    let mut bytes = Zeroizing::new(Vec::with_capacity(
        usize::try_from(meta.len()).map_or(0, |n| n.saturating_add(1)),
    ));
    std::fs::File::open(path)
        .and_then(|f| f.take(MAX_FILE_BYTES + 1).read_to_end(&mut bytes))
        .map_err(|e| read_error(path, e))?;
    // The file may have grown since it was checked.
    if u64::try_from(bytes.len()).map_or(true, |n| n > MAX_FILE_BYTES) {
        return Err(too_big());
    }
    Ok(bytes)
}

/// `path` as text, through [`read_bytes`].
fn read_text(path: &Path) -> Result<Zeroizing<String>, ConfigError> {
    let mut bytes = read_bytes(path)?;
    match String::from_utf8(std::mem::take(&mut *bytes)) {
        Ok(text) => Ok(Zeroizing::new(text)),
        Err(e) => {
            drop(Zeroizing::new(e.into_bytes()));
            // The text of `std::io::Read::read_to_string`.
            Err(refuse(
                path,
                "stream did not contain valid UTF-8".to_owned(),
            ))
        }
    }
}

fn read(path: &Path, name: &str, format: Format) -> Result<Map, ConfigError> {
    let text = read_text(path)?;
    match format {
        Format::Hcl => tree::parse_hcl(&text, name),
        Format::Json => tree::parse_json(&text, name),
    }
}
