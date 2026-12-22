//! Agent configuration; see `docs/spec/03-architecture.md` section 2.
//!
//! [`load`] reads HCL and JSON files, directories and `-hcl` fragments,
//! merges them with the agent flags (config.md §9.4), checks every key
//! against the known-key table (ruling M4c-Q23), validates the result and
//! returns the typed [`Config`].

mod config;
mod error;
mod flags;
mod keys;
mod merge;
mod secret;
mod tree;

use std::path::{Path, PathBuf};

use zeroize::Zeroizing;

use crate::keys::Report;
use crate::merge::{Lists, merge};
use crate::tree::Map;

pub use config::{Autopilot, Config, Limits, Performance, Ports, Tls, TlsKeys};
pub use error::ConfigError;
pub use flags::Flags;
pub use secret::Secret;

/// One config source, in command-line order (config.md §3).
#[derive(Debug, Clone)]
pub enum Source {
    /// `-config-file`.
    File(PathBuf),
    /// `-config-dir`.
    Dir(PathBuf),
    /// `-hcl`.
    Hcl(String),
}

/// `-config-format` (config.md §3).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// `hcl`.
    Hcl,
    /// `json`.
    Json,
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
    /// Known keys that unsu does not use, as dotted paths (ruling M4c-Q23).
    pub ignored: Vec<String>,
}

/// Loads, merges and validates `s`: files and directories in command-line
/// order, then the flags, then the `-hcl` fragments (config.md §9.4).
///
/// # Errors
/// The first problem found, as [`ConfigError`].
pub fn load(s: &Sources) -> Result<Loaded, ConfigError> {
    let mut report = Report::default();
    let mut tree = if s.flags.dev {
        flags::dev_defaults()
    } else {
        Map::new()
    };
    let mut add = |mut later: Map, lists: Lists, report: &mut Report| {
        keys::check(&mut later, "", report)?;
        merge(&mut tree, later, lists);
        Ok::<_, ConfigError>(())
    };
    for source in &s.sources {
        match source {
            Source::File(path) => {
                let format = format_of(path, s.format)
                    .ok_or_else(|| ConfigError::UnknownExtension(path.clone()))?;
                add(read(path, format)?, Lists::Append, &mut report)?;
            }
            Source::Dir(dir) => {
                for path in dir_files(dir)? {
                    if let Some(format) = format_of(&path, s.format) {
                        add(read(&path, format)?, Lists::Append, &mut report)?;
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
    add(s.flags.tree(), Lists::Prepend, &mut report)?;
    for source in &s.sources {
        if let Source::Hcl(text) = source {
            add(tree::parse_hcl(text, "-hcl")?, Lists::Append, &mut report)?;
        }
    }
    let config = config::build(tree, s.flags.dev, &mut report.warnings)?;
    Ok(Loaded {
        config,
        warnings: report.warnings,
        ignored: report.ignored.into_iter().collect(),
    })
}

/// The format of `path`: `forced`, else by extension (config.md §3).
fn format_of(path: &Path, forced: Option<Format>) -> Option<Format> {
    forced.or_else(|| match path.extension()?.to_str()? {
        "hcl" => Some(Format::Hcl),
        "json" => Some(Format::Json),
        _ => None,
    })
}

fn read_error(path: &Path, e: &std::io::Error) -> ConfigError {
    ConfigError::Read {
        path: path.to_owned(),
        message: e.to_string(),
    }
}

/// The files of `dir` in name order; subdirectories are not read.
fn dir_files(dir: &Path) -> Result<Vec<PathBuf>, ConfigError> {
    let mut files = Vec::new();
    for entry in std::fs::read_dir(dir).map_err(|e| read_error(dir, &e))? {
        let entry = entry.map_err(|e| read_error(dir, &e))?;
        if entry
            .file_type()
            .map_err(|e| read_error(dir, &e))?
            .is_file()
        {
            files.push(entry.path());
        }
    }
    files.sort();
    Ok(files)
}

fn read(path: &Path, format: Format) -> Result<Map, ConfigError> {
    // The text may hold `encrypt`; it is zeroized when dropped.
    let text = Zeroizing::new(std::fs::read_to_string(path).map_err(|e| read_error(path, &e))?);
    let name = path.display().to_string();
    match format {
        Format::Hcl => tree::parse_hcl(&text, &name),
        Format::Json => tree::parse_json(&text, &name),
    }
}
