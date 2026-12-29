//! The flags and variables of a connection (cli.md §3; rulings M7-Q8 to Q11).

use std::ffi::OsString;
use std::path::PathBuf;

use clap::ArgAction;
use clap::builder::{OsStringValueParser, StringValueParser, TypedValueParser as _};
use unsu_api::{Client, Query, Secret, Settings, os_text};

use crate::flags::go_bool;
use crate::io::{Io, Stop};

/// Gives a variable of the environment.
pub type Env<'a> = &'a dyn Fn(&str) -> Option<OsString>;

/// Not clap's own parser of paths, which refuses an empty one.
fn path() -> impl clap::builder::TypedValueParser<Value = PathBuf> {
    OsStringValueParser::new().map(PathBuf::from)
}

/// The flags of `members` and `info` (cli.md §3.1). An empty one counts as not given.
#[derive(clap::Args)]
pub struct Short {
    /// The agent to ask: `host:port`, `https://host:port` or `unix:///path`; `CONSUL_HTTP_ADDR`,
    /// else localhost:8500. A proxy that `HTTP_PROXY` names reads the token of a request without TLS
    #[arg(long, value_name = "ADDRESS")]
    pub http_addr: Option<String>,
    /// The ACL token; `CONSUL_HTTP_TOKEN`. Every user of this host can read a command line: prefer
    /// -token-file
    #[arg(long, value_name = "TOKEN", value_parser = StringValueParser::new().map(Secret::new))]
    pub token: Option<Secret>,
    /// A file with the ACL token, which counts over -token; `CONSUL_HTTP_TOKEN_FILE`
    #[arg(long, value_name = "PATH", value_parser = path())]
    pub token_file: Option<PathBuf>,
    /// The CA certificates to trust in place of those of the system, PEM; `CONSUL_CACERT`
    #[arg(long, value_name = "PATH", value_parser = path())]
    pub ca_file: Option<PathBuf>,
    /// A directory of CA certificates, if there is no -ca-file; `CONSUL_CAPATH`
    #[arg(long, value_name = "PATH", value_parser = path())]
    pub ca_path: Option<PathBuf>,
    /// The certificate to show to the agent, PEM; `CONSUL_CLIENT_CERT`
    #[arg(long, value_name = "PATH", value_parser = path())]
    pub client_cert: Option<PathBuf>,
    /// The key of -client-cert, PEM; `CONSUL_CLIENT_KEY`
    #[arg(long, value_name = "PATH", value_parser = path())]
    pub client_key: Option<PathBuf>,
    /// The name that the agent's certificate must have in place of its host;
    /// `CONSUL_TLS_SERVER_NAME`
    #[arg(long, value_name = "NAME")]
    pub tls_server_name: Option<String>,
}

/// The flags of all other commands that ask an agent.
#[derive(clap::Args)]
pub struct Connection {
    #[command(flatten)]
    short: Short,
    /// The datacenter to ask; that of the agent by default
    #[arg(long, value_name = "NAME")]
    pub datacenter: Option<String>,
    /// Let any server answer, not only the leader: faster, but it may be behind. No effect on writes
    #[arg(long, num_args = 0..=1, require_equals = true, default_missing_value = "true",
          default_value = "false", value_parser = go_bool, action = ArgAction::Set)]
    pub stale: bool,
}

impl Connection {
    /// The client for these flags.
    ///
    /// # Errors
    /// As [`Short::client`].
    pub fn client(&self, env: Env<'_>, io: &mut Io<'_>) -> Result<Client, Stop> {
        self.short.client(env, io)
    }

    /// What `-datacenter` and `-stale` say.
    #[must_use]
    pub fn query(&self) -> Query {
        Query {
            dc: self.datacenter.clone().filter(|d| !d.is_empty()),
            stale: self.stale,
            ..Query::default()
        }
    }
}

impl Short {
    /// The client for these flags and the variables of `env`.
    ///
    /// # Errors
    /// A setting that cannot be used, with the beginning of cli.md §3.3.
    pub fn client(&self, env: Env<'_>, io: &mut Io<'_>) -> Result<Client, Stop> {
        for name in ["CONSUL_NAMESPACE", "CONSUL_PARTITION"] {
            if var(env, name).is_some() {
                return Err(needs_enterprise(name));
            }
        }
        let failed = |why| Stop::Failed(format!("Error connecting to Consul agent: {why}"));
        let settings = self.settings(env, io).map_err(failed)?;
        Client::new(settings).map_err(|e| failed(e.to_string()))
    }

    /// A flag, then its variable, then the default (cli.md §3.3 and §3.4).
    fn settings(&self, env: Env<'_>, io: &mut Io<'_>) -> Result<Settings, String> {
        let text = |flag: &Option<String>, name| match flag {
            Some(value) if !value.is_empty() => Ok(Some(value.clone())),
            _ => text_var(env, name),
        };
        let path = |flag: &Option<PathBuf>, name| {
            given(flag.as_ref()).or_else(|| var(env, name).map(Into::into))
        };
        let default = Settings::default();
        Ok(Settings {
            address: text(&self.http_addr, "CONSUL_HTTP_ADDR")?.unwrap_or(default.address),
            ssl: boolean(env, io, "CONSUL_HTTP_SSL", "using HTTPS").unwrap_or(default.ssl),
            verify: boolean(
                env,
                io,
                "CONSUL_HTTP_SSL_VERIFY",
                "TLS certificate verification remains enabled",
            )
            .unwrap_or(default.verify),
            token: self.token(env)?,
            auth: text_var(env, "CONSUL_HTTP_AUTH")?.map(Secret::new),
            ca_file: path(&self.ca_file, "CONSUL_CACERT"),
            ca_path: path(&self.ca_path, "CONSUL_CAPATH"),
            client_cert: path(&self.client_cert, "CONSUL_CLIENT_CERT"),
            client_key: path(&self.client_key, "CONSUL_CLIENT_KEY"),
            server_name: text(&self.tls_server_name, "CONSUL_TLS_SERVER_NAME")?,
        })
    }

    /// ruling: M7-Q9. A file is read only when its turn comes; an empty one counts as not given.
    fn token(&self, env: Env<'_>) -> Result<Option<Secret>, String> {
        if let Some(token) = token_file("-token-file", given(self.token_file.as_ref()))? {
            return Ok(Some(token));
        }
        if let Some(token) = self.token.clone().filter(|t| !t.is_empty()) {
            return Ok(Some(token));
        }
        let name = "CONSUL_HTTP_TOKEN_FILE";
        if let Some(token) = token_file(name, var(env, name).map(Into::into))? {
            return Ok(Some(token));
        }
        Ok(text_var(env, "CONSUL_HTTP_TOKEN")?.map(Secret::new))
    }
}

/// A variable that is not empty.
fn var(env: Env<'_>, name: &str) -> Option<OsString> {
    env(name).filter(|v| !v.is_empty())
}

fn text_var(env: Env<'_>, name: &str) -> Result<Option<String>, String> {
    let text = var(env, name).map(OsString::into_string).transpose();
    // unsu text; the value may be a secret
    text.map_err(|_| format!("{name} is no UTF-8 text"))
}

fn given(path: Option<&PathBuf>) -> Option<PathBuf> {
    path.cloned().filter(|p| !p.as_os_str().is_empty())
}

/// The boolean variable `name`. One that cannot be read counts as true, the safe choice for both
/// (ruling M7-Q9), and `safe` tells what that means (cli.md §3.4).
fn boolean(env: Env<'_>, io: &mut Io<'_>, name: &str, safe: &str) -> Option<bool> {
    let value = var(env, name)?;
    let read = go_bool(&value.to_string_lossy());
    Some(read.unwrap_or_else(|why| {
        io.err(&format!("[WARN] could not parse {name}, {safe}: {why}"));
        true
    }))
}

/// The token in the file `path`, if there is one in it. `name` is the flag or variable that names it.
fn token_file(name: &str, path: Option<PathBuf>) -> Result<Option<Secret>, String> {
    let Some(path) = path else { return Ok(None) };
    // cli.md §3.3
    let text = std::fs::read_to_string(&path).map_err(|e| {
        let (path, why) = (path.display().to_string(), os_text(&e));
        if path.contains('/') {
            format!("Error loading token file {path} : open {path}: {why}")
        } else {
            // unsu text: it may be the token itself.
            format!("Error loading token file of {name}: {why}")
        }
    })?;
    Ok(Some(Secret::new(text.trim())).filter(|t| !t.is_empty()))
}

// unsu text
fn needs_enterprise(what: &str) -> Stop {
    Stop::Failed(format!("{what} needs Consul Enterprise"))
}

/// Refuses an Enterprise flag with a value (ruling M7-Q8): without a word it would show the wrong
/// data to somebody who believes in it.
///
/// # Errors
/// The refusal.
pub fn enterprise(flag: &str, value: Option<&str>) -> Result<(), Stop> {
    match value {
        None | Some("") => Ok(()),
        Some(_) => Err(needs_enterprise(&format!("-{flag}"))),
    }
}

#[cfg(test)]
mod tests {
    use clap::{Args as _, FromArgMatches as _};

    use super::*;
    use crate::flags::{go_flags, value_flags};

    /// The settings for these flags and variables, and standard error.
    fn settings(flags: &[&str], vars: &[(&str, &str)]) -> (Result<Settings, String>, String) {
        let cmd = Connection::augment_args(clap::Command::new("x").no_binary_name(true));
        let values = value_flags(&cmd);
        let values: Vec<&str> = values.iter().map(String::as_str).collect();
        let args = go_flags(flags.iter().map(OsString::from).collect(), &values);
        let given = cmd.try_get_matches_from(args).expect("flags");
        let given = Connection::from_arg_matches(&given).expect("flags");
        let env = |name: &str| {
            let found = vars.iter().find(|(n, _)| *n == name);
            found.map(|(_, v)| OsString::from(v))
        };
        let (mut stdin, mut out, mut err) = (std::io::empty(), Vec::new(), Vec::new());
        let mut io = Io::new(&mut stdin, &mut out, &mut err);
        let got = given.short.settings(&env, &mut io);
        (got, String::from_utf8(err).expect("UTF-8"))
    }

    // req: CLI-002 (cli.md §3.3, `fixtures/cli/more/f4-settings.txt`; ruling M7-Q9). Which token wins
    // is tested in `command.rs`, by what a server gets.
    #[test]
    fn precedence() {
        type Get = fn(&Settings) -> String;
        let rows: [(&str, &str, &str, Get); 6] = [
            ("-http-addr", "CONSUL_HTTP_ADDR", "localhost:8500", |s| {
                s.address.clone()
            }),
            ("-ca-file", "CONSUL_CACERT", "", |s| {
                text(s.ca_file.as_ref())
            }),
            ("-ca-path", "CONSUL_CAPATH", "", |s| {
                text(s.ca_path.as_ref())
            }),
            ("-client-cert", "CONSUL_CLIENT_CERT", "", |s| {
                text(s.client_cert.as_ref())
            }),
            ("-client-key", "CONSUL_CLIENT_KEY", "", |s| {
                text(s.client_key.as_ref())
            }),
            ("-tls-server-name", "CONSUL_TLS_SERVER_NAME", "", |s| {
                s.server_name.clone().unwrap_or_default()
            }),
        ];
        for (flag, var, default, get) in rows {
            let (given, empty) = (format!("{flag}=flag"), format!("{flag}="));
            for (flags, vars, want) in [
                (&[][..], &[][..], default),
                (&[], &[(var, "")], default),
                (&[], &[(var, "var")], "var"),
                (&[&*given], &[(var, "var")], "flag"),
                (&[&*given], &[], "flag"),
                (&[&*empty], &[(var, "var")], "var"),
                (&[&*empty], &[], default),
            ] {
                let got = settings(flags, vars).0.expect(flag);
                assert_eq!(get(&got), want, "{flags:?} {vars:?}");
            }
        }
    }

    fn text(path: Option<&PathBuf>) -> String {
        path.map(|p| p.display().to_string()).unwrap_or_default()
    }

    // req: CLI-002 (cli.md §3.4, `fixtures/cli/more/f4-tls.txt`; ruling M7-Q9 as amended)
    #[test]
    fn boolean_variables() {
        let (ssl, verify) = ("CONSUL_HTTP_SSL", "CONSUL_HTTP_SSL_VERIFY");
        for (var, value, want, warned) in [
            (ssl, "", (false, true), ""),
            (ssl, "1", (true, true), ""),
            (ssl, "true", (true, true), ""),
            (ssl, "false", (false, true), ""),
            (
                ssl,
                "yes",
                (true, true),
                "[WARN] could not parse CONSUL_HTTP_SSL, using HTTPS: \
                 strconv.ParseBool: parsing \"yes\": invalid syntax\n",
            ),
            (verify, "true", (false, true), ""),
            (verify, "false", (false, false), ""),
            (verify, "0", (false, false), ""),
            (
                verify,
                "no",
                (false, true),
                "[WARN] could not parse CONSUL_HTTP_SSL_VERIFY, \
                 TLS certificate verification remains enabled: \
                 strconv.ParseBool: parsing \"no\": invalid syntax\n",
            ),
        ] {
            let (got, err) = settings(&[], &[(var, value)]);
            let got = got.expect(value);
            assert_eq!((got.ssl, got.verify), want, "{var}={value}");
            assert_eq!(err, warned);
        }
    }

    // req: CLI-002 (cli.md §3.3)
    #[test]
    fn a_token_file_that_is_not_there() {
        let want = "Error loading token file /nofile : open /nofile: no such file or directory";
        let var = [("CONSUL_HTTP_TOKEN_FILE", "/nofile")];
        assert_eq!(
            settings(&["-token-file=/nofile"], &[]).0.err().as_deref(),
            Some(want)
        );
        assert_eq!(settings(&[], &var).0.err().as_deref(), Some(want));
        // Without a slash it may be the token itself (ruling on M3 of the review of Task 3).
        let text = |name| format!("Error loading token file of {name}: no such file or directory");
        let got = settings(&["-token-file=c2Vj"], &[]).0.err();
        assert_eq!(got, Some(text("-token-file")));
        let got = settings(&[], &[("CONSUL_HTTP_TOKEN_FILE", "c2Vj")]).0.err();
        assert_eq!(got, Some(text("CONSUL_HTTP_TOKEN_FILE")));
        // It does no harm beside `-token`.
        assert!(settings(&["-token=x"], &var).0.is_ok());
    }

    // req: CLI-002
    #[test]
    fn variables_that_are_no_text() {
        use std::os::unix::ffi::OsStringExt as _;

        let (mut stdin, mut out, mut err) = (std::io::empty(), Vec::new(), Vec::new());
        let mut io = Io::new(&mut stdin, &mut out, &mut err);
        let given = Connection::augment_args(clap::Command::new("x")).get_matches_from(["x"]);
        let given = Connection::from_arg_matches(&given).expect("no flags");
        let bytes = || OsString::from_vec(vec![b'/', 0xff]);
        let env = |name: &str| (name == "CONSUL_HTTP_TOKEN").then(bytes);
        let got = given.short.settings(&env, &mut io).err();
        // unsu text
        assert_eq!(got.as_deref(), Some("CONSUL_HTTP_TOKEN is no UTF-8 text"));
        // A path may be any bytes.
        let env = |name: &str| (name == "CONSUL_CACERT").then(bytes);
        let got = given.short.settings(&env, &mut io).expect("a path");
        assert_eq!(got.ca_file.map(PathBuf::into_os_string), Some(bytes()));
    }

    // req: CLI-002 (ruling M7-Q8 as amended)
    #[test]
    fn enterprise_flags() {
        assert_eq!(enterprise("namespace", None), Ok(()));
        assert_eq!(enterprise("namespace", Some("")), Ok(()));
        for value in ["default", "x"] {
            let want = "-namespace needs Consul Enterprise".to_owned();
            assert_eq!(
                enterprise("namespace", Some(value)),
                Err(Stop::Failed(want))
            );
        }
    }
}
