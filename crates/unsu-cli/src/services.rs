//! `unsu services` (cli.md §6.3; rulings M7-Q8, Q12 and Q19).

use std::ffi::OsString;
use std::path::PathBuf;

use serde_json::{Map, Value, json};
use unsu_api::{Error, check_service_id};
use unsu_structs::go::quote;

use crate::command::Run;
use crate::flags::go_int;
use crate::global::{Connection, Env, enterprise};
use crate::io::{Exit, Io, Stop};
use crate::validate::why;

#[derive(clap::Args)]
#[command(
    after_help = "Without a file the flags describe one service, which needs a -name. A file is one of an \
                  agent's config, in HCL or JSON by its extension, with `service` or `services` in it. All \
                  files are read before the first service is registered. A token in a file is not used."
)]
pub(crate) struct Register {
    #[command(flatten)]
    connection: Connection,
    /// The address of the service; that of the node by default
    #[arg(long, value_name = "ADDRESS")]
    address: Option<String>,
    /// The ID, by which it is deregistered; the name by default
    #[arg(long, value_name = "ID")]
    id: Option<String>,
    /// The kind, for a gateway or a proxy
    #[arg(long, value_name = "KIND")]
    kind: Option<String>,
    /// A pair of the service's metadata; repeatable
    #[arg(long, value_name = "KEY=VALUE", value_parser = pair)]
    meta: Vec<(String, String)>,
    /// The name of the service
    #[arg(long, value_name = "NAME")]
    name: Option<String>,
    #[arg(long, hide = true)]
    namespace: Option<String>,
    #[arg(long, hide = true)]
    partition: Option<String>,
    /// The port of the service
    #[arg(long, value_name = "PORT", value_parser = go_int)]
    port: Option<i64>,
    /// The Unix socket of the service
    #[arg(long, value_name = "PATH")]
    socket: Option<String>,
    /// A tag, as it is, with commas too; repeatable
    #[arg(long, value_name = "TAG")]
    tag: Vec<String>,
    /// An address by name, such as `lan=10.0.0.1:80`; repeatable
    #[arg(long, value_name = "NAME=ADDRESS:PORT", value_parser = pair)]
    tagged_address: Vec<(String, String)>,
    #[arg(value_name = "FILE_OR_DIRECTORY")]
    files: Vec<OsString>,
}

#[derive(clap::Args)]
#[command(
    after_help = "Of a file the ID of each service counts, or its name if it has none. An argument is always \
                  a file, never the name of a service."
)]
pub(crate) struct Deregister {
    #[command(flatten)]
    connection: Connection,
    /// The ID of the service, not its name
    #[arg(long, value_name = "ID")]
    id: Option<String>,
    #[arg(long, hide = true)]
    namespace: Option<String>,
    #[arg(long, hide = true)]
    partition: Option<String>,
    #[arg(value_name = "FILE_OR_DIRECTORY")]
    files: Vec<OsString>,
}

impl Run for Register {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        enterprise("namespace", self.namespace.as_deref())?;
        enterprise("partition", self.partition.as_deref())?;
        let flags = [
            &self.address,
            &self.id,
            &self.kind,
            &self.name,
            &self.socket,
        ];
        let flags = flags
            .iter()
            .any(|f| f.as_ref().is_some_and(|f| !f.is_empty()))
            || self.port.is_some()
            || !(self.meta.is_empty() && self.tag.is_empty() && self.tagged_address.is_empty());
        let name = self.name.clone().unwrap_or_default();
        if flags && !self.files.is_empty() {
            // Of any flag, not only -name: what it says would be lost.
            return Err(both("registration"));
        }
        let all = if !self.files.is_empty() {
            let (all, beside) = read(self.files)?;
            for (file, name) in beside {
                // unsu text
                io.err(&format!(
                    "[WARN] {file}: `{name}` beside the services is not registered"
                ));
            }
            all
        } else if name.is_empty() {
            let why = "Service registration requires at least one argument or flags.";
            return Err(Stop::Failed(why.to_owned()));
        } else {
            vec![body(
                [
                    ("Kind", self.kind),
                    ("ID", self.id),
                    ("Name", self.name),
                    ("Address", self.address),
                    ("SocketPath", self.socket),
                ],
                self.tag,
                self.port,
                self.meta,
                self.tagged_address,
            )?]
        };
        let client = self.connection.client(env, io)?;
        let dc = self.connection.query().dc;
        let count = all.len();
        if count == 0 {
            io.err(NO_SERVICE);
        }
        for (done, service) in all.iter().enumerate() {
            let name = field(service, "Name");
            let sent = client.service_register(service, dc.as_deref()).await;
            sent.map_err(|e| refused("registering", name, "/v1/catalog/register", &e))?;
            let note = format!("{} of {count} services were registered", done + 1);
            io.written(
                &format!("Registered service: {}", unsu_api::escape(name)),
                &note,
            );
        }
        Ok(Exit::Ok)
    }
}

impl Run for Deregister {
    async fn run(self, env: Env<'_>, io: &mut Io<'_>) -> Result<Exit, Stop> {
        enterprise("namespace", self.namespace.as_deref())?;
        enterprise("partition", self.partition.as_deref())?;
        // The name, for an error: with -id the recorded one has none.
        let all = match self.id.filter(|id| !id.is_empty()) {
            Some(_) if !self.files.is_empty() => return Err(both("deregistration")),
            Some(id) => vec![(id, String::new())],
            None if self.files.is_empty() => {
                let why = "Service deregistration requires at least one argument or -id.";
                return Err(Stop::Failed(why.to_owned()));
            }
            None => {
                let ids = read(self.files)?.0.into_iter().map(|service| {
                    let name = field(&service, "Name").to_owned();
                    let id = Some(field(&service, "ID")).filter(|id| !id.is_empty());
                    (id.unwrap_or(&name).to_owned(), name)
                });
                ids.collect()
            }
        };
        let client = self.connection.client(env, io)?;
        let dc = self.connection.query().dc;
        let count = all.len();
        if count == 0 {
            io.err(NO_SERVICE);
        }
        let failed = |name: &str, e| refused("deregistering", name, "/v1/catalog/deregister", &e);
        for (id, name) in &all {
            check_service_id(id).map_err(|e| failed(name, e))?;
        }
        for (done, (id, name)) in all.iter().enumerate() {
            let sent = client.service_deregister(id, dc.as_deref()).await;
            sent.map_err(|e| failed(name, e))?;
            let note = format!("{} of {count} services were deregistered", done + 1);
            io.written(
                &format!("Deregistered service: {}", unsu_api::escape(id)),
                &note,
            );
        }
        Ok(Exit::Ok)
    }
}

// unsu text
const NO_SERVICE: &str = "[WARN] there is no service in these files: nothing was done";

fn field<'a>(service: &'a Value, name: &str) -> &'a str {
    service
        .get(name)
        .and_then(Value::as_str)
        .unwrap_or_default()
}

fn both(what: &str) -> Stop {
    Stop::Failed(format!(
        "Service {what} requires arguments or -id, not both."
    ))
}

fn refused(what: &str, name: &str, instead: &str, e: &Error) -> Stop {
    let more = match e {
        // ruling: M7-Q19. unsu text
        Error::Status {
            code: 404, body, ..
        } if body.starts_with("Invalid URL path") => format!(
            "unsu servers do not take services of an agent yet: ask a Consul agent, or use {instead}"
        ),
        _ => String::new(),
    };
    Stop::write_and(&format!("Error {what} service {}: ", quote(name)), e, &more)
}

/// All services in the files, before anything is sent, and the checks beside them.
fn read(files: Vec<OsString>) -> Result<unsu_config::Services, Stop> {
    let paths: Vec<_> = files.into_iter().map(PathBuf::from).collect();
    unsu_config::services(&paths).map_err(|e| Stop::Failed(format!("Error: {}", why(&e))))
}

/// The body for what the flags say (`fixtures/cli/more/f12-services.txt`).
fn body(
    texts: [(&str, Option<String>); 5],
    tags: Vec<String>,
    port: Option<i64>,
    meta: Vec<(String, String)>,
    tagged: Vec<(String, String)>,
) -> Result<Value, Stop> {
    let mut body = Map::new();
    for (name, text) in texts {
        if let Some(text) = text.filter(|t| !t.is_empty()) {
            body.insert(name.to_owned(), text.into());
        }
    }
    if let Some(port) = port.filter(|p| *p != 0) {
        body.insert("Port".to_owned(), port.into());
    }
    if !tags.is_empty() {
        body.insert("Tags".to_owned(), tags.into());
    }
    if !meta.is_empty() {
        body.insert("Meta".to_owned(), meta.into_iter().collect());
    }
    if !tagged.is_empty() {
        let tagged = tagged.into_iter().map(|(name, text)| {
            let (address, port) = host_port(&text)
                .map_err(|why| Stop::Failed(format!("Invalid Tagged address: {why}")))?;
            Ok((name, json!({"Address": address, "Port": port})))
        });
        let tagged: Map<_, _> = tagged.collect::<Result<_, Stop>>()?;
        body.insert("TaggedAddresses".to_owned(), tagged.into());
    }
    body.insert("Check".to_owned(), Value::Null);
    body.insert("Checks".to_owned(), Value::Null);
    Ok(body.into())
}

/// `10.0.0.1:80` or `[::1]:80`, with the recorded errors.
fn host_port(text: &str) -> Result<(&str, i64), String> {
    let of = |why: &str| match text {
        "" => why.to_owned(),
        text => format!("address {text}: {why}"),
    };
    let missing = "missing port in address";
    let (host, port) = text.rsplit_once(':').ok_or_else(|| of(missing))?;
    let host = match host.strip_prefix('[') {
        Some(host) => host.strip_suffix(']').ok_or_else(|| of(missing))?,
        None if host.contains(':') => return Err(of("too many colons in address")),
        None => host,
    };
    let port = port.parse();
    let port = port.map_err(|_| {
        let port = text.rsplit(':').next().unwrap_or_default();
        format!("strconv.Atoi: parsing {}: invalid syntax", quote(port))
    })?;
    Ok((host, port))
}

/// A pair for `-meta` and `-tagged-address`.
fn pair(text: &str) -> Result<(String, String), String> {
    let pair = text.split_once('=');
    let pair = pair.ok_or_else(|| format!("Missing \"=\" value in argument: {text}"))?;
    Ok((pair.0.to_owned(), pair.1.to_owned()))
}

#[cfg(test)]
mod tests;
