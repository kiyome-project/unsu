//! What a message told, as the state has it: the other way round than in the module above.
//!
//! A message does not tell an empty list or map from an absent one, so these are nil; of a number of
//! 64 bits it has 32, and a number in a `Config` is a double (`agent.md` §11.1). The messages are
//! taken apart without `..`, so that a new field cannot be missed.

use std::collections::BTreeMap;

use indexmap::IndexMap;
use prost::Message as _;
use unsu_structs as state;
use unsu_structs::go::Opaque;

use super::{
    AccessLogs, Address, Check, Connect, Definition, Duration, EnvoyExtension, Expose, ExposePath,
    Indexes, Instance, Kind, List, Locality, Map, MeshGateway, Node, PeerMeta, Port, Proxy,
    Service, TransparentProxy, Upstream, Value, Values, Weights,
};

/// The most levels of a value: those of a registration, which the codec of the RPC port bounds. Each
/// level is a message of its own, so prost counts none of them.
const LEVELS: usize = kiyome_codec::MAX_DEPTH;

// unsu texts
const TOO_DEEP: &str = "a value has too many levels";
const UNREADABLE: &str = "a value cannot be read";

impl Instance {
    /// The instance as a health read answers it.
    ///
    /// # Errors
    /// What is wrong with it: there is no node or no service, or a `Config` cannot be read.
    pub fn read(self) -> Result<state::CheckServiceNode, &'static str> {
        let Self {
            node,
            service,
            checks,
        } = self;
        // unsu text
        let (Some(node), Some(service)) = (node, service) else {
            return Err("an instance without its node or its service");
        };
        Ok(state::CheckServiceNode {
            node: Some(Box::new(node.into())),
            service: Some(Box::new(service.read()?)),
            checks: list(checks, Into::into),
        })
    }
}

impl From<Node> for state::Node {
    fn from(node: Node) -> Self {
        let Node {
            id,
            name,
            address,
            datacenter,
            tagged_addresses,
            meta,
            indexes,
            locality,
        } = node;
        let Indexes { create, modify } = indexes.unwrap_or_default();
        Self {
            address,
            create_index: create,
            datacenter,
            id,
            locality: locality.map(|l| Box::new(l.into())),
            meta: map(meta, |v| v),
            modify_index: modify,
            node: name,
            partition: String::new(),
            peer_name: String::new(),
            tagged_addresses: map(tagged_addresses, |v| v),
        }
    }
}

impl From<Locality> for state::Locality {
    fn from(Locality { region, zone }: Locality) -> Self {
        Self { region, zone }
    }
}

impl Service {
    fn read(self) -> Result<state::NodeService, &'static str> {
        let Self {
            kind,
            id,
            name,
            tags,
            address,
            meta,
            port,
            weights,
            enable_tag_override,
            proxy,
            connect,
            indexes,
            tagged_addresses,
            field_16: _,
            socket_path,
            locality,
            ports,
        } = self;
        let Indexes { create, modify } = indexes.unwrap_or_default();
        Ok(state::NodeService {
            ai: Opaque::Nil,
            address,
            connect: connect.unwrap_or_default().into(),
            create_index: create,
            enable_tag_override,
            id,
            kind,
            locality: locality.map(|l| Box::new(l.into())),
            locally_registered_as_sidecar: false,
            meta: map(meta, |v| v),
            modify_index: modify,
            peer_name: String::new(),
            port: port.into(),
            ports: opaque_ports(ports),
            proxy: proxy.unwrap_or_default().read()?,
            service: name,
            socket_path,
            tagged_addresses: map(tagged_addresses, |Address { address, port }| {
                let port = port.into();
                state::ServiceAddress { address, port }
            }),
            tags: list(tags, |t| t),
            weights: weights.map(|Weights { passing, warning }| {
                Box::new(state::Weights {
                    passing: passing.into(),
                    warning: warning.into(),
                })
            }),
        })
    }
}

impl From<Connect> for state::ServiceConnect {
    fn from(Connect { native, peer_meta }: Connect) -> Self {
        let peer_meta = peer_meta.map(|meta| {
            let PeerMeta {
                sni,
                spiffe_id,
                protocol,
            } = meta;
            Box::new(state::PeeringServiceMeta {
                protocol,
                sni: list(sni, |v| v),
                spiffe_id: list(spiffe_id, |v| v),
            })
        });
        Self {
            native,
            peer_meta,
            sidecar_service: None,
        }
    }
}

impl Proxy {
    fn read(self) -> Result<state::ConnectProxyConfig, &'static str> {
        let Self {
            destination_service_name,
            destination_service_id,
            local_service_address,
            local_service_port,
            config,
            upstreams,
            mesh_gateway,
            expose,
            mode,
            transparent_proxy,
            local_service_socket_path,
            envoy_extensions,
            access_logs,
            local_service_ports,
        } = self;
        let Expose { checks, paths } = expose.unwrap_or_default();
        let TransparentProxy {
            outbound_listener_port,
            dialed_directly,
        } = transparent_proxy.unwrap_or_default();
        Ok(state::ConnectProxyConfig {
            access_logs: access_logs.unwrap_or_default().into(),
            config: any_map(config)?,
            destination_service_id,
            destination_service_name,
            envoy_extensions: some(
                envoy_extensions
                    .into_iter()
                    .map(EnvoyExtension::read)
                    .collect::<Result<_, _>>()?,
            ),
            expose: state::ExposeConfig {
                checks,
                paths: list(paths, Into::into),
            },
            local_service_address,
            local_service_port: local_service_port.into(),
            local_service_ports: opaque_ports(local_service_ports),
            local_service_socket_path,
            mesh_gateway: mesh_gateway.unwrap_or_default().into(),
            mode,
            mutual_tls_mode: String::new(),
            transparent_proxy: state::TransparentProxyConfig {
                dialed_directly,
                outbound_listener_port: outbound_listener_port.into(),
            },
            upstreams: some(
                upstreams
                    .into_iter()
                    .map(Upstream::read)
                    .collect::<Result<_, _>>()?,
            ),
        })
    }
}

impl From<MeshGateway> for state::MeshGatewayConfig {
    fn from(MeshGateway { mode }: MeshGateway) -> Self {
        Self { mode }
    }
}

impl From<ExposePath> for state::ExposePath {
    fn from(path: ExposePath) -> Self {
        let ExposePath {
            listener_port,
            path,
            local_path_port,
            protocol,
            parsed_from_check,
        } = path;
        Self {
            listener_port: listener_port.into(),
            local_path_port: local_path_port.into(),
            parsed_from_check,
            path,
            protocol,
        }
    }
}

impl From<AccessLogs> for state::AccessLogsConfig {
    fn from(logs: AccessLogs) -> Self {
        let AccessLogs {
            enabled,
            disable_listener_logs,
            r#type,
            path,
            json_format,
            text_format,
        } = logs;
        Self {
            disable_listener_logs,
            enabled,
            json_format,
            path,
            text_format,
            r#type,
        }
    }
}

impl EnvoyExtension {
    fn read(self) -> Result<state::EnvoyExtension, &'static str> {
        let Self {
            name,
            required,
            arguments,
            consul_version,
            envoy_version,
        } = self;
        Ok(state::EnvoyExtension {
            arguments: any_map(arguments)?,
            consul_version,
            envoy_version,
            name,
            required,
        })
    }
}

impl Upstream {
    fn read(self) -> Result<state::Upstream, &'static str> {
        let Self {
            destination_type,
            destination_namespace,
            destination_name,
            datacenter,
            local_bind_address,
            local_bind_port,
            config,
            mesh_gateway,
            centrally_configured,
            local_bind_socket_path,
            local_bind_socket_mode,
            destination_partition,
            destination_peer,
            destination_port,
        } = self;
        Ok(state::Upstream {
            centrally_configured,
            config: any_map(config)?,
            datacenter,
            destination_name,
            destination_namespace,
            destination_partition,
            destination_peer,
            destination_port,
            destination_type,
            ingress_hosts: None,
            local_bind_address,
            local_bind_port: local_bind_port.into(),
            local_bind_socket_mode,
            local_bind_socket_path,
            mesh_gateway: mesh_gateway.unwrap_or_default().into(),
        })
    }
}

impl From<Check> for state::HealthCheck {
    fn from(check: Check) -> Self {
        let Check {
            node,
            check_id,
            name,
            status,
            notes,
            output,
            service_id,
            service_name,
            service_tags,
            definition,
            indexes,
            r#type,
            field_13: _,
            exposed_port,
            interval,
            timeout,
        } = check;
        let Indexes { create, modify } = indexes.unwrap_or_default();
        Self {
            check_id,
            create_index: create,
            definition: definition.unwrap_or_default().into(),
            exposed_port: exposed_port.into(),
            interval,
            modify_index: modify,
            name,
            node,
            notes,
            output,
            peer_name: String::new(),
            service_id,
            service_name,
            service_tags: list(service_tags, |t| t),
            status,
            timeout,
            r#type,
        }
    }
}

impl From<Definition> for state::HealthCheckDefinition {
    fn from(definition: Definition) -> Self {
        let Definition {
            http,
            tls_skip_verify,
            header,
            method,
            tcp,
            interval,
            timeout,
            deregister_critical_service_after,
            output_max_size,
            script_args,
            docker_container_id,
            shell,
            grpc,
            grpc_use_tls,
            alias_node,
            alias_service,
            ttl,
            body,
            tls_server_name,
            h2_ping,
            h2_ping_use_tls,
            disable_redirects,
            udp,
            os_service,
            tcp_use_tls,
            session_name,
        } = definition;
        Self {
            alias_node,
            alias_service,
            body,
            deregister_critical_service_after: nanos(deregister_critical_service_after),
            disable_redirects,
            docker_container_id,
            grpc,
            grpc_use_tls,
            h2_ping,
            h2_ping_use_tls,
            http,
            header: map(header, |Values { values }| values),
            interval: nanos(interval),
            method,
            os_service,
            output_max_size,
            script_args: list(script_args, |a| a),
            session_name,
            shell,
            tcp,
            tcp_use_tls,
            tls_server_name,
            tls_skip_verify,
            ttl: nanos(ttl),
            timeout: nanos(timeout),
            udp,
        }
    }
}

/// Go's `time.Duration`, at its bounds if it is beyond them.
fn nanos(of: Option<Duration>) -> i64 {
    let Duration { seconds, nanos } = of.unwrap_or_default();
    seconds
        .saturating_mul(1_000_000_000)
        .saturating_add(nanos.into())
}

fn some<T>(all: Vec<T>) -> Option<Vec<T>> {
    (!all.is_empty()).then_some(all)
}

fn list<T, U>(of: Vec<T>, item: impl Fn(T) -> U) -> Option<Vec<U>> {
    some(of.into_iter().map(item).collect())
}

fn map<T, U>(of: BTreeMap<String, T>, value: impl Fn(T) -> U) -> Option<IndexMap<String, U>> {
    (!of.is_empty()).then(|| of.into_iter().map(|(k, v)| (k, value(v))).collect())
}

/// The entries of `Ports` as a registration has them.
fn opaque_ports(ports: Vec<Port>) -> Opaque {
    if ports.is_empty() {
        return Opaque::Nil;
    }
    let port = |port: Port| {
        let Port {
            port,
            name,
            default,
        } = port;
        // The value has the numbers as the codec writes them.
        let port = state::ServicePort {
            default,
            name,
            port: port.into(),
        };
        let port = kiyome_codec::to_vec(&port).and_then(|b| kiyome_codec::from_slice(&b));
        port.unwrap_or_default()
    };
    Opaque::Array(ports.into_iter().map(port).collect())
}

fn any_map(of: Option<Map>) -> Result<Option<IndexMap<String, Opaque>>, &'static str> {
    let Map { entries } = of.unwrap_or_default();
    let entries = entries.into_iter().map(|(k, v)| Ok((k, v.read(LEVELS)?)));
    let entries: IndexMap<_, _> = entries.collect::<Result<_, &'static str>>()?;
    Ok((!entries.is_empty()).then_some(entries))
}

impl Value {
    /// The value, which may have so many `levels`.
    fn read(self, levels: usize) -> Result<Opaque, &'static str> {
        let within = levels.checked_sub(1).ok_or(TOO_DEEP)?;
        Ok(match self.kind {
            None | Some(Kind::Null(_)) => Opaque::Nil,
            Some(Kind::Number(n)) => Opaque::F64(n),
            Some(Kind::Text(text)) => Opaque::Raw(text.into_bytes()),
            Some(Kind::Bool(b)) => Opaque::Bool(b),
            Some(Kind::Map(bytes)) => {
                let Map { entries } = Map::decode(bytes).map_err(|_| UNREADABLE)?;
                let entries = entries
                    .into_iter()
                    .map(|(k, v)| Ok((Opaque::str(&k), v.read(within)?)));
                Opaque::Map(entries.collect::<Result<_, &'static str>>()?)
            }
            Some(Kind::List(bytes)) => {
                let List { values } = List::decode(bytes).map_err(|_| UNREADABLE)?;
                let values = values.into_iter().map(|v| v.read(within));
                Opaque::Array(values.collect::<Result<_, _>>()?)
            }
        })
    }
}
