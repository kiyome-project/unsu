//! The messages of `Subscribe` on `0x08` (`agent.md` §11.1): written by hand from what was recorded,
//! without a schema (ruling M10-Q1). The field numbers are recorded, the names are unsu's own.

use std::collections::BTreeMap;
use std::fmt;

use bytes::{BufMut as _, Bytes, BytesMut};
pub use prost::Message;
use prost::encoding::{encode_varint, encoded_len_varint};
use unsu_structs as state;
use unsu_structs::go::Opaque;

mod elements;
mod read;

/// The path of the method (`agent.md` §11.1).
pub const SUBSCRIBE: &str = "/subscribe.StateChangeSubscription/Subscribe";

/// The 5-byte prefix of a gRPC message: the compressed flag and the big-endian length
/// (`rpc.md` §8.2).
const PREFIX: usize = 5;

/// What a client asks for.
#[derive(Clone, PartialEq, prost::Message)]
#[prost(skip_debug)]
pub struct SubscribeRequest {
    /// The number of the topic.
    #[prost(int32, tag = "1")]
    pub topic: i32,
    /// The secret of an ACL token.
    #[prost(string, tag = "3")]
    pub token: String,
    /// The index to go on from, 0 for a new stream.
    #[prost(uint64, tag = "4")]
    pub index: u64,
    /// The datacenter.
    #[prost(string, tag = "5")]
    pub datacenter: String,
    /// Everything of the topic.
    #[prost(bool, tag = "9")]
    pub all: bool,
    /// One name of the topic.
    #[prost(message, optional, tag = "10")]
    pub one: Option<Named>,
}

/// Without the token.
impl fmt::Debug for SubscribeRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SubscribeRequest")
            .field("topic", &self.topic)
            .field("index", &self.index)
            .field("datacenter", &self.datacenter)
            .field("all", &self.all)
            .field("one", &self.one)
            .finish_non_exhaustive()
    }
}

/// One message of the answer.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Event {
    /// The index of the state that it leads to.
    #[prost(uint64, tag = "1")]
    pub index: u64,
    /// What it says.
    #[prost(oneof = "Payload", tags = "2, 3, 4, 10")]
    pub payload: Option<Payload>,
}

/// What an [`Event`] says.
#[derive(Clone, PartialEq, prost::Oneof)]
pub enum Payload {
    /// The snapshot is complete.
    #[prost(bool, tag = "2")]
    EndOfSnapshot(bool),
    /// Forget everything: a new snapshot follows (`agent.md` §11.3).
    #[prost(bool, tag = "3")]
    StartAnew(bool),
    /// Several events of one index.
    #[prost(message, tag = "4")]
    Batch(Batch),
    /// An instance of a service.
    #[prost(message, boxed, tag = "10")]
    Health(Box<ServiceHealth>),
}

impl Payload {
    /// The payload with its field number, to follow a [`head`]: the same bytes for every index.
    #[must_use]
    pub fn encoded(self) -> Bytes {
        let event = Event {
            index: 0,
            payload: Some(self),
        };
        event.encode_to_vec().into()
    }
}

/// A value of any type.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Value {
    /// Always there, an empty one too.
    #[prost(oneof = "Kind", tags = "1, 2, 3, 4, 5, 6")]
    pub kind: Option<Kind>,
}

/// What a [`Value`] holds.
#[derive(Clone, PartialEq, prost::Oneof)]
pub enum Kind {
    /// Nothing: 0.
    #[prost(int32, tag = "1")]
    Null(i32),
    /// A number, a whole one too.
    #[prost(double, tag = "2")]
    Number(f64),
    /// A text.
    #[prost(string, tag = "3")]
    Text(String),
    /// True or false.
    #[prost(bool, tag = "4")]
    Bool(bool),
    /// An encoded [`Map`]. The length of a message comes before it, and that of one within others
    /// would be counted again for each of them.
    #[prost(bytes = "bytes", tag = "5")]
    Map(Bytes),
    /// An encoded [`List`].
    #[prost(bytes = "bytes", tag = "6")]
    List(Bytes),
}

/// One name of a topic, in any case.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Named {
    /// For topic 1 the name of the service.
    #[prost(string, tag = "1")]
    pub key: String,
}

/// Events of one index.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Batch {
    /// Each with the index of the batch.
    #[prost(message, repeated, tag = "1")]
    pub events: Vec<Event>,
}

/// An instance came, changed or went.
#[derive(Clone, PartialEq, prost::Message)]
pub struct ServiceHealth {
    /// It went.
    #[prost(bool, tag = "1")]
    pub gone: bool,
    /// The whole of it, or for one that went what [`ServiceHealth::gone`] says.
    #[prost(message, optional, tag = "2")]
    pub instance: Option<Instance>,
}

/// An instance of a service.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Instance {
    /// Its node.
    #[prost(message, optional, tag = "1")]
    pub node: Option<Node>,
    /// The service itself.
    #[prost(message, optional, tag = "2")]
    pub service: Option<Service>,
    /// The checks of the node and of the service.
    #[prost(message, repeated, tag = "3")]
    pub checks: Vec<Check>,
}

/// A message of which no field is known.
#[derive(Clone, Copy, PartialEq, prost::Message)]
pub struct Empty {}

/// `CreateIndex` and `ModifyIndex`.
#[derive(Clone, Copy, PartialEq, prost::Message)]
pub struct Indexes {
    /// `CreateIndex`.
    #[prost(uint64, tag = "1")]
    pub create: u64,
    /// `ModifyIndex`.
    #[prost(uint64, tag = "2")]
    pub modify: u64,
}

/// `Locality`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Locality {
    /// `Region`.
    #[prost(string, tag = "1")]
    pub region: String,
    /// `Zone`.
    #[prost(string, tag = "2")]
    pub zone: String,
}

/// A node.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Node {
    /// `ID`.
    #[prost(string, tag = "1")]
    pub id: String,
    /// `Node`.
    #[prost(string, tag = "2")]
    pub name: String,
    /// `Address`.
    #[prost(string, tag = "3")]
    pub address: String,
    /// `Datacenter`.
    #[prost(string, tag = "4")]
    pub datacenter: String,
    /// `TaggedAddresses`.
    #[prost(btree_map = "string, string", tag = "5")]
    pub tagged_addresses: BTreeMap<String, String>,
    /// `Meta`.
    #[prost(btree_map = "string, string", tag = "6")]
    pub meta: BTreeMap<String, String>,
    /// Always there.
    #[prost(message, optional, tag = "7")]
    pub indexes: Option<Indexes>,
    /// `Locality`.
    #[prost(message, optional, tag = "10")]
    pub locality: Option<Locality>,
}

/// `Weights`.
#[derive(Clone, Copy, PartialEq, prost::Message)]
pub struct Weights {
    /// `Passing`.
    #[prost(int32, tag = "1")]
    pub passing: i32,
    /// `Warning`.
    #[prost(int32, tag = "2")]
    pub warning: i32,
}

/// One of a service's `TaggedAddresses`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Address {
    /// `Address`.
    #[prost(string, tag = "1")]
    pub address: String,
    /// `Port`.
    #[prost(int32, tag = "2")]
    pub port: i32,
}

/// One of the `Ports` of a service, or of the `LocalServicePorts` of a proxy.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Port {
    /// `Port`.
    #[prost(int32, tag = "1")]
    pub port: i32,
    /// `Name`.
    #[prost(string, tag = "2")]
    pub name: String,
    /// `Default`.
    #[prost(bool, tag = "3")]
    pub default: bool,
}

/// An instance's service.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Service {
    /// `Kind`.
    #[prost(string, tag = "1")]
    pub kind: String,
    /// `ID`.
    #[prost(string, tag = "2")]
    pub id: String,
    /// `Service`.
    #[prost(string, tag = "3")]
    pub name: String,
    /// `Tags`.
    #[prost(string, repeated, tag = "4")]
    pub tags: Vec<String>,
    /// `Address`.
    #[prost(string, tag = "5")]
    pub address: String,
    /// `Meta`.
    #[prost(btree_map = "string, string", tag = "6")]
    pub meta: BTreeMap<String, String>,
    /// `Port`.
    #[prost(int32, tag = "7")]
    pub port: i32,
    /// `Weights`.
    #[prost(message, optional, tag = "8")]
    pub weights: Option<Weights>,
    /// `EnableTagOverride`.
    #[prost(bool, tag = "9")]
    pub enable_tag_override: bool,
    /// `Proxy`, always there.
    #[prost(message, optional, tag = "11")]
    pub proxy: Option<Proxy>,
    /// `Connect`, always there.
    #[prost(message, optional, tag = "12")]
    pub connect: Option<Connect>,
    /// Always there.
    #[prost(message, optional, tag = "14")]
    pub indexes: Option<Indexes>,
    /// `TaggedAddresses`.
    #[prost(btree_map = "string, message", tag = "15")]
    pub tagged_addresses: BTreeMap<String, Address>,
    /// Always there; not known.
    #[prost(message, optional, tag = "16")]
    pub field_16: Option<Empty>,
    /// `SocketPath`.
    #[prost(string, tag = "17")]
    pub socket_path: String,
    /// `Locality`.
    #[prost(message, optional, tag = "19")]
    pub locality: Option<Locality>,
    /// `Ports`.
    #[prost(message, repeated, tag = "20")]
    pub ports: Vec<Port>,
}

/// `Connect`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Connect {
    /// `Native`.
    #[prost(bool, tag = "1")]
    pub native: bool,
    /// `PeerMeta`.
    #[prost(message, optional, tag = "4")]
    pub peer_meta: Option<PeerMeta>,
}

/// `PeerMeta` of `Connect`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct PeerMeta {
    /// `SNI`.
    #[prost(string, repeated, tag = "1")]
    pub sni: Vec<String>,
    /// `SpiffeID`.
    #[prost(string, repeated, tag = "2")]
    pub spiffe_id: Vec<String>,
    /// `Protocol`.
    #[prost(string, tag = "3")]
    pub protocol: String,
}

/// `Proxy` of a service.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Proxy {
    /// `DestinationServiceName`.
    #[prost(string, tag = "1")]
    pub destination_service_name: String,
    /// `DestinationServiceID`.
    #[prost(string, tag = "2")]
    pub destination_service_id: String,
    /// `LocalServiceAddress`.
    #[prost(string, tag = "3")]
    pub local_service_address: String,
    /// `LocalServicePort`.
    #[prost(int32, tag = "4")]
    pub local_service_port: i32,
    /// `Config`.
    #[prost(message, optional, tag = "5")]
    pub config: Option<Map>,
    /// `Upstreams`.
    #[prost(message, repeated, tag = "6")]
    pub upstreams: Vec<Upstream>,
    /// `MeshGateway`, always there.
    #[prost(message, optional, tag = "7")]
    pub mesh_gateway: Option<MeshGateway>,
    /// `Expose`, always there.
    #[prost(message, optional, tag = "8")]
    pub expose: Option<Expose>,
    /// `Mode`.
    #[prost(string, tag = "9")]
    pub mode: String,
    /// `TransparentProxy`, always there.
    #[prost(message, optional, tag = "10")]
    pub transparent_proxy: Option<TransparentProxy>,
    /// `LocalServiceSocketPath`.
    #[prost(string, tag = "11")]
    pub local_service_socket_path: String,
    /// `EnvoyExtensions`.
    #[prost(message, repeated, tag = "12")]
    pub envoy_extensions: Vec<EnvoyExtension>,
    /// `AccessLogs`, always there.
    #[prost(message, optional, tag = "13")]
    pub access_logs: Option<AccessLogs>,
    /// `LocalServicePorts`.
    #[prost(message, repeated, tag = "14")]
    pub local_service_ports: Vec<Port>,
}

/// `MeshGateway`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct MeshGateway {
    /// `Mode`.
    #[prost(string, tag = "1")]
    pub mode: String,
}

/// `Expose` of a proxy.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Expose {
    /// `Checks`.
    #[prost(bool, tag = "1")]
    pub checks: bool,
    /// `Paths`.
    #[prost(message, repeated, tag = "2")]
    pub paths: Vec<ExposePath>,
}

/// One of the `Paths` of [`Expose`].
#[derive(Clone, PartialEq, prost::Message)]
pub struct ExposePath {
    /// `ListenerPort`.
    #[prost(int32, tag = "1")]
    pub listener_port: i32,
    /// `Path`.
    #[prost(string, tag = "2")]
    pub path: String,
    /// `LocalPathPort`.
    #[prost(int32, tag = "3")]
    pub local_path_port: i32,
    /// `Protocol`.
    #[prost(string, tag = "4")]
    pub protocol: String,
    /// `ParsedFromCheck`.
    #[prost(bool, tag = "5")]
    pub parsed_from_check: bool,
}

/// `TransparentProxy`.
#[derive(Clone, Copy, PartialEq, prost::Message)]
pub struct TransparentProxy {
    /// `OutboundListenerPort`.
    #[prost(int32, tag = "1")]
    pub outbound_listener_port: i32,
    /// `DialedDirectly`.
    #[prost(bool, tag = "2")]
    pub dialed_directly: bool,
}

/// `AccessLogs`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct AccessLogs {
    /// `Enabled`.
    #[prost(bool, tag = "1")]
    pub enabled: bool,
    /// `DisableListenerLogs`.
    #[prost(bool, tag = "2")]
    pub disable_listener_logs: bool,
    /// `Type`.
    #[prost(string, tag = "3")]
    pub r#type: String,
    /// `Path`.
    #[prost(string, tag = "4")]
    pub path: String,
    /// `JSONFormat`.
    #[prost(string, tag = "5")]
    pub json_format: String,
    /// `TextFormat`.
    #[prost(string, tag = "6")]
    pub text_format: String,
}

/// One of the `EnvoyExtensions`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct EnvoyExtension {
    /// `Name`.
    #[prost(string, tag = "1")]
    pub name: String,
    /// `Required`.
    #[prost(bool, tag = "2")]
    pub required: bool,
    /// `Arguments`.
    #[prost(message, optional, tag = "3")]
    pub arguments: Option<Map>,
    /// `ConsulVersion`.
    #[prost(string, tag = "4")]
    pub consul_version: String,
    /// `EnvoyVersion`.
    #[prost(string, tag = "5")]
    pub envoy_version: String,
}

/// One of the `Upstreams` of a proxy.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Upstream {
    /// `DestinationType`.
    #[prost(string, tag = "1")]
    pub destination_type: String,
    /// `DestinationNamespace`.
    #[prost(string, tag = "2")]
    pub destination_namespace: String,
    /// `DestinationName`.
    #[prost(string, tag = "3")]
    pub destination_name: String,
    /// `Datacenter`.
    #[prost(string, tag = "4")]
    pub datacenter: String,
    /// `LocalBindAddress`.
    #[prost(string, tag = "5")]
    pub local_bind_address: String,
    /// `LocalBindPort`.
    #[prost(int32, tag = "6")]
    pub local_bind_port: i32,
    /// `Config`.
    #[prost(message, optional, tag = "7")]
    pub config: Option<Map>,
    /// `MeshGateway`, always there.
    #[prost(message, optional, tag = "8")]
    pub mesh_gateway: Option<MeshGateway>,
    /// `CentrallyConfigured`.
    #[prost(bool, tag = "9")]
    pub centrally_configured: bool,
    /// `LocalBindSocketPath`.
    #[prost(string, tag = "10")]
    pub local_bind_socket_path: String,
    /// `LocalBindSocketMode`.
    #[prost(string, tag = "11")]
    pub local_bind_socket_mode: String,
    /// `DestinationPartition`.
    #[prost(string, tag = "12")]
    pub destination_partition: String,
    /// `DestinationPeer`.
    #[prost(string, tag = "13")]
    pub destination_peer: String,
    /// `DestinationPort`.
    #[prost(string, tag = "14")]
    pub destination_port: String,
}

/// A map with values of any type.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Map {
    /// Its entries.
    #[prost(btree_map = "string, message", tag = "1")]
    pub entries: BTreeMap<String, Value>,
}

/// A list of values of any type.
#[derive(Clone, PartialEq, prost::Message)]
pub struct List {
    /// In their order.
    #[prost(message, repeated, tag = "1")]
    pub values: Vec<Value>,
}

/// A duration, both parts with its sign.
#[derive(Clone, Copy, PartialEq, prost::Message)]
pub struct Duration {
    /// Whole seconds.
    #[prost(int64, tag = "1")]
    pub seconds: i64,
    /// The rest.
    #[prost(int32, tag = "2")]
    pub nanos: i32,
}

/// The values of one HTTP header.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Values {
    /// In their order.
    #[prost(string, repeated, tag = "1")]
    pub values: Vec<String>,
}

/// `Definition` of a check.
#[expect(clippy::struct_excessive_bools, reason = "as recorded")]
#[derive(Clone, PartialEq, prost::Message)]
pub struct Definition {
    /// `HTTP`.
    #[prost(string, tag = "1")]
    pub http: String,
    /// `TLSSkipVerify`.
    #[prost(bool, tag = "2")]
    pub tls_skip_verify: bool,
    /// `Header`.
    #[prost(btree_map = "string, message", tag = "3")]
    pub header: BTreeMap<String, Values>,
    /// `Method`.
    #[prost(string, tag = "4")]
    pub method: String,
    /// `TCP`.
    #[prost(string, tag = "5")]
    pub tcp: String,
    /// `Interval`, always there.
    #[prost(message, optional, tag = "6")]
    pub interval: Option<Duration>,
    /// `Timeout`, always there.
    #[prost(message, optional, tag = "7")]
    pub timeout: Option<Duration>,
    /// `DeregisterCriticalServiceAfter`, always there.
    #[prost(message, optional, tag = "8")]
    pub deregister_critical_service_after: Option<Duration>,
    /// `OutputMaxSize`.
    #[prost(uint64, tag = "9")]
    pub output_max_size: u64,
    /// `ScriptArgs`.
    #[prost(string, repeated, tag = "10")]
    pub script_args: Vec<String>,
    /// `DockerContainerID`.
    #[prost(string, tag = "11")]
    pub docker_container_id: String,
    /// `Shell`.
    #[prost(string, tag = "12")]
    pub shell: String,
    /// `GRPC`.
    #[prost(string, tag = "13")]
    pub grpc: String,
    /// `GRPCUseTLS`.
    #[prost(bool, tag = "14")]
    pub grpc_use_tls: bool,
    /// `AliasNode`.
    #[prost(string, tag = "15")]
    pub alias_node: String,
    /// `AliasService`.
    #[prost(string, tag = "16")]
    pub alias_service: String,
    /// `TTL`, always there.
    #[prost(message, optional, tag = "17")]
    pub ttl: Option<Duration>,
    /// `Body`.
    #[prost(string, tag = "18")]
    pub body: String,
    /// `TLSServerName`.
    #[prost(string, tag = "19")]
    pub tls_server_name: String,
    /// `H2PING`.
    #[prost(string, tag = "20")]
    pub h2_ping: String,
    /// `H2PingUseTLS`.
    #[prost(bool, tag = "21")]
    pub h2_ping_use_tls: bool,
    /// `DisableRedirects`.
    #[prost(bool, tag = "22")]
    pub disable_redirects: bool,
    /// `UDP`.
    #[prost(string, tag = "23")]
    pub udp: String,
    /// `OSService`.
    #[prost(string, tag = "24")]
    pub os_service: String,
    /// `TCPUseTLS`.
    #[prost(bool, tag = "25")]
    pub tcp_use_tls: bool,
    /// `SessionName`.
    #[prost(string, tag = "26")]
    pub session_name: String,
}

/// A check of an instance.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Check {
    /// `Node`.
    #[prost(string, tag = "1")]
    pub node: String,
    /// `CheckID`.
    #[prost(string, tag = "2")]
    pub check_id: String,
    /// `Name`.
    #[prost(string, tag = "3")]
    pub name: String,
    /// `Status`.
    #[prost(string, tag = "4")]
    pub status: String,
    /// `Notes`.
    #[prost(string, tag = "5")]
    pub notes: String,
    /// `Output`.
    #[prost(string, tag = "6")]
    pub output: String,
    /// `ServiceID`.
    #[prost(string, tag = "7")]
    pub service_id: String,
    /// `ServiceName`.
    #[prost(string, tag = "8")]
    pub service_name: String,
    /// `ServiceTags`.
    #[prost(string, repeated, tag = "9")]
    pub service_tags: Vec<String>,
    /// `Definition`, always there.
    #[prost(message, optional, tag = "10")]
    pub definition: Option<Definition>,
    /// Always there.
    #[prost(message, optional, tag = "11")]
    pub indexes: Option<Indexes>,
    /// `Type`.
    #[prost(string, tag = "12")]
    pub r#type: String,
    /// Always there; not known.
    #[prost(message, optional, tag = "13")]
    pub field_13: Option<Empty>,
    /// `ExposedPort`.
    #[prost(int32, tag = "14")]
    pub exposed_port: i32,
    /// `Interval`, as text.
    #[prost(string, tag = "15")]
    pub interval: String,
    /// `Timeout`, as text.
    #[prost(string, tag = "16")]
    pub timeout: String,
}

impl ServiceHealth {
    /// An instance as it is now. `checks` are those of the node and of the service, by check ID, as
    /// the plain read has them.
    pub fn present<'a>(
        node: &state::Node,
        service: &state::NodeService,
        checks: impl IntoIterator<Item = &'a state::HealthCheck>,
    ) -> Self {
        let instance = Instance {
            node: Some(node.into()),
            service: Some(service.into()),
            checks: list(checks),
        };
        Self {
            gone: false,
            instance: Some(instance),
        }
    }

    /// An instance that went: only the node's name, and the service as it was (`agent.md` §11.1).
    #[must_use]
    pub fn gone(node: &state::Node, service: &state::NodeService) -> Self {
        let instance = Instance {
            node: Some(Node {
                name: node.node.clone(),
                indexes: Some(Indexes::default()),
                ..Node::default()
            }),
            service: Some(service.into()),
            checks: Vec::new(),
        };
        Self {
            gone: true,
            instance: Some(instance),
        }
    }
}

// The structs of the state are taken apart without `..`, so that a new field cannot be missed. What
// is `_` is not in the message: a registration with it is refused (`AI`, `PeerName`), Consul leaves it
// out (`agent.md` §11.1), or it has no number there (`Partition`; `SidecarService`, whose fields have
// none and which no agent registers).
// ruling: M10-Q18

impl From<&state::Node> for Node {
    fn from(node: &state::Node) -> Self {
        let state::Node {
            address,
            create_index,
            datacenter,
            id,
            locality,
            meta,
            modify_index,
            node,
            partition: _,
            peer_name: _,
            tagged_addresses,
        } = node;
        Self {
            id: id.clone(),
            name: node.clone(),
            address: address.clone(),
            datacenter: datacenter.clone(),
            tagged_addresses: map(tagged_addresses.as_ref(), String::clone),
            meta: map(meta.as_ref(), String::clone),
            indexes: indexes(*create_index, *modify_index),
            locality: locality.as_deref().map(Locality::from),
        }
    }
}

impl From<&state::Locality> for Locality {
    fn from(locality: &state::Locality) -> Self {
        let state::Locality { region, zone } = locality;
        Self {
            region: region.clone(),
            zone: zone.clone(),
        }
    }
}

impl From<&state::NodeService> for Service {
    fn from(service: &state::NodeService) -> Self {
        let state::NodeService {
            ai: _,
            address,
            connect,
            create_index,
            enable_tag_override,
            id,
            kind,
            locality,
            locally_registered_as_sidecar: _,
            meta,
            modify_index,
            peer_name: _,
            port,
            ports,
            proxy,
            service,
            socket_path,
            tagged_addresses,
            tags,
            weights,
        } = service;
        Self {
            kind: kind.clone(),
            id: id.clone(),
            name: service.clone(),
            tags: tags.clone().unwrap_or_default(),
            address: address.clone(),
            meta: map(meta.as_ref(), String::clone),
            port: int(*port),
            weights: weights.as_deref().map(Weights::from),
            enable_tag_override: *enable_tag_override,
            proxy: Some(proxy.into()),
            connect: Some(connect.into()),
            indexes: indexes(*create_index, *modify_index),
            tagged_addresses: map(tagged_addresses.as_ref(), Address::from),
            field_16: Some(Empty {}),
            socket_path: socket_path.clone(),
            locality: locality.as_deref().map(Locality::from),
            ports: list_of_ports(ports),
        }
    }
}

impl From<&state::Weights> for Weights {
    fn from(weights: &state::Weights) -> Self {
        let &state::Weights { passing, warning } = weights;
        Self {
            passing: int(passing),
            warning: int(warning),
        }
    }
}

impl From<&state::ServiceAddress> for Address {
    fn from(address: &state::ServiceAddress) -> Self {
        let state::ServiceAddress { address, port } = address;
        Self {
            address: address.clone(),
            port: int(*port),
        }
    }
}

impl From<&state::ServiceConnect> for Connect {
    fn from(connect: &state::ServiceConnect) -> Self {
        let state::ServiceConnect {
            native,
            peer_meta,
            sidecar_service: _,
        } = connect;
        let peer_meta = peer_meta.as_deref().map(|meta| {
            let state::PeeringServiceMeta {
                protocol,
                sni,
                spiffe_id,
            } = meta;
            PeerMeta {
                sni: sni.clone().unwrap_or_default(),
                spiffe_id: spiffe_id.clone().unwrap_or_default(),
                protocol: protocol.clone(),
            }
        });
        Self {
            native: *native,
            peer_meta,
        }
    }
}

impl From<&state::ConnectProxyConfig> for Proxy {
    fn from(proxy: &state::ConnectProxyConfig) -> Self {
        let state::ConnectProxyConfig {
            access_logs,
            config,
            destination_service_id,
            destination_service_name,
            envoy_extensions,
            expose,
            local_service_address,
            local_service_port,
            local_service_ports,
            local_service_socket_path,
            mesh_gateway,
            mode,
            mutual_tls_mode: _,
            transparent_proxy,
            upstreams,
        } = proxy;
        let state::ExposeConfig { checks, paths } = expose;
        let &state::TransparentProxyConfig {
            dialed_directly,
            outbound_listener_port,
        } = transparent_proxy;
        Self {
            destination_service_name: destination_service_name.clone(),
            destination_service_id: destination_service_id.clone(),
            local_service_address: local_service_address.clone(),
            local_service_port: int(*local_service_port),
            config: any_map(config.as_ref()),
            upstreams: list(upstreams.iter().flatten()),
            mesh_gateway: Some(mesh_gateway.into()),
            expose: Some(Expose {
                checks: *checks,
                paths: list(paths.iter().flatten()),
            }),
            mode: mode.clone(),
            transparent_proxy: Some(TransparentProxy {
                outbound_listener_port: int(outbound_listener_port),
                dialed_directly,
            }),
            local_service_socket_path: local_service_socket_path.clone(),
            envoy_extensions: list(envoy_extensions.iter().flatten()),
            access_logs: Some(access_logs.into()),
            local_service_ports: list_of_ports(local_service_ports),
        }
    }
}

impl From<&state::MeshGatewayConfig> for MeshGateway {
    fn from(gateway: &state::MeshGatewayConfig) -> Self {
        let state::MeshGatewayConfig { mode } = gateway;
        Self { mode: mode.clone() }
    }
}

impl From<&state::ExposePath> for ExposePath {
    fn from(path: &state::ExposePath) -> Self {
        let state::ExposePath {
            listener_port,
            local_path_port,
            parsed_from_check,
            path,
            protocol,
        } = path;
        Self {
            listener_port: int(*listener_port),
            path: path.clone(),
            local_path_port: int(*local_path_port),
            protocol: protocol.clone(),
            parsed_from_check: *parsed_from_check,
        }
    }
}

impl From<&state::AccessLogsConfig> for AccessLogs {
    fn from(logs: &state::AccessLogsConfig) -> Self {
        let state::AccessLogsConfig {
            disable_listener_logs,
            enabled,
            json_format,
            path,
            text_format,
            r#type,
        } = logs;
        Self {
            enabled: *enabled,
            disable_listener_logs: *disable_listener_logs,
            r#type: r#type.clone(),
            path: path.clone(),
            json_format: json_format.clone(),
            text_format: text_format.clone(),
        }
    }
}

impl From<&state::EnvoyExtension> for EnvoyExtension {
    fn from(extension: &state::EnvoyExtension) -> Self {
        let state::EnvoyExtension {
            arguments,
            consul_version,
            envoy_version,
            name,
            required,
        } = extension;
        Self {
            name: name.clone(),
            required: *required,
            arguments: any_map(arguments.as_ref()),
            consul_version: consul_version.clone(),
            envoy_version: envoy_version.clone(),
        }
    }
}

impl From<&state::Upstream> for Upstream {
    fn from(upstream: &state::Upstream) -> Self {
        let state::Upstream {
            centrally_configured,
            config,
            datacenter,
            destination_name,
            destination_namespace,
            destination_partition,
            destination_peer,
            destination_port,
            destination_type,
            ingress_hosts: _,
            local_bind_address,
            local_bind_port,
            local_bind_socket_mode,
            local_bind_socket_path,
            mesh_gateway,
        } = upstream;
        Self {
            destination_type: destination_type.clone(),
            destination_namespace: destination_namespace.clone(),
            destination_name: destination_name.clone(),
            datacenter: datacenter.clone(),
            local_bind_address: local_bind_address.clone(),
            local_bind_port: int(*local_bind_port),
            config: any_map(config.as_ref()),
            mesh_gateway: Some(mesh_gateway.into()),
            centrally_configured: *centrally_configured,
            local_bind_socket_path: local_bind_socket_path.clone(),
            local_bind_socket_mode: local_bind_socket_mode.clone(),
            destination_partition: destination_partition.clone(),
            destination_peer: destination_peer.clone(),
            destination_port: destination_port.clone(),
        }
    }
}

impl From<&Opaque> for Value {
    fn from(value: &Opaque) -> Self {
        // `agent.md` §11.1: every number is a double, an empty value is there.
        #[expect(clippy::cast_precision_loss, reason = "as Consul has them in JSON")]
        let kind = match value {
            Opaque::Nil => Kind::Null(0),
            Opaque::Bool(b) => Kind::Bool(*b),
            Opaque::Uint(n) => Kind::Number(*n as f64),
            Opaque::Int(n) => Kind::Number(*n as f64),
            Opaque::F32(n) => Kind::Number(f64::from(*n)),
            Opaque::F64(n) => Kind::Number(*n),
            Opaque::Raw(bytes) => Kind::Text(String::from_utf8_lossy(bytes).into_owned()),
            Opaque::Array(values) => {
                let values = list(values);
                Kind::List(List { values }.encode_to_vec().into())
            }
            Opaque::Map(pairs) => {
                let entries = pairs
                    .iter()
                    .map(|(k, v)| (k.as_str().unwrap_or_default().to_owned(), v.into()))
                    .collect();
                Kind::Map(Map { entries }.encode_to_vec().into())
            }
        };
        Self { kind: Some(kind) }
    }
}

/// `None` for an empty map: fields with an empty value are absent (`agent.md` §11.1).
fn any_map(of: Option<&indexmap::IndexMap<String, Opaque>>) -> Option<Map> {
    let entries = map(of, Value::from);
    (!entries.is_empty()).then_some(Map { entries })
}

/// The entries of `Ports` or `LocalServicePorts`; none when it holds something else.
fn list_of_ports(ports: &Opaque) -> Vec<Port> {
    let Opaque::Array(ports) = ports else {
        return Vec::new();
    };
    let port = |port: &Opaque| {
        let port = kiyome_codec::to_vec(port).and_then(|b| kiyome_codec::from_slice(&b));
        let port: Option<state::ServicePort> = port.unwrap_or_default();
        let state::ServicePort {
            default,
            name,
            port,
        } = port.unwrap_or_default();
        Port {
            port: int(port),
            name,
            default,
        }
    };
    ports.iter().map(port).collect()
}

impl From<&state::HealthCheck> for Check {
    fn from(check: &state::HealthCheck) -> Self {
        let state::HealthCheck {
            check_id,
            create_index,
            definition,
            exposed_port,
            interval,
            modify_index,
            name,
            node,
            notes,
            output,
            peer_name: _,
            service_id,
            service_name,
            service_tags,
            status,
            timeout,
            r#type,
        } = check;
        Self {
            node: node.clone(),
            check_id: check_id.clone(),
            name: name.clone(),
            status: status.clone(),
            notes: notes.clone(),
            output: output.clone(),
            service_id: service_id.clone(),
            service_name: service_name.clone(),
            service_tags: service_tags.clone().unwrap_or_default(),
            definition: Some(definition.into()),
            indexes: indexes(*create_index, *modify_index),
            r#type: r#type.clone(),
            field_13: Some(Empty {}),
            exposed_port: int(*exposed_port),
            interval: interval.clone(),
            timeout: timeout.clone(),
        }
    }
}

impl From<&state::HealthCheckDefinition> for Definition {
    fn from(definition: &state::HealthCheckDefinition) -> Self {
        let state::HealthCheckDefinition {
            alias_node,
            alias_service,
            body,
            deregister_critical_service_after,
            disable_redirects,
            docker_container_id,
            grpc,
            grpc_use_tls,
            h2_ping,
            h2_ping_use_tls,
            http,
            header,
            interval,
            method,
            os_service,
            output_max_size,
            script_args,
            session_name,
            shell,
            tcp,
            tcp_use_tls,
            tls_server_name,
            tls_skip_verify,
            ttl,
            timeout,
            udp,
        } = definition;
        Self {
            http: http.clone(),
            tls_skip_verify: *tls_skip_verify,
            header: map(header.as_ref(), |values| Values {
                values: values.clone(),
            }),
            method: method.clone(),
            tcp: tcp.clone(),
            interval: duration(*interval),
            timeout: duration(*timeout),
            deregister_critical_service_after: duration(*deregister_critical_service_after),
            output_max_size: *output_max_size,
            script_args: script_args.clone().unwrap_or_default(),
            docker_container_id: docker_container_id.clone(),
            shell: shell.clone(),
            grpc: grpc.clone(),
            grpc_use_tls: *grpc_use_tls,
            alias_node: alias_node.clone(),
            alias_service: alias_service.clone(),
            ttl: duration(*ttl),
            body: body.clone(),
            tls_server_name: tls_server_name.clone(),
            h2_ping: h2_ping.clone(),
            h2_ping_use_tls: *h2_ping_use_tls,
            disable_redirects: *disable_redirects,
            udp: udp.clone(),
            os_service: os_service.clone(),
            tcp_use_tls: *tcp_use_tls,
            session_name: session_name.clone(),
        }
    }
}

fn list<'a, T: 'a, U: From<&'a T>>(of: impl IntoIterator<Item = &'a T>) -> Vec<U> {
    of.into_iter().map(U::from).collect()
}

fn map<'a, T, U>(
    of: Option<&'a indexmap::IndexMap<String, T>>,
    value: impl Fn(&'a T) -> U,
) -> BTreeMap<String, U> {
    let pairs = of.into_iter().flatten();
    pairs.map(|(k, v)| (k.clone(), value(v))).collect()
}

/// A port or another small number: only 32 bits of it are sent (`agent.md` §11.1).
#[expect(clippy::cast_possible_truncation, reason = "as recorded")]
const fn int(n: i64) -> i32 {
    n as i32
}

#[expect(clippy::unnecessary_wraps, reason = "the type of the field")]
const fn indexes(create: u64, modify: u64) -> Option<Indexes> {
    Some(Indexes { create, modify })
}

/// Go's `time.Duration` of `nanos`.
#[expect(clippy::unnecessary_wraps, reason = "the type of the field")]
const fn duration(nanos: i64) -> Option<Duration> {
    const SECOND: i64 = 1_000_000_000;
    Some(Duration {
        seconds: nanos / SECOND,
        nanos: int(nanos % SECOND),
    })
}

/// What goes before the `payload` bytes of an encoded [`Payload`]: the prefix of gRPC and field 1
/// with `index`, which so is no part of what streams share.
#[must_use]
pub fn head(index: u64, payload: usize) -> Bytes {
    let index = Event {
        index,
        payload: None,
    };
    let length = index.encoded_len() + payload;
    let mut out = BytesMut::with_capacity(PREFIX + index.encoded_len());
    out.put_u8(0);
    out.put_u32(u32::try_from(length).unwrap_or(u32::MAX));
    out.put_slice(&index.encode_to_vec());
    out.freeze()
}

/// The encoded [`Payload::Batch`] of events with `index`, each given by its encoded payload.
#[must_use]
pub fn batch(index: u64, payloads: &[Bytes]) -> Bytes {
    // The numbers 4 and 1, both of a message (`agent.md` §11.1).
    const BATCH: u8 = 4 << 3 | 2;
    const EVENT: u8 = 1 << 3 | 2;
    let index = Event {
        index,
        payload: None,
    }
    .encode_to_vec();
    let with_length = |n: usize| 1 + encoded_len_varint(n as u64) + n;
    let events = payloads.iter().map(|p| with_length(index.len() + p.len()));
    let events = events.sum();
    let mut out = BytesMut::with_capacity(with_length(events));
    out.put_u8(BATCH);
    encode_varint(events as u64, &mut out);
    for payload in payloads {
        out.put_u8(EVENT);
        encode_varint((index.len() + payload.len()) as u64, &mut out);
        out.put_slice(&index);
        out.put_slice(payload);
    }
    out.freeze()
}

#[cfg(test)]
mod tests;
