//! Minimal ADS server: one listener (HCM -> route -> cluster) and one
//! cluster (STRICT_DNS to the test upstream), over state-of-the-world and
//! delta xDS. After the first ACK of LDS it pushes a valid cluster update,
//! then a deliberately invalid listener, and logs every ACK/NACK it sees.
//! Usage: ads-server <listen addr> <upstream host:port>

use std::{
    collections::HashMap,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use envoy_types::pb::envoy::{
    config::{
        cluster::v3::{
            Cluster,
            cluster::{ClusterDiscoveryType, DiscoveryType},
        },
        core::v3::{Address, SocketAddress, address, socket_address::PortSpecifier},
        endpoint::v3::{
            ClusterLoadAssignment, Endpoint, LbEndpoint, LocalityLbEndpoints,
            lb_endpoint::HostIdentifier,
        },
        listener::v3::{Filter, FilterChain, Listener, filter::ConfigType},
        route::v3::{
            Route, RouteAction, RouteConfiguration, RouteMatch, VirtualHost, route::Action,
            route_action::ClusterSpecifier, route_match::PathSpecifier,
        },
    },
    extensions::filters::{
        http::router::v3::Router,
        network::http_connection_manager::v3::{
            HttpConnectionManager, HttpFilter, http_connection_manager::RouteSpecifier, http_filter,
        },
    },
    service::discovery::v3::{
        DeltaDiscoveryRequest, DeltaDiscoveryResponse, DiscoveryRequest, DiscoveryResponse,
        Resource,
        aggregated_discovery_service_server::{
            AggregatedDiscoveryService, AggregatedDiscoveryServiceServer,
        },
    },
};
use envoy_types::pb::google::protobuf::{Any, Duration as PbDuration};
use prost::Message;
use tokio::sync::mpsc;
use tokio_stream::{Stream, StreamExt, wrappers::ReceiverStream};
use tonic::{Request, Response, Status, Streaming, transport::Server};

const CDS: &str = "type.googleapis.com/envoy.config.cluster.v3.Cluster";
const LDS: &str = "type.googleapis.com/envoy.config.listener.v3.Listener";

fn any<M: Message>(url: &str, m: &M) -> Any {
    let mut a = Any::default();
    a.type_url = url.into();
    a.value = m.encode_to_vec();
    a
}

fn sock(host: &str, port: u32) -> Address {
    let mut s = SocketAddress::default();
    s.address = host.into();
    s.port_specifier = Some(PortSpecifier::PortValue(port));
    let mut a = Address::default();
    a.address = Some(address::Address::SocketAddress(s));
    a
}

/// `generation` 1 is the initial cluster; 2 only changes connect_timeout.
fn cluster(upstream: &str, generation: u64) -> Any {
    let (host, port) = upstream.split_once(':').expect("host:port");
    let mut ep = Endpoint::default();
    ep.address = Some(sock(host, port.parse().expect("port")));
    let mut lb = LbEndpoint::default();
    lb.host_identifier = Some(HostIdentifier::Endpoint(ep));
    let mut loc = LocalityLbEndpoints::default();
    loc.lb_endpoints = vec![lb];
    let mut cla = ClusterLoadAssignment::default();
    cla.cluster_name = "backend".into();
    cla.endpoints = vec![loc];
    let mut c = Cluster::default();
    c.name = "backend".into();
    c.cluster_discovery_type = Some(ClusterDiscoveryType::Type(DiscoveryType::StrictDns as i32));
    let mut t = PbDuration::default();
    t.seconds = 4 - generation as i64;
    c.connect_timeout = Some(t);
    c.load_assignment = Some(cla);
    any(CDS, &c)
}

/// HCM with an inline route table "/" -> cluster `backend`. `port` > 65535 is
/// rejected by Envoy's PGV validation (the NACK case).
fn listener(port: u32) -> Any {
    let mut rm = RouteMatch::default();
    rm.path_specifier = Some(PathSpecifier::Prefix("/".into()));
    let mut ra = RouteAction::default();
    ra.cluster_specifier = Some(ClusterSpecifier::Cluster("backend".into()));
    let mut r = Route::default();
    r.r#match = Some(rm);
    r.action = Some(Action::Route(ra));
    let mut vh = VirtualHost::default();
    vh.name = "all".into();
    vh.domains = vec!["*".into()];
    vh.routes = vec![r];
    let mut rc = RouteConfiguration::default();
    rc.name = "local".into();
    rc.virtual_hosts = vec![vh];
    let mut hf = HttpFilter::default();
    hf.name = "envoy.filters.http.router".into();
    hf.config_type = Some(http_filter::ConfigType::TypedConfig(any(
        "type.googleapis.com/envoy.extensions.filters.http.router.v3.Router",
        &Router::default(),
    )));
    let mut hcm = HttpConnectionManager::default();
    hcm.stat_prefix = "ingress".into();
    hcm.route_specifier = Some(RouteSpecifier::RouteConfig(rc));
    hcm.http_filters = vec![hf];
    let mut f = Filter::default();
    f.name = "envoy.filters.network.http_connection_manager".into();
    f.config_type = Some(ConfigType::TypedConfig(any(
        "type.googleapis.com/envoy.extensions.filters.network.http_connection_manager.v3.HttpConnectionManager",
        &hcm,
    )));
    let mut fc = FilterChain::default();
    fc.filters = vec![f];
    let mut l = Listener::default();
    l.name = "ingress".into();
    l.address = Some(sock("0.0.0.0", port));
    l.filter_chains = vec![fc];
    any(LDS, &l)
}

/// Resource payload for `type_url` at `generation`; generation 3 is the invalid listener.
fn resource(type_url: &str, upstream: &str, generation: u64) -> Option<(&'static str, Any)> {
    match type_url {
        CDS => Some(("backend", cluster(upstream, generation.min(2)))),
        LDS => Some((
            "ingress",
            listener(if generation >= 3 { 70000 } else { 10000 }),
        )),
        _ => None,
    }
}

struct Ads {
    upstream: String,
    nonce: Arc<AtomicU64>,
}

type Sent = Arc<Mutex<HashMap<String, (String, String)>>>; // type_url -> (version, nonce)
type Out<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

fn log(event: &str, mode: &str, type_url: &str, version: &str, nonce: &str, err: &str) {
    println!(
        "event={event} mode={mode} type={} version={version} nonce={nonce} error={err:?}",
        type_url.rsplit('.').next().unwrap_or(type_url)
    );
}

#[tonic::async_trait]
impl AggregatedDiscoveryService for Ads {
    type StreamAggregatedResourcesStream = Out<DiscoveryResponse>;
    type DeltaAggregatedResourcesStream = Out<DeltaDiscoveryResponse>;

    async fn stream_aggregated_resources(
        &self,
        req: Request<Streaming<DiscoveryRequest>>,
    ) -> Result<Response<Self::StreamAggregatedResourcesStream>, Status> {
        let mut inb = req.into_inner();
        let (tx, rx) = mpsc::channel(16);
        let (upstream, counter) = (self.upstream.clone(), self.nonce.clone());
        let sent: Sent = Arc::default();
        tokio::spawn(async move {
            // generation of the last response per type: 1 initial, 2 cluster update, 3 invalid listener.
            let push = |type_url: &str, generation: u64| {
                let (_, res) = resource(type_url, &upstream, generation)?;
                let (version, nonce) = (
                    generation.to_string(),
                    counter.fetch_add(1, Ordering::Relaxed).to_string(),
                );
                sent.lock()
                    .unwrap()
                    .insert(type_url.into(), (version.clone(), nonce.clone()));
                let mut r = DiscoveryResponse::default();
                r.version_info = version;
                r.type_url = type_url.into();
                r.nonce = nonce;
                r.resources = vec![res];
                log("push", "sotw", type_url, &r.version_info, &r.nonce, "");
                Some(r)
            };
            while let Some(Ok(r)) = inb.next().await {
                let err = r
                    .error_detail
                    .as_ref()
                    .map(|e| e.message.clone())
                    .unwrap_or_default();
                let last = sent.lock().unwrap().get(&r.type_url).cloned();
                let event = match (&last, r.response_nonce.is_empty()) {
                    (_, true) => "subscribe",
                    (_, false) if !err.is_empty() => "NACK",
                    (Some((v, n)), false) if *v == r.version_info && *n == r.response_nonce => {
                        "ACK"
                    }
                    _ => "stale",
                };
                log(
                    event,
                    "sotw",
                    &r.type_url,
                    &r.version_info,
                    &r.response_nonce,
                    &err,
                );
                if event == "subscribe" {
                    if let Some(resp) = push(&r.type_url, 1) {
                        let _ = tx.send(Ok(resp)).await;
                    }
                } else if event == "ACK" && r.type_url == LDS && r.version_info == "1" {
                    // Valid cluster update, then the invalid listener.
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    if let Some(resp) = push(CDS, 2) {
                        let _ = tx.send(Ok(resp)).await;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    if let Some(resp) = push(LDS, 3) {
                        let _ = tx.send(Ok(resp)).await;
                    }
                }
            }
            log("closed", "sotw", "-", "-", "-", "");
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn delta_aggregated_resources(
        &self,
        req: Request<Streaming<DeltaDiscoveryRequest>>,
    ) -> Result<Response<Self::DeltaAggregatedResourcesStream>, Status> {
        let mut inb = req.into_inner();
        let (tx, rx) = mpsc::channel(16);
        let upstream = self.upstream.clone();
        let nonces = self.nonce.clone();
        let sent: Sent = Arc::default(); // type_url -> (version, nonce)
        tokio::spawn(async move {
            let push = |type_url: &str, generation: u64| {
                let (name, res) = resource(type_url, &upstream, generation)?;
                let (version, nonce) = (
                    generation.to_string(),
                    nonces.fetch_add(1, Ordering::Relaxed).to_string(),
                );
                sent.lock()
                    .unwrap()
                    .insert(type_url.into(), (version.clone(), nonce.clone()));
                let mut rs = Resource::default();
                rs.name = name.into();
                rs.version = version.clone();
                rs.resource = Some(res);
                let mut r = DeltaDiscoveryResponse::default();
                r.system_version_info = version;
                r.type_url = type_url.into();
                r.nonce = nonce;
                r.resources = vec![rs];
                log(
                    "push",
                    "delta",
                    type_url,
                    &r.system_version_info,
                    &r.nonce,
                    "",
                );
                Some(r)
            };
            while let Some(Ok(r)) = inb.next().await {
                let err = r
                    .error_detail
                    .as_ref()
                    .map(|e| e.message.clone())
                    .unwrap_or_default();
                let last = sent.lock().unwrap().get(&r.type_url).cloned();
                // Delta carries no version in ACKs; the nonce identifies the response.
                let version = last.as_ref().map(|l| l.0.clone()).unwrap_or_default();
                let event = match &last {
                    _ if r.response_nonce.is_empty() => "subscribe",
                    _ if !err.is_empty() => "NACK",
                    Some((_, n)) if *n == r.response_nonce => "ACK",
                    _ => "stale",
                };
                log(
                    event,
                    "delta",
                    &r.type_url,
                    &version,
                    &r.response_nonce,
                    &err,
                );
                if event == "subscribe" {
                    if let Some(resp) = push(&r.type_url, 1) {
                        let _ = tx.send(Ok(resp)).await;
                    }
                } else if event == "ACK" && r.type_url == LDS && version == "1" {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    if let Some(resp) = push(CDS, 2) {
                        let _ = tx.send(Ok(resp)).await;
                    }
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    if let Some(resp) = push(LDS, 3) {
                        let _ = tx.send(Ok(resp)).await;
                    }
                }
            }
            log("closed", "delta", "-", "-", "-", "");
        });
        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let listen = args.next().expect("listen addr").parse()?;
    let upstream = args.next().expect("upstream host:port");
    println!("event=listening addr={listen} upstream={upstream}");
    Server::builder()
        .add_service(AggregatedDiscoveryServiceServer::new(Ads {
            upstream,
            nonce: Arc::default(),
        }))
        .serve(listen)
        .await?;
    Ok(())
}
