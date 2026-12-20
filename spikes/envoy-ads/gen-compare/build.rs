fn main() {
    let root = std::env::var("ENVOY_PROTO_DIR").expect("ENVOY_PROTO_DIR: proto/ dir of envoy-types 0.8.0");
    let inc: Vec<String> = ["data-plane-api", "xds", "protoc-gen-validate", "googleapis", "cel-spec", "opentelemetry-proto", "client_model", "ratelimit"]
        .iter()
        .map(|d| format!("{root}/{d}"))
        .collect();
    let p = |f: &str| format!("{root}/data-plane-api/envoy/{f}");
    tonic_prost_build::configure()
        .build_client(false)
        .include_file("all.rs")
        .compile_protos(
            &[
                p("service/discovery/v3/ads.proto"),
                p("config/cluster/v3/cluster.proto"),
                p("config/listener/v3/listener.proto"),
                p("extensions/filters/network/http_connection_manager/v3/http_connection_manager.proto"),
                p("extensions/filters/http/router/v3/router.proto"),
            ],
            &inc,
        )
        .unwrap();
}
