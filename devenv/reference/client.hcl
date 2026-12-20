datacenter  = "unsu-ref"
data_dir    = "/consul/data"
server      = false
bind_addr   = "0.0.0.0"
client_addr = "0.0.0.0"
retry_join  = ["consul-server-1", "consul-server-2", "consul-server-3"]
log_level   = "INFO"
ports {
  grpc = 8502
}
