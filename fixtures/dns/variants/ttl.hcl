# DNS variant client agent: same cluster as the reference client, one dns_config change (see fixtures/dns/record.sh).
datacenter  = "unsu-ref"
data_dir    = "/consul/data"
server      = false
bind_addr   = "10.89.240.37"
client_addr = "0.0.0.0"
retry_join  = ["10.89.240.11", "10.89.240.12", "10.89.240.13"]
log_level   = "INFO"
enable_script_checks       = false
enable_local_script_checks = false
dns_config {
  node_ttl    = "5s"
  service_ttl = {
    "*"   = "10s"
    "web" = "20s"
  }
  soa {
    min_ttl = 30
    refresh = 111
    retry   = 222
    expire  = 333
  }
  enable_additional_node_meta_txt = false
}
