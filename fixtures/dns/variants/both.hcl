# DNS variant client agent: same cluster as the reference client, one dns_config change (see fixtures/dns/record.sh).
datacenter  = "unsu-ref"
data_dir    = "/consul/data"
server      = false
bind_addr   = "10.89.240.34"
client_addr = "0.0.0.0"
retry_join  = ["10.89.240.11", "10.89.240.12", "10.89.240.13"]
log_level   = "INFO"
enable_script_checks       = false
enable_local_script_checks = false
dns_config {
  udp_answer_limit = 10
  a_record_limit   = 6
}
