datacenter  = "gossip"
data_dir    = "/consul/data"
server      = false
bind_addr   = "10.89.244.31" # its static address on the internal network `gossip`
client_addr = "0.0.0.0"
log_level   = "INFO"
enable_script_checks       = false
enable_local_script_checks = false
# The test container, at its static address (config.md section 5.1).
retry_join     = ["10.89.244.50"]
retry_interval = "2s"
disable_update_check = true # no egress: never reach checkpoint-api
