datacenter  = "gossip-enc"
data_dir    = "/consul/data"
server      = true
bind_addr   = "10.89.244.21" # its static address on the internal network `gossip`
client_addr = "0.0.0.0"
log_level   = "INFO"
enable_script_checks       = false
enable_local_script_checks = false
bootstrap_expect = 1
# M4b-Q14: base64 of "unsu-test-key-not-a-secret-00001" (config.md section 9.6), not a secret.
encrypt = "dW5zdS10ZXN0LWtleS1ub3QtYS1zZWNyZXQtMDAwMDE="
disable_update_check = true # no egress: never reach checkpoint-api
