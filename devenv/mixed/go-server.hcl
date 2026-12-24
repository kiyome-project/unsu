datacenter       = "mixed"
data_dir         = "/consul/data"
server           = true
bootstrap_expect = 3
client_addr      = "0.0.0.0"
log_level        = "INFO"
enable_script_checks       = false
enable_local_script_checks = false
# No retry_join: mixed-go-3 leaves, starts again and must then be alone (crates/unsu/tests/mixed.rs).
disable_update_check = true # no egress: never reach checkpoint-api
