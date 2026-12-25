datacenter       = "mixed"
data_dir         = "/consul/data"
server           = true
bootstrap_expect = 3
client_addr      = "0.0.0.0"
log_level        = "INFO"
enable_script_checks       = false
enable_local_script_checks = false
# No retry_join: each server must be alone after an `up` and after a leave (crates/unsu/tests/mixed.rs).
disable_update_check = true # no egress: never reach checkpoint-api
