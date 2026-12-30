# Both servers of the profile `snapshot`: each alone, in the datacenter of the recorded archives.
datacenter       = "unsu-ref"
data_dir         = "/consul/data"
server           = true
bootstrap_expect = 1
client_addr      = "0.0.0.0"
log_level        = "INFO"
enable_script_checks       = false
enable_local_script_checks = false
disable_update_check = true # no egress: never reach checkpoint-api
