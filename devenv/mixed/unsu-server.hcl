datacenter       = "mixed"
data_dir         = "/state/data"
server           = true
bootstrap_expect = 3
retry_join       = ["10.89.253.21", "10.89.253.22", "10.89.253.23"]
retry_interval   = "1s"
log_level        = "info"
