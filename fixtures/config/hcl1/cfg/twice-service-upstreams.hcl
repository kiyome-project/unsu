service {
  name = "a"
  kind = "connect-proxy"
  port = 1001
  proxy {
    destination_service_name = "b"
    upstreams { destination_name = "c" local_bind_port = 1003 }
    upstreams { destination_name = "d" local_bind_port = 1004 }
  }
}
