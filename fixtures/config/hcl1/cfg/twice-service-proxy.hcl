service {
  name = "a"
  kind = "connect-proxy"
  port = 1001
  proxy { destination_service_name = "b" }
  proxy { local_service_port = 1002 }
}
