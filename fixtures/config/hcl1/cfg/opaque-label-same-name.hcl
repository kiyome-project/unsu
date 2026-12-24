service {
  name = "a"
  kind = "connect-proxy"
  port = 1001
  proxy {
    destination_service_name = "b"
    config {
      a "l" { x = 1 }
      a "m" { x = 2 }
      b = 1
    }
  }
}
