service {
  name = "a"
  kind = "connect-proxy"
  port = 1001
  proxy {
    destination_service_name = "b"
    config {
      a { x = 1 }
      a { y = 2 }
      a { z = 3 }
      b "l" { x = 1 }
      b "l" { y = 2 }
    }
  }
}
