service {
  name = "a"
  kind = "connect-proxy"
  port = 1001
  proxy {
    destination_service_name = "b"
    config {
      l = [1]
      l { a = 1 }
    }
  }
}
