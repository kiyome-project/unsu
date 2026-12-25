service {
  name = "a"
  kind = "connect-proxy"
  port = 1001
  proxy {
    destination_service_name = "b"
    config {
      l { a = 1 }
      l = [1]
    }
  }
}
