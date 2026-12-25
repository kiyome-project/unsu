service {
  name = "a"
  kind = "connect-proxy"
  port = 1001
  proxy {
    destination_service_name = "b"
    config {
      l = [1]
      l = [2]
      o { a = 1 }
      o { b = 2 }
      s = 1
      s = 2
    }
  }
}
