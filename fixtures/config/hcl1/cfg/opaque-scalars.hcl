service {
  name = "a"
  kind = "connect-proxy"
  port = 1001
  proxy {
    destination_service_name = "b"
    config {
      a = 0
      b = ""
      c = false
      d = -5
      e = 0.5
      f = 9007199254740993
      g = "5"
      A = 1
      "x y" = 1
    }
  }
}
