service {
  name = "a"
  kind = "connect-proxy"
  port = 1001
  proxy {
    destination_service_name = "b"
    config {
      i = 5
      h = 0x10
      f = 5.0
      e = 1e3
      b = true
      s = "x"
      l = [1, "a", 1.5, true]
      n = [[1], [2, 3]]
      o = { a = 1 }
      p { a = 1 }
      m = [{ a = 1 }, { b = 2 }]
    }
  }
}
