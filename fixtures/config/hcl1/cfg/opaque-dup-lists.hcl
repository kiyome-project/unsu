service {
  name = "a"
  kind = "connect-proxy"
  port = 1001
  proxy {
    destination_service_name = "b"
    config {
      a = [1]
      a = []
      b = []
      b = []
      c = [[1]]
      c = [2]
      d = [{ a = 1 }]
      d = { b = 2 }
      e { a = 1 }
      e = [{ b = 2 }]
      f { a = 1 }
      f {}
    }
  }
}
