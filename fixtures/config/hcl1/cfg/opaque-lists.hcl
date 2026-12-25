service {
  name = "a"
  kind = "connect-proxy"
  port = 1001
  proxy {
    destination_service_name = "b"
    config {
      a = []
      b = [1]
      c = ["x"]
      d = [[1]]
      e = [[]]
      f = [{ a = 1 }]
      g = [{}]
      h = [[{ a = 1 }]]
      i = [{ a = 1 }, 5]
    }
  }
}
