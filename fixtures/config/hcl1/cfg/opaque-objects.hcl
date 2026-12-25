service {
  name = "a"
  kind = "connect-proxy"
  port = 1001
  proxy {
    destination_service_name = "b"
    config {
      a {}
      b = {}
      c { d { e = 1 } }
      f "g" { h = 1 }
      i "j" "k" { l = 1 }
      m "n" { o = 1 }
      m "p" { q = 1 }
    }
  }
}
