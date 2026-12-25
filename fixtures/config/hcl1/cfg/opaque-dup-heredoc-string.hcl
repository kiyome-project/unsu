service {
  name = "a"
  kind = "connect-proxy"
  port = 1001
  proxy {
    destination_service_name = "b"
    config {
      s = <<EOT
      a
      EOT
      s = "b"
    }
  }
}
