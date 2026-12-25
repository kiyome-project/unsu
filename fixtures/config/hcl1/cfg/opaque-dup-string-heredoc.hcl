service {
  name = "a"
  kind = "connect-proxy"
  port = 1001
  proxy {
    destination_service_name = "b"
    config {
      s = "a"
      s = <<EOT
      b
      EOT
    }
  }
}
