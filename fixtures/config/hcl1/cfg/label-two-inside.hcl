service {
  name = "a"
  connect "sidecar_service" "proxy" { local_service_port = 1003 }
}
