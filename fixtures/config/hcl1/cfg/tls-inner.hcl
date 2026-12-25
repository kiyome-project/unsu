tls {
  defaults {
    verify_server_hostname = true
    tls_min_version = "TLSv1_1"
  }
  defaults {
    tls_min_version = "TLSv1_3"
  }
}
