# HTTPS beside HTTP. The certificates are made for the run (run.sh, certs) and removed after it.
ports { https = 8501 }
tls {
  https {
    ca_file   = "/tls/ca.pem"
    cert_file = "/tls/server.pem"
    key_file  = "/tls/server-key.pem"
  }
}
