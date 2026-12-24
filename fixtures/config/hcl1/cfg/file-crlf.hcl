datacenter = "dc2"
ports {
  dns = 8601
}
# c
retry_join = [
  "192.0.2.1",
  "192.0.2.2"
]
