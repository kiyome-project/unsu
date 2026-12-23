# the one service of a client before (old = old) or after (new) it lost its data directory
services {
  name = "svc-old"
  port = 1000
  check {
    ttl    = "1h"
    status = "passing"
  }
}
