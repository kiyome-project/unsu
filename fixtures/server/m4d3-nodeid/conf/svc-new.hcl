# the one service of a client before (new = old) or after (new) it lost its data directory
services {
  name = "svc-new"
  port = 1000
  check {
    ttl    = "1h"
    status = "passing"
  }
}
