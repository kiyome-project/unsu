# A server of the cluster that populate.sh records. No secret stands here: the management token comes from
# PUT /v1/acl/bootstrap, and each agent gets its own token with PUT /v1/agent/token/agent.
# For one server alone (a restore of snapshot.snap): -bootstrap-expect=1 and no retry_join.
datacenter  = "unsu-ref"
data_dir    = "/consul/data"
server      = true
bind_addr   = "0.0.0.0"
client_addr = "0.0.0.0"
log_level   = "INFO"
acl {
  enabled                  = true
  default_policy           = "deny"
  enable_token_persistence = true
}
