# What a client agent does

Status: M9r, 2026-12-30: recordings A1 to A9 of Consul 2.1.1, two runs each.

## 1. Method

Black box only: the official image of Consul 2.1.1 (pinned in `devenv/compose.yaml`), its HTTP API, its log at level `debug`, the files in its data directory, and the packets between its agents. No Consul source, release note or changelog was read.

`fixtures/server/m9/` has one script for each case, named after it (`a2.py RUN`), on top of `lab.py`; what a run saw is in `logs/CASE-RUN.txt`, with seconds since its start. Every run has an `--internal` podman network of its own with static addresses, 10.92.86.0/24 and up, joined by address, and removes it with its containers and their volumes. `lab.py` reads the calls on port 8300 from the packets on the bridge, looks at `/v1/catalog/node-services/:node` and `/v1/health/node/:node` of a server ten times a second (*catalog*), and at the agent's own `/v1/agent/services` and `/v1/agent/checks` twenty times a second (*itself*).

Every section ends with the rulings of the M9 plan that it confirms or refutes.

## 3. What a sync repairs and what it removes (A2)

`a2.py`: a server s1 and a client agent c1 have the same services and checks over HTTP. Then somebody changes the entries of both nodes through `/v1/catalog/register` and `/v1/catalog/deregister`, with `SkipNodeUpdate`, and once without it for the node. The next full sync of each agent repairs all of it in one go; a server's agent works like a client's.

| Changed in the catalog | What the full sync does |
|---|---|
| a service the agent does not know (`foreign`), with a check | **deregisters the service, then the check in a request of its own** |
| a check it does not know: of the node, on a service of the agent's own | deregisters it |
| a service or a check of its own that is gone | registers it |
| a field of a service: `Tags`, `Port`, `Meta`, `Address`, `Service`, `Weights`, `TaggedAddresses`, `EnableTagOverride` (true in the catalog, false at the agent) | registers the service with the agent's values |
| `Tags` of a service with `EnableTagOverride` at the agent | **the catalog's tags stay, and the agent takes them over**: `/v1/agent/service/:id` shows them from then on |
| `Tags` and `Port` of such a service | one registration with the agent's port and the catalog's tags |
| a field of a check: `Status`, `Output`, `Notes`, `Name` | registers the check |
| the node: `NodeMeta`, `TaggedAddresses` | one registration with the node alone, before all others: its own values, so a foreign key of `NodeMeta` is gone |
| **a service with the ID `consul`** | **stays, on a client too**, with another name and port than the servers have. It was still there after a second full sync. A check on it is removed |
| a service with the *name* `consul` and another ID | is removed, on a server too |
| `serfHealth`: name, status, output | the agent leaves it alone. The leader puts it right within a minute, with the service `consul` of its server and the node's `ID` (`server.md` 5) |

The order: `Catalog.NodeServiceList`, `Health.NodeChecks` (both `AllowStale` with `MaxStaleDuration` 2 s), then the node, then the services, then the checks, one request after the other, the services and checks in no fixed order. **What is the same is not sent.** Each registration of a service or check carries `SkipNodeUpdate` and the node's fields.

**After the restore of an older snapshot** the catalog shows the old state until the next full sync: nothing wakes the agent. That was 5 to 72 s here and can be as long as the interval (section 2). Then the service registered since the snapshot is back, the changed one has its new port, the deregistered one is gone. Tags of a service with `EnableTagOverride` are those of the snapshot, as the catalog's count.

Not tried: a sync that breaks off in the middle or reads only a part; a server that is a follower; Connect services.

**Rulings.** M9-Q9 is confirmed but for one row: the service ID `consul` is left alone **on every agent, not on servers only**. That a deregistered service takes its checks with it does not spare the agent a request for each check.
