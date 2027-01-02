# Operating unsu

For administrators who know Consul: where an unsu server needs care or differs from Consul 2.1. unsu runs as a server, or as a client agent of servers: see "A client agent".

The HTTP API does not have all of Consul's routes yet: all below `/v1/event`, among others, answers 404. The services and checks of an agent are there, see "The services and checks of an agent".

## A first cluster of three

Make a CA, and with it a certificate for each server and each client agent. unsu cannot do that yet; the `consul` program can, without a running agent: `consul tls ca create`, `consul tls cert create -server -dc dc1` and `consul tls cert create -client -dc dc1`. A server certificate needs the name `server.<datacenter>.<domain>`, here `server.dc1.consul`, for `verify_server_hostname`; these have it. Then on each server, with its own name and address, and a config file that only unsu can read:

```hcl
server           = true
bootstrap_expect = 3
datacenter       = "dc1"
node_name        = "s1"
data_dir         = "/var/lib/unsu"
bind_addr        = "192.0.2.11"
retry_join       = ["192.0.2.11", "192.0.2.12", "192.0.2.13"]
encrypt          = "<openssl rand -base64 32, the same everywhere>"
autopilot {
  min_quorum = 3
}
tls {
  internal_rpc {
    ca_file                = "/etc/unsu/ca.pem"
    cert_file              = "/etc/unsu/server.pem"
    key_file               = "/etc/unsu/server-key.pem"
    verify_incoming        = true
    verify_server_hostname = true
  }
}
```

`unsu operator raft list-peers` then shows three voters, and `unsu operator autopilot state` a failure tolerance of 1. A Consul client agent takes the same `encrypt`, `retry_join` and `tls`, with its own certificate. If its certificate is missing or wrong, it joins all the same and looks healthy, but its calls fail: the servers then log `refused a client on the RPC port`, at most once a minute, with its address and the reason.

## Who can reach the API, and what they can do

unsu has no ACLs yet (they come in Phase 3 of the [roadmap](spec/11-roadmap.md)), so tokens protect nothing. **Whoever can connect to a port can use all of it:**

| Port | By default open to | What they can do |
|---|---|---|
| 8500, HTTP API | this machine | read all data: catalog, health checks, KV, sessions, coordinates; read the agent's configuration, the gossip members and facts about the machine (below); write and delete KV data; register and remove nodes, services and checks, **with checks let the agent connect to any host and port that it reaches, and read the answers** (see "The services and checks of an agent"), and change coordinates; run transactions over all of these but sessions and fire events, **which with the KV store is a shell on every agent that allows `exec`** (see "Who can make an agent run something"); create, renew and destroy sessions, also those of others, also those of others, which frees or deletes the keys they lock; create, change, delete and run prepared queries, and read the tokens stored in them; remove a server from the Raft configuration, **let this agent leave its cluster and end (`/v1/agent/leave`), or join another one**, take failed members for gone, read its log as it is written, move the leadership, change autopilot's configuration and the feature gates of Consul agents; **take a snapshot of all data, with the private key of a Connect CA in it, and replace all data by restoring one** |
| HTTPS API | nobody, it is off | the same |
| 8600, DNS over UDP and TCP | this machine | look up nodes, services and their addresses, run prepared queries by name, and read the metadata of nodes; with `recursors`, look up any other name too. On any other address it can also be used against third parties, see "DNS" below |
| 8300, server RPC, on servers only | every host that reaches the machine | read and change all data, and take or restore a snapshot, with the private key of a Connect CA in it |

A config that turns ACLs on (`acl.enabled = true`, or a `default_policy` other than `allow`) stops the agent at the start, so that nobody relies on them. The agent also logs a warning at the start when it opens the API or DNS on an address that others can reach, or port 8300 without the two settings below.

Two keys of `http_config` make this less for HTTP and HTTPS:

| Key | What it does | What it does not do |
|---|---|---|
| `allow_write_http_from = ["192.0.2.0/24", "127.0.0.1/32"]`, or the flag `-allow-write-http-from`, once for each entry | Only these addresses may write (`PUT`, `POST`, `DELETE`), everybody else gets a 403 `Access is restricted`. An entry needs its length: one address is `/32`, or `/128` for IPv6, and `10.1.2.3/8` means all of `10.0.0.0/8`. `0.0.0.0/0` is every IPv4 address and `::/0` every IPv6 address, neither is both; `::ffff:10.0.0.0/104` is read as `10.0.0.0/8`, and one of that form below `/96` is refused. The entries of all files and flags count together | **Everybody who reaches the API still reads all data.** 127.0.0.1 is no exception: list it if programs on the machine write. A transaction that only reads is refused too. Behind a proxy the address of the proxy counts, not that of its client, and `X-Forwarded-For` is not read; behind a published container port it is often an address of the container network |
| `block_endpoints = ["/v1/query", "/v1/txn"]` | Every known path that begins with an entry gets a 403 `Endpoint is blocked by agent configuration`, from every address and with every method; an unknown one keeps its 404. `/v1/kv/a` blocks `/v1/kv/ab` too, and `""` blocks every route | **It does not protect a key.** A transaction, or `/v1/kv/x%2F..%2Fa`, still reaches the key `a`. An entry with no `/` at its start, in percent encoding (`/v1/kv/%61`) or in another case than the path blocks nothing. The agent warns about the first two at the start. **A `/` at the end counts:** `/v1/txn/` blocks nothing, and `/v1/query/` leaves `/v1/query` open |

Both keys hold only for the agent that has them in its config. Set them on every server and client agent, since each one passes writes on to the leader. Neither closes port 8300 or DNS.

**An empty list is as if the key were not set: everybody may write, and nothing is blocked.** Look at the result if a template writes your config: with its variables unset it can leave `[]`, or `[,]` in HCL, which is empty too. In a `.json` file `null` instead of the list, or for all of `http_config`, does the same. `null` *inside* a list is the empty string: in `allow_write_http_from` it stops the start with `invalid cidr: `, in `block_endpoints` it blocks every route.

What to do:

- Leave the API on 127.0.0.1, or put it behind a firewall, or use HTTPS with client certificates and turn plain HTTP off (below).
- For port 8300 set `verify_incoming` and `verify_server_hostname` in `tls.internal_rpc`, and set `encrypt` for gossip. Then only a holder of a server certificate can speak Raft or forward calls as a server. The certificate of a client agent still allows everything that an operator can ask a server for, such as a leadership transfer, `remove-peer` or a restore, as there are no ACLs yet.

### Who can make an agent run something

| Way | Who | What keeps others out |
|---|---|---|
| `exec` | **whoever may write to the KV store of the datacenter**, over the HTTP port of *any* agent or port 8300 of a server: any program, as the user of the agent, on every agent with `disable_remote_exec = false` | it is off by default; `allow_write_http_from` on **all** agents, not only on those that allow `exec`; `verify_incoming` on the servers |
| a running `exec`, again | **whoever can send events** (any member of the gossip pool, or the HTTP port of an agent that may write): the same command on every agent that allows `exec`, also on those that `-node`, `-service` and `-tag` left out | the gossip key; `allow_write_http_from` |
| the handler of a watch | nobody chooses the program, which is in the config file alone. But whoever changes what is watched decides when it runs and what it gets | the program must take its standard input as data |
| a script check | whoever may register checks, if the config allows scripts for them | see "Scripts" |

Until there are ACLs, `exec` belongs in test clusters. An agent that allows it while everybody may write over its HTTP port logs a warning at the start.

### What the agent tells about itself

Three routes tell about the server itself, to everybody who can connect and with no token:

| Route | What it tells | What it leaves out |
|---|---|---|
| `/v1/agent/self` | most of the configuration: addresses and ports, the data directory, the paths of certificates and CA files, `retry_join`, `node_meta`, the limits, `allow_write_http_from` and `block_endpoints`, the response headers; the Raft servers and the version | the gossip key and the paths of private keys are always `hidden`, set or not |
| `/v1/agent/members` | name, address, port, tags and state of every gossip member | |
| `/v1/agent/host` | host name, Linux distribution, kernel, processor with its flags, memory, uptime, and the size and use of the file system of the data directory | `hostId` is always empty, since the `machine-id` is confidential |

**`node_meta` is in the catalog too**, of a server as of a client agent, so `/v1/catalog/nodes`, `?node-meta=` and DNS know it. Each agent writes its own, with `consul-version` and `consul-network-segment`, and takes away what others wrote there. An agent with a pair that is not allowed does not start. The names in `tagged_addresses` are in the catalog as you write them, besides the four of the agent itself (`lan`, `wan`, `lan_ipv4`, `wan_ipv4`), which cannot be changed there: at most 60, a name of at most 128 bytes and a value of at most 512.

Do not put a secret in `node_meta`, `response_headers` or `retry_join`. `block_endpoints = ["/v1/agent/self", "/v1/agent/host"]` closes two of the routes. `consul members` and tools that find the servers need the third; some clients ask `/v1/agent/self` for the node name or the datacenter.

Two Raft figures of `/v1/agent/self` are not what their names say: `commit_index` is the applied index, so it never shows a state that lags behind, and `last_log_term` is the current term. For a leader that has lost its majority, `Stats.raft.state` says `Follower`, and `/v1/operator/raft/configuration` marks no server as `Leader`.

Do not use these routes as a health check. `self` and `members` wait their turn behind large lists that other clients ask for, which can take 10 to 15 seconds on a healthy server. `/v1/status/leader` does not wait for them.

## Listen addresses

- `client_addr` (or `-client`) is 127.0.0.1 by default. It takes several IP addresses, separated by spaces. It counts for HTTP, HTTPS and DNS; `addresses.http`, `addresses.https` and `addresses.dns` override it for one of the three.
- `0.0.0.0` is IPv4 only, unlike in Consul. `::` is IPv6 and IPv4.
- `0.0.0.0` already includes 127.0.0.1, and HTTP, HTTPS and DNS need different ports. Otherwise the start ends with `Address already in use`, although no other program has the port.
- **A published container port is not loopback for unsu.** With `-p 127.0.0.1:8500:8500` the container runtime takes the connection on the host's loopback address and passes it on to the container's own address. unsu sees only that one, so its protection of reads from web pages with a moved name (DNS rebinding, below) does not work there, although only the host can connect. Keep browsers off such a host, or use HTTPS with client certificates.
- Unix sockets and `{{ }}` templates are refused at the start. Write the address.
- `ports.http = -1` turns HTTP off. HTTPS is off until you set `ports.https`.
- `ports.dns` is 8600, for UDP and TCP together, and `-1` turns both off. A port that another program has ends the start, with `ports.dns` in the text.

## HTTPS

- HTTPS needs `cert_file` and `key_file`, in `tls.https` or `tls.defaults`. Without them the agent does not start; Consul would make a certificate of its own.
- It speaks HTTP/1.1 only, not HTTP/2, over TLS 1.2 or 1.3.
- Certificates are read at the start and with each [reload](#changes-to-the-config). After a renewal run `unsu reload`: new connections have the new certificate, and those that are open keep the old one.
- `verify_incoming = true` in `tls.https` lets in only clients with a certificate of your CA (`ca_file` or `ca_path`). **It does nothing for port 8500**, which stays open in plain text. Turn that off, or keep it on the machine:

```hcl
client_addr = "127.0.0.1"      # plain HTTP stays here
addresses {
  https = "192.0.2.10"
}
ports {
  https = 8501                 # and http = -1 to have no plain HTTP at all
}
tls {
  https {
    cert_file       = "/etc/unsu/server.pem"
    key_file        = "/etc/unsu/server-key.pem"
    ca_file         = "/etc/unsu/ca.pem"
    verify_incoming = true
  }
}
```

## Web browsers, and 403 answers

A web page can send requests to every address that the browser showing it can reach, 127.0.0.1 included. unsu therefore answers 403 where Consul would not:

- On a **loopback** connection, to every request whose `Host` is not an IP address, `localhost`, a name that ends in `.localhost`, or the node name.
- On **every** address, to a write whose `Origin` is another site than its `Host`. On an address that is not loopback, a write with an `Origin` also needs such a `Host`, unless the page came over HTTPS and the browser says that it is the same site (`Sec-Fetch-Site: same-origin`).
- On **every** address, to whatever a page of another site loads (`Sec-Fetch-Site: cross-site` or `same-site`). The page could not read the answer, but it would learn whether there was one, and so whether a key exists. A link that somebody clicks still works, but not one to `/v1/snapshot`, which would save a backup with all its secrets, and a frame does not.

`curl`, Consul's Go client and Terraform send no `Origin` and normally use an IP address or `localhost`, so they notice nothing. Three set-ups do:

| Set-up | What to do |
|---|---|
| A proxy on the same machine passes on the `Host` of its own site, such as `consul.example.com` | Let the proxy send `Host: localhost`. **Then all its clients can list and change the gossip keys**, see "The gossip keys": close `/v1/operator/keyring` in the proxy |
| A proxy rewrites `Host`, and a browser writes through it: `Origin` is then another site. The write gets the 403 | Let the proxy pass `Host` on, serve its site over HTTPS, and connect to an address of unsu that is not loopback, with a firewall that lets in only the proxy |
| A request on the machine to its own full name, which `/etc/hosts` points at a loopback address | Use `localhost`, an IP address or the node name |

**`Access-Control-Allow-Origin` in `http_config.response_headers` turns the third check off for reads**, and unsu logs a warning at the start. The sites that the header names can then read all data through any browser that reaches the API. Every other site still cannot read, but can find out which keys, nodes and services exist. Set it only if a web page of yours needs it.

If none of that is possible, `compat_mode = true` turns all of these checks off. Any web page that a browser on the machine shows can then read the API and write to it. **It has a second effect if `recursors` is set:** unsu then passes DNS queries on for every client, see "Pass other names on". Consul does not start with this key in its config.

**What the checks do not stop**, on an address that is not loopback:

- A web page can still *read* everything, if its owner points the page's own name at that address (DNS rebinding). Any browser that can reach the address will do.
- Over plain HTTP, any web page can find out whether a key, a node or a service exists. Browsers say which site a request comes from (`Sec-Fetch-Site`) only over HTTPS and to loopback addresses, so there unsu cannot tell such a request from one of `curl`. **If you open the API on another address, use HTTPS and turn plain HTTP off** (`ports.http = -1`).

A name under `.localhost` and the node name are only as safe as the resolver that answers for them.

So until there are ACLs keep the API on loopback, or behind a firewall that keeps browsers out too, or use HTTPS with `verify_incoming` and turn `ports.http` off.

## DNS

A server answers names under `domain` (`consul.` by default), and under `alt_domain` if it is set, on port 8600, over UDP and TCP. `<dc>` is the datacenter of the server and may be left out. Capital letters make no difference:

| Name | What it finds |
|---|---|
| `<node>.node.<dc>.consul` | a node |
| `<service>.service.<dc>.consul`, `<tag>.<service>.service.<dc>.consul` | the instances of a service that are not critical, or with `only_passing = true` those that pass all their checks |
| `_<service>._<tag>.service.<dc>.consul`, `_<service>._tcp.service.<dc>.consul` | the same, as RFC 2782 writes it; `_tcp` stands for no tag |
| `<name>.query.<dc>.consul` | the result of a prepared query: the one with this name, else the template with the longest prefix that the name begins with. `only_passing` does not count here, set `OnlyPassing` in the query |
| `<hex>.addr.<dc>.consul` | the address that the 8 or 32 hex digits are |
| `4.3.2.1.in-addr.arpa` and the same below `ip6.arpa` | the node, or else the service, with this address |

The types are A, AAAA, CNAME, SRV, TXT, ANY, PTR, and SOA and NS for the domain itself.

A node, service, tag or prepared query whose name has a space or a letter outside ASCII cannot be asked for, nor can a service with a dot in its name. `service_ttl` in `dns_config` gives services a TTL by name; a key with a `*` at its end is for all names that begin so, and the longest that fits counts.

The answers of a prepared query with `Near` have the order of the distance, all others a random one. `Near = "_ip"` measures from the node that has the address of the client. For DNS that is the resolver which asks unsu, not the program behind it.

**Not there yet:** names under `connect` and `ingress`, and those of another datacenter, are `NXDOMAIN`. Those under `virtual` have an empty answer, as unsu has no virtual IPs. The key `prefer_namespace` has no effect; the log lists such keys at the start.

### Let your resolver ask unsu

**This is the best way.** Let the resolver of the machine or of the network send unsu only the names under `consul.`. It has a cache, which unsu has only as a client agent with [`use_cache`](#dns-with-use_cache), and all other names go on when unsu does not run. Leave DNS on 127.0.0.1 where that resolver runs on the same machine. Without `recursors` a name outside of its domain is `REFUSED`, so do not put unsu into `/etc/resolv.conf` then. The line for dnsmasq was tried with dnsmasq 2.91. Those for unbound were not tried with unsu yet, so compare them with its manual:

```
# dnsmasq
server=/consul/127.0.0.1#8600
```

```
# unbound
server:
  do-not-query-localhost: no
  domain-insecure: "consul"
stub-zone:
  name: "consul"
  stub-addr: 127.0.0.1@8600
```

### Pass other names on

Where there is no such resolver, unsu can ask others for the names that it does not have:

```hcl
recursors = ["192.0.2.1", "192.0.2.2:5300", "2001:db8::1"]
dns_config {
  recursor_timeout = "500ms"
}
```

Each entry is an IP address, with port 53 if it names no other. An IPv6 address with a port needs brackets: `[2001:db8::1]:5300`. A link-local one (`fe80::`) needs the number of its interface and the port too: `[fe80::1%2]:53`. `-recursor` on the command line can be repeated, and those come first.

- **What is passed on:** names outside of `domain` and `alt_domain`, and addresses (PTR) that unsu does not know, once the server has caught up (see "Old answers, and no leader"). A name under `domain` never goes out, there or not, whatever the type. What the first recursor answers goes to the client as it came, also "there is no such name". After any other failure, or none within `recursor_timeout` (2 seconds), the next one is asked, each once. If all fail, the client gets `SERVFAIL`.
- **A node or service whose address is a host name:** unsu asks for the A record of that name and puts it beside the CNAME or the SRV record, for at most 8 names of an answer. If the recursors do not know it, the CNAME stands alone, as without `recursors`.
- **Every query goes out.** unsu keeps no answer, so the recursors should have a cache. Only a failure is kept: if no recursor had an answer, the same question is `SERVFAIL` for another 5 seconds, also if a recursor is back by then.
- **A dead first recursor makes each query wait** for its `recursor_timeout`, as unsu does not remember who failed. So name only resolvers that run, and set `recursor_timeout = "500ms"`, as above. `recursor_strategy = "random"` begins with another one each time, so only a part of the queries wait. The log names each recursor that does not answer, or answers with a failure and which, at most once a minute.
- **All recursors together have 10 seconds.** unsu warns at the start if `recursor_timeout` times their number is more.
- **Never name a resolver that sends everything to unsu**, such as `127.0.0.53` or a local dnsmasq that asks unsu for more than `consul.`. Those names are then `SERVFAIL`. unsu ends the circle of a query that comes back as it was, if the resolver asks again within 5 seconds. With a longer pause one packet goes round each time, without an end. **It cannot end one in which a resolver changes the name each time**, as by adding a search domain: then only the number of places holds the queries back, and they can go round long after the client is gone. unsu refuses only itself at the start: an address and port that its DNS listens on, and where that is `0.0.0.0` or `::`, every loopback address, `bind_addr` and `advertise_addr`. An `advertise_addr` that is another machine's, as behind NAT, counts too.
- **A recursor sees every name that it is asked, in plain text,** and so does the network on the way: the host names of nodes and, by PTR, inner addresses that unsu does not know are among them. DNSSEC is not checked, and whoever sits on the way can change an answer.

**unsu may then stand in `/etc/resolv.conf`,** if it listens on port 53, since that file cannot name a port:

```hcl
ports {
  dns = 53
}
```

A port below 1024 needs the capability `CAP_NET_BIND_SERVICE`. Know what that means:

- When unsu stops, the machine has no DNS.
- A second `nameserver` line helps with that, but it says "there is no such name" for `consul.` whenever unsu is slow. Programs built with musl, as in Alpine containers, ask both at once and take the first answer, so there it is wrong at any time.
- A container often gets the file of its host. `127.0.0.1` in it is then the container, not the host.

**Who may have names passed on:** clients with an address of an inner network, which are loopback, `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16`, `100.64.0.0/10`, `169.254.0.0/16`, `fc00::/7` and `fe80::/10`. All others get the answers of an unsu without `recursors`: `REFUSED`, and for a host name the CNAME alone. **Machines with public addresses are among those others, which is common with IPv6.** `compat_mode = true` lets everybody in, as Consul does. It also turns off the checks against web pages, see "Web browsers". unsu is then an open resolver, which others find within hours and use for attacks, so set it only behind a firewall.

**Three settings that had no effect before stop the start now:** a host name in `recursors`, a `recursor_timeout` of 0 or less, and a `recursor_strategy` other than `sequential` and `random`. So do port 0 and an address that is no host's, such as `0.0.0.0`, or a link-local one without its interface. `unsu validate` finds all of them, and one of unsu's own addresses if the config names it.

### Old answers, and no leader

- By default (`dns_config.allow_stale = true`) every server answers from its own data, also **without a leader**, and also after a restart in which it has found none yet. The data can then be old.
- `max_stale` limits that: an answer that is older, or whose age is not known, is asked for again at the leader. The default of 87600h is as good as no limit.
- **After its start a server does not say "there is no such name" before it has caught up** with what the leader had. It answers what it finds, and what it does not find under `domain` is `SERVFAIL`, so that a client with a second server in its list asks that one. A type of record that a node does not have is still an empty answer. This takes less than a second as a rule, longer if much is missing, and up to a second more for addresses (PTR). **Without a leader since the start it stays so**, as the server cannot know what it missed. It ends once: a server that is only cut off later answers from its data, also with `NXDOMAIN`. With `recursors` an address that is not known is `SERVFAIL` too until then, also one of the internet, and is not passed on.
- With `allow_stale = false` the leader is asked each time. Without one a lookup waits up to 7 seconds (`performance.rpc_hold_timeout`) and is then `SERVFAIL`. Many programs give up earlier. **While there is no leader, a burst of lookups stops UDP for all**, names outside of the domain and PTR too: the queries that the kernel keeps wait 7 seconds each, 16 at a time. With the 2 MiB of buffer that unsu asks for it keeps some 5450 small ones, by calculation 40 minutes. It ends when there is a leader again.
- A lookup that fails is `SERVFAIL`, never "there is no such name". `a DNS lookup failed` in the log is a warning, at most one a minute; the reason is logged at `debug`, since it can hold the name that was asked for.
- The names of addresses (PTR) always come from the server's own data and can be some seconds old. Right after the start these lookups wait until the names are read for the first time. If the API is busy with many large lists then, they can hold all 16 places (see below): each for up to 10 seconds, and the next ones after them, as long as the API is that busy.

### Limits of DNS

- **Answers over UDP are short.** A client that does not offer more (EDNS) gets at most 504 bytes and 3 records (`udp_answer_limit`, which counts up to 8), others up to 4096 bytes. An answer of one record is never cut below 4096 bytes. **Nothing says that records are missing**, unless you set `enable_truncate = true`: clients then ask again over TCP, where an answer has up to 64 KiB. The order changes with each answer, so the clients spread over all instances. `a_record_limit` limits the addresses of a service over TCP too. That records are missing because of it is never said, also with `enable_truncate`.
- **16 lookups at a time over UDP, and 16 over TCP**, those of all clients together. The others wait. What is too much over UDP is dropped by the kernel, and the clients ask again. A client that floods UDP can so keep the others from it, but not from TCP, and the other way round. There is no limit for a single client over UDP.
- **Of these 16 at most 8 are for large services**, those with 200 instances or more, or with an answer above 64 KiB between servers; prepared queries for them count too, as do all whose template has a `Regexp`, those of a stored query with 1000 or more tags or other values, or with more than 64 KiB of text, and with 1000 nodes or more all with `Near = "_ip"`. **One more is `SERVFAIL`**, over UDP at once, over TCP after a second, for which later queries on the same connection wait too, so that a flood of them leaves the other places and the processor to small names. If many clients ask for such names at the same time, some of them have to ask again. A follower with `allow_stale = false`, which asks the leader each time, learns only from the reply that a service is large, so there such lookups can hold all 16 places: each for up to 10 seconds, and the next ones after them, as long as the leader is that busy.
- **A lookup ends after 10 seconds** with `SERVFAIL`. Those of large services wait their turn with the long reads of the API, see "Limits", so they fail while the API is busy with many large lists. Small names go on, but for that case and for PTR right after the start, see above.
- **A service with thousands of instances is slow over DNS**, as each lookup reads all of them. With 10 000 instances 32 clients at once got 22 answers a second, each after about 0.4 seconds, and a `SERVFAIL` for all else they asked. A lookup of a node takes less than a millisecond, and 1 to 2 while 64 clients ask for the large service without a pause.
- **TCP connections: 64 for a client address, and 1024 for all together**, but never more than an eighth of the files the agent may open. With `LimitNOFILE=1024` that is 128. The next one is closed at once. The log has a warning, at most one a minute. Sixteen addresses can use up the 1024, and a single host often has a /64 of IPv6 addresses.
- **A TCP connection has 10 seconds** for its next query, and as many to take an answer, then it is closed. The queries of one connection are answered one after the other. A query longer than 4096 bytes closes it too.
- **Over UDP a query of more than 1232 bytes is `FORMERR`.** No ordinary one is that long.
- **A flood of small packets over UDP still slows the API**, since nothing holds back who sends them. On a server with two processors 10 000 packets a second for a service of 10 000 instances made a read take some 40 ms and a write some 130, against 1 and 5 without a flood; 1000 a second made it 2 and 17. For a service with 199 instances and some 800 checks, which is seen to be large only once it is read, they made it 55 and 260. **With a CPU quota** (`CPUQuota=`, or the limit of a container) of two processors instead, 1000 a second were enough for 80 and 360. Let only the resolvers reach the DNS port.

- **128 clients can wait for `recursors` over UDP, and 128 over TCP,** but never more than a thirty-second of the files the agent may open each, and half of them for one address. One more gets `SERVFAIL`, over TCP after a second. They hold none of the 16 places, so names under `consul.` go on when all recursors are dead. **A resolver or forwarder in front of unsu is one address:** its 65th query that waits is `SERVFAIL`. With one dead recursor and the default of 2 seconds that is some 32 queries a second for it, with 500 ms some 128. Many programs ask for A and AAAA at the same time, which counts twice. A host counts by address, so one that owns a whole IPv6 network can take all places for other names. `consul.` goes on then too.

### What differs from Consul

unsu follows Consul 2.1.1 here, but for what stands under "Not there yet" and these points:

- **A lookup of an address (PTR) or of the servers (NS) that fails is `SERVFAIL`.** Consul says that there is no such name, or no server, and resolvers remember that.
- **A server that was restarted and has no leader answers from its data**, and what it does not find is `SERVFAIL`. Consul fails until there is one.
- **A server that joins or was restarted says `SERVFAIL` for what it does not find until it has caught up.** Consul says that there is no such name, also of names that exist.
- **Over UDP no answer is larger than 4096 bytes**, whatever the client offers. A single record that is larger gives an empty answer that asks for TCP. Metadata of a node is left out as soon as something does not fit; Consul sends it beside a single address in any size.
- **`udp_answer_limit = 0` leaves up to 8 records**, where Consul sends none.
- **A node whose name has more than 63 bytes** is `<hex>.addr` in SRV answers, and is left out of NS and PTR answers. Consul does not reply at all, not for the other instances of the service either.
- **Metadata of more than 255 bytes** comes as several strings of one TXT record. Consul does not reply.
- **An address that is neither an IP address nor a host name**, such as `10.0.0.1:80`, gives no record. Consul sends it as a name.
- **A service whose address is a name under `domain`** gives that name alone. Consul adds the address behind it.
- **Keys of `service_ttl` have no case**, and a negative TTL is 0. In Consul a key with a capital letter counts for no lookup, and a negative TTL becomes 136 years.
- **An empty `domain`, or one that is no DNS name, refuses the start.**
- **`recursors` serve only clients of inner networks,** without `compat_mode = true`. Consul serves everybody.
- **Queries of type DS for names under `domain` are not passed to `recursors`** but answered as those of any other type. Consul passes them on, and so tells the recursor the names of the inner network.
- **`recursors` takes no host names.** Consul looks them up at the start, and does not start without an answer.
- **An answer of a recursor that is larger than the client takes** comes empty and asks for TCP.
- **A recursor gets no options of EDNS,** such as the client's subnet or a cookie. Zone transfers and classes other than `IN` are not passed on.
- **The client-subnet option of EDNS is ignored**, so it does not change what `Near = "_ip"` means.
- A query of a type that DNS does not know, for a node that is not there, is `NXDOMAIN`, and the operation NOTIFY is `NOTIMP`.
- **TCP has other limits**, see above. Consul closes a connection after 128 queries, or after 8 seconds without one.

### Keep port 8600 off the internet

**A DNS server that everybody reaches can be used to flood others.** The sender of a UDP packet can write any address into it, and the answer goes there: a query of some 50 bytes can draw 4096. unsu has no limit of the answers for each address. It answers no answer, passes names on only with `recursors` and for clients of inner networks (see above), and gives clients without EDNS 504 bytes unless a single record is larger, but that only makes the attack smaller. With sender addresses of its own choice an attacker can also use up any limit of unsu that counts by client, such as the 512 questions of a client agent (see "A client agent"), so that others get SERVFAIL: only a loopback address or a firewall helps against that.

So leave DNS on 127.0.0.1. If other machines need it, name the address of the inner network instead of `0.0.0.0`, and let a firewall pass only those machines:

```hcl
addresses {
  dns = "127.0.0.1 192.0.2.10"
}
```

On `0.0.0.0` or `::` too, an answer over UDP comes from the address that was asked, as most resolvers drop any other. Only a link-local IPv6 address (`fe80::`) answers no client that asks from another kind of address.

## The command line

`unsu <command>` takes the flags and the variables (`CONSUL_HTTP_ADDR` and so on) of `consul`, and prints the same tables. `unsu <command> -h` shows the flags.

| Command | State |
|---|---|
| `agent`, `members`, `info`, `join`, `leave`, `force-leave`, `monitor`, `debug`, `keygen`, `keyring`, `maint`, `rtt`, `catalog datacenters`, `catalog nodes`, `catalog services`, `kv`, `lock`, `operator autopilot`, `operator feature`, `operator raft`, `operator usage`, `event`, `exec`, `watch`, `snapshot save`, `snapshot restore`, `snapshot inspect`, `snapshot decode`, `validate`, `version` | work |
| `services register`, `services deregister` | work with every agent. A service goes to the agent that is asked |
| all other commands of Consul, such as `acl` or `tls` | not there yet: they end with exit code 1 and what they wait for, as in `unsu acl is not supported yet: it needs ...`. Use the HTTP API |

### Address, TLS and token

A flag counts over its variable, and an empty one counts as not given.

| Flag | Variable | |
|---|---|---|
| `-http-addr` | `CONSUL_HTTP_ADDR` | `host:port`, `https://host:port` or `unix:///path`; `localhost:8500` by default. Give the port: without one it is 80, or 443 for HTTPS |
| | `CONSUL_HTTP_SSL` | `true` means HTTPS, whatever the address says |
| `-ca-file`, `-ca-path` | `CONSUL_CACERT`, `CONSUL_CAPATH` | trusted in place of the system's CAs. The file counts over the directory |
| `-client-cert`, `-client-key` | `CONSUL_CLIENT_CERT`, `CONSUL_CLIENT_KEY` | both or neither |
| `-tls-server-name` | `CONSUL_TLS_SERVER_NAME` | the name that the certificate must have, if it is not the host of the address |
| | `CONSUL_HTTP_SSL_VERIFY` | `false` turns the check of the certificate off, without a warning |
| `-token-file`, `-token` | `CONSUL_HTTP_TOKEN_FILE`, `CONSUL_HTTP_TOKEN` | the first of the four that is given counts: `-token-file`, `-token`, then the two variables in this order |
| | `CONSUL_HTTP_AUTH` | `user:password` for a proxy in front of the API. An address with a user in it is refused |

`catalog`, `kv`, `lock`, `operator`, `services` and `snapshot` also have `-datacenter` and `-stale`. unsu servers do not look at tokens yet (no ACLs).

**Use `-token-file`, not `-token`**: every user of the machine can read the command lines of all processes. The same holds for a value: `unsu kv put KEY -` reads it from standard input, and `unsu kv put KEY @path` from a file.

### Proxies

`HTTP_PROXY`, `HTTPS_PROXY` and `NO_PROXY` count, in small letters too, as with Consul. `ALL_PROXY` does not, and `localhost` and loopback addresses are always asked directly.

- **With plain HTTP the proxy reads the token.** Use HTTPS, or name the servers in `NO_PROXY`.
- `NO_PROXY` takes addresses, networks (`10.0.0.0/8`), names with all below them (`example.com`), each with a port if you like, and `*`. **An entry that cannot be read, such as `10.0.0.*`, `169.254/16` or `<local>`, stops a command that would use the proxy**, as it may mean this very server. Consul has no such error.
- The CA files, the client certificate and `CONSUL_HTTP_SSL_VERIFY=false` count for a proxy with an `https://` address too. So a private CA must have signed the certificates of both, and without the check nobody knows who reads the token.
- `-tls-server-name` cannot be used for HTTPS through a proxy: `a TLS server name cannot be used through a proxy: set NO_PROXY`.

### Keys and values

`unsu kv put`, `get`, `delete`, `export` and `import` do what those of `consul` do, but for this:

- **`kv delete -recurse` without a key, or with an empty one, is refused.** Consul deletes every key then, as with `-recurse "$X"` when `X` is not set. `kv delete -recurse /` deletes all.
- **`kv import` reads and checks everything first.** A wrong value or key anywhere means that nothing is written. If the server refuses a key or is lost on the way, the keys before it stay, and the error says how far it came: `stopped at app/c: 2 of 5 entries were imported`. To run it again does no harm if nobody else writes these keys. After Ctrl-C there is no such count, nor with `services register` and `deregister`: what was shown was done, and one more may have been. It also goes on to its end if nobody reads its output any more.
- `kv put -base64` with a wrong text writes nothing. Consul writes what it could decode, and says so with exit code 0.
- A key with `//`, or with `.` or `..` between slashes, is refused: the server would take another key for it. `kv put -acquire -release` is refused too, where Consul does the first only.
- `kv put -cas` beside `-acquire` or `-release` is refused. Consul looks at `-cas` only, takes no lock and says `Success!`.
- `kv put -modify-index=N` without `-cas` is refused, as with `kv delete`. Consul writes without a condition then.
- **`kv export` and `kv get -recurse` or `-keys` fail if it is not the KV that answers**, as with a wrong address. Consul gives an empty list, and so an empty backup, with exit code 0.
- `kv export` names on standard error each key that `kv import` and `kv put` cannot write: a transaction can store such as `a//b` or one with a tab, and the server refuses them in a path. It also names a key with U+FFFD (`�`): JSON has that in place of bytes that are no UTF-8, so the key in the store may be another one. The exit code stays 0. Take these keys out before you import the file. One with `//`, `.` or `..` stops `kv import` before it writes anything. One with a tab or another character that cannot be printed is refused by the server, so the import stops there, and the keys before it are written.
- `kv get -detailed` leaves tabs and form feeds as they are, Consul puts blanks and newlines there.

**`The write may have been done: read before you write again.`** This line stands below an error if the command cannot know what became of the write: the connection broke, no answer came, or the server lost its leader. Read the key with `unsu kv get -detailed KEY` and see whether the value is yours. To put or delete it again does no harm if nobody else writes this key; otherwise use `-cas -modify-index=N` with the `ModifyIndex` that you read before. After `-acquire`, look whether `Session` is yours. An error without this line has as a rule changed nothing, but for the entries that `kv import` counts; after a 500 look all the same, since `unsu` does not know every text of a Consul server.

**`cannot write to standard output`** does not mean that nothing has changed: a full disk under the output stops the text, not the write. If it was done, the next line is `The write was done.` or, for `kv import`, the number of entries.

More is under "Writes that fail" below.

### Snapshots, maintenance and keys

`unsu snapshot decode`, `maint`, `rtt` and `keygen` do what those of `consul` do, but for this:

- **`snapshot decode` prints `hidden` in place of secrets**, and Consul prints them: private keys (also that of the Connect CA), tokens and passwords, the headers and the body of a check, what follows the `?` or `#` of a URL, or the whole of it if it has an `@`, and in a free text, such as the output of a check, all from the first URL on. In free maps, such as the metadata or the config of a proxy or a CA, only what has the name of a secret and any text with a PEM private key is hidden, and the arguments of a script (`ScriptArgs`) are shown as they are. **Read the output before you pass it on**: unsu cannot know a secret in the path of a URL (the address of a webhook, for one), in an address such as `user:password@tcp(host)/db`, or in a free text without a URL, and shows it. Of records of a type that unsu does not know it prints the size only. Nothing is printed of a file that is cut or damaged.
- `maint -enable -reason=...` while the maintenance is on replaces the reason; the same holds for the HTTP API of an unsu agent. In Consul the first reason stays, though it says `Node maintenance is now enabled`.

### Join, leave and the log

- **`PUT /v1/agent/leave` ends the agent for everybody who may write to the API**, as in Consul, and nothing but a start brings it back. `block_endpoints = ["/v1/agent/leave", "/v1/agent/join", "/v1/agent/force-leave"]` closes the three. The answer comes once the agent is out of its cluster; it then ends with exit code 0, so a service manager that restarts only after a failure does not start it again.
- `join`, `force-leave` with `?wan`: a bare one means yes, `0` and `false` mean no. In Consul it is the other way round; with `compat_mode = true` unsu does the same.
- A `join` ends after 30 seconds with a 500, also if the name has more addresses that were not asked yet: join by an address that answers. Members that it found until then stay.
- `force-leave` of a member that lives has no lasting effect, as the member answers that it is there. If it joined only a moment ago it can stay `leaving` (gossip.md §13.3, in Consul too): wait some seconds after a join, or ask again. After a `force-leave` of the last server that a client agent knows, the agent goes to another cluster in the same gossip pool, if there is one.
- **`unsu monitor` does not hold up the agent.** Who reads too slowly gets a line that says how many are missing, and who takes nothing for 60 seconds is cut off. 16 can read at once, the next one gets a 429. Any level can be asked for, whatever the agent's own log shows. `?logjson=false` is text; in Consul any value means JSON.

### Debug

`unsu debug` writes the archive that `consul debug` writes, with the same files, but for this:

- **Tokens, keys and passwords are `hidden` where their name says what they are**, by the rules of `snapshot decode`, in the JSON files and in the log, and so are all arguments of scripts. A line of the log, and any other text in the JSON files, ends at the first word that names one, and at the query of a URL; the lines after it are `hidden` up to the next one with a time and a level. unsu agents log none; an agent of Consul logs the tokens that it does not know. **Look into the archive before you pass it on**, all the more one of a Consul agent: what has no such name is kept, and so are names, addresses and the metadata of nodes.
- There are no profiles: an unsu agent has none, and of a Consul agent `unsu debug` takes none, `enable_debug` or not. The warning about them is that of Consul.
- It ends early if the agent ends, if the files would have more than 512 MiB, or if fewer than 64 MiB and the room for the archive are left on the disk. What is there is then in the archive, standard error says why, and the exit code is 1. After Ctrl-C, SIGTERM and SIGHUP, as when an SSH session ends, it is 0, as in Consul. With `nohup` it goes on. An answer that is refused, or that has too many values to be read safely (the members of more than some 25 000 nodes), is a warning, and its file is missing.
- Nothing is overwritten, also if it appears during the run. If the archive cannot be made, as on a file system without hard links, the files stay and the error names their directory: `-archive=false` writes no archive. After a `kill -9` a directory `NAME.tar.gz.PID.part` is left; remove it.
- `-since` is refused: it starts another program.
- `ports.json` names the TCP ports of the agent that take a connection at the address that `-http-addr` names, and those that do not.

### Services and operator

`unsu services` and `unsu operator` do what those of `consul` do, but for this:

- `services register` looks into every file before it registers anything. A key that no service has, a value of the wrong type or a wrong duration is refused, with the file and the place, and so is `namespace`. A `check` or `checks` beside the services belongs to the config of an agent: a warning says that it is not registered. A `weights` with one of its two values gets 1 for the other. A `token` in the file is not sent, as in Consul: use `-token-file`. If the agent refuses a service, the services before it stay registered; their names are on standard output, and if that cannot be written, their number is on standard error. `services deregister FILE` looks at every ID before it takes the first service away.
- A flag that describes a service beside a file is refused, not only `-name`: what it says would be lost.
- `operator autopilot set-config` changes only what its flags name. If somebody else writes at the same moment, it changes nothing, says `Configuration could not be atomically updated, please try again` and ends with exit code 1, as in Consul.
- An argument that is no flag is refused by `set-config`, `remove-peer`, `transfer-leader`, `get-config` and `state`: `transfer-leader ID` without `-id=` would make any server the leader.
- `operator raft list-peers -stale` without a leader shows a number near 2^64 under `Trails Leader By`, as in Consul: there is no index to compare with.
- `transfer-leader -id=` with an empty ID, as of `-id="$X"` when `X` is not set, is refused. Consul lets any server lead then. Without `-id` unsu does so too.
- After a lost answer to `remove-peer` or `transfer-leader` look at `unsu operator raft list-peers` before you try again. `Success` of `transfer-leader -id=ID` means that this server leads.
- `services register`, `services deregister`, `remove-peer`, `snapshot restore`, `kv put`, `kv delete` and `kv import` fail if the answer is not that of an agent, as that of a gateway or of a wrong address. Consul takes any 200 for a success.
- `autopilot set-config` and `get-config` fail if the server leaves a field out, and name it. `set-config` writes all fields back, so a missing one would become 0.

**Feature gates.** `unsu operator feature list` shows the two gates of Consul 2.1, `set NAME enabled` changes one. unsu does nothing by them: they are for Consul agents in the cluster. Flags of `set` may stand behind its arguments, as in Consul.

- **First update all servers, then set a gate.** An older unsu server skips that entry of the Raft log without a word, and then it has another state for good. So the leader answers 503 `no feature gate can be set now: ...` unless each server of the datacenter says in its tag `unsu_log` that it can apply the entry, also one that is down or has only just joined. Different builds beside each other are no hindrance as long as all can. A server of Consul in the same gossip pool has no such tag and blocks it too. A server that is gone for good does so until `force-leave`. A change of these counts after about 2 s.
- **Once a gate is set, no server may run an older version of unsu:** not a new one, and not one that was down and comes back. Nothing keeps it out: it joins, and the leader logs an error that names it. It then has another state if it skipped such an entry, and nobody sees the difference. Take it out with `operator raft remove-peer`, remove its data directory, and start it with the version of the others.
- A snapshot takes the gates along, to Consul 2.1 and from it.

**Usage.** `unsu operator usage instances` counts nodes, services and their instances. Any server answers from its own state; with `?consistent` the leader does, where a follower of Consul answers 500. `-all-datacenters` shows one datacenter, as unsu has no more yet. `Billable` are all instances but `consul`, proxies and gateways; unsu costs nothing.

### The gossip keys

`unsu keyring` and `/v1/operator/keyring` list and change the keys of the gossip, in the WAN pool and in the LAN pool, while all agents run. A change is kept in `serf/local.keyring` and `serf/remote.keyring` below the `data_dir`, and these files count over `encrypt`: a reload or a restart with the old key in the config does not bring it back. With `disable_keyring_file = true` a change lasts only until the restart, so write the new key to the config too.

**To replace a key**, go on only when a step has ended with exit code 0:

1. See that every agent is alive: `unsu members` and `unsu members -wan` show no `failed` one. `unsu keyring -list` then shows the old key at all nodes, as `[5/5]`.
2. `unsu keygen`, then `unsu keyring -install=<new key>`. `-list` must show it at all nodes.
3. `unsu keyring -use=<new key>`. `-list-primary` must show it, and only it, at all nodes.
4. `unsu keyring -remove=<old key>`.
5. Put the new key into `encrypt` of every config, for the agents that are yet to come.

A key on the command line is seen by every user of the machine and stays in the history of the shell. The HTTP API takes it in the body: `POST` installs, `PUT` uses and `DELETE` removes `{"Key": "..."}`.

- **unsu looks before it changes.** `-use` is refused if a node that answers does not have the key, `-remove` if one still encrypts with it, and then nothing is changed anywhere. Consul carries it out at the other nodes, which can split the cluster.
- **With servers of unsu, run each step at every server**, with `-http-addr`. Each is alone in its WAN pool until WAN federation, and a server that was not asked keeps the old key there (`serf/remote.keyring`). Its LAN pool is changed already, and to do a step twice does no harm. Servers of Consul need it once.
- **A node that does not answer is named, and stops nothing.** All others have made the change by then, but the answer is a 500, as in Consul, and the command ends with exit code 1. Bring the node back, or take it out with `force-leave`, and repeat the step before you go on; to repeat one does no harm. A node that is alive and never answers has `encrypt_verify_incoming` or `encrypt_verify_outgoing` off or no `data_dir`, see "What it needs"; a `-use` goes on without it.
- **A node that is `failed` is not asked, not counted and not named**, as in Consul: the change succeeds without it. That is why step 1 comes first, and why `[5/5]` must be the number of your agents. If the key was replaced while a node was down, it starts with its old one and stays outside. Stop it, remove both keyring files, set `encrypt` to the new key and start it.
- `-list` with a node that does not answer prints the keys of the others, names the node on stderr and ends with exit code 1. Consul prints only the error. `GET /v1/operator/keyring?partial` does so over HTTP, with `Errors` and `Silent` in each pool; without `partial` it is a 500 as in Consul.
- **One operator at a time.** A server carries out one operation after the other, and 8 can wait; the next gets a 429. But two servers do not know of each other, and a check and its change are two steps: if one operator removes the key that another just begins to use, nodes can be left without a common key. Look at `-list` and `-list-primary` before each step.
- A change that was begun goes to its end, also if who asked goes away. One that still waits for its turn does not begin then. After a lost answer look at `-list`. If the server stops in the middle, a part of the nodes can have the change: repeat it.
- With another datacenter in the WAN pool unsu changes the keys of the WAN pool and of its own LAN pool. The other LAN pools it does not reach yet: each has a line with an error that says so, so the answer is never a full success. Ask an agent in each datacenter. `-local-only` lists the own LAN pool alone, also with `-list-primary`, which Consul refuses.

**What it needs.** unsu asks for keys, and answers with its own, only with `encrypt_verify_incoming = true` and `encrypt_verify_outgoing = true`, which are the defaults, and with a `data_dir`. Else the error names what is missing. Consul answers without them too, so during a move of a cluster to encryption, with the two off, `unsu keyring` does not work. Turn both on everywhere first.

**A recorded change can be replayed to a new node.** Each node keeps in its snapshot, in the `data_dir`, how far it has seen the queries of the cluster, and does not take an old one again. A node without a snapshot, as a new one or one whose `data_dir` was emptied, does not know that yet: who has recorded the packets of an earlier change can have it made there once more, as long as the node has the key that they are encrypted with. So remove an old key, and do not use it again.

**Who can have the keys.** Whoever has one reads and writes the gossip. So over HTTP the listing counts as a write too:

- Only the machine of the agent is answered. Others need an entry in `http_config.allow_write_http_from`, which then holds for the listing too, or get a 403.
- On every address the `Host` must be an IP address, `localhost`, a name under `.localhost` or the node name, and no web page of another site gets an answer. With a DNS name of the agent this is a 403.
- **A proxy on the same machine that sends a `Host` like `localhost` or an IP address opens the keys to all its clients**: to unsu each of them is this machine. The same holds for a proxy on another machine that `allow_write_http_from` names. Close `/v1/operator/keyring` in the proxy, or with `block_endpoints = ["/v1/operator/keyring"]`, which closes it for `unsu keyring` at this agent too.
- `compat_mode = true` turns all of this off.

**Over port 8300**, where a client agent and `unsu keyring` beside it ask their server, a server gives the keys and changes them only for:

- who has shown a certificate of your CA, with `verify_incoming = true` in `tls.internal_rpc`. That of any client agent is enough;
- without it, its own machine, and the address of a member of its LAN or WAN pool that has neither left nor failed;
- everybody, with `compat_mode = true`, as Consul does.

All others get an error that names `tls.internal_rpc.verify_incoming`, and the log has a line, at most one a minute. An agent behind NAT, or one with several addresses that dials from another one than it advertises, is refused too. Only its keyring command fails: run it on a server, or set `verify_incoming`.

Without TLS this stays open: every process on the machine of a member can have the keys, and who can listen in on the way between a client agent and its server reads them. Run `unsu keyring` on a server then. A member is known by its address alone: if datacenters use the same private addresses, a machine here with the address of a server there is let in too.

No key is in an error text or in the log.

### Locks

`unsu lock jobs/backup 'tar -cf "$FILE" /srv && sync'` waits until nobody else holds the lock `jobs/backup`, runs the command, and gives the lock back. With `-n=3` up to three may hold it at once (a semaphore). `consul lock` and `unsu lock` keep each other out if both use the same prefix and the same `-n`.

**Write the command as one quoted word.** All words behind the prefix are joined by blanks and run by a shell, as with Consul: `unsu lock x sh -c 'echo hi; exit 3'` prints an empty line. With `-shell=false` the words reach the program as they are.

**What it promises:** as long as the lock can be shown to be held, the command runs, and before somebody else can have the lock, it is ended:

- `unsu lock` renews its session every 5 s, and the lock counts as held for 15 s from the sending of the last renewal that succeeded. If none succeeds, the command gets SIGTERM after 10 s and SIGKILL after 15 s, even if the agent just does not answer. If the lock is lost at once, as when somebody ends its session, it is SIGTERM at once and SIGKILL 5 s later. If a program hangs in the kernel, as on a dead network disk, each of the two can come up to 5 s later. A line on standard error says so.
- These signals, and SIGINT, SIGTERM and SIGHUP to `unsu lock`, go to the command and all that it started, also in process groups of their own, as `timeout` and `set -m` make them, but for what stands under "What it does not promise". A second signal to `unsu lock` kills at once.
- If `unsu lock` itself is killed, with SIGKILL or for want of memory, a second process, `unsu lock-guard`, ends the command in the same way. The lock is free up to 45 s later. Only if it is killed in the very moment in which it starts the command, one that leaves its process group (`timeout`), or that has `-pass-stdin`, can go on.

**What it does not promise:**

- **The work itself is not protected.** A command has up to 5 s after the loss, and a request that it sent before can arrive later still. Where that does harm, the target has to check too, for instance by `?cas=`.
- Work that the command hands on gets no signal: to a service with `systemctl start`, to a container, or to a process that has left it for good, such as a daemon or one started with `setsid -f`. With `-pass-stdin` neither to a program that ignores SIGTERM and goes on by starting itself again and again. Neither do processes that it leaves in the background when it ends in order: they go on without the lock.
- A program that blocks SIGTERM (not one that ignores or handles it) for more than about a quarter of a second, or less on a busy host, and then starts another one in a process group of its own, can leave that one at work without the lock. A shell blocks it only for a moment at each start, and `unsu lock` waits for that. One that blocks SIGTERM for good holds up the SIGTERM for the others, mostly for about a second, and longer only where one look at all processes of the host takes more than some 45 ms. SIGKILL does not wait for that, so they have less time to end.
- **A command that runs as another user, as through `sudo`, may get no signal** if `unsu lock` does not run as root. `unsu lock` names the processes that are still running on standard error. After a loss it ends then, and they go on without the lock. After a signal to `unsu lock` it keeps the lock until they have ended; one more signal gives it up, and then too they go on without it.
- A command that asks for something at the terminal, as `ssh` and `sudo` do for a password, needs `-pass-stdin`. Without it `unsu lock` ends the command, gives the lock back and says why. It does not notice this if the command has a process group of its own, as in `timeout 60 ssh ...`: that waits, with the lock, until `timeout` ends it.
- **With `-pass-stdin`, a terminal that closes can leave a part of the command at work without the lock**, as when an SSH connection breaks: a program in a process group of its own, as `timeout 3600 tar ...` makes one. Write `timeout --foreground` then.
- If the host was suspended for longer than the lock lasts, the command can run for up to 0.25 s after it wakes up, until `unsu` sees it.
- **Never send SIGSTOP to `unsu lock` alone**: nothing renews the lock then, and nothing ends the command. Ctrl-Z has no effect for this reason. The same holds if somebody kills both `unsu` processes with SIGKILL, as `pkill -9 -f unsu` does.
- **Use `-n=1` and a larger `-n` never at the same prefix.** Nor different numbers: the second one is refused, but `-n=1` can take the lock in the same moment in which a semaphore begins.
- **Before `snapshot restore`, end what runs under a lock.** The servers forget the locks and their times of protection then, and somebody else can enter at once.
- **Do not touch the keys below the prefix by hand.** If somebody deletes those of a semaphore, others can enter at once, while the command still has its 5 s.
- **A semaphore that `consul lock` shares can hold one too many** when the agent of a holder dies: Consul gives the place to the next one at once, though the command of the dead holder's machine may still run for some seconds. With `unsu lock` alone, or with a lock (`-n=1`), this does not happen.

**The exit code is 0 even if the command failed, or if the lock was lost.** In a script use `-child-exit-code`: then a command that failed, or that the loss ended by a signal, is 2. It is 1 if there was no lock (as after `-timeout`), if the lock could not be given back, or if the command could not be ended or asked at the terminal without `-pass-stdin`. A signal during the wait is 0 too, though the command never ran. So let the command itself write down that it is done if that matters.

### Events

`unsu event -name=deploy v42` sends an event with at most 512 bytes, name and payload together, to the agents of the datacenter. Each of them lists the last 256 (`/v1/event/list`, `unsu event` has no list of its own).

- **An event can be lost**, in Consul as in unsu: of 40 events at the same moment one node missed up to 5. What must arrive belongs in the KV store.
- An agent that starts or joins lists no events from before.
- `-service` is compared with the **ID** of a service, not with its name. `-node`, `-service` and `-tag` are regular expressions as Consul reads them. A pattern that unsu cannot read in the same way is refused, and never means something else. `\p` and `(?i)` can differ for letters that Unicode added in the last years.
- A node on which the filters of one event search for more than 250 ms, or where an ID or a tag has more than 16 KiB, does not take part and logs so. In doubt a node does not take part.
- A pattern that is new costs every agent some milliseconds. Many events with ever new patterns, some hundreds a second, keep a core of each agent busy, and then agents lose events, also those without a filter and those of `exec`. The log says so once a minute.

### Watches

The agent runs the `watches` of its config, at most 256, and `unsu watch` runs one from the command line. When something has changed, the handler is called: a program gets the new state as JSON on standard input and the index in `CONSUL_INDEX`, an `http` handler gets it as a `POST`.

- **Standard input is data, never a command.** Whoever may write a key, a service or an event chooses what stands there: do not pass it on to a shell.
- A handler may run for 1 hour, then it is ended. After a minute the log names the watch that still runs. At most 16 programs run at once.
- A handler may leave a program in the background (`app &`). Once the handler itself has ended, the watch goes on after 5 seconds at most, and what it left runs on, also after a reload or a stop of the agent. What it writes is thrown away. **From the 65th at once, and once the agent has stopped, a write fails, which ends most programs**: redirect its output with `setsid nohup app >/dev/null 2>&1 &`.
- After a `kill -9` of the agent its handlers run on without a limit, and the agent that starts again can run one a second time beside the old one. A systemd unit ends what is left, unless you set `KillMode=process` or `none` in it.
- After an outage of the servers a handler runs only if the state is another one than at its last run.
- The handler of an `event` watch gets all events that the agent still knows when the watch begins, so at each start of the agent and when the watch is new after a reload; then only those since its last run.
- A wrong `-filter` shows as an error on standard error that comes again and again, as with Consul: the answer is the same as that of an outage.
- `http` handlers use the CAs of the system and never the certificate of the agent, even with `enable_agent_tls_for_checks`. They send an `Accept` header, which those of Consul do not.
- `connect_roots` and `connect_leaf` come with Connect. `unsu watch -type=agent_service` is refused.

### Commands on many nodes

`unsu exec uptime` runs a command on every agent that allows it and shows the output. Read "Who can make an agent run something" first.

- **`exec` is off.** An agent runs commands only with `disable_remote_exec = false` in its config, and a reload does not change that.
- **Everybody who may read the KV store can read the command and its output** while it runs: no place for a secret. The log of the agent has the session, who asked if that is known, the times and the exit code, but never the command.
- An agent runs 4 commands at once; the fifth gets the exit code 255 with the reason as its output.
- Of the output the first 1 MiB of each node is kept; the command itself goes on to its end. After 24 hours it is ended.
- **A command ends with its session:** when `unsu exec` ends, at SIGINT, or when the agent has had no answer from a server for 10 minutes. Agents of Consul let it run to its end. To let something run on, detach it: `setsid nohup COMMAND >/dev/null 2>&1 &`.
- A command ends only when nobody holds its output: `app &` keeps it running, and Ctrl-C ends `app` too. Use `setsid nohup app >/dev/null 2>&1 &`; what runs so goes on after the command ended, and SIGINT does not reach it.
- A command that is silent writes a key each `-wait`, and each of them is a Raft entry: give `-wait=10s` or more for hours. Less than 100 ms is refused.
- A program that starts slowly, as from a network drive that has slept, needs a larger `-wait`: else `unsu exec` gives up before the first sign of life, and the command is ended.
- After a `kill -9` of the agent its commands run on without a limit and without an end with their session. A systemd unit ends what is left, unless you set `KillMode=process` or `none` in it.
- A script on standard input has at most 390 KB. Without `#!` `/bin/sh` runs it.
- On a terminal control characters in the output are shown as escapes, but for tab and line feed. `| cat` shows the output as it is, with its colours.
- While a pager holds up the output, `unsu exec` hears SIGINT only once the pager reads on or ends.
- `-stale` has no effect.
- **If no node took part the exit code is 0**, as with Consul, and a line on standard error says so.

### Exit codes

| Code | Meaning |
|---|---|
| 0 | done. `catalog nodes` and `catalog services` without a match too, with a line on standard error |
| 1 | an error, with its text on standard error; also a missing or unknown word after `catalog`, `kv`, `operator`, `services` or `snapshot` |
| 2 | `members` has no member to show, for instance with `-status=failed`. It prints nothing. Or the command of `lock -child-exit-code` failed, or that of `exec` on a node, or it did not end there |
| 127 | no command, or an unknown one |
| 141 | whoever read the output had gone before all of it was written, as `head` can be in a pipe |

### Check a config

`unsu validate <file or directory>...` reads files as `unsu agent` does. Give it all of them at once, as they are checked together. It ends with 0 or 1, prints warnings and the keys that have no effect yet to standard error, and with `-quiet` nothing if the config is valid. It names only the first problem: run it again after each correction.

**`Configuration is valid!` does not mean that the server starts.** Only the start finds:

- certificate files that are missing or cannot be read, and `verify_incoming`, `verify_outgoing` or `verify_server_hostname` without them (a client agent needs none for `verify_outgoing`)
- an `encrypt` key of a wrong length, a `node_id` that is no UUID, a `domain` that is no DNS name, and an unknown `log_level`
- a `retry_join` with `provider=`, as unsu has no cloud auto-join
- a check for a service (`service_id`) that is in none of the files: it can have been registered over the API, so `validate` only warns
- services and checks of the files for which there is no room beside those that were registered over the API, as `validate` does not know what is stored: all together have some 32 MiB
- several private addresses, or none, with neither `bind_addr` nor `advertise_addr` set
- an address that the machine does not have, or a port that another program holds
- a listener on `::` beside one on an IPv4 address with the same port, as it depends on the system whether both can run
- a `data_dir` that is not there yet and that the agent has no right to make, or one whose files it cannot use

It only looks: a `data_dir` that is missing is not made, and no port is opened. Run it as the user of the agent, as another one may not get to the `data_dir`.

It does not say either that other users can read a file with secrets in it: the agent logs that at its start.

### What differs from Consul on purpose

- **Redirects are not followed**, they are an error that names the target. The token would go there too.
- **A command does not wait forever**: 10 s for a connection, 60 s for an answer.
- Enterprise flags with a value (`-namespace`, `-partition`, `-segment`), and the variables `CONSUL_NAMESPACE` and `CONSUL_PARTITION`, are refused before anything is sent.
- Output that cannot be written, as on a full disk, is exit code 1. Consul ends with 0.
- Control characters in names, tags and error texts are shown as escapes, such as `\x1b`, so that nobody can steer your terminal with the name of a node.
- `members -wan` shows only the server that is asked: the servers of a datacenter do not join over the WAN port yet, which comes with WAN federation. Those of Consul find each other there, and each shows them all.
- `lock` ends its command when the agent does not answer, and not only when it answers that the lock is lost. Consul lets it run on, and somebody else can have the lock meanwhile.
- **After the crash of a holder a place in a semaphore is free 15 s later** than with Consul, some 45 s after the crash if the session has to run out. A lock takes as long with both.
- `lock` sends its signals to the command and all that it started, and SIGHUP too. Consul ends only the first process, which is the shell, and with SIGHUP none. The command is not in the process group of the terminal, but for `-pass-stdin`. So a command that asks at the terminal needs `-pass-stdin`, which Consul does not ask for.
- `lock` leaves no session behind after `-timeout`, and `-timeout` also counts for an agent that does not answer. The session is called `unsu lock at '<prefix>'`, without the words of the command: every reader of the sessions sees the name, and a password can be among them.
- `version -format=json` has Consul's version in `Version`, for the tools that compare it, and its own in `UnsuVersion`.
- `validate` refuses the old names of the ACL keys, such as `acl_datacenter`, as `unsu agent` does. Consul takes them.
- `validate` refuses a service or check that `unsu agent` would not start with, for instance a service without a name. Consul takes that one in `validate`, and then its agent does not start.
- `validate` names only the first problem of a config, Consul names several at once. Its warning about `bootstrap_expect = 2` has words of its own.
- `members -status` takes the regular expressions of [Rust's `regex`](https://docs.rs/regex/latest/regex/#syntax). They are those of Go but for a few forms, such as `\Q…\E`, which are refused.

## Writes that fail

**A write that ends in a 500, in a closed connection or in a timeout of the client may have been done all the same**. `No cluster leader`, for instance, can also mean that the leader took the write and lost its place before it could answer. **`no commit within the propose timeout; the write may have been done`** comes from a leader that is there, but had not finished the write after 7 seconds (`performance.rpc_hold_timeout`): mostly it has more writes than it can do, or a slow disk, and the write is often done a moment later. If a leader with too much to do did not even begin, the answer is `No cluster leader` too, and that write was not done. Any other error has changed nothing. After a 500:

- To put or delete a key, or to register or remove a node, service or check, again does no harm if nobody else writes the same: the end is the same as after one write.
- Where others write too, use `?cas=` with the `ModifyIndex` that you read. If the first `PUT` was done, the second answers `false` and changes nothing. Then read the key to see whose value it has.
- A session that is created again exists twice. Give it a `Name`, and look for that in `/v1/session/list` first. A prepared query with a `Name` cannot exist twice: if the first try was done, the second fails with `aliases an existing query name`. Names that differ only in capital letters are the same.
- **A transaction** can be sent again if each of its operations that write is a `cas` or a `delete-cas` with the index that you read: if the first try was done, the second changes nothing, and is a 409 if there is a `cas` in it. Without them it writes twice. Asked through a follower it can also end in `RPC call timed out` after the leader has applied it, and the text does not say so.
- **`DELETE /v1/operator/raft/peer`** waits up to 5 s for another change of the Raft configuration, mostly one by autopilot, and then answers 500 `a Raft configuration change is in progress; try again`; nothing was changed. The answer is the same if the wait was shorter, but the address in `?address=` belongs to another server after it, or to none because the server has moved. The same holds for `unsu operator raft remove-peer`. **Two removals at once are both done**, one after the other: of three voters one is left, and it stands no failure. Look at the configuration between them. Asked through a follower, it answers 500 `rpc error making call: the leader changed during the call` if the leader is lost meanwhile and the follower cannot see that the server is out of the Raft configuration. If it can, as when the leader itself was removed, the answer is a 200. After this 500, and after `No cluster leader`, the removal may have been done: look at `/v1/operator/raft/configuration` before you try again.
- Read with `?consistent` to see what is there. `?stale` can show the state before the write.

**`POST /v1/operator/raft/transfer-leader`** answers a 200 only when the server that you named leads. Without `id` the leader chooses one that is healthy and has the most of the log. While one call looks for a server that answers, up to 15 s with a `raft_multiplier` of 5, another one is refused.

- With two or three voters it takes a moment, and up to 10 seconds more (2 × `raft_multiplier`) right after an election. With more voters it takes some 11 seconds at the default `raft_multiplier` of 5.
- Writes and consistent reads wait until the new server leads. The usual ones of three servers do not notice it. With more voters they wait those 11 seconds, and then some fail with `No cluster leader`, as they wait no longer than 7 seconds: so choose a quiet moment.
- **Some writes fail with `rpc error making call: the leader changed during the call`** instead of waiting, a few in a transfer if there are many clients. Such a write had gone out to the old leader and may have been done: read before you repeat it. One that had not gone out yet is sent to the new leader.
- The leader first asks the server whether it can take over. If there is no answer in 5 seconds, because it hangs or is down, the answer is a 500 `leadership transfer timeout`, and no write has waited. One that is known as failed is refused at once. Without `id` a server that hangs costs these 5 seconds too, even if another one answers, and then that one leads.
- A large restore or a change of the servers that is under way is finished first, for which writes wait up to 5 seconds more. If it takes longer, nothing is changed and the answer is the same 500.
- If it stops just after that answer, writes wait for at most 5 seconds longer. Then the old leader goes on and you get the same 500. **The server may still take over later**, when it runs again. If a third one leads, the 500 names it.
- After a transfer that failed the leader refuses the next one for some seconds and says for how long. **Anybody who may call the API can start one again after that**, and with more than three voters the writes then wait for about half of the time. A script should not try again in a loop.

`PUT /v1/internal/service-virtual-ip`, which consul-k8s calls for its transparent proxy, always answers a 200 with `"Found":false` and stores nothing: unsu has no virtual IPs for services yet.

Four things are different from Consul for a program that writes:

- **A request that is cut off never writes.** Consul carries out a registration or a transaction if the JSON that arrived happens to be complete; unsu answers `unexpected EOF`. A `DELETE` has no body to wait for, so it is done as soon as its headers are there.
- **A transaction keeps every field of a service.** Consul drops `Ports`, `AI` and `Connect` there without a word. unsu stores them and checks them as `/v1/catalog/register` does, so it can refuse one that Consul takes.
- **A body that is sent in chunks closes its connection.** The answer has `Connection: close`, and the next request needs a new connection, on HTTPS with a new handshake. Let a program that writes often send a `Content-Length`.
- **A key that is there twice, with an object or a list as the second value, is a 400.** Consul merges the two.

**A KV key with a blank in front or behind is refused**, as Consul does: a 500 on `/v1/kv`, for reading and deleting too, and a 400 in a transaction, `invalid key name, leading/trailing spaces are not allowed`. unsu stored such keys before. They stay in the data, in backups and in restores. Find them with `GET /v1/kv/?keys`, and read or delete them as a prefix, where `%20` is the blank: `GET /v1/kv/trail%20?recurse`, `DELETE /v1/kv/trail%20?recurse`. **That takes every key that begins so**, so look with `?keys` first.

## Backup and restore

```sh
unsu snapshot save /var/backups/unsu/today.snap
unsu snapshot restore /var/backups/unsu/today.snap
```

**Backup**

- **Look at the exit code.** 0 means that the file is whole, that its checksums are right and that it is on the disk under its name. After any other code the file is the old one, byte for byte, or not there if there was none; the reason is on standard error. There are three exceptions: code 141, when nobody read the output (see "Exit codes"); `The snapshot was saved.`, when it could not be written; and `Error syncing the directory`, when a crash may undo the last step.
- The snapshot is written to `FILE.unverified` beside `FILE`, which needs the room for both, and takes its name only at the end. After an error, Ctrl-C or a SIGTERM the part is removed. After `kill -9`, a SIGHUP or a crash it can stay: **a file that ends in `.unverified` is no backup.** The next save to the same `FILE` removes it, unless it belongs to another user, as after a `sudo`: then `permission denied` comes each time, and you must remove it by hand, if no save runs.
- The file belongs to the user who runs the command and has the rights 0600, whatever the old one had. A link in the place of `FILE` is replaced, not followed. While one save to a `FILE` runs, a second one is refused at once, with exit code 1, and does not disturb it. This goes by a lock on `FILE.unverified`. On a file system without locks, as some network ones are, the second one takes the place of the first, which then ends with an error; `FILE` stays whole there too, but saves that overlap all the time never make a backup.
- A `FILE` that is a directory or a link to one is refused. The directory of `FILE` must be readable too, not only writable, as it is synced at the end.
- A cron job, with a file for each day of the week:

  ```
  15 3 * * * backup unsu snapshot save /var/backups/unsu/$(date +\%a).snap >/dev/null
  ```

  Cron sends a mail when there is an error, as errors are on standard error. Have something look at the age of the newest file as well: a job that does not run sends no mail.
- `-append-filename=version,dc` puts the version of the leader and the datacenter into the name: `a.snap` becomes `a-2.1.1-dc1.snap`. Other words have no effect, but for a warning.
- **`unsu snapshot inspect FILE` shows what a backup holds**: the number and the size of the records of each type, without a server. A damaged file is an error and shows nothing. `-kvdetails` adds the size of the KV data by the first two parts of the keys, `-kvdepth=1` by the first one; `-kvfilter=app/` shows only keys that begin so. `-format=json` is for programs. The output has the names of keys, but no values. It refuses a state of more than 16 GiB, a record of more than 64 MiB, and more names of keys than fit into 64 MiB: use a smaller `-kvdepth` then. That it shows a file does not mean that a server takes it: `inspect` does not check what is in the records.
- **A backup of more than 4 GiB cannot be restored into unsu**, whatever the config says. That is the size of the file, which is compressed: values that are encrypted or packed already stay as large as they are. `unsu snapshot save` then prints a `[WARN]` on standard error, and its exit code is still 0. Look at the size of the file, above all with `curl`, which says nothing.
- **Copy it to another machine.** One on the disk of a server is gone with that server. Try a restore on a test cluster from time to time: right checksums do not say that it holds what you need.
- **It must be done within 900 seconds**, or the connection is closed. A compressed snapshot of 1 GiB needs 1.2 MB/s for that, one of 4 GiB, the largest that a server takes back, 4.8 MB/s. It ends earlier if the client reads nothing for 60 s (`limits.rpc_client_timeout`).
- **Keep the file as you keep a private key**: it holds the one of the Connect CA, if the cluster has one, and all values of the KV store.
- Any server can be asked, and passes on what the leader has. With `-stale` it gives its own state, also without a leader: that can be old, and over HTTP `X-Consul-Lastcontact` says by how many milliseconds. With `X-Consul-Knownleader: false` and a 0 there, the age is not known.

**Restore**

- **It replaces everything**, on all servers: what was written after the backup is gone, nodes and sessions too. `X-Consul-Index` can go backwards.
- **After a restore into another cluster the agents have 60 seconds to join.** Then the leader removes each node of the backup that had an agent and is no member of the cluster, with its services, checks and sessions; the locks of these sessions are released, and the keys of sessions with `Behavior` `delete` are deleted. So start the agents, or let them join, before or right after the restore. A new leader, or one that restarts, gives them the whole 60 seconds again. A single server that no agent has joined waits 10 minutes instead. Nodes that were registered without an agent stay. Agents that are members already, and the servers, are put right within seconds, also if the backup is from before they joined. Their sessions are those of the backup.
- **The settings of autopilot are those of the backup afterwards**, `min_quorum` too, and the config files do not count any more. Consul has 0 by default. So after a restore from Consul: `unsu operator autopilot set-config -min-quorum=3`, and look with `get-config`.
- **End what runs under a lock before**, with `unsu lock`, `consul lock` or a client of your own: see "Locks".
- **The file is checked first**, and one that is cut, damaged or followed by more bytes, as by a tar program that pads its archives, is not sent: `Nothing was sent to the server.`
- **`Restored snapshot` and exit code 0 mean that it was done.** `The restore may still be applied: look before you try again.` means that nobody can say: the connection broke, or the server lost its leader or its place. After any other error of an unsu server nothing was restored; `unsu` does not know every text of a Consul server, so look there after any 500. Two ends say that the output was lost, not the restore: `The restore was done.` and code 141.
- **It may take long, and has no limit of 900 seconds.** Only the upload must not pause for 60 s. A restore goes on without its client, once all of the file has arrived. So Ctrl-C and SIGTERM end `unsu` with exit code 1 and `The restore may still be applied`. Only one that still waits for the restore before it (below) may end with its client, and then changes nothing.
- An upload that breaks off changes nothing. In an answer of the server `may still apply` means that the restore can still come, and a server that lost the leadership, or the connection to the leader, does not know how it ended.
- **A large restore can hold up other writes for some seconds.** Those that wait too long fail with `no commit within the propose timeout`.
- **Every server writes a snapshot right after a restore**, and then removes the restore from its log. A server that was away meanwhile gets that snapshot. **The next restore waits for that**, for a minute at most, and its answer comes that much later: ten restores of 57 MiB without a pause took 18.5 s, of which some 7 s were waiting.
- What a restore may contain and the memory it needs are below, under "Limits".

**With `curl`**, where there is no `unsu`:

```sh
curl --fail --silent --show-error --output backup.snap http://127.0.0.1:8500/v1/snapshot && gzip -t backup.snap
curl --fail-with-body --silent --show-error --request PUT --upload-file backup.snap http://127.0.0.1:8500/v1/snapshot
```

- **Look at the exit code, and keep the `--fail` and the `gzip -t`.** A backup that breaks off is an error, but `curl` has then written the part that arrived, over the old file. Without `--fail` an error text such as `No cluster leader` becomes the file. `gzip -t` finds a file that was cut in any way, also where `curl` cannot see it: behind a proxy that asks with HTTP/1.0 a cut backup looks to it like a whole one.
- The file gets the rights that your `umask` gives: `umask 077` first. `?stale` in the URL is `-stale`.
- For a restore do not set `--max-time`, or set it high. Why it failed is in the text of the answer, which `curl` prints with `--fail-with-body` (from version 7.76 on) and drops with `--fail`. The server refuses a file that is cut or damaged and changes nothing. After any other error look at the data before you try again.

**One backup or restore at a time on each server.** Another one gets a 500 `a snapshot save is already running` or `a snapshot restore is already running`. A restore through a follower takes the place of the leader too, and so does a backup without `?stale`. A restore that is refused so early can lose the text, as the server does not read the upload: `curl` then sometimes ends with `Send failure: Broken pipe` (5 of 300 calls). Nothing is restored in that case.

Four risks to know, as long as there are no ACLs:

- **Whoever can connect can take a backup**, and with it every value and the private key of the Connect CA. With `?stale` a server that has no leader, or that was removed from the cluster, gives its state too. `block_endpoints = ["/v1/snapshot"]` closes the route on HTTP and HTTPS, for restores too; port 8300 stays open.
- **One slow client can keep all others from backup and restore on a server**: an upload of a byte a minute holds the only place, and so does a backup that is read slowly, for up to 900 seconds. `allow_write_http_from` says who may send an upload.
- **An upload is held in memory as a whole**, in addition to the 256 MiB for request bodies: up to 3 MiB more than `limits.restore_max_bytes`, and never more than 4 GiB, once for each server.
- **A crafted snapshot takes more memory than its size shows**: one of 68 KiB took a server to 2.0 GiB at the default limits, and sent again to 4 GiB, where it stayed however often it came. See below. Who may send one can also replace all data.

### Coming from Consul

Set up the unsu servers in the same datacenter and wait until they have a leader. Stop what writes to Consul, then `consul snapshot save` there and `unsu snapshot restore` here. **Stop the Consul servers after the backup, before the first agent changes**: an agent remembers its old servers, and with the same datacenter and `encrypt` it can join both clusters into one. Set `min_quorum` again (above), and let the agents join within 60 seconds. Config entries, intentions, ACLs and the CA are kept, but have no effect in unsu.

### Going back to Consul

A backup of unsu restores into Consul 2.1.1, so you can leave the way you came. Set up new Consul servers in the same datacenter, wait until they have a leader, stop what writes to unsu, and then:

```sh
umask 077
unsu snapshot save back.snap       # asks unsu
consul snapshot restore back.snap  # asks Consul
```

- **What unsu carries but does not use comes back unchanged**: ACLs, config entries and the CA of Consul Connect with its private keys, as they were in the last backup that came from Consul. unsu enforces no ACLs. Consul does, where its config enables them, from the restore on.
- **With ACLs on, the tokens of the backup count from the restore on**, those with an expiry too, and the ones of the new cluster are gone. A restore there needs the management token of the new cluster (`consul acl bootstrap`), and everything after it the one of the old.
- **What was written to unsu after the save is not in the file.** So stop the writers first.
- **Let the agents join the Consul servers right after the restore**, as above: Consul too removes nodes that had an agent and are no members, at the latest 60 seconds later, with their sessions.
- Do not restore into the old Consul servers while clients still use them: a restore replaces everything there.

The job `compat-snapshot` tests this for every change of unsu, with one server on each side: every record of two backups of Consul 2.1.1, one of them with ACLs, on the way through unsu and back. **Neither of them has a config entry or an intention.** unsu keeps these byte for byte like all it does not use. Tried once by hand, with two config entries and an intention: they came back equal.

## Limits

- **Connections of one client: 200**, HTTP and HTTPS together. The next one gets a 429, on HTTPS it is closed without an answer. All programs on the machine share the 200 of 127.0.0.1, and all clients behind one proxy or NAT share those of its address. Change `limits.http_max_conns_per_client`; 0 is no limit.
- **Connections of all clients: half of the files the agent may open, but never more than 8192.** The next one gets a 503, on HTTPS it is closed. unsu raises its soft limit to the hard one by itself, so raise the hard one (`LimitNOFILE=` in a systemd unit). With 1024 that is 512 connections, which three clients can use up. With 16 384 it is 8192, and more files do not give more connections.
- **Connections on port 8300: a quarter of the files the agent may open, but never more than 8192**, all clients together. With `LimitNOFILE=1024` that is 256, with 16 384 it is 4096, from 32 768 on 8192. A Consul client agent holds up to two, one of unsu four: one for its requests, one for the blocking queries of its programs, one for its cache and one for its subscriptions (two and more for the blocking queries if there are more than 256). All of them are on one server if the others are down. So set at least sixteen times the number of client agents: 32 768 for 2000 agents. **More than some 2000 client agents of unsu per server do not fit**, or 4000 of Consul, whatever you set. One address gets at most 100 (`limits.rpc_max_conns_per_client`), **which is enough for some 20 to 25 client agents of unsu behind one address**, as with NAT or several on one machine; set it higher for more.
  - **The other servers of the cluster are not counted** and not refused, only their 100 per address hold. unsu knows them by their address in the Raft configuration. A server that connects from another address, as with several interfaces or temporary IPv6 addresses, counts as any client, and so does one that is not in the Raft configuration yet. Set `limits.rpc_max_conns_per_client` to 0 and all servers are counted like clients.
  - `too many open connections on the RPC port` in the log is a warning, at most one a minute, whose `left_out` counts the others since the last one. The connection was closed without an answer. Until others end, client agents that connect get errors, and new servers cannot join. A server that counts as a client is not heard either: if a follower gets no heartbeat it can win an election, and then writes fail in the whole cluster. Raise `LimitNOFILE=`, and look for a client that opens connections and does not close them.
  - The 100 are for one whole IPv6 address, and a single host often has a /64 of them. **Put a firewall before port 8300** that lets in only servers and client agents.
- **Subscriptions of client agents to services: 8192 for one address and 32 768 for a server**, whether a service exists or not. An agent has one for each service that it was asked for in a blocking or cached read of `/v1/health/service/<name>` or, with `dns_config.use_cache`, over DNS (see [Consul client agents beside unsu servers](#consul-client-agents-beside-unsu-servers)), and all can be on one connection. The next one after the 8192 goes to another server, and the log has `subscriptions open` with the address, at most once a minute. 25 client agents behind one address can so have some 330 services each.
  - **What all of them are told takes at most 256 MiB**: 192 MiB for the services as they are, once for all subscribers, and 64 MiB for what agents that read slowly still need. If the first is full, further subscriptions go to another server, and a service that changes can lose its subscribers too; they begin anew. If the second is full, the agents that are furthest behind begin anew. The log has a line for either, at most one a minute.
  - Beside that a quiet subscription takes some 7 KiB, and a client that does not read up to 512 KiB for each connection, half of it for refused calls, until it is cut off after 60 s, or for as long as it still answers the server's PINGs. With the 100 connections of one address that is 50 MiB, with 8192 connections it would be 4 GiB (calculated).
  - **Refused calls** count to none of these limits. While more than 64 of them wait for a client to read them, the server reads nothing more from that connection. 8256 calls at once, the most of a connection, took a server from 14 to 17 MiB, and on 99 connections at the same moment to 76 MiB; as subscriptions above the 8192, on 99 connections, to 290 MiB for some seconds. Under such a load a connection can be ended with all of its subscriptions, and its agent begins anew; the log has `its client asked too much`, at most once a minute. That line also comes for a client that takes back many calls or sends many small frames: the end of the line says which. One host can have many addresses, **so port 8300 belongs behind a firewall.**
  - **One instance with its checks: less than 8 MiB, and one service: 64 MiB.** No agent takes more, so a subscription to such a service fails, and the log names it. A service above some 60 MiB can also fail for a moment when all of its instances change at once.
  - Measured with three servers on one machine: 24 000 subscriptions on 3000 connections and 100 changes a second, each of which every subscriber had within some 2 to 8 ms after the write was answered; the writes took no longer than without subscriptions. After a restore all had the new state in 2 to 6 s. With 500 subscriptions to a service of 10 000 instances that changes 20 times a second it takes up to 1 s.
- **The URL and the headers of a request: 64 KiB together** (65 536 bytes), and 100 header lines. More is a 431 without a text, and the connection is closed. A character written as `%xx` counts three bytes, so a long `?filter=` can take 48 KiB of them.
- **Large answers: 1 GiB for those that are finished**, all clients together. An answer above 64 KiB counts from the moment it is made until its client has read all of it. One that does not fit any more gets a 503, small answers go on. **A transaction that has written gets a 500 instead, which says that it was applied and only its answer is missing: do not send it again.** Clients that ask for large lists and then do not read them can use this up: one connection for up to 15 minutes, but the client can come back at once and take the place again. Ask for less: a prefix, or `?keys` instead of `?recurse`.
- **Memory of the process: more than that 1 GiB.** Up to four large answers are in work at the same time, each with several copies of its data. With lists of 139 MB the process reached 5.2 GiB, and some 3 GiB stayed with it afterwards. **Many short tags are worse:** eight reads at once of a node whose 240 services have 65 000 tags of one letter each, an answer of 62.5 MB, took it from 1.8 to **7.5 GiB**, and 7.1 GiB stayed. 240 ordinary registrations are enough for that. Give a machine or a container that holds such lists more than that, or it can be killed by a single client.
- **Memory of open connections: up to 3.1 GiB** beside all that. A blocking query keeps its headers while it waits, and what its client sends behind them, some 400 KiB for each connection. That takes 41 addresses with 200 connections each, all of which mean harm; without an ACL nothing else stops them. Let only machines you trust reach the port. A lower `LimitNOFILE=` lowers the number of connections, and with it this memory.
- **Memory of DNS:** with a flood of lookups over UDP of a service with 10 000 instances the process had some 770 MiB. With a service close to the limit of 64 MiB for one reply, 1850 instances with as much metadata as fits, it had **up to 2.2 GiB** under floods over TCP and UDP together, and kept 1.6 GiB of that afterwards. **Many small tags take more than that:** with 240 instances of 65 000 tags each, also just below the limit, eight lookups at once took a debug build from 1.0 to 5.6 GiB and 16 more to 8.1 GiB, and it was still rising. Small UDP packets are enough for that, and DNS asks for no token: let only your own machines reach the DNS port, and do not let others register services. What waits for `recursors` takes little beside that: 256 answers at the most, one of up to 64 KiB each over TCP.
- **All of it together: some 24 GiB at the defaults**, beside the state itself. That is 2.2 GiB for DNS, 7.5 GiB for large lists in work, 3.1 GiB for connections, 0.5 GiB for large bodies and 0.2 GiB for small ones, 0.7 GiB for port 8300, 4.5 GiB for the subscriptions there, and for a restore 1 GiB of upload and some 4 GiB to read it. The parts are measured or calculated, the sum was only added up. It takes clients that mean harm to reach it. **Set a memory limit for the service that leaves the rest of the machine alive**, for example in the systemd unit `MemoryMax=` with 2 GiB less than the machine has. Without one the kernel may end another program instead.
- **One request body: 512 KiB** (524 288 bytes). Three keys of `limits` change that: `kv_max_value_size` for a value of `/v1/kv`, `txn_max_req_len` for `/v1/txn`, which follows `kv_max_value_size` if it is not set, and `http_max_request_body_size` for all others. **Look at them in a config from an earlier version of unsu, which ignored the first two: they count now.** A longer body gets a 413 that says `too large` with the limit, nothing is written and the connection is closed. The server reads on for up to a second and 64 MiB so that a client that is still sending gets to see the 413. One that needs longer, over a slow line for instance, may see `connection reset` instead. The same goes for every refusal that does not wait for the body, as a 403 for a restore.
- **One write between servers: 4 128 768 bytes, whatever you set above.** A value of some 4 MB or more cannot be stored, it gets a 413 that says `the request takes more than 4128768 bytes between servers`. A registration can meet this with a shorter body, as each of its checks gets a copy of the node's name, and one without a `CheckID` its own name once more.
- **65 536 values in one body**, every field and every element of a list counted. More is a 400 `too many values`. A registration has room for some 1 400 checks.
- **Large request bodies: 256 MiB for those that are being read**, all clients together. What has arrived of a body counts from 64 KiB on until its request is done. One that does not fit any more gets a 503 and its connection is closed, small bodies go on. Clients that begin large bodies and do not end them can use this up for up to 15 minutes.
- **Filters:** at most 16 `matches` or `not matches` in one `?filter=`, a compiled size of 68 KiB for each, 16 KiB of text for all together, and 5 seconds to go through one list. Beyond that the read fails with a 500 that says so. Join several expressions into one with `|`, and use `==` where that is enough. `\w`, `\d` and `[0-9A-Za-z_]` are small. `\pL`, all letters, and `.{1,64}`, any 64 characters, are not: one of them takes most of the 68 KiB. Of the 16 KiB each `\pL` takes 1 KiB, and so does each negated class inside brackets, such as `[^\W_]`; write `[[:alnum:]]` instead. Flags without effect are refused too: `(?)`, and one given twice, as in `(?ii)`.
- **Only two filters run at a time**, those of all clients together, and the others wait their turn. One client that sends slow filters on many connections can make the filtered reads of everybody else wait for minutes; asked through a follower they fail after 14 seconds with `RPC call timed out`. Reads without a filter do not wait for filters, with one exception: a follower sends the leader at most 256 requests at a time, beside blocking queries. With that many slow ones under way, the next ones, of any kind, wait for one to end, and after 7 seconds they fail with `No cluster leader` although there is one. They were not done, so ask again.
- **Long reads wait for each other.** These are lookups over DNS of services with many instances, `?keys`, `?recurse`, every answer above 64 KiB, and queries whose template has a `Regexp`. A read of 1000 or more nodes, checks or instances with their checks is one too, even if its answer is short, as with `?passing`. So is `/v1/catalog/services` from some 800 instances on. Alone they take seconds at the most. With hundreds of them at once, as when one change wakes many blocking queries on a long list, the last ones wait for minutes, and most get the 503 of "Large answers" above.
- **Templates of prepared queries:** a `Regexp` has at most 32 groups, 4096 bytes and a compiled size of 68 KiB, and at most four classes of many characters. Such are `\p{L}`, and a negated class inside brackets: `[[:^alpha:]]`, `[^\W_]`. A `\p` in brackets counts twice. Name what you mean instead: `[[:alnum:]]` does not count. One beyond a limit is refused when the query is written. One that comes in a restored snapshot is kept and matches nothing, so its `${match(N)}` are empty. A query with a `Regexp` takes names of up to 253 bytes, any other of up to 1024.
- **Checks of a service with very many or very long tags: 64 MiB in one request.** Each check of a service keeps a copy of the service's name and tags. A registration or a transaction whose checks would copy more than that is refused as a whole and changes nothing. With 1 MiB of tags that is after some 64 checks: register the rest in further requests.
- **Names in the catalog: 512 bytes** for the name of a node and for the ID and the name of a service, as each check repeats them, and 4096 bytes for the ID and the name of a check. A registration or a transaction with a longer one is refused and changes nothing. What a restored snapshot has stays, but can only be read and deleted.
- **The metadata of a node: 64 pairs**, and 64 tagged addresses, with at most 128 bytes in a key and 512 in a value. Up to 16 more pairs may begin with `consul-`, as a Consul agent adds some. The address, the datacenter, the region and the zone of a node have at most 4096 bytes. A registration or a transaction with more is refused and changes nothing, so a Consul agent with more `tagged_addresses` cannot register. An unsu agent does not start with more.
- **The instances of one service: 64 MiB** in the answer of `/v1/catalog/service`, `/v1/health/service` and the execution of a prepared query, both as servers send it to each other and as JSON. Each instance repeats the metadata of its node, and in the last two its node checks. With many checks 64 MiB between servers are some 32 MB of JSON. With many short tags, or texts that JSON escapes, it is the other way round: an answer that takes less than 64 MiB between servers is then refused for its JSON. A longer answer is a 500 that says so. Ask with a `?filter=`, a query with a `?limit=`. A DNS lookup of such a service is `SERVFAIL`.
- **One entry of a list that is larger than 64 MiB by itself**, such as a service with millions of tags, is refused with a `?filter=` too, also if the filter is about another entry, since a filter works on copies. The 500 says that a filter does not help. This holds for the lists of nodes, services and checks.
- **What one node has: 64 MiB** in the answer of `/v1/catalog/node`, `/v1/catalog/node-services` and `/v1/health/node`, both as servers send it to each other and as JSON. That is some 130 000 checks. A longer answer is a 500 that says so. Ask with a `?filter=`. A DNS lookup of a node whose services take more is `SERVFAIL`.
- **The answer to one transaction: 32 MiB.** One that reads or writes more (`get-tree` of many keys, `get` of large checks) is refused as a whole and changes nothing. Read a large tree with `GET /v1/kv/<prefix>?recurse`, or in several transactions.
- **Only eight transactions that read run at a time on a server**, those of all clients together, and the others wait their turn. A transaction reads if it has a `get`, `get-tree` or `get-or-empty`, or if it writes a check of a service, as its answer then has the tags of the service. All others wait for none. One client that sends slow ones on many connections makes those of everybody else wait. One that has waited 7 seconds (`performance.rpc_hold_timeout`) gets a 503 and was not done, so send it again. With answers of 32 MB and 200 connections of one client the process reached 1.9 GiB, with 1024 connections of 16 clients 2.4 GiB.
- **`?separator=` takes at most 512 bytes**, more is a 400.
- **The state of the cluster: 12 GiB**, counted as its snapshot unpacked. Beyond that every write that adds something fails with `the cluster state has reached its size limit: delete data before writing more`, the registrations of agents too. Deletes and checks that change go on. In a snapshot each service and each check repeats the fields of its node, so one node with the largest fields allowed, some 100 KiB, and 130 000 checks reaches the limit, with less than 3 MB of requests. Delete such a node with `/v1/catalog/deregister`.
- **A start needs about as much memory as the running server takes**, whatever its snapshot has unpacked. A server that gets a snapshot from the leader should need about twice that for a moment (not measured), for the old state and the new one, and in addition the compressed snapshot. How long a start takes goes by the unpacked size, see below.
- **A restore needs two to three times the memory of its state** on every server, as the old state stays until the new one is in place. The memory may stay with the process afterwards, but the next restore uses it again. What happens with less: "A restore that needs more memory than there is". Measured with 600 000 small checks: 1004 MiB after the first restore, at most 3054 MiB with eleven more in a row, 7 to 15 s for each. The server that you ask also holds the compressed snapshot meanwhile.
- **What a restore may contain:** `limits.restore_max_bytes`, 1 GiB by default and at most 64 GiB, holds for the unpacked snapshot and for what its state takes in memory, as unsu counts it before it stores anything. That is more than the unpacked size where the objects are small: the 600 000 checks above are 371 MiB unpacked and count as 880 MiB, so some 700 000 such checks fit into the default. **Set it higher on every server before you need it if your state is larger**, or your own backup is refused with a text that names the key. **But not higher than a third of the memory of your smallest server:** the leader asks only its keys, not how much memory the others have. Above that, whoever may send a snapshot can stop the cluster until all servers have more memory, see "A restore that needs more memory than there is". Three limits stay whatever the key says: 16 GiB for the unpacked snapshot, 4 GiB for the upload and `limits.restore_max_elements`. The text of the first two names `limits.restore_max_bytes` as well, but a higher value does not help there. Only the server that leads asks these keys: once it has sent the restore to the others, none of them refuses it for its own. `limits.restore_max_elements`, 67 108 864 by default and at most 268 435 456, limits the work; a small check has some 62 elements. The count is not exact: at the defaults a crafted snapshot of 68 KiB, one service with 36 million tags, took a server to 2.0 GiB, and to 4 GiB when it was sent again. After twelve in a row it was still 4 GiB. **An `Index` above 2^62 in the snapshot is refused**, unless the cluster itself is there already, so its own backups always fit into it. **A new cluster refuses them, though a save still answers 200:** this happens once somebody has restored a snapshot with an index close to 2^62. You notice it by an `X-Consul-Index` above 4 * 10^18, on any list such as `/v1/catalog/nodes`. For such a cluster copy the data itself to a new one, not the snapshot. Refused too are more than 240 lists, maps and objects inside each other, as in a registration.
- **Disk:** the log, `raft/raft.redb` in the data directory, keeps the last writes whole and can reach 4 GiB after some 6000 writes of 512 KiB. Restores do not add up in it: it keeps a restore only until the snapshot after it is written. The next restore waits for that snapshot, for 60 s at most, so the log has one or two restores at a time as long as a snapshot is written in less than that. With a slower one it can have more. The file seldom shrinks, but uses the space again: with a snapshot of 57 MiB restored 40 times without a pause it had at most 127 MiB, and the data directory at most 259 MiB, some four and a half times the snapshot. A server that is slower than the leader can have more restores in its log for a while: of three servers, restored 20 times without a pause, one that was not the leader reached 323 MiB. **Keep six times the size of your compressed snapshot free on every server.** If that snapshot cannot be written, as on a full disk, the log keeps that restore and those after it until a later one is. A full disk stops Raft on that server, and one that stands still ends writes in `No cluster leader`.
- **Blocking queries on data that changes all the time** (`?index=`) answer the first change at once. After that they may take up to a second to notice the next one, if the list is long or the filter slow.
- **Events, watches and `exec`, measured** in the release build with one worker thread, a server alone on a machine with 14 cores and little other work: 256 `event` watches with a program each, 500 events a second for a minute, and 4 commands at once with 1 MiB of output each. All 30 000 events were taken, no command lost output, and a TTL check that was passed meanwhile was answered in 1.5 ms at the 99th percentile. The agent took 33 MiB before and 87 MiB after three such minutes. It keeps that memory for the next load: after up to 600 000 events as fast as they went it stayed at some 117 MiB. A cluster under this load was not measured.
- **A raw `#` in a URL is refused** with a 400. Send `%23`. A `#` ends the path of a URL, so `config#1` would name the key `config`. Many clients, `curl` among them, cut the URL there themselves, and unsu cannot notice that.

## A leader without its quorum

A leader that has not heard from a majority of the servers for a while (10 s at the default `raft_multiplier`) no longer answers as a leader. Ordinary reads and `?consistent` then fail with `No cluster leader`, as on every server without one. `?stale` still answers, with `X-Consul-Knownleader: false`. Bring the majority back, and the leader or a new one answers again.

After 30 s (at that same default) such a leader steps down, so that the other servers can elect one, for example when it still reaches one of them and that one would refuse its vote to every other. If the majority is back only after that, the servers elect a leader first, which takes some 10 to 20 s. While a server installs a snapshot from it, it does not step down, but one that answers nothing for ten minutes counts no longer. **When a server does not reach the leader but does reach the other servers, it has no leader until that connection works again:** they still hear the leader, so they elect no other. If no server leads although a majority runs, look for `a voter did not say whether it would vote for it` in the logs: that line names the server that did not answer, and why.

This holds for blocking queries too. A read with `?index=` that waits on such a leader ends with the same error, up to 7 seconds after its wait, or up to 14 if it came through another server and that one loses the leader meanwhile, and not with old data. Clients of Consul ask again after an error. If the leadership only moves to another server, as when you stop the leader with a leave, waiting reads go on at the new leader and end when they would have ended anyway.

`?stale&max_stale=` does not catch one case. With four or more servers, a *follower* that is cut off together with the old leader still hears from it, until that one steps down after 30 s. For so long it takes its data for fresh and passes every `max_stale`, although the majority has moved on. Where old data does harm, read without `?stale`: such a read fails there instead.

### When the leader fails

- **For some 15 to 20 s no server leads** at the default `raft_multiplier` of 5 (Consul: 10 to 15 s in the same trial). Reads without `?stale` and writes wait up to 7 s for a new leader and then fail with `No cluster leader`, also those that still tried to reach the old one. A write that had gone out to it fails at once or after up to 14 s, and can have been done. Let programs try again for 30 s, but see "Writes that fail": a second try can write twice.
- `the leader is heard from, but cannot be reached by this server` in the log of another server: it hears the leader, but its requests do not get there, so what clients ask there waits 7 s and fails with `No cluster leader`. `error` has the reason. A firewall on port 8300 of the leader may be in the way, whether it refuses connections or drops them. With `no connection or no free stream within the hold` it can also be that 256 slow requests to the leader are under way, see "Only two filters run at a time" above. At most one line a minute.
- **Before a planned stop move the leadership**, which takes a moment: `unsu operator raft transfer-leader`.
- `no majority of the voters answers: this server no longer leads` in the log names the voters that are missing; `a majority of the voters answers again` or `new Raft leader` ends it.

### Most servers are lost for good

With two of three servers gone there is no leader, and `remove-peer` needs one. unsu does not read Consul's `raft/peers.json`, and says so at the start if there is one. If a lost server can come back with its data directory, wait for it instead: the state of a single server can lack the last writes.

If one server still runs, save its state with `unsu snapshot save -stale left.snap` and copy the file away. Then make "A new cluster from what is left", see below.

### One server failed, then another

Up to about 20 s after a server failed, the leader takes it out of the voters, as Consul does (`cleanup_dead_servers`). Of three voters two are left, and **both are needed**. When the failed server is back, it soon has all data, but it is a voter again only up to some 20 s later. If one of the two voters stops before that, no server leads, although two of three run.

- **How to see it:** the leader logs `the voters left stand no further loss` when it takes the server out. `GET /v1/operator/autopilot/health` shows `"FailureTolerance": 0`, also while all three run again, until the third is a voter.
- **This outage does not end by itself.** It ends some seconds after the voter that stopped last is back with its data directory. The server that is no voter yet cannot help.
- **Before you stop a server** of three or more, also for an update of one after the other, wait for a `FailureTolerance` of 1 or more. With one or two servers it is always 0.
- **Update from a build of unsu from before pull request #55:** stop all servers and start them together with the new build, not one after the other. A server of the old build cannot answer whether it would vote, which counts as no, so a mixed cluster can stay without a leader.
- **Update from a build that refused a check beside its own service in `PUT /v1/txn`** (`unknown service ID` though the same transaction registers the service and the check has a `ServiceName`): stop all servers and start them together with the new build. If programs wrote with `PUT /v1/txn` before, then save a snapshot and restore it once (`unsu snapshot save`, `unsu snapshot restore`), at a quiet moment. Each server replays its log from its own last snapshot, so the new build can do such a transaction on one server and not on another, and nothing would say so. The restore gives all servers one state.
- **With three servers, set `min_quorum = 3`:** `autopilot { min_quorum = 3 }` in the config of all servers before their first start, or `unsu operator autopilot set-config -min-quorum=3` on a running cluster, where the config file no longer counts. A failed server then stays a voter and counts again as soon as it is back. The cluster loses nothing by it: two of three are needed instead of two of two.
- **With five servers, set 3 as well, not 5.** Failed servers are then taken out until three voters are left, and of those three two are enough. With 5 none is ever taken out: two may fail, but the third ends the cluster, however long ago the first two failed. Without `min_quorum` the leader also goes from three voters to two.

`min_quorum = 3` has a price. A failed server is not taken out any more until there are four voters. If you put a new server at *another* address in its place, that happens by itself. A server that you **rebuild at its old address with an empty data directory** stays out: it answers `No cluster leader`, and `FailureTolerance` stays 0. `/v1/operator/raft/configuration` shows its address with the old ID and an empty `Node`. Remove that entry with `unsu operator raft remove-peer -id=<old ID>`, best before you start the new one. The new server is added within about a minute and is a voter up to some 20 s later. Until then two voters are left, so touch no other server.

## Addresses of a server

- **`advertise_addr`** is what the other servers connect to. With `bind_addr = "0.0.0.0"`, the default, and no `advertise_addr`, unsu takes the machine's one private IPv4 address (RFC 1918 or 100.64.0.0/10). A VPN or a container bridge adds another one: then the agent does not start and says `Multiple private IPv4 addresses found`. If the VPN or the bridge has the *only* private address, unsu takes that one, and the other servers cannot reach it. Set `advertise_addr` on every machine that has either. With `bind_addr = "::"` it is always needed.
- **Moving a server to another address:** one at a time, with all others running, and wait until it is a voter again before the next: `GET /v1/status/peers` lists the addresses of the voters. That works only if the others are a majority without it.
- **A cluster of two does not heal** when one of its servers moves: it can stay without a leader for good. Let the server leave first: restart it at the old address with `leave_on_terminate = true`, stop it with SIGTERM, wait until it has ended with exit code 0 and without the warning `probably still in the Raft configuration`, then start it at the new address.
- **In the catalog** a server has the tagged addresses `lan` and `wan` (`advertise_addr_wan`, else as `lan`), and for IPv4 `lan_ipv4` and `wan_ipv4`, as in Consul. unsu writes nothing like that for an IPv6 address yet.

## Starting and stopping a server

- **While a server starts, clients that connect wait, they are not refused.** The API and DNS have their ports open before the server is ready, and answer when the start is done. After that an ordinary read waits up to 7 seconds for a leader, then fails with `No cluster leader`. A health check or a load balancer that only opens a connection therefore takes a server for ready too early. Let it ask for `/v1/status/leader` with a timeout, and count an empty answer (`""`) as not ready.
- The API and DNS close first. DNS gives lookups under way a second. In the API blocked reads are answered at once, other open requests get 5 s, new connections are refused. A filter that still works on a very long text after that is left without an answer, so that it cannot hold up the stop.
- SIGTERM stops a server without a leave, and it ends with exit code 1, unless `leave_on_terminate = true`. After a leave the exit code is 0.
- **A leader that leaves needs time**, because it hands over the leadership first. With up to three voters that is a moment, with more about 11 s at the default `raft_multiplier`, and 30 s at most if nobody takes over. Then come the 5 s of `leave_drain_time`. Do not let a service manager or a container runtime kill it earlier: many give a container only 10 s.

### A Raft log that cannot be opened

A server whose log, `raft/raft.redb` in the data directory, is damaged, lost or emptied does not start, and the error says `raft log: …` or that the file `is gone or holds neither a vote nor a log entry`. First make sure that no other unsu runs on the directory and that the disk works, and **copy `raft/` elsewhere**: it may hold the only copy of the state.

- **Remove `raft/` as a whole only if the server never finished its first start**, for instance because the disk was full: then there is neither `raft/group` nor a `.snap` file in `raft/snapshots`. It starts as a new server after that.
- In any other case the server has voted or stored writes, and a new log would forget them. Follow the error text: with other servers that have a leader, remove this one from the cluster and let it start empty, as in step 2 of the next section; without them, restore the newest snapshot into a new cluster.

### A snapshot that cannot be read

A server does not start if the disk fails to read its newest snapshot. The error names the file, for example `snapshot directory: /var/lib/unsu/raft/snapshots/00000000000000000007.snap: Input/output error (os error 5)`. unsu does not take the older snapshot by itself then, as the error may pass.

1. Check the disk and the rights of the file, and start the server again. If it starts, nothing is lost.
2. If the error stays, and other servers of the cluster have a leader, let this server **start empty**: it gets everything from the leader.
   1. Stop its service, so that nothing starts it in between.
   2. Ask a running server to remove it: `DELETE /v1/operator/raft/peer?id=<its node ID>` (or `?address=<its address>:8300`). Often the leader has done it already: it takes a failed server out by itself within about 20 s, but never below `min_quorum` voters, so with `min_quorum` at the number of servers you must send it. If it was done, the answer is a 500 `… was not found in the Raft configuration`, and that is fine.
   3. Look at `/v1/operator/raft/configuration`. **Go on only when this server is not in the list any more.** Otherwise it comes back as a voter that has forgotten its votes, and acknowledged writes can be lost.
   4. Take `bootstrap` or `bootstrap_expect = 1` out of its config, move its data directory away and start it.

   **Never put the old data directory back**, not even later: it holds old votes and an old log, with which acknowledged writes can be lost too.
3. If it is the only server, or the others have no leader, stop its service and move **all** files with that number (`.snap`, `.json` and, if there is one, `.stage`) out of `raft/snapshots`, into another directory. Do not delete them, and leave none behind: a start removes a `.snap` without its `.json`, and the other way round. The server then loads the older snapshot and applies the log after it. The log usually reaches back that far, and then nothing is lost. **After a restore it does not**, as the log before it is removed: if the newest snapshot is the first one since the restore, the server refuses to start without it. Restore a backup then, on an empty server. Do not mix files with different numbers.

   If the log does not reach back, the server refuses to start and tells you to restore the newest `.snap` in `raft/snapshots`. That is then the older one, and the writes since are missing in it. Put the moved files back first and try to read them again, or to rescue them from the disk; take the older one only if that fails.

A snapshot that can be read but is damaged does not stop the start: the server logs it and takes the older one by itself, if that one loads and the log reaches back to it.

### A restore that a server cannot take

A restore goes to all servers through the log, and each keeps it in the file `raft/snapshots/staging` until all of it is there. The leader has checked it before it sends anything: what it refuses is an error for you and changes nothing. If a server cannot take it after that, unsu ends there with exit code 1, for it would go on with other data than the rest. The reason is in the log, first in a line of `openraft::core::sm::worker`, then at every start after `the agent does not start:`. A client that still waits gets it as `the server halted: …`. Its data are the old ones until then, and the other servers go on with the new ones.

- **`this server cannot take a restore that its leader took: …`:** it runs another version of unsu than the leader. Update it. The new version takes the restore at its start, and nothing is lost. If the versions are the same, go on as with a damaged file, below. Better do not restore while the servers run different versions.
- **`restore staging …: No space left on device`:** the disk is full; the log may name only the `snapshot directory`. Make room and start the server again.
- **`restore staging … is damaged: …`:** its disk or its memory has changed the file.
  1. Check the disk and the memory, and start the server again. It takes the restore from its log, or a snapshot from the leader, and has the same data as the others.
  2. If it stops again, and the others have a leader, let it start empty, as in "A snapshot that cannot be read", step 2.
  3. If it stops again, and the servers that are left have **no** leader or **all** stop, the damage is in what they sent each other, and no start helps. Go on with a new cluster, see below.

**A new cluster from what is left.** Take the first of these that you have:

- The backup that you restored. That was the state you wanted; only the writes after it are missing.
- What a server that still runs has: `unsu snapshot save -stale <file>` on it works without a leader.
- The newest `.snap` in `raft/snapshots` of **all** servers. It is an ordinary snapshot. The file names do not tell which is the newest, as each server counts for itself: `unsu snapshot inspect <file>` shows an `Index`, and the highest counts. A server that had finished the restore has the restored state in it; if none had, the newest is the state from before, without the last writes. A cluster that is young and has never had a restore may have no `.snap` yet: then only a backup helps.

Then:

1. Stop unsu on all servers, so that nothing starts it in between.
2. Move the data directory away **on every server**. Keep them, but never start them again.
3. Start all servers with `bootstrap_expect` at their number in the config, and wait until `/v1/status/leader` gives a leader.
4. `unsu snapshot restore <file>` on one of them. If the error names `limits.restore_max_bytes`, set it higher on all servers first, as the default of 1 GiB may be too low for your data.

Followed with three servers and a backup of 200 MB, this took a minute.

### A restore that needs more memory than there is

unsu does not ask how much memory is free. If it is too little, the kernel ends the process: its log says `Out of memory: Killed process … (unsu)`, or `Memory cgroup out of memory` under a limit, systemd says `oom-kill`, and a container has exit code 137. `journalctl -k` shows the log of the kernel, with `-b -1` that before the last boot, and so does `dmesg`; both may need root. For a container it is the log of the host. Where `systemd-oomd` runs, it can end the service before the kernel does: `journalctl -u systemd-oomd`.

In the log of unsu, `applying a restore: it takes two to three times the memory of its state` is among the last lines if the server was killed while it applied the restore. A leader that is killed while it checks has not written it, and neither has a server that had finished the restore and is too small to load its data at a start.

- **The leader is killed while it checks:** the others do not have the restore yet. Another one leads, nothing is lost, and the restore has not happened. When all servers have the same memory, it is usually the leader, as it needs the most.
- **Others are killed while they apply it:** the restore is in the log, so **they are killed again at every start**, and with too few servers left there is no leader. **Give all servers more memory and start them.** Each applies the restore and has all of it. If the machines have no more, move the data directories to larger ones, under the same addresses, or give the service a higher limit only until the restore is done.
- **If more memory cannot be had,** lowering `limits.restore_max_bytes` does not help any more, nor does the older snapshot in the same data directory: the log brings the restore again. Only a new cluster with a smaller state does, see above: the newest `.snap` of a server that did **not** finish the restore, which is the state from shortly before it, or else an older backup. The highest `Index` of all is that of a server that did, and that one needs the same memory again. The writes since are missing.

Measured with a backup of 200 MB of values and 600 000 small checks, which takes some 1.2 GiB in a running server:

| Three servers of 4 GiB | Leader | Others |
|---|---|---|
| into an empty cluster | 1.7 GiB | 1.4 GiB |
| into a cluster that has the same data already | 2.8 GiB | 2.6 GiB |
| the same again | 2.8 GiB | 2.6 GiB |

### A large snapshot

unsu does not need the memory for its unpacked snapshot, only the time to read it. Measured starts:

| State | Snapshot | Unpacked | Start | Memory |
|---|---|---|---|---|
| 100 000 keys of 1 KiB | 1 MiB | 105 MiB | 0.6 s | 144 MiB |
| 600 000 small checks | 4.4 MiB | 371 MiB | 5.3 s | 993 MiB |
| 90 000 checks on a node with the largest fields allowed | 112 MiB | 8.9 GiB | 14.6 s | 167 MiB |

`zcat raft/snapshots/<number>.snap | wc -c` in the data directory gives the unpacked size; the file with the highest number is the last snapshot. On disk snapshots stay compressed, the last two of them.

## Metrics

`/v1/agent/metrics` has the form of Consul, but four names only for now:

| Name | What it is |
|---|---|
| `consul.HOST.runtime.alloc_bytes` (gauge) | **the resident memory of the process**, as `ps` shows it. In Consul it is what Go has allocated, which is less: an alert on that figure needs another threshold |
| `consul.HOST.memberlist.node.instances` (gauge) | the members of each gossip pool, by `network` and `node_state` |
| `consul.client.rpc` (counter) | the requests of this agent to a server |
| `consul.api.http` (sample) | the milliseconds until the HTTP API had an answer, by `method` and `path`. A path ends where a name begins: `v1_kv_` is all keys |

`HOST` is the name of the host, not that of the node; `telemetry { disable_hostname = true }` takes it out. Shown is the last interval of 10 seconds that is over. `/v1/agent/metrics/stream` gives each interval as it ends, to 16 readers at most.

Prometheus can read `/v1/agent/metrics?format=prometheus` once `prometheus_retention_time` is above 0. The value itself has no effect: unsu keeps each figure until it ends. Summaries have `_sum` and `_count`, but no quantiles. All other keys of `telemetry` are accepted without an effect, and the log of the start names them.

## The log file

The directory of `log_file` should belong to the user of the agent alone: who else may write there can take the log away or put another file in its place.

## Changes to the config

`unsu reload`, `PUT /v1/agent/reload` and SIGHUP read the config files again, with the flags of the start, which still win. **All of it comes into effect or nothing:** if the agent would not start with the new files, the answer is a 500 that says why, and nothing has changed. Consul carries out a part in some of these cases, and takes a bad `log_level` or an empty `data_dir` with a 200. After a SIGHUP only the log says what came of it.

- **These change at once:** services and checks, `watches`, `log_level`, `node_meta`, `dns_config`, `recursors`, `limits.http_max_conns_per_client`, `discard_check_output`, `verify_incoming`, and the certificates, keys and CAs of `tls`, also if only the files behind the same paths are new.
- **All else needs a restart.** The log names the keys that differ, `these settings need a restart: ...`, and `/v1/agent/self` shows what is in effect. Scripts are among them: a reload never allows them.
- **A service or a check that is as before is not touched**: a TTL goes on from its last beat, and a check with an interval keeps its turn. One that has changed keeps its status until its next result. What was registered over the API stays.
- **A watch that is as before goes on, and its handler does not run.** The handler of one that is gone or has changed is ended, and new watches wait for that, 10 seconds at most.
- **Connections that are there keep their certificate and their rights**, whatever the new CA says. After a CA or a key has leaked, restart the agents, which closes them.
- The files have 10 seconds to be read, then the reload fails: a dead network drive does not stop the agent.
- If a check that has changed is `critical`, the time of its `deregister_critical_service_after` begins again.

For the rest restart the servers one at a time. Before the next one, wait until all of these are true:

- the restarted server answers `GET /v1/status/leader` with a leader, and
- `GET /v1/status/peers`, asked of a server that **kept running**, lists the restarted server's address, and
- with three or more servers, `GET /v1/operator/autopilot/health` shows a `FailureTolerance` of 1 or more. With one or two it is always 0.

A server that was down for longer is no voter at first: see "One server failed, then another".

Keys that unsu knows but does not use yet are listed in the log at the start.

## A client agent

`unsu agent` without `-server` is a client agent. It keeps no data of the cluster: it joins the LAN gossip pool and has the servers answer what it is asked, over HTTP and DNS as a server does.

```hcl
data_dir   = "/var/lib/unsu"
bind_addr  = "192.0.2.31"
retry_join = ["192.0.2.11", "192.0.2.12", "192.0.2.13"]
```

- **Ports:** 8301, TCP and UDP, for the LAN gossip, and 8500 and 8600 on 127.0.0.1 for programs on the machine. It opens neither 8300 nor 8302. It has to reach port 8300 of every server, and port 8301 of every agent.
- **Files:** `data_dir` has the `node-id`, the gossip keys in `serf/`, and the services and checks of the agent in `agent/state.redb`. An agent that was a server has Raft data there: it starts as a client only under the same node ID.
- **TLS to the servers** has the settings of a server: the certificate of a server has to be valid for `server.<datacenter>.<domain>`. A client agent may do without `cert_file` and `key_file`: `ca_file` and `verify_outgoing` in `tls.internal_rpc` are enough if the servers do not set `verify_incoming`. If they do, the log says each minute that they refuse an agent without a certificate. **An agent with certificates for the RPC port always speaks TLS to its servers, also without `verify_outgoing`**, where Consul speaks in clear text. So give the servers their certificates first and then the client agents, or those do not reach them.
- **Which server it asks:** one, until that does not answer, then the next, in an order of its own. Every 2 to 3 minutes it takes one at random, so a server that comes back gets clients again. A server also counts as one that does not answer if a program gave up its request after more than `performance.rpc_hold_timeout`. A read goes on at the next server, and so does a write that never went out, as when a server that hangs has more requests than a connection takes; such a write ends after about 8 times `performance.rpc_hold_timeout`, 56 s, at the latest. **A write that was sent is not repeated**: it ends with a 500, whose text says `the write may have been done`, so read before you write again. When gossip calls a server failed or left, the agent closes its connection at once: reads go on at the next server, and writes that were sent there end with that error.
- **Without a server** it answers `No known Consul servers` with a 500 at once, and DNS with SERVFAIL. On purpose that also counts for the name of an address (PTR), where Consul says that there is none (NXDOMAIN). With servers that it knows but cannot reach it tries for up to `performance.rpc_hold_timeout`, 7 s.
- **DNS asks twice for a name that is not there.** With `dns_config.allow_stale = true`, the default, any server answers what it finds. A server that has just started can lack a name that exists, so before the agent says that there is none, it asks the leader; without a leader it is SERVFAIL. It asks the leader once a second for the same name, and **for at most 64 names a second for one client and 512 for all**, together with the addresses of the next point: more names that are not there are SERVFAIL. Names that are there are still answered then. All programs on the machine that ask 127.0.0.1 are one client, and so are all addresses of an IPv6 /64.
- **The names of addresses (PTR) are up to 2 seconds old.** The agent reads the list of all nodes at most once a second from any server, and at most once from the leader, which it asks about an address that nobody has. If any server cannot be asked, the last list stays, for `dns_config.max_stale`. For an address that is no node's a server looks at all instances, so the agent asks for the same address once a second, and such addresses count to the 64 and 512 above. With `recursors` the addresses outside your network count too, since the agent first asks whether they are its own; it does not send them on unasked, as they can be inner ones. A machine that resolves many of them needs a resolver with a cache that sends only your own reverse zones here.
- **Servers of unsu and of Consul in one pool** are two clusters with data of their own. A client agent stays with the one it asked first, as long as the pool lists a server of it, a failed one too, and warns each minute. So after a cut of the network it does not go over to the other cluster, and as long as only that one is alive it answers `No known Consul servers`. If its own cluster is gone for good, because you built it anew under other node names, there are three ways: `consul force-leave <node>` for its old servers, from any Consul agent of the pool; waiting until the pool forgets them, after `reconnect_timeout`, 72 h; or a restart of the client agent, after which it takes the cluster with the most servers.
- **It keeps answers of the servers** for `?cached`, for blocking reads of a service and, if you want it, for DNS: see [What an agent keeps](#what-an-agent-keeps).
- **It leaves the cluster on SIGTERM and SIGINT** and ends with exit code 0: its node goes from the catalog with all that was registered on it. A server stays by default. Set `leave_on_terminate = false` and `skip_leave_on_interrupt = true` if the node should turn critical instead.
- **After such a leave it joins nobody at the next start unless it is told to**, by `retry_join` or by `rejoin_after_leave = true` (flag `-rejoin`): with the key it goes back to the members that it knew before. What counts is the key at the start, not at the leave. After a crash, or a stop without a leave, it goes back in any case. A server does the same, in the LAN and in the WAN, and is no voter at first. **Set `retry_join` if you want to be sure:** the agent asks the members that it knew only once, and the first that answers is enough, also if that one is itself alone.
- **A second agent with its name** ends with an error, once the pool has settled which of the two stays.
- **After a crash, an agent that comes back with another address is such a second agent**, as when a container gets a new IP. In the first seconds after the crash it ends with exit code 1, some 3 s after its start. So let the supervisor start it again (`Restart=always`, or the restart policy of the container); its services and checks are kept in `data_dir`. **After that it runs, but its services are not in the catalog until some 35 to 60 s after the crash**, and its log says nothing of it: the others hold on to the old address for so long, at servers of unsu as at those of Consul. This was measured in a small cluster; a large one takes longer to find that the old agent has failed. After an ordinary stop it left, and any address is right. A Consul agent does not end in this case but stays out of the cluster until somebody restarts it.

Not there yet: `acl.tokens`, so it cannot work for Consul servers with ACLs. The log names the keys without effect at the start.

## What an agent keeps

A client agent keeps answers of its servers and gives them to the next one who asks. With `?cached` the answer says so in `X-Cache`: `HIT` is what the agent had, `MISS` came from a server, or came while the read waited for it. It counts for:

- reads over HTTP with `?cached`, and blocking reads (`?index=`) of `/v1/health/service/<name>` without it too. `http_config.use_cache = false` turns `?cached` off, not the second. Reads with `consistent`, `near` or another `dc` and without `?cached` always go to a server;
- DNS, with `dns_config.use_cache = true`. The default is `false`: then each lookup asks a server.

All other reads go to a server. **There are three kinds:**

| Kind | What | How it stays right | `Age` |
|---|---|---|---|
| a view | the instances of a service with their checks: `/v1/health/service/<name>`, service names over DNS | a subscription at a server, which sends each change | 0 |
| what follows | `/v1/catalog/services`, `/v1/catalog/service/<name>`, `/v1/health/service/<name>` with `near`, names of nodes over DNS | an open request at a server, which comes back with the next change or after 5 minutes, and goes out again | 0 |
| what is kept | `/v1/catalog/datacenters`, `/v1/query/<id>/execute`, prepared queries over DNS | not at all: it is asked for again when it is too old for a reader | counts from the question |

What nobody has read for 20 minutes goes. **A prepared query with `?cached` alone has no oldest age**: as long as somebody asks at least every 20 minutes, the answer stays as it was. So send `Cache-Control: max-age=<seconds>` with it.

**On a server** nothing is kept but the third kind. `?cached` answers from the server's own data there, a follower's too, without asking the leader. The headers are there all the same; for the first two kinds `Age` is the time since the server last heard from its leader. Without a leader since its start it answers as without `?cached`.

### `Age` and `Cache-Control`

- **`Age: 0` says that the agent is in contact**: its subscription or its request is open at a server, so a change would come. When that breaks, `Age` counts the seconds since, and is 0 again once the agent follows. An answer without `X-Cache`, or a `MISS`, has no `Age`.
- **For up to 40 seconds after a failure `Age: 0` can be wrong.** Every 30 seconds the agent sends a small request to each server that its subscriptions or open requests are at, and waits 10 seconds for the answer:
  - When a connection breaks, or gossip calls the server failed or left, the agent knows it at once.
  - When a server falls silent without that, or is there but has lost its leader, the agent knows it with the next of these requests. `Age` then jumps to the time since the last sign of life, or since that server last heard from a leader, also if that was before the agent came to it.
  - In both cases the agent goes to a server that has a leader, if there is one: after some 5 to 15 seconds more, when a second request says the same, or at once if it is new at that server. `Age` can count for 5 seconds more there.
  - When the server is well again, `Age` goes back to 0 with the second good answer in a row, 5 seconds after the first: a server knows its leader before it has what it missed. So it is with a server that the agent comes to after more than 10 seconds without a good one. One that needs longer for that, as with a large snapshot, says that it is well, and then `Age: 0` is wrong until it is done.
  - One case takes longer, 5 minutes and 19 seconds at most: with all 256 open requests in use an agent can have two connections to a server, and these small requests go over one of them. If a firewall forgets only the other one, what follows over that says `Age: 0` until its request is over.
- **At servers of Consul with ACLs and the default policy `deny`** these small requests are refused, as they have no token. The agent then asks only whether the server knows a leader, and learns from the answers to the reads since when there is none. `Age` is there within 40 seconds too, and is then too low by 10 seconds at most.
- **`Age` can be too high, by up to 30 seconds and more**, as it counts from the last good answer where nobody knows the moment of the failure. An election that falls together with one of the requests shows as an `Age` for some 10 seconds, or up to 40 if it is not over after the first 5. So do not take a single `Age` above 0 for an alarm.
- **What is newer stays.** If the only server that answers has no leader and an older state than the agent, the agent keeps its own, with its `Age`, until a leader is back. If the agent comes to another server that has a leader and an older state, that server gets 5 seconds to catch up, as it may have been cut off until then. After that the older state counts: it was restored. What the agent asks for the first time has nothing to compare with, and can be old with `Age: 0` for those seconds.
- **`Cache-Control` counts with `?cached` only.** `max-age=<seconds>` asks a server if the answer is older, and `must-revalidate` is the same as `max-age=0`. As long as `Age` is 0 both take the first two kinds as they are. All other words, such as `no-cache`, have no effect.
- **If no server answers, what was asked for and cannot be had is an error:** a 500, for example `No known Consul servers`, with `max-age=0` too. Add `stale-if-error=<seconds>` to get the old answer then, a `HIT` with its `Age`, if it is no older than that. A `?cached` without `Cache-Control` gets the old answer without that.
- **A blocking read without `?cached` has no `Age` that could warn its program.** If the view has lost its contact, it waits for 10 seconds at most and then asks a server.
- **Only the lack of a server brings an old answer.** What a server refuses is an error for everybody who reads the same with the same token.

### DNS with `use_cache`

- Names of services come from a view and names of nodes from an open request, from the second lookup on. Prepared queries ask each time, and lookups at the same moment share one question, unless you set `dns_config.cache_max_age`: then an answer is used for so long. That key counts for nothing else.
- **DNS never says from it that a name is not there**: then it asks the servers as without it. A name takes a place only after a server has found it, so random names take none. When no server can be reached, names that are kept are answered for `dns_config.max_stale` more, 10 years by default, and then are SERVFAIL.
- Addresses (PTR) never come from there: see "The names of addresses" under [A client agent](#a-client-agent).
- On a server it counts for prepared queries alone; everything else is in the server's own data.

### How much there is room for

| What | At most |
|---|---|
| views, each with a subscription | 2048, 256 of them for services without an instance, which go 1 to 2 minutes after their last reader |
| what follows by an open request, and the views that need one | 256 |
| what is only kept | 1024 |
| all together | 128 MiB of memory |
| the instances of one service; any other answer | 32 MiB; 8 MiB |

- **So a client agent has at most 256 waiting and 1024 short requests of its cache open at the servers**, and those of the programs that ask past it. On top comes one small request every 30 seconds for each server in use, and for every server while the one in use is silent or has no leader: a stale read of the key `unsu`, which nobody has to make. While a server has no leader it gets up to one a second from an agent whose programs ask for new services all the time. So 1000 agents are some 33 requests a second. Requests of programs that gave up still run to their end and count here.
- **When something is full, what was unread for longest makes place, but nothing that was read within the last minute.** Who asks for more gets right answers, but from a server each time: `X-Cache` is then always `MISS`. So somebody who may send requests can keep others from having the cache, but not from their answers; `client_addr` limits who that is. The log does not say that all places are taken.
- **32 MiB are some 5500 to 6500 ordinary instances** with two checks each (calculated). A larger service has no view: each read of it asks a server, and every 2 to 3 minutes a read tries whether there is room now.
- When little of the 128 MiB is free, a change of a large answer can end it although programs read it, as the old and the new one count together for a moment. The next read is a `MISS` and right.
- Large answers that all change at the same moment are read with at most 64 MiB of memory at a time. The rest follows within seconds, and until then goes out with its `Age`. Requests without an index, as all entries make them after a restore or when their server was lost, do not count here: then the answers take up to twice what is kept for a moment, some 256 MiB at most (calculated).
- Beside the 128 MiB the subscriptions take up to 16 MiB for messages that have begun, and up to 48 MiB for each server they are open at if the agent does not keep up (calculated).

**What views cost, measured** in the release build with one worker thread for each agent, all on one machine of 14 cores with other work, and the servers' data in memory. So a real disk and network come on top of the times:

- 2047 services with 5 instances each and one with 10,000 take some 78 MiB in the agent. Without changes it needs 0.2 % of a core, with 100 changes a second and a program that waits for each 7 %.
- From the begin of a write to the woken program: 4 to 6 ms in the middle and 8 to 11 ms at the 99th percentile, at 100 changes a second. While other programs took the processors it was 80 to 145 ms. At the service with 10,000 instances it is 33 to 45 ms in the middle, as the whole list is gone through.
- Reads of a service with 5 instances, on one core: 15,000 to 21,000 a second from a view, and 5,000 to 8,600 if a server is asked each time, which costs that one time too. Of the service with 10,000 instances 70 to 80 whole answers a second against 10 to 12, both on some four cores (large answers are made beside the worker thread); the agent then takes up to 400 MiB and keeps most of that.

### Subscriptions and open requests

- **The instances of a service are one view for all who read it**, whatever their tags and filters, but each token has its own. All subscriptions of an agent are on one connection, as long as its server takes them.
- **If a server refuses a subscription or goes away, the agent asks the next one.** After three failures in a row an open request feeds the view, which counts to the 256, and the subscription is tried again every 2 to 3 minutes. Both are right. `X-Consul-Query-Backend` says which it is: `streaming` or `blocking-query`. `use_streaming_backend = false` has all views fed by open requests, so at most 256.
- **Servers with an unsu from before subscriptions** refuse them, and client agents of unsu then use open requests by themselves. Nothing has to be set, other than for [client agents of Consul](#consul-client-agents-beside-unsu-servers).
- **After a rolling restart the server that came back last has no subscriptions.** They stay where they are: of 30 agents 10, 10 and 0 were at the three servers a minute later. If the servers follow each other within seconds, an agent can lose its server three times in a row, and about a third of them then used open requests for the 2 to 3 minutes. Both are right, only the load is not even. It evens out as agents start, or lose their server.
- A single change with more than 65,536 values ends a subscription, for example a new address of a node with some 3000 instances of one service (estimated). The view then begins anew with single instances. If that comes again and again, open requests feed it.
- After a restore of a snapshot the old state is seen for up to 5 seconds as a rule, and for some 5 more, with its `Age`, where the agent changes its server at that moment. In a rare case, when an agent has only one such list and the restore comes between two of its requests, it can take 5 minutes.
- **A token that is deleted, or that loses a permission, can still read what is kept for it until a request with it is refused.** For what follows by an open request that is after 5 minutes and 19 seconds at most, for a prepared query when it is asked for again.
- **An answer from a subscription can differ from the server's own in two points**, as the messages have no other form. At servers of unsu all else is the same to the byte. What was registered empty is absent: `Meta` and `TaggedAddresses` are then `null` instead of `{}`, and `Ports` is missing instead of `[]`. In the `Config` of a proxy and of an upstream and in `Arguments` all numbers are doubles: a whole number above 2^53 is rounded, the others look the same.

### In the log

- `the cache has no room for an answer, so each read of it asks a server`, and `the cache has no room for the instances of a service, so each read of it asks a server`: a warning with the request and the name in `answer`. Either one answer is above its limit, or the 128 MiB are full of what is in use. One of the two comes at most once a minute, and `left_out` counts the others. The answers stay right, but each costs a request. If an open request feeds the view of a service that is too large, there is no such line.
- `a subscription ended` and `the connection of the streams ended`, at `debug`: the reason why the agent goes to another server or to an open request.

### What differs from Consul

Recorded with agents of Consul 2.1.1; `docs/protocol/cache.md` has the cases.

- **Lists of the catalog follow every change.** An agent of Consul stops to follow at some point, for `/v1/catalog/services` at the first change, and goes on with the old list as a `HIT` with `Age: 0`.
- **`Age` counts without a server for `/v1/health/service/<name>` too**, where Consul's agent goes on to say 0. At a server that has lost its leader Consul's agent says 0 for that kind as long as it lasts (10 minutes seen), and for lists of the catalog for minutes; unsu says it after 40 seconds at most.
- **`max-age=0` and `must-revalidate` without a server are an error.** Consul's agent sends the old answer as a 200 with `MISS`, and no word of the error.
- **`stale-if-error` works.** In Consul it has no effect.
- **`Cache-Control` counts for all three kinds** when there is no contact, in Consul for the third only.
- **A prepared query over DNS asks each time** unless `cache_max_age` is set, and without a server its last answer goes on for `max_stale`. In Consul `use_cache` alone keeps the first answer and does not ask again, and with `cache_max_age` the query is `SERVFAIL` after that time without a server.
- **`near` counts with `?cached`.** Consul's agent leaves it out for `/v1/catalog/service/<name>` and prepared queries, and answers as without it.
- **The first read of a service with another tag or filter is a `HIT`** if anybody has read the service before, as it is the same view. In Consul it is a `MISS`.
- **A service whose subscription does not come is never an empty list.** The read goes to a server after 5 seconds at most, and has its answer or its error. Consul's agent answers a blocking read with a short `wait` with 200 and `[]`.
- **After three failed subscriptions an open request takes over.** Consul's agent goes on to try the subscription, with pauses of up to 2 minutes.
- **What nobody reads goes after 20 minutes, of each kind.** Consul keeps lists and prepared queries for longer; no end was found in 78 minutes.
- **DNS does not say `NXDOMAIN` without a server**, neither for a name that it denied before nor for an address. It is `SERVFAIL`.
- **`?cached` at a server is the server's own data**, always as new as the server is. A server of Consul has a cache like that of an agent, which can stop to follow.
- **At servers of Consul the keys of an object can come in another order each time**, for example in `Meta`, as the servers send them so, unless a subscription feeds the answer. Consul's agent sorts them. Compare such answers as JSON, not as text.
- **The `ContentHash` and `?hash=`** of `/v1/agent/service/<id>`: see [The services and checks of an agent](#the-services-and-checks-of-an-agent).

## The services and checks of an agent

Every agent, a server too, has services and checks of its own, and **the catalog has to agree with them**. The agent looks at its node there as it starts, after each change, and every 1 to 2 minutes (up to 3 minutes from 129 members on, 4 from 257 on), and registers what is missing or different.

**Before you update from a version without this: the first start removes services.** What the catalog has on the node of an agent and the agent does not have goes, with its checks, as with an agent of Consul. That counts for servers and client agents, as soon as they start:

- services and checks that you registered with `/v1/catalog/register` under the name of a server or a client agent, also if that entry has no node ID;
- services of the agents of a Consul cluster whose snapshot you restored, if an unsu agent has the same node name;
- `NodeMeta` and `TaggedAddresses` that somebody wrote on such a node.

Look before: `curl -s 'http://127.0.0.1:8500/v1/catalog/node/<name>'` for each agent. Give what should stay a node of its own that no agent has, for example `"Node": "external"`. The service `consul` and the check `serfHealth` belong to the servers and always stay.

- **Nothing is removed on a guess.** If the catalog cannot be read whole, as without a leader, the agent changes nothing and tries again after 15 to 30 s, or as soon as a server is there. A node name that the catalog has under another node ID belongs to another agent: its entries stay, and the log has the refusal with both IDs, `refused by the catalog, and tried again`.
- **Each removal is a line in the log**, `removed from the catalog, as this agent does not have it`, with the ID and the name, also if you deregistered the entry yourself.
- **One gap is left.** Before a removal the agent looks at the node at the leader once more. If another agent takes the node name over between that look and the removal, one of its services can go; it registers it again with its next sync.
- **Tags that somebody sets in the catalog at the wrong moment can be lost**, with `EnableTagOverride`: if they change between the agent's look at the leader and its write, or during a long sync, the agent writes the ones it saw. Look at the tags after you set them, and set them again if they are not there.
- **A refused entry does not hold up the others.** It is tried again every 15 to 30 s, and logged once. A new definition or another token is tried at once, a new status of its check is not.
- **`EnableTagOverride` leaves the tags of a service to the catalog**: the agent takes over what somebody set there. That also counts for the registration that turns it on: if it brings new tags too, those of the catalog win. Register the tags first, then turn it on.
- **When a server is found again** a client agent syncs after 1 to 4 s, in a large cluster up to some seconds later, so that not all come at once.
- **`the catalog does not follow the services and checks of this agent`** comes at most once a minute, with the reason. The catalog then shows the old state until a server with a leader answers.
- **A new output of a check with the same status waits** for half of `check_update_interval` to one and a half (5 min by default), a new status does not.
- **After a restore** the services of the servers come back at once, those of client agents with their next full sync, so within 1 to 2 minutes in a small cluster.
- **`agent/state.redb` in `data_dir` has what was registered over the API**, also the tokens of the definitions, in clear text: the file is 0600, so keep its backups as you keep a password. It is not in a snapshot of the cluster. Without it the agent starts with nothing, removes its services from the catalog, and warns that the file is not there, which is right once, after the update.
- **An agent whose file is damaged does not start**, since it would remove its services from the catalog. Bring the file back from a backup of the stopped agent, or move it away and register the services again. A file that a later version wrote is refused too. **So an update cannot be taken back with this file:** from the version on that runs checks other than TTL, the file is of version 2, which older ones refuse. The first start of the new version raises it, even one that fails afterwards, for example for want of a port. Copy the file before the update, with the agent stopped.
- **A TTL check goes on over a restart**: it keeps its status until its TTL has run out since the last beat, however long the agent was away. A kill can lose the last second or so of status changes, and with a slow disk some more: the check is back with the status from before, until the next beat. Up to a quarter of the TTL can be missing too, so a check with a beat just in time can turn critical early, until the next one.
- **`service`, `services`, `check` and `checks` in the config files** are read at the start and with each [reload](#changes-to-the-config). A file can have several `services { }` blocks but only one `service { }`. A check of its own can name a service of any file with `service_id`.
  - **What is no longer in the files goes from the catalog** with the first sync after the restart or the reload.
  - **The same ID twice:** the last one counts, in the order of the files (in a file `services` before `service`, `checks` before `check`), and the log names both places. IDs that differ in case are the same. A check beside the services counts before one in a service. The same goes for two services whose checks have one ID: **the first service is without that check then**, and the log says so. Of two in the same service the last one counts, with a line in the log too.
  - **In a file and registered over the API:** the API changes the service until the restart. Then that of the file counts, the other is dropped with its checks, and the log says so. A service of a file that is deregistered over the API is back after a restart.
  - **After a restart** the checks of the files keep their status and output, as those that were registered over the API. One that is for another service since then starts anew, as its definition has it, `critical` without a `status`.
  - The `token` of a definition is used for its registration, and never shown. Give the file mode 0600: the log warns if every user can read it.
  - **A definition that is refused stops the start**, before the agent opens a port, with the file and the name: a script without its key, a wrong value, a service without a name. `unsu validate` finds the same. Two things are found only when the port is open: a check for a service that is neither in the files nor registered, and files that have no room beside what is registered. The agent ends then too.
  - **What differs from Consul:** the service ID `consul` and a check status such as `good` are refused in files too. Names of keys count in any case and with or without `_`, so `EnableTagOverride` is taken. In `proxy.config` a list with one element stays a list.
- **An ID or a name has at most 512 bytes for a service and 4096 for a check**, as in the catalog of unsu, and all services and checks of an agent have some 32 MiB, as they are in memory: each element of a list counts 48 bytes more than its text, each entry of a map 144, and each check has a copy of the tags of its service. A service with nothing but a name counts some 3 KB. 1 000 services with 10 tags and 2 checks each are far below that. **A service has room for some 32 000 tags**, since a write to the catalog has at most 65 536 values and the tags twice, in the service and in its check. More of any of these is refused with a 400, and in a config file it stops the start. An agent of Consul takes longer names. Tags that the catalog has for a service with `EnableTagOverride` and that are beyond these limits are not taken over; the log says so once.
- **Everybody who may send a `PUT` to the HTTP port can register and deregister**, and replace a service of the same ID. `allow_write_http_from` limits who that is.
- **`ContentHash` of `/v1/agent/service/<id>` is unsu's own**, so it differs from that of a Consul agent for the same service. What of a service changes it is as in Consul as far as that was recorded; that tags which the agent takes over from the catalog (`EnableTagOverride`) change it, and that an unreadable `index` or `wait` is a 400 without `hash` too, are choices of unsu. But a change that is taken back at once can go unnoticed by a program that waits with `?hash=`, and a negative `wait` is 5 minutes, not for ever. After an update from a version of unsu where `?hash=` did not wait yet, the hash is another one once.
- `/v1/agent/health/service/name/<name>` shows all checks of the node with each instance. An answer above about 64 MB is refused with a 500; ask by the ID, or with `?format=text`.

## Checks

**Checks run on the agent that has them**, by HTTP, TCP, UDP, gRPC, H2PING, as a script or in a container of Docker. The first run comes after a random part of the interval, after a start of the agent within 10 s, and each next one an interval after the end of the last. A check that is registered again with the same definition goes on as it was. Registered for another service it gives that one its old status until the first run.

| Type | Keys | When it is `passing` |
|---|---|---|
| HTTP, HTTPS | `HTTP` | the code is 200 to 299; 429 is `warning` |
| TCP | `TCP` | the connection is there, with `TCPUseTLS` its handshake too |
| UDP | `UDP` | an answer comes, whatever is in it |
| gRPC | `GRPC` | the health service of the target says `SERVING` |
| H2PING | `H2PING`, with TLS unless `H2PingUseTLS` is `false` | the PING is answered |
| Script | `ScriptArgs` | exit code 0; 1 is `warning` |
| Docker | `DockerContainerID` and `ScriptArgs` | as for a script, which runs in the container. The address of Docker is `DOCKER_HOST` in the environment of the agent, else `unix:///var/run/docker.sock` |
| TTL | `TTL` | a beat with that status came in time |
| Alias | `AliasService`, `AliasNode` | all checks that it looks at are |

**Not there:** checks of systemd services (`OSService`), which Consul does not have on Linux either: a registration is a 500 `not implemented`, and in a config file it stops the start. They and checks of Windows services are planned for Phase 5. Checks of proxies come with the service mesh.

- **`DeregisterCriticalServiceAfter` of a check removes its service** with all its checks when the check has been `critical` for that time, which is a minute at the least. The agent looks every 30 s and logs each removal. The time counts from the first result that was `critical`, and begins anew with each registration of the check and with a restart of the agent. A check that has had no result yet removes nothing, nor does one of the node, nor a script that does not run because its key was taken away. **For an alias the time counts only while something was found to be wrong**, and begins anew after any other state: not while no server answers, so an outage of the servers removes no service, and not while every `critical` check that it sees on this agent is one of those that remove nothing. An alias of a service on another node cannot tell them from others: there such a check counts. Each new registration of a check that the alias sees begins the time anew too, so a program that registers itself again and again holds the alias up. **A service of a config file is back after a restart.** Before this version the agent warned and kept the service: look for the key in your definitions before you update.
- **Whoever may register can look around with the eyes of the agent.** A check connects to any host and port that the agent reaches, and the last 4096 bytes of the answer are in its `Output`, which everybody reads who reaches the API. That includes services that listen only on the loopback address of the agent's machine, and the metadata address of a cloud, `169.254.169.254`, which can give out credentials: a check can send any method, header and body. Redirects are followed, up to ten, to other hosts too, so the target of a check that you trust can point it elsewhere; `DisableRedirects` turns that off for one check. With `enable_agent_tls_for_checks` the agent shows its certificate to every target of a check that asks for one, but behind a redirect not to another host or port, nor from `http` to `https` of the same host: a check of `http://x` that is sent on to `https://x` fails if that needs the certificate, so give it the `https` address. Consul's agent can be used in the same way. The limit is `allow_write_http_from`, and what the firewall lets the agent's machine reach.
- **HTTPS and TLS checks trust the CAs of the system**, not those in the `tls` block. With `enable_agent_tls_for_checks = true` they trust those of `ca_file` or `ca_path` in `tls.defaults` instead, and show the certificate there to a target that asks for one. A `ca_path` without a certificate stops the start then.

### Scripts

- **Scripts need a key**, as in Consul: `enable_local_script_checks = true` for those in config files, `enable_script_checks = true` for those over the API too. Checks in containers count as scripts. With the second one, whoever may register runs programs as the user of the agent. **If you take the key away, stored scripts do not run any more**: after the restart such a check is `critical`, and its output names the key.
- **A script has the user and the environment of the agent**, with all that is in its variables. At its timeout, and when the agent ends, it is killed with its process group; only a child with a session of its own (`setsid`) goes on, for ever if nothing ends it, and with a script that does this each run can leave one more. A script that leaves a child in its group has ended only when that child has closed its output.
- **Scripts can outlive the agent in two cases.** After a `kill -9` of the agent a script runs to its end, and for that long another run of it can be beside it. And an agent that is stopped waits at most 1 s for its programs: one that the system is still starting then, as from a disk that does not answer, or that hangs in such a disk, can be left. The log then has `not all programs of checks have ended`. A systemd unit ends what is left in both cases, as soon as the disk lets it go, unless you set `KillMode=process` or `none` in it. Without one look for them before you start the agent again, if two runs at once would do harm.

### Aliases

- **An alias shows the worst status of other checks:** those of a service of this agent (`AliasService`, its ID), of a service on another node (`AliasNode` too), each time with the checks of the node that are of no service, or with `AliasNode` alone only these. It follows at once, but that a service without checks on another node has come or gone it can notice up to 60 s later. A new output with the same status does nothing, unless it is of the first result.
  - **Two services whose aliases point at each other hold each other critical**, as in Consul, also when what was wrong is over. Take one of the two aliases away. The same goes for an alias that is a check of the node and one in the service that it points at, as each sees the other. An alias in the service that it points at is fine: unlike in Consul it does not count itself, nor an alias that has not looked yet, and it does not repeat the output of another alias. Of two aliases that are checks of the node, and point at it or at its services, neither counts the other. **With `AliasNode` in such a circle, also with the name of the own node, a service is removed** if its alias has `DeregisterCriticalServiceAfter`: each alias takes the other for the cause.
  - **An alias of a node that the catalog does not have is `critical`**, `Node nope could not be found`. In Consul it passes, and so it would turn well when a dead node is removed after 72 hours.
  - An agent asks the servers once for each node, whatever the number of its aliases, and for 128 nodes at most, those of the files and of what was registered over the API together. A registration beyond that is a 400, and **with more in files and registrations together the agent does not start**. While no server answers, aliases of nodes are `critical` with the reason, after the 7 s (`performance.rpc_hold_timeout`) in which the agent looks for another server.

### Limits of checks, and what they cost

- **Bounds:** 8192 checks that are not TTL checks on an agent, 1024 runs over the network at once, but at most one for every 8 files that the agent may open (`LimitNOFILE` of systemd), and 64 scripts. What is above that waits. `checks wait longer than their interval for a place to run` in the log means that too many checks hang: give them a shorter timeout or a longer interval.
- **64 names are looked up at once**, as the call of the system for it cannot be ended. With a DNS server that does not answer, checks of names can fail that have nothing to do with it; the log then has `checks wait for the lookup of their names`. Addresses instead of names do not have this.
- **What it costs:** 8191 HTTP checks of 10 s against an address of the same machine, so some 820 runs a second, took a third of a processor core and 135 MB of memory in all, on a server with nothing else to do. A beat of a TTL check took 0.9 ms at the median and 2.2 ms at the 99th percentile meanwhile. That is for answers that stay the same. TLS, names and long answers cost more.
- **Answers with a counter or a time in them cost more too**, as each is a new output, which goes to the catalog after `check_update_interval`: on a machine with other work the same checks took 38 to 47 % of a core and some 225 MB, and a beat 1 ms at the median and 13 to 60 ms at the 99th percentile. With answers that stay the same it was 26 to 31 %, 165 MB and 6 to 8 ms there. The agent compares itself with the catalog at most once a second for that.
- **When very many checks change at once, the catalog is behind**, for all checks of the agent: each changed check is a write of its own, one after the other, some 320 to 800 a second depending on the machine. If 8191 checks fail at once, as with a dead switch or DNS server, the last one is in the catalog after 12 to 15 s on a fast machine, and after some 25 s at 320 a second. Nothing is lost. With 8191 checks that change their status at every run the agent and its server took 250 to 320 MB, and no more after 25 minutes than after 7.

### What of a check differs from Consul

- **UDP and Docker have a timeout.** At Consul a UDP check stands still for good at the first answer that is lost, and a Docker check waits for ever. In unsu both are `critical` then and run again. If a target loses an answer now and then, set `FailuresBeforeCritical`. While a command in a container still runs, no second one is started, and the check is `critical`.
- **A check that is registered with another type stops being the old one.** At Consul both go on.
- **An alias does not count itself**, and does not repeat the output of another one. It notices checks of its node at once, not after 60 s, and a node or a service that is not there is `critical`. More under [Aliases](#aliases).
- **A registration does not wait for a run.** A request that is out is given up, so its target sees a connection that closes. Its result counts for nobody. A script that was replaced or deregistered runs to its end, and its successor waits for that.
- **The status stays over a restart.** Consul sends every check but TTL through `critical`. So a service that died together with its agent looks well for up to 10 s and one timeout. After a `kill -9` a status can be a second old, and an output some minutes, or missing, until the first run.
- **The same definition again changes nothing** in when the check runs. At Consul a program that registers itself more often than the interval is hardly ever checked.
- **Texts:** the password of a URL is `***` in outputs and in the log. The own port of a connection is left out, and the DNS server of a name that is not found. Docker's output comes without the 8 bytes that Docker puts before each part. Look for the beginning of an output, not for all of it.
- **Names of headers go out as `X-Lower`**, however you write them.
- **On a redirect to another host or port** a check sends of its own headers `User-Agent` and `Accept…` alone, and a request with a body is not sent on after a 307 or 308: its result is that code.

### What is as in Consul, and may surprise

- **An HTTP check passes though its body hangs**, if the code was 200: the header was there in time. Give such a program a path that says how it is.
- **Of a long answer the last 4096 bytes are in `Output`**, or `OutputMaxSize` if that is less. `check_output_max_size` changes the 4096, up to 1 MiB, which the catalog of all servers then has to hold; a check in a config file needs its own `output_max_size` too to have more than 4096. With `discard_check_output = true` nothing is kept, but for the texts of TTL checks. Nothing says that the beginning is missing; the output of a script has a line that does.
- **A secret in the path or the query of a URL, or in the answer of the target, ends in `Output`**, and so in the catalog, for everybody who reads it. Put it into a `Header` of the check: that goes neither into an output nor into the catalog. It is in the agent's own store and in the config file.
- **A URL that is none is taken**, and the check is `critical` when it runs.
- **`tls.defaults` alone changes nothing for checks**, as said above.

## Consul client agents beside unsu servers

Consul 2.1.1 client agents work at unsu servers with their defaults. **If a server runs an unsu from before this version, set `use_streaming_backend = false` on every Consul client agent until all servers are updated:** each server answers for itself, and an older one refuses the subscriptions from which such an agent answers blocking and cached reads of `/v1/health/service/<name>`. It would answer them with errors, or with `[]` for a service that has instances. This setting does not help with `PUT /v1/txn` that only reads: such an agent, and since this version an agent or server of unsu too, sends it in a way that an older server does not know, so until all servers are updated it works or fails by the server that is asked, or by the leader.

What is left:

- **More than 8192 services at one agent**, or at several behind one address, need a second server that is free. A Consul agent has one subscription for each service and set of parameters that it was asked for with `?index=` or `?cached`, and a server takes 8192 from one address. The agent asks the next server for the rest by itself. If none has room, a `?cached` read is a 503 after up to 14 s, but **a blocking read with a `wait` of a few seconds is a 200 with `[]`**, as the agent has not given up by then. Plain reads and the services before that go on. Spread such readers over several agents, or set `use_streaming_backend = false` there.
- **When a server ends, the agent logs an `ERROR` for each subscription**, `subscribe call failed`, and a client that waits at it gets a 500 or 503, or an answer only when its `wait` ends. The next read is right at once. It is the same at Consul's servers.
- **After a restore** new reads show the restored state within a second. A client that waits with an index from before is woken by the next change only, as at Consul's servers.
- `/v1/health/connect/<name>` is empty, as unsu has no service mesh yet.

What differs from Consul: a subscription sends a service without the `Connect.SidecarService` of its registration. That happens only to one that was registered in the catalog with it: an agent registers a sidecar as a service of its own, which is sent whole.

### Which mix is tested

Each night the recorded API requests, DNS queries and commands are asked of a client agent in three clusters: an unsu agent at unsu servers, an unsu agent at Consul 2.1.1 servers, and a Consul 2.1.1 agent at unsu servers. Further tests, for both programs at the other's servers: the leader stops, the agent is killed, comes back and leaves, with a service, a TTL check and a session; and what a Consul agent on its defaults has from subscriptions while unsu servers stop, freeze, are restored and are updated one after the other. **Not tested:** Consul servers with ACLs, where an unsu agent cannot work yet, and other versions of Consul. Servers of both kinds in one cluster are not possible.

### When the node of an agent is removed

An agent that leaves, or that stays failed for 72 hours, loses its node, with its services, checks and sessions, as in Consul. A leader also removes the nodes that have no agent in its member list. **What differs from Consul:**

- **A new leader does that only 60 seconds after it began to lead**, as after a restart its member list may still be empty. Consul does it at once. The price: the node of an agent that left while no server led stays up to 60 seconds longer, and as passing, so DNS gives it out for that time.
- **A leader that sees no other living member removes none of them.** Then its own gossip is broken, not the agents. It logs `this leader sees no other living member` once: check `encrypt`, port 8301 and `retry_join` on that server. A server that is alone in its cluster removes them after 10 minutes, as its agents may really be gone.
