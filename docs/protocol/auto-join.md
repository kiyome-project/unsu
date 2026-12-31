# Cloud auto-join: `retry_join = ["provider=..."]`

Status: M14r, 2026-12-31: recordings G1 and G2, for M15. Providers: aws, azure, gce, k8s (P2-Q5).

## 1. Sources

Two kinds, and each fact says which:

- **[P..]**: a public page, read on 2026-12-31; the list is in section 9. The syntax is from Consul's documentation, the requests are from the references of the clouds. No release note, changelog or source repository was read.
- **obs**: Consul 2.1.1 (the image of `devenv/compose.yaml`) as a black box, `fixtures/server/m15/g1.py` and `g2.py`, two runs each. The agent ran in a container **without any network** (`--network none`). `clouds.py`, a server of our own, stood beside it on `lo` under the names and addresses of the clouds and answered as the references say. **No request went to a cloud, and no account was used.** So obs tells what Consul sends and what it makes of an answer, not what a real cloud does.

Where the documentation and the binary differ, both are given. The list is in section 7.

## 2. The entry

| | Source |
|---|---|
| `key=value key=value ...`, one string. Several entries, also of different providers, mix with addresses | [P1] |
| Since 1.0 values are literal, not URL-encoded (`a+b` and `c%20d` stay as they are) | [P1], obs |
| A value with a space, `=`, `\` or `"` stands in double quotes; `\"` and `\\` inside | [P1], obs |
| **Single quotes are no quotes**: `'a b'` gives `b': missing '='`, `'x=y'` gives `equals in key's value, enclosing double-quote needed` | obs |
| Spaces around the entry, between the pairs and around `=` do not matter; nor does the order, `provider` may stand anywhere | obs |
| An unknown key is ignored without a word | obs |
| Errors: `discover: K: duplicate key`, `K: missing '='`, `K: unbalanced quotes`, `unknown provider X` (upper and lower case count: `AWS` is unknown) | obs |
| **An entry without `provider=` in small letters is an address.** `Provider=aws ... secret_access_key=...` is looked up in the DNS as it stands, with the secret | obs |
| `HTTP_PROXY`, `HTTPS_PROXY`, `NO_PROXY` count | [P1] |

**The course (obs).** Entries are resolved in their order, at **every** attempt anew (`retry_interval`, 30 s [P2]). All addresses then go into one join, in order, doubles kept. An entry that fails is logged and the others are used; if nothing is left: `No servers to join`. A failure counts for `retry_max` like a join that failed. `-retry-join-wan` works the same. An address may carry a port (only k8s gives one), else the port is that of the own LAN pool (8301).

**No wrong entry stops the start (obs)**: the agent runs and logs `[ERROR] agent: Cannot discover address: cluster=LAN address="<the entry>" error="..."` at each attempt.

**Secrets (obs).**

- **That line holds the whole entry, `secret_access_key` with it**, also when only the cloud is away for a moment.
- `/v1/agent/self` hides by the name of the key: every key with `key` in its name is `hidden`, so `tag_key` too.

## 3. aws

### 3.1 Arguments [P1]

| Key | | |
|---|---|---|
| `tag_key`, `tag_value` | required | obs: not checked; without them the filter has an empty name |
| `region` | optional | else 3.3 |
| `addr_type` | `private_v4` | `public_v4`, `public_v6`. obs: another value is `private_v4`, with a line in the log |
| `access_key_id`, `secret_access_key` | optional | |
| `service` | `ec2` | or `ecs` |
| `ecs_cluster` | all | name or ARN |
| `ecs_family` | all | |
| `endpoint` | by region | URL. obs: `http://` works |

Rights: `ec2:DescribeInstances`; for ECS `ecs:ListTasks`, `ecs:DescribeTasks`, and without `ecs_cluster` also `ecs:ListClusters`, `ListServices`, `DescribeServices` [P1].

### 3.2 Credentials

Order [P1], obs with several at once (steps 1 to 4):

1. The arguments, both. With one of the two alone the next step counts (obs).
2. `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`; `AWS_SESSION_TOKEN` with temporary ones [A9].
3. `~/.aws/credentials` or `AWS_SHARED_CREDENTIALS_FILE`: INI, section `[default]` or `AWS_PROFILE`, keys `aws_access_key_id`, `aws_secret_access_key`, `aws_session_token`, `#` begins a comment [A8, A9].
4. The task role in ECS, 3.2.1.
5. The role of the instance, 3.2.2.

**Web identity works too, though [P1] does not name it (obs)**: with `AWS_WEB_IDENTITY_TOKEN_FILE` and `AWS_ROLE_ARN` [A15], `POST https://sts.<region>.amazonaws.com/`, a form with `Action=AssumeRoleWithWebIdentity&Version=2011-06-15&RoleArn=..&RoleSessionName=..&WebIdentityToken=<the file>`, not signed. Answer: XML, `AssumeRoleWithWebIdentityResult/Credentials/{AccessKeyId,SecretAccessKey,SessionToken,Expiration}` [A16]. **It comes after the environment and before the file.** If STS then fails, no later step is tried.

#### 3.2.1 ECS task role

`GET http://169.254.170.2$AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`; else `AWS_CONTAINER_CREDENTIALS_FULL_URI`, with the header `Authorization` from `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE` or `AWS_CONTAINER_AUTHORIZATION_TOKEN` (EKS Pod Identity sets the full URI and the file) [A10]. Answer as in 3.2.2, without `Code` [obs: taken so]. The relative one was observed.

#### 3.2.2 Instance metadata (IMDS)

| | Source |
|---|---|
| `http://169.254.169.254`, over IPv6 `http://[fd00:ec2::254]` (only Nitro instances) | [A3] |
| 1. `PUT /latest/api/token`, header `X-aws-ec2-metadata-token-ttl-seconds: N`, 1 to 21600. Consul sends 300 | [A3], obs |
| 2. `GET /latest/meta-data/iam/security-credentials/`: the name of the role. 3. the same with the name after it | [A4], obs |
| Both with the header `X-aws-ec2-metadata-token: <token>` | [A3] |
| Answer: `{"Code":"Success","AccessKeyId":..,"SecretAccessKey":..,"Token":..,"Expiration":"<RFC 3339>"}`; new ones are there at least 5 minutes before the old ones end | [A4] |
| Version 1, without a token: when the `PUT` gives 403, 404 or 405; `AWS_EC2_METADATA_V1_DISABLED=true` forbids it | [A11] |
| `AWS_EC2_METADATA_DISABLED=true`: not asked at all. `AWS_EC2_METADATA_SERVICE_ENDPOINT`: another address | [A11] |
| 401: token wrong or over; 403: switched off; 500, 503: again. Throttled for each instance: back off | [A5] |
| The answer to `PUT` has an IP hop limit of 1 by default, so **from a container behind a bridge it does not arrive**; a `PUT` with `X-Forwarded-For` is refused | [A3] |

**Time limits.** The reference of the SDKs: 1 s for each request, 1 attempt [A12], and says that the Go SDK does not have these settings. obs, metadata silent: the token three times, each 1 s and some 0.5 s of pause, then version 1; **after 5 s the whole step fails**. With an entry without `region` this is the first step, so 5 s for each attempt.

### 3.3 Region

obs, without `region`: ec2 asks `GET /latest/dynamic/instance-identity/document` and takes `region`. **`AWS_REGION` is not read**: outside of EC2 `region` must be in the entry. ecs asks `GET $ECS_CONTAINER_METADATA_URI_V4/task` [A6] and takes it from an ARN or the zone (which one is not known). The reference has a direct one as well: `/latest/meta-data/placement/region` [A5b].

### 3.4 EC2: request and addresses

`POST https://ec2.<region>.amazonaws.com/` [A1b], `Content-Type: application/x-www-form-urlencoded`, body (obs, decoded):

`Action=DescribeInstances&Version=2016-11-15&Filter.1.Name=tag:<tag_key>&Filter.1.Value.1=<tag_value>&Filter.2.Name=instance-state-name&Filter.2.Value.1=running`

GET with a query is the same to the API [A1c]. In the value of a filter `*` and `?` are wildcards [A17]. Answer: XML, `reservationSet/item/instancesSet/item` [A1].

| `addr_type` | Taken, for each instance (obs) | |
|---|---|---|
| `private_v4` | **`privateIpAddress` of the instance itself** | one. Interfaces are not read: an instance with addresses only there is left out |
| `public_v4` | **`ipAddress`** of the instance (public IPv4 [A2]) | one |
| `public_v6` | `networkInterfaceSet/item/ipv6AddressesSet/item/ipv6Address` | **all, of all interfaces**, in the order of the answer. The field `ipv6Address` of the instance is not read |

- **Pages.** `MaxResults` and `NextToken`; the answer has `nextToken` while there is more [A1]. AWS advises pages, as a call without them can be throttled or time out. **obs: Consul asks without `MaxResults` and does not follow a `nextToken`**: the second page is lost.
- `MaxResults`: AWS's own example uses 1000 [A18]. It must not stand beside a list of instance IDs (`InvalidParameterCombination`) [A1, A1c]; filters are fine. A page can be empty and still have a `nextToken`: only its absence is the end [A1c]. The lowest and highest value are on neither page.
- The order within an answer is not fixed [A1c].
- Errors: 3.8. obs: 403 is given up at once, 503 is asked three times in all, with some 1 to 3 s between them.

### 3.5 ECS: requests and addresses

`POST https://ecs.<region>.amazonaws.com/`, `Content-Type: application/x-amz-json-1.1`, `X-Amz-Target: AmazonEC2ContainerServiceV20141113.<Action>`, body JSON [A7].

| | obs |
|---|---|
| without `ecs_cluster` | `ListClusters` `{}`, pages by `nextToken`; then the next two for each cluster |
| `ListTasks` | `{"cluster":..,"desiredStatus":"RUNNING"}`, with `"family":..`; pages by `nextToken`, up to 100 a page [A7] |
| `DescribeTasks` | `{"cluster":..,"include":["TAGS"],"tasks":[..]}`, at most 100 tasks [A7] |

`ListServices` and `DescribeServices` were not sent. The tag of the **task** counts (`tags[].key/value`). Address: `attachments[].details[]` with the name `privateIPv4Address`, so only tasks with a network interface of their own (`awsvpc` [A7]). `containers[].networkInterfaces[].privateIpv4Address` alone is not enough. A task that is still `PENDING` was taken.

### 3.6 Signature, version 4 [A13]

- Canonical request: method, path (`/`), query (sorted), headers (`name:value\n`, small letters, sorted, trimmed), an empty line, names of the headers joined by `;`, SHA-256 of the body in hex; joined by `\n`.
- To sign: `AWS4-HMAC-SHA256\n<YYYYMMDDTHHMMSSZ>\n<YYYYMMDD>/<region>/<service>/aws4_request\n<SHA-256 of the canonical request>`.
- Key: HMAC-SHA256 chain of `"AWS4"+secret`, date, region, service, `aws4_request`.
- `Authorization: AWS4-HMAC-SHA256 Credential=<id>/<date>/<region>/<service>/aws4_request, SignedHeaders=.., Signature=<hex>`.
- To sign at least: `host`, all `x-amz-*`, and `content-type` if there is one. `X-Amz-Date` is needed. With a temporary credential `X-Amz-Security-Token` too, and signed.
- Not to sign: what a proxy may change, such as `connection`, `user-agent`, `transfer-encoding`.

**obs (`g2.py`): these rules give the signature of Consul for each of its requests.** A dozen lines of Python, `sign` in `g2.py`, came to the same 64 digits for all 66 requests of both runs.

- Consul signs `amz-sdk-invocation-id;amz-sdk-request;content-length;content-type;host;x-amz-date`, with `x-amz-security-token` and `x-amz-target` where they are sent. Sent and not signed: `User-Agent`, `Accept-Encoding`.
- `host` has the port if it is in the URL (`aws.test:8080`).
- **The path is encoded once more than it is sent**: `/a%20b/c+d//e` is signed as `/a%2520b/c%2Bd//e`. `//` stays. The examples of S3 are encoded once [A19]. With `/`, all that the clouds need, it makes no difference.
- The form encodes a blank as `+`; `*` as `%2A`, `~` stays. The JSON for ECS has `<`, `>` and `&` as they are.

**Vectors**, in `fixtures/server/m15/vectors/`; `g2.py check` signs all again:

| | |
|---|---|
| `aws.json` | five published examples with the hash of the canonical request and the signature: one of Glacier [A20], four of S3 [A19]. **One has a body** (`PUT`, `Welcome to Amazon S3.`), two a query. None is a form or for EC2 |
| `consul-1.json`, `consul-2.json` | the whole requests of Consul: ec2, ecs, both with a session token, with text beyond ASCII, a port and a path |

### 3.7 Hosts of the partitions

| Region | Host (obs, ec2; ecs for the first two) | Page |
|---|---|---|
| all others, `us-gov-*` too | `<service>.<region>.amazonaws.com` | [A21] |
| `cn-*` | `<service>.<region>.amazonaws.com.cn` | [A22], for another service |
| `eusc-*` | `<service>.<region>.amazonaws.eu` | not found; that the partition exists: [A23] |
| unknown (`xx-nowhere-9`) | `<service>.<region>.amazonaws.com`, no error | |

STS has regional hosts of the same form [A21]; `sts.amazonaws.com` is the old one for all.

### 3.8 Errors

| | Where the code stands | Source |
|---|---|---|
| EC2 | XML `Response/Errors/Error/{Code,Message}`, `RequestID` beside `Errors`; 4xx the caller's fault, 5xx the server's | [A1d] |
| ECS | JSON: **the header `X-Amzn-Errortype`, or `code`, or `__type` in the body**. The name may stand between `#` and `:` (`a.b#FooError:http://...` is `FooError`). Text in `message` | [A24] |
| STS | XML `ErrorResponse/Error/{Type,Code,Message}`, `Type` `Sender` or `Receiver` | [A25], the protocol; not on a page of STS |

Worth to tell apart:

| | EC2 [A1d] | ECS [A26] |
|---|---|---|
| wrong or unknown key | `AuthFailure`, `InvalidClientTokenId`, `SignatureDoesNotMatch` | `UnrecognizedClientException` 403, `IncompleteSignature` 403 |
| the credential has ended, the clock is wrong (by more than 15 minutes, EC2) | `RequestExpired` | `ExpiredTokenException` 403 |
| no right | `UnauthorizedOperation` | `AccessDeniedException` 403 |
| too many | `RequestLimitExceeded` | **`ThrottlingException`, 400** |

## 4. azure

### 4.1 Arguments [P1]

| Key | Environment | |
|---|---|---|
| `subscription_id` | `ARM_SUBSCRIPTION_ID` | obs: required, `subscription_id not provided as argument or environment variable` |
| `tenant_id`, `client_id`, `secret_access_key` | `ARM_TENANT_ID`, `ARM_CLIENT_ID`, `ARM_CLIENT_SECRET` | if one is missing: managed identity |
| `tag_name`, `tag_value` | | tags of the **network interface**, not of the machine |
| `resource_group`, `vm_scale_set` | | in place of the tags. obs: both or neither, else `unclear configuration` |

Rights: `Microsoft.Network/networkInterfaces/read`; for scale sets `Microsoft.Compute/virtualMachineScaleSets/*/read` [P1].

There is no key for another cloud than the public one [P1]; the others have hosts of their own (`login.microsoftonline.us`, `login.partner.microsoftonline.cn` [Z6]).

An argument comes before the environment (obs).

### 4.2 Credentials

**A client with a secret.** `POST https://login.microsoftonline.com/<tenant>/oauth2/v2.0/token`, a form with `client_id`, `client_secret`, `grant_type=client_credentials`, `scope=<resource>/.default`. Answer `{"token_type":"Bearer","expires_in":3599,"access_token":".."}`; error 400 with `error` and `error_description` [Z1]. The resource of the Resource Manager is `https://management.azure.com/` [Z2]. obs: Consul asks for `https://management.core.windows.net//.default` and looks at `/common/discovery/instance` and `/<tenant>/v2.0/.well-known/openid-configuration` before. Neither is needed for the request of [Z1].

**Managed identity.**

| | Source |
|---|---|
| `GET http://169.254.169.254/metadata/identity/oauth2/token?api-version=2018-02-01&resource=https://management.azure.com/` with the header `Metadata: true`, small letters | [Z2] |
| `&client_id=` for an identity that was assigned by the user, required if there are several. obs: from `AZURE_CLIENT_ID`; the argument `client_id` is not taken [P1] | [Z2] |
| Answer: JSON, `access_token`, `expires_in` **as a text** | [Z2] |
| **Never through a proxy**, no `X-Forwarded-For` | [Z3]. obs: with `HTTP_PROXY` set, Consul asks the proxy and finds nothing |
| 404, 429, 5xx: again with a pause that grows (0, 2, 6, 14, 30 s); 410: up to 70 s; other 4xx: no. 20 requests a second, 5 at a time | [Z2], [Z3] |
| App Service and others: `IDENTITY_ENDPOINT` with `X-IDENTITY-HEADER`, another address and version | [Z7], not tried |
| **Time limit.** obs: first one request without the header `Metadata`, to see if somebody answers, **1 s**; then the real one. Silent: over after 1 s | obs |

### 4.3 Requests and addresses

`Authorization: Bearer <token>`.

| | |
|---|---|
| tags | `GET https://management.azure.com/subscriptions/<sub>/providers/Microsoft.Network/networkInterfaces?api-version=2022-01-01` [Z4]: all of the subscription, the tags are compared at home |
| scale set | `GET .../subscriptions/<sub>/resourceGroups/<rg>/providers/Microsoft.Compute/virtualMachineScaleSets/<set>/networkInterfaces?api-version=2018-10-01` [Z5]: all, no tags |

Versions: those that Consul sends (obs); [Z4] shows a later one as well. Pages: `value[]` and `nextLink`, a whole URL [Z4]; obs: followed.

**Addresses (obs): every `properties.ipConfigurations[].properties.privateIPAddress` of every interface that matches**, in the order of the answer. `primary`, of the configuration as of the interface, is not looked at, IPv6 is taken as well, and an interface at no machine too. The documentation says "the first private IP address" [P1]. Name and value of the tag: upper and lower case differ.

429 has `Retry-After` in seconds [Z8].

**The machine of an interface is `properties.virtualMachine.id`**, in both lists [Z4, Z5]. It is not there if the interface is at no machine: in Microsoft's own example of [Z4] the first interface has it, the second has not. In a scale set it is `.../virtualMachineScaleSets/<set>/virtualMachines/<n>`. Whether the machine runs is not in the list.

**Errors.** Resource Manager: `{"error":{"code":"..","message":"..","target":"..","details":[..]}}`; `code` is made for programs [Z4]. Token: `{"error":"invalid_scope","error_description":"AADSTS70011: ..","error_codes":[70011],"trace_id":..,"correlation_id":..}`, 400; `error` is for programs, and Microsoft says never to act upon the text or the AADSTS numbers [Z9].

## 5. gce

### 5.1 Arguments [P1]

| Key | | |
|---|---|---|
| `tag_value` | required | a **network tag** (`tags.items[]` [G3]), not a label |
| `project_name` | optional | else from the metadata server, obs: also with a `credentials_file` that names a project |
| `zone_pattern` | all | RE2 |
| `credentials_file` | optional | not inside `-config-dir`, else it is read as a configuration |

**`label_key` and `label_value` (obs) are not in [P1]**, but work: both or neither (`label_key and label_value must both be set or both be empty`), in place of `tag_value` or with it (`tag_value or label_key must be provided`).

### 5.2 Credentials [P1], the order of 1 to 3 obs

1. `credentials_file`
2. `GOOGLE_APPLICATION_CREDENTIALS`
3. `$HOME/.config/gcloud/application_default_credentials.json`
4. The metadata server.

A file is JSON with `type` [G5, G7]:

- **`service_account`** (`client_email`, `private_key` as PEM, `private_key_id`, `token_uri`, `project_id` [G8]): a JWT, header `{"alg":"RS256","typ":"JWT","kid":..}`, claims `iss` (the email), `scope`, `aud` (`https://oauth2.googleapis.com/token`), `iat`, `exp` (1 hour at most), signed with RSA and SHA-256 (PKCS#1 v1.5), base64url. `POST https://oauth2.googleapis.com/token`, a form with `grant_type=urn:ietf:params:oauth:grant-type:jwt-bearer` and `assertion`. Answer `access_token`, `expires_in`, `token_type` [G6]. The clock must be right, else `invalid_grant` [G6].
- **`authorized_user`** (what `gcloud auth application-default login` writes): the same address, a form with `client_id`, `client_secret`, `refresh_token`, `grant_type=refresh_token` (obs; [G9]).
- Others: federation, impersonation [G7]. Not tried.

Scope: `https://www.googleapis.com/auth/compute.readonly` is enough [G1]; Consul asks for `.../auth/compute` (obs).

**Metadata server.**

| | Source |
|---|---|
| `http://metadata.google.internal/computeMetadata/v1/`, `http://169.254.169.254/...`, IPv6 only: `fd20:ce::254` | [G4] |
| Header `Metadata-Flavor: Google`, else refused | [G4] |
| `project/project-id`: text. `instance/service-accounts/default/token`: `{"access_token":..,"expires_in":3599,"token_type":"Bearer"}` | [G4b, G5b] |
| The server keeps a token until 5 minutes before its end; above 50 requests a second it may refuse | [G5b] |
| 503 during maintenance: again | [G4] |
| `?scopes=` is sent (obs) and has no effect [P1] | |

**Time limits (obs, metadata silent)**: 5 s for each request, six tries, some 31 s; then the same again for the token, so **about a minute**. The question for the project alone (no `project_name`) had **no limit at all** within 60 s: the agent hangs there and does not come to its other entries.

Away from GCE step 4 is tried only if a check finds that the machine is one: in the container `could not find default credentials` came at once, until `GCE_METADATA_HOST` was set. How a real machine passes that check is not known.

### 5.3 Requests and addresses (obs)

1. `GET https://compute.googleapis.com/compute/v1/projects/<p>/zones` [G2b]
2. for each zone that fits: `GET .../projects/<p>/zones/<zone>/instances?filter=tags.items:"<tag_value>"` [G2]

The filter for labels is `labels.<label_key>="<label_value>"`, for both `(tags.items:"..") AND (labels..="..")`. `zone_pattern` goes to the cloud as `?filter=name eq <pattern>`; nothing is checked at home. There **the whole name must match** [G1]: `west1-b` fits no zone, `europe-.*` does.

Pages: `nextPageToken`, `?pageToken=`; at most 500 a page [G2]; obs: followed for instances. There is a call for all zones at once, `/projects/<p>/aggregated/instances`, for which Google advises `returnPartialSuccess=true` [G1].

**Address: `networkInterfaces[0].networkIP`**, the first in the answer, one for each instance, an instance without interface is left out. `nic0` is the default one [G3]; that it is always the first is not written there. **The state is neither asked for nor looked at: a `TERMINATED` instance was taken.** `status` is in the answer: `PROVISIONING`, `STAGING`, `RUNNING`, `STOPPING`, `SUSPENDING`, `SUSPENDED`, `REPAIRING`, `TERMINATED` [G3]; the page on the life of an instance has `PENDING` and `PENDING_STOP` too [G10]. A stopped instance is `TERMINATED`. In `RUNNING` it may still boot; in `PENDING_STOP` it still works.

**Errors**: `{"error":{"code":403,"message":"..","status":"PERMISSION_DENIED","details":[{"@type":"type.googleapis.com/google.rpc.ErrorInfo","reason":..,"domain":..}]}}`, `code` is the HTTP status [G11]. obs: given up at once (403). The token's address: `error` and `error_description` [G6].

## 6. k8s

### 6.1 Arguments [P1]

| Key | |
|---|---|
| `kubeconfig` | path |
| `namespace` | [P1]: all, if not set. **obs: `default`.** The `namespace` of the context in the kubeconfig and that of the pod do not count. `namespace=""` is `default` too, so all namespaces cannot be had. |
| `label_selector`, `field_selector` | sent as they are. Nearly always in double quotes, as they hold `=` |
| `host_network` | `false`. obs: a word that is no boolean is an error |

### 6.2 Credentials

- **obs: the kubeconfig comes first, `$HOME/.kube/config` if none is named; the pod's own only if that file is not there**, also when a `kubeconfig` was named and is missing, without a word. [P1] says the other way round. `KUBECONFIG` is not read (obs).
- **In a pod**: `https://$KUBERNETES_SERVICE_HOST:$KUBERNETES_SERVICE_PORT`, `Authorization: Bearer` with `/var/run/secrets/kubernetes.io/serviceaccount/token`, CA `ca.crt` beside it [K2] ([K2] has the port in `KUBERNETES_SERVICE_PORT_HTTPS`; obs: Consul does not read that one, and without the other: `unable to load in-cluster configuration`).
- **A pod with IPv6**: the variable is the cluster address of the service `kubernetes` as it is [K4], so without brackets. obs: `2001:db8::1` gives `https://[2001:db8::1]:443/...`; whoever joins the two parts with a colon gets no address. The certificate holds for the address in the variable, not surely for `kubernetes.default.svc` [K2].
- **kubeconfig** [K3]: `current-context` → `contexts[].context.{cluster,user}` → `clusters[].cluster.{server, certificate-authority(-data), insecure-skip-tls-verify, tls-server-name, proxy-url}` and `users[].user.{token, tokenFile, client-certificate(-data), client-key(-data), username, password, exec}`. `-data` is base64 and comes first; paths are relative to the file [K3b]. **`exec` runs a program** that prints the credential. A kubeconfig from elsewhere can so run code [K3b].
- Right: `list` for pods.
- **What the tools of the three managed clusters write (public pages):**

| | `users[].user` | Without `exec` |
|---|---|---|
| EKS, `aws eks update-kubeconfig` | `exec`: `aws eks get-token` [K7] | no way shown |
| GKE, `gcloud container clusters get-credentials` | `exec`: `gke-gcloud-auth-plugin`; **the file that Google shows for machines without `gcloud` has it as well** [K8, K9] | client certificate, old, off for new clusters [K9] |
| AKS, `az aks get-credentials` | with Entra, from 1.24: `exec`: `kubelogin` [K10]. **`--admin`: `client-certificate-data`, `client-key-data` and `token`** [K11] | `--admin`, if local accounts are not switched off |

  So `exec` in all three of them, but for clusters of AKS with local accounts. The way that is the same everywhere is a ServiceAccount: a Secret of the type `kubernetes.io/service-account-token` with the annotation `kubernetes.io/service-account.name` gets a `token` that does not end [K12, K13]; it goes into `users[].user.token` of a kubeconfig made by hand. Kubernetes advises against it where short tokens will do. In a pod none of this is needed.
- **Time limit (obs)**: none within 60 s, the agent hangs there.

### 6.3 Request and addresses

`GET <server>/api/v1/namespaces/<ns>/pods?labelSelector=..&fieldSelector=..`, for all namespaces `GET <server>/api/v1/pods` [K1]. obs: asked without `limit`, so there are no pages.

With `limit=<n>` the answer has `metadata.continue` while there is more; the next request has the same query and `&continue=<it>`; an empty one is the end. **It is good for some 5 minutes, then the answer is 410 `Gone`: begin again, or without `limit`** [K5]. `remainingItemCount` is missing if there is a selector [K5].

**Errors**: `{"kind":"Status","status":"Failure","reason":"Forbidden","code":403,"message":".."}`; `reason` is for programs [K6].

| Pod (obs) | |
|---|---|
| `status.phase` other than `Running` | left out |
| condition `Ready` not `True` | left out |
| no address | left out |
| with `deletionTimestamp`, else running | **taken** |
| address | `status.podIP`, one; with `host_network` `status.hostIP`. `podIPs` is not read, so of a pod with IPv4 and IPv6 the first counts |

Port: the annotation `consul.hashicorp.com/auto-join-port`, a number or the name of a port of the pod [P1]. obs: a name gives `containerPort`, with `host_network` `hostPort`; an unknown name leaves the pod out. Without it no port.

## 7. Where the documentation is not what the binary does

1. azure `secret_access_key='...'` in single quotes, as [P1] shows it, is refused.
2. k8s without `namespace`: `default`, not all.
3. k8s: kubeconfig before the pod's own credentials.
4. azure: all addresses, not the first.
5. aws `public_v6`: all addresses, not the first.
6. ECS: only the task's own tags; services are not asked.
7. "all servers": of aws only the first page.

## 8. For M15 to decide

1. **Never log the entry (2).** Name the provider and the key that is wrong. The same for `/v1/agent/self`, where `tag_key` may stay readable.
2. **An entry with `=` but without `provider=`** should be refused at the start and not go to the DNS. Wrong entries in general: refuse at the start what can be seen without the cloud (unknown provider, missing key, quotes), or start as Consul does. An unknown key: a warning at least.
3. Single quotes: refuse with a hint, or take them, as the documentation of Consul shows them for azure.
4. **Several addresses**: azure, take all as Consul, or only `primary`. A wrong address costs a failed join, not more; a missing one can cost the join.
5. Follow the pages of aws; leave out instances of gce that do not run, and interfaces of Azure without `virtualMachine` (4.3). All only better than Consul.
6. k8s without `namespace`: `default` as the binary, or all as the documentation. All needs a right for the whole cluster, else 403.
7. A time limit for each entry, so that a silent metadata server does not hold up the others: 5 s for aws and 1 s for azure are what Consul has; gce and k8s have none.
8. No proxy for link-local addresses.
9. `exec` in a kubeconfig, `AWS_PROFILE`, web identity, federation: which of them in M15. Nearly all kubeconfigs of managed clusters need `exec` (6.2); without it a hint to the ServiceAccount token is needed.
10. RS256 for gce needs RSA signing; whether what unsu has for TLS offers it is for the plan.

## 9. Pages

Read on 2026-12-31.

| | |
|---|---|
| P1 | developer.hashicorp.com/consul/docs/deploy/server/cloud-auto-join |
| P2 | developer.hashicorp.com/consul/docs/reference/agent/configuration-file/join (`retry_interval` 30 s, `retry_max`) |
| A1, A2 | docs.aws.amazon.com/AWSEC2/latest/APIReference/ API_DescribeInstances.html, API_Instance.html |
| A1b, A1c, A1d | docs.aws.amazon.com/ec2/latest/devguide/ ec2-endpoints.html, Query-Requests.html, errors-overview.html |
| A17 | docs.aws.amazon.com/AWSEC2/latest/UserGuide/Using_Filtering.html |
| A3, A4, A5, A5b | docs.aws.amazon.com/AWSEC2/latest/UserGuide/ configuring-instance-metadata-service.html, instance-metadata-security-credentials.html, instancedata-data-retrieval.html, ec2-instance-metadata.html |
| A6 | docs.aws.amazon.com/AmazonECS/latest/developerguide/task-metadata-endpoint-v4.html |
| A7 | docs.aws.amazon.com/AmazonECS/latest/APIReference/ API_ListClusters.html, API_ListTasks.html, API_DescribeTasks.html, API_Task.html |
| A8, A9, A10, A11, A12, A15 | docs.aws.amazon.com/sdkref/latest/guide/ file-format.html, feature-static-credentials.html, feature-container-credentials.html, feature-imds-credentials.html, feature-ec2-instance-metadata.html, feature-assume-role-credentials.html |
| A16 | docs.aws.amazon.com/STS/latest/APIReference/API_AssumeRoleWithWebIdentity.html |
| A13 | docs.aws.amazon.com/IAM/latest/UserGuide/reference_sigv-create-signed-request.html |
| A18 | docs.aws.amazon.com/ec2/latest/devguide/ec2-api-pagination.html |
| A19, A20 | docs.aws.amazon.com/ AmazonS3/latest/developerguide/sig-v4-header-based-auth.html, amazonglacier/latest/dev/amazon-glacier-signing-requests.html |
| A21 | docs.aws.amazon.com/general/latest/gr/ ec2-service.html, ecs-service.html, sts.html |
| A22 | docs.amazonaws.cn/en_us/aws/latest/userguide/endpoints-arns.html |
| A23 | docs.aws.amazon.com/whitepapers/latest/aws-fault-isolation-boundaries/partitions.html |
| A24, A25 | smithy.io/2.0/aws/protocols/ aws-json-1_1-protocol.html, aws-query-protocol.html |
| A26 | docs.aws.amazon.com/AmazonECS/latest/APIReference/CommonErrors.html |
| Z1, Z6 | learn.microsoft.com/en-us/entra/identity-platform/ v2-oauth2-client-creds-grant-flow, authentication-national-cloud |
| Z2 | learn.microsoft.com/en-us/entra/identity/managed-identities-azure-resources/how-to-use-vm-token |
| Z3 | learn.microsoft.com/en-us/azure/virtual-machines/instance-metadata-service |
| Z4, Z5 | learn.microsoft.com/en-us/rest/api/virtualnetwork/network-interfaces/ list-all, list-virtual-machine-scale-set-network-interfaces |
| Z7, Z8 | learn.microsoft.com/en-us/azure/ app-service/overview-managed-identity, azure-resource-manager/management/request-limits-and-throttling |
| Z9 | learn.microsoft.com/en-us/entra/identity-platform/reference-error-codes |
| G1, G2, G2b, G3 | docs.cloud.google.com/compute/docs/reference/rest/v1/ instances/aggregatedList, instances/list, zones/list, instances |
| G4, G4b, G5b | docs.cloud.google.com/compute/docs/ metadata/querying-metadata, metadata/predefined-metadata-keys, access/authenticate-workloads |
| G5, G7 | docs.cloud.google.com/docs/authentication/application-default-credentials |
| G6, G9 | developers.google.com/identity/protocols/oauth2/ service-account, web-server |
| G8 | docs.cloud.google.com/iam/docs/keys-create-delete |
| G10 | docs.cloud.google.com/compute/docs/instances/instance-lifecycle |
| G11 | google.aip.dev/193 |
| K1 | kubernetes.io/docs/reference/kubernetes-api/core/pod-v1/ |
| K2 | kubernetes.io/docs/tasks/run-application/access-api-from-pod/ |
| K3, K3b | kubernetes.io/docs/reference/config-api/kubeconfig.v1/, kubernetes.io/docs/concepts/configuration/organize-cluster-access-kubeconfig/ |
| K4 | kubernetes.io/docs/concepts/services-networking/service/ |
| K5 | kubernetes.io/docs/reference/using-api/api-concepts/ |
| K6 | kubernetes.io/docs/reference/kubernetes-api/definitions/status-v1-meta/ |
| K7 | docs.aws.amazon.com/ eks/latest/userguide/create-kubeconfig.html, cli/latest/reference/eks/update-kubeconfig.html |
| K8, K9 | docs.cloud.google.com/kubernetes-engine/docs/how-to/ cluster-access-for-kubectl, api-server-authentication |
| K10, K11 | learn.microsoft.com/en-us/azure/aks/ kubelogin-authentication, control-kubeconfig-access |
| K12, K13 | kubernetes.io/docs/ concepts/configuration/secret/, tasks/configure-pod-container/configure-service-account/ |

## 10. Not tried

- Anything against a real cloud or a real Kubernetes, so also: what a cloud answers to a wrong signature, and whether its answers have the shape of the references.
- The published examples and our own calculation agree with Consul's signatures; no cloud has judged them.
- No kubeconfig was made by the tools of a cloud: what they write is from their pages.
- The end of a credential while the agent waits; `exec` and client certificates in a kubeconfig; `IDENTITY_ENDPOINT`; the AWS partitions of China, GovCloud and Europe beyond the name of the host; IMDS over IPv6.
