<!--
SPDX-FileCopyrightText: 2026 Norca contributors
SPDX-License-Identifier: MPL-2.0
-->

# norca-platform

The platform operators of Norca and the provider application they call, in
one repository. An operator is an application outside the core that turns
objects of the operator framework into things of a platform; the provider
application, `norca-provider`, knows the platforms (a cloud, the VMs of a
lab) and keeps their credentials. **One platform is one directory under
`providers/` and one type of `norca-provider`**, serving node scaling, load
balancers and DNS challenge records with the same credentials.

- **Node scaling** (`nodescaler/`): the core decides how many nodes a
  `NodeGroup` should have (`spec.replicas`); the operator `norca-nodescaler`
  creates and deletes the machines through a **node provider**.
- **Load balancers** (`loadbalancer/`): a service asks for a load balancer
  with `expose { load_balancer { class = "..." } }`; the operator
  `norca-loadbalancer` keeps a `norca.io/LoadBalancer` object for it and has
  the load balancer made by its built-in `nomad` class or by the provider of
  a **load balancer class**.
- **Certificates from ACME** (`certificate/acme/`): the servers keep the
  certificates of `norca.io/Certificate` objects; for an issuer that signs
  through an ACME certificate authority the operator `norca-acme` fulfils
  their orders, and proves the names over HTTP or through the provider of a
  **DNS zone**.

**The operators run in the operations namespace `norca-system`.** Their
jobs, leases and secrets and the token Variables of the providers are there
by default, the flags of the binaries and the examples here as much as the
operator packs of the registry; the objects they serve stay in the
namespaces of the teams. Give rights in `norca-system` to the operators of
the cluster only. The namespace must exist (norca-deployer creates it):

```shell
norca namespace apply -description "Norca operators" norca-system
```

## Layout

```
provider/                 the framework of norca-provider: the type registry, the configuration file,
                          the build of the providers, one HTTP server for both contracts
provider/params/          the typed parameters of a type (required, secret, dynamic, published)
provider/wire/            what both contracts share: the error shape and the bearer token
provider/node/            the node contract: types, handler, client of the operator; providertest checks a provider
provider/lb/              the load balancer contract: types, handler, client of the operator; lbtest checks a provider
provider/dns/             the DNS contract: types, handler, client of the operator, the DNSZone kind; dnstest checks a provider
provider/registrar/       the NodeProvider, LoadBalancerClass and DNSZone objects of the providers and their heartbeat
providers/<platform>/     one directory per platform: aws, gcp, hcloud, digitalocean, vultr, scaleway,
                          nginx, tcpproxy (load balancers), docker (nodes), rfc2136 (DNS), mock (all three);
                          all links them
nodescaler/operator/      the node scaling operator: reconciles the NodeGroup objects with their providers
nodescaler/bootstrap/     the bootstrap of a machine: the node's certificate and agent configuration, as cloud-init
nodescaler/join/          the hardened node identity: the join endpoint of the operator and norca-join on the node
loadbalancer/operator/    the LoadBalancer operator, with its kinds (loadbalancer.kind.hcl,
                          loadbalancerclass.kind.hcl), their schemas, its ACL policy and a job file
cmd/norca-provider/       the provider application
cmd/norca-nodescaler/     the node scaling operator
cmd/norca-join/           the program on a node that makes its key, joins with a one-time token and renews
certificate/acme/         the ACME operator: accounts, orders, the HTTP-01 answers, DNS-01 through the DNS
                          contract; its ACL policy
cmd/norca-loadbalancer/   the LoadBalancer operator (and the proxy of its nomad class)
cmd/norca-acme/           the ACME operator
```

## The node scaling operator

`norca-nodescaler` reconciles every `norca.io/NodeGroup` with a `provider`:
it asks the provider for the instances the scale (`spec.replicas`) is
missing, in a request that is idempotent by its ID (`<region>/<group>/<n>`).
Each instance has a name of the operator (`<base>-<n>-<i>`, a host name of
at most 63 characters) and a bootstrap of its own; the node it runs
registers with that name in the meta key `norca.instance`, which is how
nodes are matched with their instances. The base names the region and the
group, `<region>-<group>`: the instances of `workers-dc1` in the region `eu`
are `eu-workers-dc1-<n>-<i>`. That plain base is used when the region is a
host name without a dash, the group is a host name (lower case letters,
digits and dashes), and the base has at most 39 characters and does not end
in a dash and eight hex digits. Any other pair gets a mark: the region and
the group are made host names (lower case, a dash for every other
character), joined with a dash and cut to 30 characters, and followed by the
first eight hex digits of the SHA-256 of the exact region, a zero byte and
the exact group name. The instances of `Edge_Pool` in `eu` are
`eu-edge-pool-c26f0640-<n>-<i>`, and those of `workers` in the region
`eu-west` are `eu-west-workers-55cfcdb7-<n>-<i>`: a region with a dash
always gets the mark, because the plain base would not say where the region
ends (`eu` and `west-workers` are `eu-west-workers-<n>-<i>`). So two groups,
and two regions that use the same group of a provider, never name a machine
the same.
The operator writes the status of the group:

| Field | Meaning |
| --- | --- |
| `replicas` | Ready nodes of the group's instances. |
| `joining` | Live instances whose node has not joined yet, or has joined and still starts. The slow ones are left out (they no longer count as capacity). |
| `failed` | Instances the provider reports as failed. |
| `capacity`, `allocatable` | The size of a machine from the provider, less `spec.node.reserved`. |
| `nodes` | One entry per instance: `instance`, `state`, `request`, `created` (by the clock of the provider), `seen` (when the operator saw it first, by its own clock) until it joined, then `node` and `ready`, `slow` while it joins after `join.slow_after`. |
| `lastRequest` | The number of the last request. |
| `pendingRequests` | The requests the provider answered whose instances its listing has not all shown: `number`, `count` (the instances the request made), `at` (when it was made, the last time), `asks` (how many times it was made), `asked` (the largest number of instances it was made for: its instances have the names `<base>-<number>-1` to `-<asked>`), `listed` (the IDs of the instances a listing has shown) and `listedNames` (their names: a request made again does not name them). |
| `join` | The join failures in a row (`failures`, `lastFailure`), the template (`revision`) and `resumed` generation they count for, `since`, the time of the last failure or of the last instance tried while the group was stopped, and `try`, the number of that request. An instance counts when its label `norca.join_revision` names that template and generation. |
| `conditions` | `ProviderAvailable` (`UnknownProvider`, `ProviderUnavailable`, `UnknownGroup`, `InvalidProvider`), `Provisioned` (`Quota`, `NoCapacity`, `Invalid`, `ProviderError`, `JoinFailing`, `NotListed`), `JoinFailing` (`TooManyFailures`, `WaitingForJoin`, `RetryDue`), `RepairHeld` (`TooManyDown`, `ReplacementFailed`, `NotReplaced`), `ForeignNode` and `NetworkCovered` (`Covered`, `NotCovered`, `NetworkUnchecked`, `NoNetwork`). |
| `strayNodes` | Nodes of the group without an instance: `node`, `name`, `instance`, `kind` (`gone`: down, what is left of a deleted instance; `foreign`: ready). |
| `madeIneligible` | The nodes the operator made ineligible because the provider did not have their instance (`node`, `name`, `at`): only these are made eligible again, when the listing shows their instance. |

**The minimum.** A group has at least one node (`min` is 1 when it is left
out or 0). The autoscaler keeps the minimum and writes it to
`spec.replicas`. Nodes that no provider made can stand by for it (they name
the group in their meta, `norca.scale_standby`): then the scale is lower,
down to 0. So while `spec.replicas` is not set, the operator asks for no
instance and removes none, and the message of `Provisioned` says so. In a
group that the autoscaler does not write to (`enforce = false`, or
`engine = "external"`) a missing `spec.replicas` is the minimum.

**Nodes that stay down** for `repair.after` (15 minutes by default) are
replaced, and `spec.replicas` stays as it is. When half or more of the nodes,
at least two, are down, one node is replaced, and the next one only when the
replacement is ready: an outage costs one machine, and nodes that are really
dead come back one after the other. `RepairHeld` is `True` then, with the
reason `TooManyDown`. When the replacement does not join in `join.deadline`, or
goes down as well, the reason is `ReplacementFailed`, and the next one is made
`repair.retry_after` later (1 hour by default, from 10 minutes to a day), or at
once for a new template or `rolling.generation`. The condition names the time.
The next one takes the place of the one that failed, which is deleted then: it
stays until then, as it may join when the others come back, and it has
`join.deadline` again from then on. These replacements go on while
`JoinFailing` stops the group from asking for other instances, and one that
joins ends `JoinFailing`.
`NotReplaced` says that none can be replaced: they are protected, or no
instance is asked for at the moment (with `JoinFailing`, until the next try). `status.repair` keeps the last
replacement. With `repair.enabled = false` no node is replaced.

**A node at its age limit** is removed before its new node is there only when
the provider refuses new instances and the headroom of the group covers it.
Of `headroom_nodes` and `headroom_percent` the smallest value counts, that of
the group or of a window of its `schedule`, whether the window is active or
not.

**The join of the nodes.** An instance whose node has not joined by
`join.deadline` (15 minutes) is deleted, counted from when the operator saw the
instance first (`status.nodes[].seen`), and so is one the provider reports
as failed: both are join failures (events `JoinTimeout`, `InstanceFailed`).
After `join.max_failures` (3) in a row the group stops asking for instances
(`JoinFailing`) until the template (`spec.node`, the provider, its group)
changes or `join.resume_generation` is raised. Of the instances that were asked
for before that, neither a failure nor a join counts any more. Meanwhile it tries one
instance (`JoinRetried`) `join.retry_after` after the last failure (1 hour by
default, from 10 minutes to a day), while no other instance still joins and the
repair has no replacement of its own on the way. The condition names the time,
which stands in `status.join`, so a new operator neither shortens nor loses it. A
node that joins (`NodeJoined`) ends the row, and the group asks for the rest. When
the time is over and the group is not short of its scale, the reason is
`RetryDue`: an instance is tried as soon as the scale is raised. The autoscaler lowers
the scale of a stopped group again when nothing needs the nodes. A node still joining after `join.slow_after`
(5 minutes) no longer counts in `joining` (`JoinSlow`): the autoscaler asks for
no other one for the same work, but may for new work.

**Listings that lag.** The listing of a platform can show a new instance
later than the answer of the create. The status keeps each request
(`pendingRequests`) until a listing has shown all of its instances; those
not shown yet count as live and in `joining` for `-list-grace` (2 minutes),
so the next look does not ask for them again, a raised scale asks only for
the difference, and a lowered one waits for them to be listed before it
removes anything (they go first, as instances whose nodes have not joined).
After the grace time, if the group is short of its scale, the request is made
again with the same ID: a provider that has the instances answers with them
and creates nothing, the answer says what the request made, and the grace
time starts again. This is an event (`InstancesNotListed`), and `Provisioned`
is False (`NotListed`) until the listing shows them. A provider that has no
instance of the request left makes what the request names, so **the request
made again names only the instances no listing has shown, and no more of
them than the group is short of**: an instance the operator saw listed and
deleted since (a scale down, a join failure, a repair, a replacement) is not
asked for again. A record that does not name every listed instance (written
before `listedNames`) is not made again but forgotten, and what is missing is
asked for in a new request. With `-join-listen` it does not name an instance
whose node has joined either (it would have no bootstrap); when only such
instances are left to ask for, no request is made: while their nodes are
ready the grace time starts again (`InstancesNotListed`), otherwise the
request is forgotten. Set `-list-grace` above
the lag of the listing of the slowest provider; a request that was lost is
made again that much later. A machine can boot before the listing shows it:
while a request is in `pendingRequests`, the names of its instances count as
instances of the group, so a node with one of them is the node of its
instance (not a node without an instance, below), and with `-join-listen`
its join record is kept, so its certificate renews. Once the request is
forgotten, the names are handled like any other. A group that is deleted
(`spec.deletion.policy` `drain` or `terminate`) while a request is in
`pendingRequests` waits for its instances for the same grace time
(`status.deletion.waiting` names the request and until when): each is drained
or deleted when the listing shows it, and the join records of the group go
after them. The deleted group makes no request again; an instance that no
listing showed within the grace time and turns up later is an orphan.

**The bootstrap of a machine.** The deployer writes the static parts of a
region into the Variable `nodescaler/bootstrap/<region>` (namespace
`norca-system`, `-bootstrap-namespace`; it holds the key of the node CA, so
only the operator may read it):

| Item | Meaning |
| --- | --- |
| `ca` | The cluster CA (PEM), the `ca_file` of the agents. |
| `node_ca`, `node_ca_key` | The node CA of the region and its key (`norca-deployer pki issue-node-ca`). |
| `agent_config` | The agent configuration, a Go template with `.Name`, `.Region`, `.Datacenter`, `.Pool`, `.Class`, `.Meta`, `.CAFile`, `.CertFile`, `.KeyFile` and the functions `hcl` (a quoted string) and `hclmap` (a map as an HCL object). |
| `trust_domain` | The SPIFFE trust domain; the node gets `spiffe://<domain>/region/<region>/node/<name>`. |
| `validity` | The validity of a node certificate (`60d`). |
| `tls_dir`, `config_file`, `service` | Where the files go and the service of the agent, a systemd unit or an OpenRC service of that name (`/etc/norca/tls`, `/etc/norca/norca.hcl`, `norca`). The name is one both take: a letter or a digit, then letters, digits, `.`, `_` and `-`, without `.service`. |
| `join_binary` | Where `norca-join` is on the machines, for the join below (`/usr/local/bin/norca-join`). |
| `install_script` | Optional: a script that installs the `norca` binary, the CNI plugins, `norca-join`, the directories and the service of the agent (`norca-deployer node-scaling install-script`, written with `node_scaling.machine.install: boot`). The bootstrap writes it to `/usr/local/sbin/norca-node-install.sh` (0700) and runs it before it starts the agent or `norca-join`. Without it the image of the machine has all of that. The docker provider ignores it: it mounts the binaries itself. |

For each instance the operator issues a certificate with the node CA (the
file holds the leaf and the node CA), renders the agent configuration with
the node's name, datacenter, pool, class and meta (`spec.node.meta` and the
marks `norca.created_by`, `norca.node_group`, `norca.instance`,
`norca.request`, `norca.created_at`), and sends a cloud-init document that
writes the files and starts the agent. Every certificate is an event
(`CertificateIssued`: serial and expiry). Without the Variable no instance is
asked for (`Provisioned` False, `NoBootstrap`); `-bootstrap=false` sends only
the names, for a provider that brings its own machines.

**systemd or OpenRC, decided at boot.** One document serves machines with
systemd (Debian, Ubuntu, RHEL) and with OpenRC (Alpine): its last `runcmd`
line enables and starts the service with the init system that runs. With
systemd (`/run/systemd/system` exists) it runs `systemctl daemon-reload` and
`systemctl enable --now <service>`; otherwise, with `rc-service` there,
`rc-update add <service> default` and `rc-service <service> start`; on a
machine with neither it fails, and cloud-init logs the error. The lines of
`runcmd` are shell lines (YAML strings) in POSIX `sh`: cloud-init runs them
in its `sh` script, and tiny-cloud, the bootstrapper of the Alpine cloud
images, runs each with `sh -c` (it does not read the list form
`[cmd, arg]`). tiny-cloud (3.2, Alpine 3.22) handles `write_files` and
`runcmd` but not `hostname`: the machine takes the host name of its
metadata, and the agent configuration names the node anyway.

**The join: the key stays on the node.** With `-join-listen` the bootstrap
carries no key and no certificate: a **one-time token**, the join endpoints,
the cluster CA, the agent configuration and the service of `norca-join`, as a
systemd unit (`/etc/systemd/system/norca-join.service`) and as an OpenRC
service (`/etc/init.d/norca-join`, run by `supervise-daemon`, started again
10 seconds after it ended, as the unit is). The line of `runcmd` enables the
one of the init system that runs; a systemd machine first removes the
OpenRC service, since `systemctl enable` hands a script of `/etc/init.d`
with the name of the unit to `update-rc.d`, which refuses it.
`norca-join` makes the key on the machine, sends a certificate request with
the token to the **join endpoint** of the operator (every instance of the
operator serves it), and gets a certificate of `-join-validity` (7 days);
it starts the agent, renews the certificate at two thirds of its life with
the current one as its client certificate, and sends the agent SIGHUP: the
agent loads the new pair and keeps its connections. It starts and signals
the service of the agent with the init system that runs, as the bootstrap
decides: `systemctl enable --now` and `systemctl kill --signal=HUP`, or
`rc-update add`, `rc-service <service> start` and `rc-service <service>
reload` (the OpenRC service of norca-deployer sends SIGHUP on reload). On a
machine with neither it does not join, and keeps its token. The node carries the
meta `norca.identity = "join"` and no `norca.cert_expires`, so it is not
replaced for its age (an explicit `rolling.max_node_age` still applies).

- The endpoint proves itself with a certificate of the node CA whose only
  name is the URI `spiffe://<trust domain>/region/<region>/nodescaler/join`
  (`spiffe://no-spiffe.invalid/...` without SPIFFE): no node certificate
  carries it, so a node, which holds a node certificate, cannot pose as the
  endpoint. `norca-join` checks the chain against the cluster CA and that
  URI before it sends the token.
- A node certificate names its instance (`<instance>.client.<region>.norca`).
  The record of each instance is a Variable `nodescaler/join/<region>/<instance>`
  (in the namespace of the bootstrap): first the hash of its token and when
  it expires (the join deadline of the group and five minutes), after the
  join the serial of its latest certificate. The writes are check-and-set,
  so a token is used once, and **only the latest certificate of an instance
  renews it**: an older copy (a stolen disk) is refused (`RenewalRefused`,
  a warning in the log of the group). The records of instances that are gone
  and of tokens that expired unused are deleted at the next reconcile, and
  all records of a group when it is deleted with its instances (`drain`,
  `terminate`); orphaned instances keep theirs, so their nodes go on
  renewing. An instance is gone when neither the listing of the provider nor
  a request in `pendingRequests` names it, with one exception: the record of
  an instance that has joined, issued for a request the status does not know
  (its number is above `lastRequest`: the status write after the create was
  lost), is kept for `-list-grace` after the join. The record says that the
  instance is one of the group, so its node is not a node without an
  instance either, and a group deleted meanwhile waits for it
  (`status.deletion.waiting`). The look that finds it writes the request
  into `pendingRequests`; if neither that nor a listing names the instance
  by the end of the grace time, the record goes.
- **A request made again keeps the tokens of the first time.** When the
  operator makes a request again with its own number (a lost answer of the
  create, or instances its listing did not show within `-list-grace`), the
  provider answers with the machines it made the first time, which were
  started with the tokens of the first time. So the new token of an instance
  does not void the ones issued for it **by the same request** (the record
  names the request, `request`): they stay valid beside it
  (`previous_tokens`, hashes; at most 16, the oldest dropped first), each
  until its own expiry, which a new issue does not extend. Whichever of them
  a machine has, it joins once: the join voids every token of the name, and
  a used token is never valid again. An instance of the request that has
  joined gets no token and is not named in the repeated request, and its
  record is not written, so its renewals go on. A token issued for the name
  by another request replaces the record: every token before it is void.
- **The record of a name belongs to its group.** The instances of two groups
  have different names, and as a second guard an issue for a name whose
  record is of another group is refused while a machine of that group can
  use the record (it joined, or one of its tokens is valid): no instance is
  asked for (`Provisioned` False, `NoBootstrap`, event `BootstrapFailed`),
  and the record is left as it is. A record of another group that no machine
  can use any more is replaced.
- A renewal rotates the key: the endpoint refuses a request for the key of
  the current certificate (`RenewalRefused`), so a key that leaked does not
  stay valid through the renewals.
- **The join and the renewals are bound to the addresses of the instance.**
  The operator writes the addresses the provider reports for an instance
  into its record (`addresses`, and `seen` once it recorded what the
  provider reports), from the answer of the create and from later lists,
  only on a change; addresses once known are never cleared, a new non-empty
  list replaces them. The endpoint accepts a join or a renewal only from one
  of them (the peer address of the connection; no header is trusted); from
  another it answers 403 and records `JoinAddressRefused`, a warning in the
  log of the group: a stolen token or key. The token is issued before the
  instance exists, so a first join waits (503, `norca-join` tries again)
  until the operator has recorded the instance: its addresses, or that it
  runs without any. A provider that reports no addresses has no binding.
  Where a proxy, a load balancer or NAT in front of the endpoint changes the
  source address, turn it off with `-join-check-address=false`.
- The endpoints are `-join-url` (repeatable: a stable name or a load
  balancer) or, without it, the instances of the service `-join-service`
  (`nodescaler-join`) in the native catalog. Each answer gives the node the
  endpoints of the moment for its next renewal; a node whose endpoints all
  moved away between two renewals cannot renew, so give a stable
  `-join-url` where the operator moves often.
- Without an endpoint no instance is asked for (`Provisioned` False,
  `NoBootstrap`). Every join and renewal is an event of the group
  (`CertificateIssued`, `CertificateRenewed`).
- **The key can live in the TPM.** `-join-key-store` (or `spec.join.key_store`
  of a group, which wins) goes into `key_store` of the configuration of
  `norca-join`: `file` (the default, a PEM key file), `tpm` (the key is made
  in the TPM 2.0 of the machine and never leaves it; without `/dev/tpmrm0`
  the join fails) or `auto` (the TPM where the machine has one, else a
  file). With the TPM the key is ECDSA P-256 under the storage key of the
  owner hierarchy, the certificate request and the client certificate of a
  renewal are signed by the TPM, and the key file is a TSS2 PEM key file
  (`-----BEGIN TSS2 PRIVATE KEY-----`, as the tpm2 providers of OpenSSL
  write it): useless on another machine. The agent loads it (Linux). Each
  renewal makes a new key in the TPM and replaces the file; keys are loaded
  transiently, no NV slot is used. Linux only: `tpm` fails elsewhere, `auto`
  is a file. The node reports the key store in its requests, and the events
  of a key in the TPM say so (not verified: there is no attestation).

```shell
norca-nodescaler -region eu -join-listen :8490 -join-validity 168h -join-key-store auto
norca-join run -config /etc/norca/norca-join.json                       # the service of the bootstrap
norca-join run -config /etc/norca/norca-join.json -- norca agent -config /etc/norca/norca.hcl   # in a container
```

**Nodes without an instance.** A node with the marks of the group whose
instance the provider does not have is reported: down, it is what is left of
a deleted instance (`NodeWithoutInstance`); ready, it runs without a machine
the operator asked for, with a bootstrap that left through the user data for
example, and is foreign (`ForeignNode`): the operator makes it ineligible
for new work. So is a second ready node with the name of an instance that
has one (the first that registered is the node of the instance; a machine
that came up again leaves its old node down and is not foreign). Nodes
without the marks are left alone. This detects; it does not prevent.
The instances of the requests in `pendingRequests` are instances the
provider has (see the listings that lag). A node the operator made
ineligible because its instance was not known is in `madeIneligible`, and
is made eligible again (`NodeEligible`) when the listing shows the
instance, if the node says that it is of the request of that instance (the
meta `norca.request` of the bootstrap; when the node or the provider names none,
if the instance was created before the node was made ineligible, by the clocks
of both): the listing was behind. A node that had the name before the instance
was made stays ineligible, and so does a node that was ineligible already, a
second node of an instance, and a node that is being drained: the operator
undoes only what it did, for this reason alone.

**The network of a group.** The firewall of the servers must let the nodes
in: the range of a group (`spec.network`) must be inside the cluster ranges
of the region, which the deployer publishes in the Variable
`nodescaler/network/<region>` (`-network-variable`). The condition
`NetworkCovered` says whether it is (an event `NetworkNotCovered` when it
turns false); without the Variable it is `NetworkUnchecked`. It only warns:
the instances are asked for anyway.

**Orphans.** Every `-orphan-sweep` (5 minutes) the leader looks at the groups
of the available providers: an instance of this region whose node group is
gone, or no longer names that provider and group, is deleted after
`-orphan-after` (15 minutes) if it has no node, counted from when the sweep saw
it first, so a new leader counts anew; one with a node is left alone
and logged. With `-metrics-addr`, `norca_nodescaler_orphaned_instances` (the
orphans the last sweep left) and `norca_nodescaler_orphans_deleted_total`
count them by provider.

The status is shared with the autoscaler (`status.decision`): the operator
changes only its own fields and writes with the index it read. Scale down
comes next.

```shell
norca-nodescaler -region eu -provider-ttl 3m -token-namespace norca-system -list-grace 2m
```

## The provider application

`norca-provider` serves the providers its configuration file names, on one
HTTP server, and registers them in Norca: a `norca.io/NodeProvider` object
for a node provider, a `norca.io/LoadBalancerClass` object for each load
balancer class, a `norca.io/DNSZone` object for each DNS zone, all with the
same status (`heartbeat`, RFC 3339, and `version`), updated every `heartbeat_interval` (30 seconds), registered
again when an object disappears and removed on exit
(`-deregister-on-exit`). `-register=false` serves without touching Norca.

**Types.** A type is a platform. It declares the parameters its sides
share (the credentials, the API of the platform) and implements a node
provider, a load balancer provider, a DNS provider or several of them:

```
$ norca-provider types
docker - containers on the host of the provider, each running a Norca agent; for the lab and for trials [node]
  node.params:
    image                    string   (default debian:bookworm-slim)  the image of the containers ...
  node.groups[].params:
    cpu                      int      [required]  CPU of a machine of the group, in MHz
...
hcloud - Hetzner Cloud [loadbalancer]
  params:
    token                    string   [required, secret]  Hetzner Cloud API token (supports env:NAME or file:/path)
  loadbalancer.classes[].params:
    location                 string   (default fsn1)  Hetzner Cloud location name ...
    type                     string   (default lb11) [dynamic]  Hetzner Cloud load balancer type ...
```

Every parameter has a name, a type (`string`, `int`, `bool`, `duration`,
`list`), a description and optionally a default, `required`, an enum,
`secret` (never published; a value may be `env:NAME` or `file:/path`) and
`dynamic` (class parameters only: the operator sends the `parameters` of the
`LoadBalancerClass` object with every call and they override the configured
ones, so they change without a restart). The parameters that are not secret
are published: those of a group in the groups of the `NodeProvider`, those of
a class (and the shared ones) in `spec.parameters` of the
`LoadBalancerClass`. Unknown parameters and wrong types are errors at start.

**Configuration.** `providers.example.json` shows a full file:

```json
{
  "listen": ":8443",
  "tls": { "cert": "tls.crt", "key": "tls.key" },
  "advertise_url": "https://norca-provider.service.norca:8443",
  "heartbeat_interval": "30s",
  "providers": [{
    "name": "hetzner-eu", "type": "hcloud",
    "params": { "token": "${HCLOUD_TOKEN}" },
    "token_file": "/secrets/token", "token_variable": "nodescaler/providers/hetzner-eu",
    "node": { "groups": [{ "name": "fsn1", "max": 10, "params": {} }] },
    "loadbalancer": { "classes": [{ "class": "hcloud", "params": { "location": "fsn1" } }] }
  }]
}
```

- **What runs is what the file says**: only the sections a provider has
  (`node`, `loadbalancer`) are started, registered and served. A section the
  type does not implement is an error at start (`type nginx has no node
  provider`). `-serve node|lb|all` (default `all`) narrows what a process
  serves of its file; it never adds a section.
- **Endpoints.** The node provider of `hetzner-eu` is served at
  `advertise_url` + `/providers/hetzner-eu` (the endpoint of its
  `NodeProvider`), a class at `advertise_url` + `/classes/<class>`. `endpoint`
  in the node section or in a class replaces it, behind a port mapping or a
  proxy: the registered URL is not the address the process listens on.
- **The token** of a provider (`token`, `env:NAME` and `file:/path`
  resolved, or `token_file`) is required of every call to its node provider
  and its classes, as `Authorization: Bearer`; `token_variable` is the
  Variable in Norca (item `token`, in the namespace `norca-system`) the
  operators read to send it. **A provider with a `node` section keeps its
  token under `nodescaler/`** (`nodescaler/providers/<name>`): the node
  scaling operator may read only that path. The LoadBalancer, ACME and DNS
  operators read the tokens of classes and zones under `providers/` by
  default, so a provider that also serves classes or zones either gets
  their token path set to `nodescaler/providers/*` (`class_token_path` of
  the `loadbalancer-operator` pack, `zone_token_path` of `norca-acme` and
  `norca-dns`), or is split into two entries with a Variable each. Without a
  token the provider needs `no_auth` (a trusted network only).
- A class may limit itself: `internal: false` offers only public load
  balancers, `internal: true` requires a type that can make internal ones,
  `ports` (`"80,443,8000-8100"`) limits the frontend ports; the server checks
  both before the provider is called.
- **`${NAME}` and `${NAME:-default}`** in any string are replaced with the
  environment (an unset variable without a default is an error), so a file
  can be written for a job whose address and port are known when it is
  placed: `"listen": "0.0.0.0:${NORCA_PORT_api}"`. Inside a Norca job file the
  dollar sign is doubled in the `template` block.
- The LoadBalancer operator accepts `https` endpoints, `http` only with
  `-class-allow-http`, and trusts a private CA with `-class-ca-file`.

The server also answers `GET /healthz`, `GET /v1/types` (the linked types,
their capabilities and parameters), `GET /v1/providers` and `GET /v1/classes`
(what it serves; tokens are never listed).

**Running it.** The Norca API is read from the environment (`NORCA_ADDR`,
`NORCA_TOKEN`). As a Norca job, `NORCA_ADDR=unix://${NORCA_SECRETS_DIR}/api.sock`
with `identity { env = true }` uses the task API socket and the workload
identity; as a container in bridge mode, `NORCA_ADDR` is a server and
`NORCA_CACERT` the CA of the cluster. The ACL policy of the job needs
`read`, `write` and `write-status` on the kinds it registers
(`norca.io/NodeProvider`, `norca.io/LoadBalancerClass`) in the namespace
`"*"`, and nothing else. The `norca-provider` pack of the registry is a
complete job; the `Dockerfile` builds a `FROM scratch` image (the docker
platform needs the docker CLI and runs on the host).

```shell
norca var put -namespace norca-system nodescaler/providers/hetzner-eu token="$PROVIDER_TOKEN"
norca-provider -config providers.json
```

## The node provider contract

A node provider is registered with a `norca.io/NodeProvider` object (its
endpoint, the Variable with its token, the groups it offers) and keeps a
heartbeat in the status. A provider whose heartbeat did not change for
`-provider-ttl` (3 minutes) is `ProviderUnavailable`. The operator counts that
by its own clock, so the clock of the provider can be another one; an operator
that has just started takes an old heartbeat for one of a provider that is
gone until it changes. The operator calls it:

```
GET    {endpoint}/v1/groups/{group}                 the instances and the capacity of one node
POST   {endpoint}/v1/groups/{group}/instances       create instances (idempotent by request_id)
DELETE {endpoint}/v1/groups/{group}/instances/{id}  delete one instance
```

with a bearer token. A create request lists the instances, each with its
name and its bootstrap (`user_data`); the provider gives the machine that
name. **A create is idempotent by its `request_id`, by the instances the
provider has:** while it has an instance with the `request_id` (in any
state), a request with that ID is answered with the instances of the ID it
has, and nothing is created from the entries of the request, also when it
has fewer of them than the request names (a create that failed part of the
way, instances deleted since). The request is not brought up to the number
it names. The request the operator makes again names only instances of the
request that no listing has shown it, each with its bootstrap when the
operator has a bootstrap source, and no more of them than the group is short
of, so its entries can be fewer than, and other than, the instances the
provider has of the ID; what a group is short of beyond that is asked for
with a new ID. A
provider that has no instance left with the `request_id` treats the request
as a new one; it need not remember the IDs of requests whose instances are
gone. A request that cannot be served fails with a reason:
`quota`, `no_capacity`, `invalid` or `error`. The answer of a create that
fails is the error alone, without instances; one that fails part of the way
may leave the instances it made (with the `request_id`, in the listing,
where the operator finds them) or remove them. An instance may report its
`addresses`, every IP address its node's traffic to the operator can come
from (its own, a NAT in front of it), best already in the answer of the
create: the join endpoint binds the join and the renewals of the node to
them; without addresses there is no binding. See the package documentation
of `provider/node`.

**`provider/node/providertest`** checks a node provider against the
contract over HTTP, as the operator calls it: the capacity of a group
without instances, a create that is idempotent by its request ID (a request
made again creates nothing while an instance of it is left, and is a new
request once none is), the names,
labels and request IDs of the instances, invalid requests, the quota reason,
the delete, a restart that loses nothing, and the token. The mock and the
docker provider run it in their tests; a provider for a cloud runs it
against a test account:

```go
func TestContract(t *testing.T) {
	providertest.Run(t, providertest.Config{
		New:        func(t *testing.T) node.Provider { return newProvider(t) },
		Restart:    func(t *testing.T, _ node.Provider) node.Provider { return newProvider(t) },
		Group:      "fsn1",
		Params:     map[string]any{"size": "cx22"},
		QuotaGroup: "fsn1-small", QuotaMax: 2,
		Settle:     time.Minute, // the lists of the platform lag behind its writes
	})
}
```

**The docker platform** runs each instance as a container on the host it
runs on: it reads the files back from the cloud-init document of the
instance, writes them under `state_dir` and mounts them read-only at their
paths, mounts the norca binary of the host (`binary`), and runs
`norca agent -config <the .hcl file>` in `image` (a privileged container
with the host's cgroups, named after the instance). The agent of each
container keeps the cgroups of its tasks under a parent of its own,
`norca-node-<instance>.slice` (a `cgroup_parent` the provider adds after the
configuration of the bootstrap), so the agents of one host do not remove
each other's task cgroups; the parent is removed with the instance. The
containers carry the
labels of the request, so a restart of the provider loses nothing. A node
that joins with a key of its own runs `norca-join` of the host
(`join_binary`) with the agent as its child. An instance reports the
addresses of its container and those of the host (`host_addresses`; default
the host of the endpoint of the provider when it is an IP address that is
not a loopback one): a container reaches its own host from its bridge
address and other machines from the host's, after the masquerade of the
bridge. Toward the other machines the containers of one host share its
address, so the address binding of the join tells hosts apart, not
containers. It is for the lab and for trials, not for production.

```json
{"name": "lab", "type": "docker", "token_file": "/secrets/token", "token_variable": "nodescaler/providers/lab",
 "node": {"params": {"state_dir": "/var/lib/norca-provider"},
          "groups": [{"name": "dc2", "max": 3, "params": {"cpu": 2000, "memory": 1024, "disk": 10000}}]}}
```

## The load balancer contract

A class is registered with a `norca.io/LoadBalancerClass` object (its
endpoint, the Variable with its token, its capabilities `internal` and
`ports`, its published parameters) and keeps a heartbeat in the status. The
operator calls it:

```
PUT    {endpoint}/v1/loadbalancers/{namespace}/{name}   create or update (idempotent), returns the state
DELETE {endpoint}/v1/loadbalancers/{namespace}/{name}   remove
```

with a bearer token. `PUT` carries the whole desired state (service, port,
internal, the healthy targets, the parameters of the object) and returns
`ready`, `addresses`, `resource` and `message`. A failure has the shape of
the node contract (`{"reason": "invalid", "error": "..."}`): 422 for a
request the provider cannot satisfy (the operator does not retry it with the
same input), 502 for a failure of the platform. See the package
documentation of `provider/lb`; **`provider/lb/lbtest`** checks a provider
the way `providertest` does for nodes.

The load balancer platforms:

- **mock**: keeps the load balancers in memory. `ready` and `latency` are
  dynamic, so editing the `LoadBalancerClass` object makes the mock report an
  outage or a slow cloud.
- **tcpproxy**: a TCP listener per load balancer inside the provider; each
  connection goes to the next target (round robin) and to the next one when a
  target does not answer. After a restart the load balancers are back when
  the operator calls again. The firewall must allow their ports.
- **nginx**: writes one file per load balancer into `config_dir`, to be
  included in the `stream` context, and runs `reload_command` when something
  changed. A configuration that nginx rejects is rolled back.
- **hcloud**, **scaleway**, **aws**, **gcp**, **digitalocean**, **vultr**: the
  load balancers of the cloud through its REST API (no SDK), public and
  private ones where the cloud has them, with dynamic parameters for the type
  or size and the algorithm.

## The DNS contract

For the DNS-01 challenge of ACME an operator has to put a TXT record into a
zone. A zone is registered with a `norca.io/DNSZone` object (the zone, the
provider that serves it, its endpoint, the Variable with its token; the kind
is `provider/dns/dnszone.kind.hcl`) and keeps a heartbeat in the status. The
operator calls it:

```
PUT    {endpoint}/v1/txt/{name}   add a value to the TXT records of the name (idempotent)
DELETE {endpoint}/v1/txt/{name}   remove that value
```

with a bearer token and the body `{"value": "...", "ttl": 60}`. **The
contract writes challenge records and nothing else:** a name is
`_acme-challenge.<a name of the zone>`, so the token of a zone cannot change
what the zone serves. A name holds several values at once (a name and its
wildcard are proven at the same challenge name), and a clean up removes one
value and leaves the others. A failure has the shape of the other contracts:
422 for a request the provider cannot satisfy, 502 for a failure of the
platform. The provider answers when the platform has accepted the change;
the operator waits for the name servers itself. See the package
documentation of `provider/dns`; **`provider/dns/dnstest`** checks a
provider the way `lbtest` does for load balancers.

A zone is configured in the `dns` section of a provider:

```json
{
  "name": "dns-eu", "type": "rfc2136",
  "params": {"server": "ns1.example.com", "tsig_key": "norca-acme", "tsig_secret": "env:TSIG_SECRET"},
  "token_file": "/secrets/dns-token", "token_variable": "providers/dns-eu",
  "dns": {"zones": [{"zone": "example.com"}, {"zone": "example.org"}]}
}
```

The DNS platforms:

- **rfc2136**: dynamic updates (RFC 2136) signed with a TSIG key (RFC 8945),
  for BIND, Knot DNS, PowerDNS and other servers that accept them. `server`
  is the primary of the zones; the algorithm is `hmac-sha256` unless
  `tsig_algorithm` says `hmac-sha384` or `hmac-sha512`. One update message
  over TCP per call.
- **mock**: keeps the records in memory and serves them to nobody; `fail`
  and `latency` simulate an outage and a slow API.

## Adding a platform

1. Create `providers/<id>/`, implement `node.Provider` (`Group`, `Create`,
   `Delete`), `lb.Provider` (`Capabilities`, `Ensure`, `Delete`) and/or
   `dns.Provider` (`Present`, `CleanUp`).
2. Declare the parameters and register the type in `init()`:

   ```go
   var shared = []params.Param{
       {Name: "token", Type: params.ParamString, Required: true, Secret: true},
   }
   var classParams = []params.Param{
       {Name: "location", Type: params.ParamString, Default: "fsn1"},
       {Name: "type", Type: params.ParamString, Default: "lb11", Dynamic: true},
   }

   func init() {
       provider.Register(provider.Type{
           ID: "hcloud", Description: "Hetzner Cloud", Params: shared,
           Node: &provider.NodeSpec{GroupParams: groupParams, New: newNode}, // nil without node provider
           LB:   &provider.LBSpec{Params: classParams, New: NewLB},          // nil without load balancers
           DNS:  &provider.DNSSpec{Params: zoneParams, New: NewDNS},         // nil without DNS zones
       })
   }
   ```

3. Add a blank import to `providers/all/all.go`.

A constructor gets the resolved shared parameters together with those of its
section (`provider.NodeConfig`: the node parameters and the groups with
their parameters and max; `lb.Config`: the class parameters; `dns.Config`:
the zone and its parameters). `Ensure`
receives the whole desired state each time and must be idempotent; `Delete`
must accept what does not exist. An error wrapping `lb.ErrInvalid`
(`lb.Invalid(...)`) means the request cannot be satisfied. The server
serializes the calls for one load balancer. A platform with no state of its
own should find its resources by a name derived from the request (the
instance name, the namespace and name of the load balancer) or by a tag, so
it survives a restart. `Present` and `CleanUp` of a DNS provider work on one
value of the TXT records of a name and must leave the other values alone.
Run `providertest`, `lbtest` and `dnstest` in its tests.

## The LoadBalancer operator

`norca-loadbalancer` (`loadbalancer/operator`) reconciles every
`norca.io/LoadBalancer` object: it follows the healthy instances of the
service and has the load balancer made by the class of the object, the
built-in `nomad` class (a proxy job of the same binary, `norca-loadbalancer
proxy`) or a registered `LoadBalancerClass`. A class without a registration
is reported as `UnknownClass`, one whose heartbeat is older than
`-class-ttl` (three minutes) as `ProviderUnavailable`. It is installed as
the `loadbalancer-operator` pack of the registry; `loadbalancer.norca.hcl`
and `loadbalancer-policy.hcl` run it by hand, after
`norca object-kind apply loadbalancer.kind.hcl` and
`loadbalancerclass.kind.hcl`. It serves the objects of `-namespace`
(`default`, `*` for every namespace); its leases and the token Variables of
the registered classes are in `norca-system` (`-lease-namespace`,
`-class-token-namespace`), where the job runs too.

```shell
norca-loadbalancer -objects native -class-ca-file /secrets/ca.pem
```

## The ACME operator

`norca-acme` (`certificate/acme`) is the controller of the certificate
issuers that sign through an ACME certificate authority (RFC 8555), such as
Let's Encrypt:

```hcl
kind = "norca.io/CertificateIssuer"
name = "letsencrypt"
spec {
  external {
    controller = "norca-acme"
    config {
      directory = "https://acme-v02.api.letsencrypt.org/directory"
      email     = "ops@example.com"
      dns01 { zones = ["example.com"] }
    }
  }
}
```

The servers make the key and the signing request of a certificate and write
a `norca.io/CertificateOrder`; the operator places the order with the
certificate authority, proves every name, has the request signed and writes
the chain into the status of the order. **It never sees a private key of a
certificate and reads no secret of a namespace.**

| What | How |
| --- | --- |
| Account | One per issuer; the key is a secret of the operator (`norca-acme/accounts/<issuer>` in the namespace `norca-system`, `-secret-namespace`). `eab_secret` names a secret with `kid` and `hmac_key` for an external account binding. Writing the issuer object accepts the terms of the certificate authority. |
| Status of the issuer | `heartbeat` (every 30 seconds once the account of the issuer is open), `roots`, `account`, `directory`, `problem`. Without a heartbeat the servers order nothing. |
| Roots | The chains are verified against `roots` of the configuration, or against the roots of the system the operator runs on; the root a chain ends in is declared in the status before the chain is handed on. |
| DNS-01 | For a name in a `norca.io/DNSZone` of norca-provider (always for a wildcard). The record is added through the DNS contract; the certificate authority is told to look when every name server of the zone answers it (`-dns-propagation-check`, `-dns-resolver`). A zone whose provider has no heartbeat is waited for. |
| HTTP-01 | For every other name. The operator answers `/.well-known/acme-challenge/<token>` on `-http01-listen`; the edge must route that path of every host to it, also on the port that redirects to https. On the same port `GET /healthz` answers `204` while the process is up, and `GET /readyz` answers `204` while the instance is a target for the challenges: always without leader election, with it only on the instance that leads (`503` on a standby). |
| HTTP-01 settle time | An edge that routes by `/readyz` does not route to an instance at the moment it becomes ready: the check of the service runs on its interval, Norca passes the result on, and the edge reads the services on an interval of its own. A challenge the certificate authority checks before that reaches nobody, and its order fails. So for `-http01-settle` (30 seconds) after the instance became ready (its start; with leader election every time it gains the lead) the operator **answers the challenges at once but does not tell the certificate authority to check them yet**. The orders wait without a failed attempt and go on in the first pass (`-interval`) after the settle time; an order that comes later does not wait, and DNS-01 never does. `/readyz` does not wait for the settle time: the edge needs it to start routing. The default covers a check every 5 to 10 seconds with a timeout of 2, the second Norca takes to pass the result on, and the defaults of Traefik (services read every 15 seconds, a change applied 2 seconds later): with a longer check interval or refresh set it above their sum. `0` turns it off. |
| Failures | A request the certificate authority refuses fails the order with its problem, which the certificate shows. Its own failures and rate limits are tried again after `-retry-base`, doubled up to `-retry-max`, `-max-attempts` times. |
| Renewal | The suggestion of the certificate authority (ACME renewal information, RFC 9773) is passed on as `renew_after` of the order. |
| Revocation | The operator keeps the certificates it issued until they expire (`norca-acme/issued/<issuer>/<serial>`) and revokes the one a revocation order names, for the `reason` of the order (the name of an RFC 5280 CRLReason a subscriber may give: `unspecified`, `keyCompromise`, `affiliationChanged`, `superseded`, `cessationOfOperation`; none, or one it does not know, is unspecified). A reason the certificate authority refuses (`badRevocationReason`) is dropped: the certificate is revoked once more without it. |
| Restart | The order of the certificate authority is in the status of the object; an open challenge is presented again at once, and the certificate authority is told to check it after the settle time (`-http01-settle`), if it was not told before the restart. **Run one instance, or several with leader election**: the HTTP-01 answers are in the memory of the instance that works. |
| Leader election | With `-leader-election` the instances share a lease (the Variable `controller-lease/<controller>` in `-lease-namespace`, `norca-system`): only the one that holds it works, so an allocation that was lost but still runs while its replacement starts places no second order. Every call that changes something at the certificate authority, in a zone or in the secrets of the operator is made only while the lease cannot have passed to another instance. The other instances are standbys, they share no work. |
| HTTP-01 with leader election | The answers are only in the memory of the instance that leads, so **only that instance may get the challenges**. A standby answers `/readyz` and every challenge with `503` and the text `norca-acme standby: ...` (not the `404` of a token nobody knows), also for what it presented while it led. **Route by `/readyz`**: give the service that routes the challenge path a health check on `/readyz` that does not count for the health of the deployment (a standby fails it for as long as it is one), and let the edge see the healthy instances only. With a check on `/healthz` alone the edge also sends challenges to the standbys, and those challenges fail. |
| Change of the leader | The answers are not shared: those of the instance that led are gone with its lead, and the new leader presents the challenges of the open orders again in its first pass over them (an order that waits after a failed attempt: when the wait is over). **Until then, and until the edge follows the readiness of the new leader, nobody answers.** The new leader therefore tells the certificate authority to check a challenge only `-http01-settle` (30 seconds) after it gained the lead, so an order whose challenge was not handed to the certificate authority before the change waits and does not fail; an instance that loses the lead and gains it again waits again. **A challenge the certificate authority was told to check before the change cannot be held back**: if it checks while nobody answers, the challenge fails; the certificate authority then ends the order, the operator fails it with that problem, and the servers place a new order after their wait (a minute after the first failure). The same holds for a restart of a single instance. Nothing stays open: a failed order is placed again. |

The ACL policy is `certificate/acme/norca-acme-policy.hcl`. The TLS-ALPN-01
challenge is not supported.

The unit tests run the operator against a certificate authority of the
test. `certificate/acme/testdata/pebble/run.sh` runs it against Pebble, the
test certificate authority of the ACME protocol, and a BIND name server in
containers: an HTTP-01 and a wildcard DNS-01 certificate, the renewal
information, a revocation.

## Development

The Norca API client and the controller SDK come from the checkout next to
this repository (`replace` in `go.mod`): keep `norca` and `norca-platform`
side by side.

```shell
make test      # the tests
make lint      # golangci-lint v2 with .golangci.yml
make build     # bin/norca-provider, bin/norca-nodescaler, bin/norca-join, bin/norca-loadbalancer
```

The tests need no cloud, no nginx and no Norca. The end-to-end test of the
LoadBalancer operator (`loadbalancer/operator/e2e_test.go`) installs the
`loadbalancer-operator` pack on a dev agent: it needs a `norca` binary
(`NORCA_BINARY` or on the `PATH`) and a `norca-registry` checkout
(`NORCA_REGISTRY_DIR`, or next to this repository), and is skipped without
them. The whole chain on real machines is in the lab (`norca-lab`, cases
`nodescaler`, `loadbalancer`, `loadbalancer-docker`).

**Releases.** A tag `v<version>` (or the Release workflow run by hand with
the version of a tag) builds `norca-join` for linux/amd64 and linux/arm64
with `CGO_ENABLED=0` (`.github/workflows/release.yml`): one static binary
per architecture for glibc and musl (Alpine) machines alike, checked to have
no ELF interpreter and to run `norca-join --version` in Alpine and Debian.
The draft GitHub release has `norca-join_<version>_linux_<arch>`, a
CycloneDX SBOM per binary (`norca-join_<version>_linux_<arch>.cdx.json`)
and `norca-platform_<version>_SHA256SUMS`; norca-deployer downloads from it
with `node_scaling.machine.join_download: {source: official, version: ...}`.
The release notes name the norca commit the binaries were built with.

Commits are signed off (`git commit -s`).
