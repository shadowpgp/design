# 159 - Controlled drain and shutdown

Today the only way to take a proxy instance out of service is to stop it.
Nothing lets an administrator take it out of a pool first, close its connections without stopping it, or put it back.
This proposal defines four operations on an instance, cordon, uncordon, drain and shutdown, and the states they produce, `cordoned`, `draining` and `drained`.
The operations are served by an administrative listener of their own, absent unless configured, which authenticates every caller by a client certificate and serves only the callers its configuration names.
The drain is the per connection drain of [proposal 016](./016-virtual-cluster-lifecycle.md) and [proposal 083](./083-hot-reload-feature.md), reused as implemented.
This proposal is one of three answering [kroxylicious#4705](https://github.com/kroxylicious/kroxylicious/issues/4705): the readiness signal of [design#158](https://github.com/kroxylicious/design/pull/158) reports the states defined here, and [design#160](https://github.com/kroxylicious/design/pull/160) identifies the configuration an instance runs.

## Current situation

A stop signal reaches the proxy only through the JVM shutdown hook that `Kroxylicious` registers, which calls `KafkaProxy.close()`.
`KafkaProxy.doShutdown()` unbinds every gateway port, drains every serving virtual cluster in parallel, shuts the Netty event loop groups down, closes the meter registries and closes the virtual cluster registry.
The management server goes down in the Netty step, so `GET /livez` answers 200 until then and nothing marks the instance not ready.
Three timed waits follow the unbind: `virtualClusters[].drainTimeout` (default `10s`), the `shutdownTimeout` of the event loop groups (`network.proxy` and `network.management`, default `15s`), and up to 15 seconds for the registry's lifecycle executor, which a normal shutdown does not consume.
In the code the drain ends before the event loop groups begin to shut down, so the bounds add up, although proposal 016 and the proxy guide describe the drain as running inside the Netty shutdown window.
Nothing bounds the sequence as a whole: the unbind and the close of each cluster, which closes its filter factories, are joined without a timeout, so a step that does not return holds the process until its supervisor kills it.

`VirtualClusterLifecycle.startDraining()` moves a cluster from `serving` to `draining` and calls `ClientConnectionStateMachine.drain(timeout)` on a snapshot of its connections.
Each connection stops reading, lets the requests it had admitted reach the Kafka broker, delivers the responses and closes once nothing is in flight.
A connection still busy at the deadline is closed anyway.
While a cluster is not `serving`, a new connection is accepted and closed at once.
On the direct path (a virtual cluster without a router) a connection that sent a Produce request with `acks=0` waits for the deadline, because its in flight count never discounts a request that has no response.
That falls short of the Kafka client's view of in flight, which proposal 016 adopts, so it is a defect of the implementation and not a matter of design, and it belongs with the rework of that count in [kroxylicious#4366](https://github.com/kroxylicious/kroxylicious/issues/4366).

The management server exists when `management` is configured (`port` 9190, `bindAddress` `0.0.0.0` by default) and serves `GET /livez` and, when enabled, `GET /metrics`.
It answers GET only and has neither TLS nor authentication.
The operator points both probes of the proxy container at `/livez` and sets no `terminationGracePeriodSeconds`, so the Kubernetes default of 30 seconds applies, less than the 40 seconds the three waits add up to with defaults.

## Motivation

An instance has to be replaceable without interrupting the clients it serves, and without anyone on the other side of its connections doing anything.
That holds inside one cluster, and more so when the proxies of two organisations face each other across a boundary that only Kafka traffic crosses.

Kafka has no equivalent of an HTTP/2 GOAWAY, so the proxy cannot tell a client to go elsewhere.
It can only close the connection, as proposal 016 also observes, and the client reconnects to the address it was advertised.
The routing layer (a Service, a load balancer, DNS) therefore has to learn that the instance is leaving, and an administrator needs a way to say so before any connection is closed.
Where no orchestrator replaces an instance, each step of a replacement needs an operation that a person or an automation can call, with `kubectl cordon` and `kubectl drain` as the model.

## Proposal

### Scope

This proposal defines the operations cordon, uncordon, drain and shutdown, the instance states they produce, and the listener that serves them, in the same way on every platform.
It reuses the per connection drain of proposals 016 and 083 and leaves the virtual cluster lifecycle of proposal 016 unchanged.
It excludes cross site routing and active checking of the data path.
The states it adds are reported by the readiness signal of design#158, `GET /readyz` and `kroxylicious_proxy_state`, and the operations work whether or not anything reads that signal.

### Instance states

| State | Kind | Readiness | New connections | Existing connections |
| --- | --- | --- | --- | --- |
| `starting` | transient | not ready | not served yet | none |
| `serving` | resting | ready, if every virtual cluster serves | served | served |
| `cordoned` | resting | not ready | served | served |
| `draining` | transient | not ready | accepted and closed | drained |
| `drained` | resting | not ready | accepted and closed | none |
| `stopping` | transient | not ready | refused, the ports are unbound | drained, then none |

`starting`, `serving` and `stopping` are the states design#158 defines, and this proposal adds `cordoned`, `draining` and `drained`.
An instance stays in a resting state until an operation moves it, and leaves a transient state by itself.
The description of `kroxylicious_proxy_state` says which is which, and `serving` keeps its form because the virtual cluster lifecycle already publishes that name for its own resting state.
No metric is added: the three new states are values of that state metric, which design#158 defines.
An instance reports not ready from the instant it leaves `serving`, and ready again as soon as it is back in `serving` with its virtual clusters serving, so the routing layer learns of both with no delay added by the proxy.

These are states of the instance and not of its virtual clusters.
No virtual cluster leaves `serving` during a cordon or a drain (see Rejected alternatives).
The per connection drain of proposals 016 and 083 is the only drain mechanism, and the drain operation invokes it on every connection of the instance.
`draining` ends when no connection is left, and at the latest at the largest `drainTimeout`.
A client experiences a drain as a connection close, after its outstanding responses or at the deadline, and reconnects with its standard logic.

### Operations

| Operation | Trigger | Effect | Ends in |
| --- | --- | --- | --- |
| cordon | `POST /admin/cordon` | the instance reports not ready and keeps serving | `cordoned` |
| uncordon | `POST /admin/uncordon` | the instance returns to service | `serving` |
| drain | `POST /admin/drain` | new connections are closed on arrival and existing ones are drained within `drainTimeout`, with the ports still bound | `drained` |
| shutdown | a stop signal, `KafkaProxy.shutdown()` or `POST /admin/shutdown` | the ports are unbound, existing connections are drained within `drainTimeout`, and the process exits | process exit |

Cordon changes nothing but the readiness verdict, which lets the routing layer stop sending new connections before any is closed.
Drain closes every connection and keeps the ports bound (see Rejected alternatives).
A drained instance holds no connection and releases nothing else: its virtual clusters stay `serving` and its configuration is intact.
The states live in memory only, so an instance that restarts comes back `serving`.

One rule gives the status code of every operation: 200 once the instance is where the operation asks it to be, 202 while the operation is taking it there, and 409 when the operation cannot take it there from its current state.
Cordon asks for an instance that reports not ready until it is uncordoned, which holds in `cordoned`, `draining` and `drained`.
Uncordon asks for `serving`, drain asks for `drained`, and shutdown asks for the end of the process.

| Current state | cordon | uncordon | drain | shutdown |
| --- | --- | --- | --- | --- |
| `starting` | 409 | 409 | 409 | 202 |
| `serving` | 200, to `cordoned` | 200 | 202, to `draining` | 202 |
| `cordoned` | 200 | 200, to `serving` | 202, to `draining` | 202 |
| `draining` | 200 | 409 | 202 | 202 |
| `drained` | 200 | 200, to `serving` | 200 | 202 |
| `stopping` | 409 | 409 | 409 | 202 |

Cordon, uncordon and drain are idempotent, so a caller that lost an answer repeats the call, and repeating `POST /admin/drain` until it answers 200 is how a caller waits for the end of a drain.
Shutdown never answers 200, because the listener goes before the process does, so its end is read as no answer, and a call repeated after a supervisor has restarted the process stops the new one.
The status code is the contract, as for `GET /readyz`, and the body is the state word, a diagnostic for a person.

A caller that wants no connection refused or closed on arrival cordons the instance, waits until the routing layer has stopped sending it new ones, then drains it and stops it.
The wait belongs to the caller, so the proxy has no delay of its own (see Rejected alternatives).

### Shutdown

A stop signal, `KafkaProxy.shutdown()` and `POST /admin/shutdown` run one sequence, from any state.

1. The instance enters `stopping`, which design#158 reports as not ready.
2. Every gateway port is unbound, as today.
3. Every serving virtual cluster drains through its lifecycle, as today, within the largest `drainTimeout`.
4. The event loop groups shut down with their quiet period and timeout, the registries close, and the process exits.

The order is today's.
A stop that finds the instance `draining` joins the drain in progress and keeps its deadline, and one that finds it `drained` has nothing left to drain.
`POST /admin/shutdown` ends the process with the status of a clean exit, where a signal ends it with the status the JVM gives that signal.
What follows is decided by whatever supervises the process: a Kubernetes Deployment starts the container again in place, and systemd and Podman do so only under a restart policy that applies to a clean exit.
The route therefore stops an instance and does not replace it, which stays with the supervisor.
A stop during a `reconfigure()` finds no coordination today, which design PR https://github.com/kroxylicious/design/pull/117 defines.

### The administrative listener

The four routes are served by a listener of their own, which exists only when the configuration has a `management.admin` block.

```yaml
management:
  admin:
    bindAddress: 0.0.0.0
    port: 9191
    tls:
      key:
        privateKeyFile: /opt/kroxylicious/admin/tls.key
        certificateFile: /opt/kroxylicious/admin/tls.crt
      trust:
        storeFile: /opt/kroxylicious/admin/ca.pem
        storeType: PEM
    allowedCallers:
      - clientTlsSubject: 'CN=rollout,OU=Operations,O=Example,C=FR'
      - clientTlsSanDnsName: 'lb1.ops.example.org'
```

`tls` is the existing `Tls` type, the block a gateway takes, so its cipher suites and the named groups of [proposal 144](./144-pqc-support.md) apply here too.
A trust store is mandatory, where a gateway without one asks for no client certificate, and so is `allowedCallers`.
`bindAddress` and `port` have no default, so the listener is bound only where the configuration says.
It can sit on an operations network and be called from another host, for example the one that runs the load balancer.

The listener accepts TLS 1.3 only and requires a client certificate that the trust store verifies.
The trust store says which authorities may vouch for a caller, and `allowedCallers` says which callers may act: a call is served only when the caller's certificate also matches one entry.
An entry names one caller by one field of its certificate, under the name the transport subject builder already gives that field: `clientTlsSubject` for the subject distinguished name, `clientTlsSanDnsName` for a DNS name among its alternative names, and `clientTlsSanUri` for a URI among them.
A match is an equality, with no pattern and no match on the common name alone, and a subject is compared as an X.500 name, not as a string.
A caller that the trust store verifies and the list does not name is answered 403 with a fixed body on every route, whatever it sent.
A block whose `trust` is absent or is not a trust store, whose client authentication mode is not `REQUIRED`, whose `protocols` allow a version older than TLS 1.3, or whose key material cannot be loaded keeps the proxy from starting, as a gateway with unusable TLS material does today.
So does a list that is absent, is empty, or holds an entry without exactly one field or with an empty value.

The key, certificate and trust store files are watched and reloaded as for a gateway, so a certificate or a certificate authority is replaced without a restart.
The list is part of the configuration, so it changes with a restart, and instances meant to run one configuration carry the same list.
The listener closes each connection after its answer and resumes no TLS session, so every call is verified against the current trust store.
A served call is logged at INFO with the subject, issuer and serial number of the caller's certificate, its address, the entry that matched, the operation and the resulting state, and a refused one at WARN with the same certificate fields and address.

## Security considerations

The operations are mutating: whoever can call them can close every client connection of an instance, keep it out of its pool and stop it.
Restricting who can reach a port is therefore not enough, and every call is authenticated and authorised.

- The listener is absent unless configured, and it is separate from the management port, so a rule that opens port 9190 to a health check or to a scraper opens nothing here.
- Authentication is mutual TLS: the caller proves possession of a private key, no secret crosses the network, and the same handshake gives confidentiality and integrity.
  There is no mode without it, and TLS 1.3 keeps the client certificate itself out of sight of whoever reads the traffic.
- Authorisation is the list of callers: a certificate that the trust store verifies and the list does not name can call nothing.
  The authority therefore need not be kept for this listener, and can be the one that issues the other certificates of the organisation.
  It is still trusted for names: any authority that chains to the trust store can issue a certificate that carries a listed name.
- The proxy checks no revocation list.
  A caller is withdrawn by removing its entry, at a restart, and every caller of an authority by replacing that authority in the trust store, without one.
  The list withdraws a name and not a certificate: a stolen key keeps its name until its certificate expires, so its replacement is issued under another name, or the certificates are short lived.
  A reload that fails keeps the previous trust store and logs a warning, as for a gateway, so a replacement has to be checked.
- The routes are POST only, take no payload and change no configuration.
  They refuse with 403 a request that carries an `Origin` header, which a browser adds to every POST and command line clients do not.
- `ProxyCordon`, `ProxyUncordon`, `ProxyDrain` and `ProxyShutdown` with a `ClientActor` are suggested names for the audit logging of design PR https://github.com/kroxylicious/design/pull/85, which defines `ProxyStop` for the stop itself and no action for a caller's request today.

What remains is the holder of a certificate that the list names, and any authority that chains to the trust store.
Either can take every instance that lists the name out of service, put it back and stop it, and nothing more: no route reads or changes configuration, credentials or traffic.
Restricting who reaches the listener at the network stays worthwhile as a further layer, not as the barrier.
The readiness and metrics routes stay on the management port, inside the trust boundary design#158 states, and they expose states, not operations.

## Affected/not affected projects

Affected:

- `kroxylicious-runtime`: the instance states, the four operations, the administrative listener with its list of callers, a TLS context and a file watcher taken out of the gateway model, POST dispatch, and tests.
- `kroxylicious-kubernetes/kroxylicious-operator`: `terminationGracePeriodSeconds` on the pod template, set above the sum of the three waits, with reconciler tests.
  The operator computes the value, so it is not one of the user owned `podSpec` fields of [proposal 151](./151-proxy-pod-scheduling.md).
  It does not configure the administrative listener in this proposal, so an operator managed pod has no cordon and no drain, and leaves a Service when it is deleted.
- `kroxylicious-docs`: the operations and the listener in the proxy guide, with how to write an entry of `allowedCallers`, the sequence cordon, wait, drain, stop and the stop timeout that has to cover the three waits on each platform, the description of the virtual cluster `serving` state on a drained instance, the descriptions of `shutdownQuietPeriod` and of the relation between `drainTimeout` and `shutdownTimeout`, which do not match the code, the grace period in the operator guide, and a changelog entry.
- `compose/`: a `stop_grace_period` in the example, which has none today.

Not affected:

- `kroxylicious-api`, the filters and the plugin APIs.
- `kroxylicious-kubernetes/kroxylicious-kubernetes-api`: no CRD change.
- `kroxylicious-kubernetes/kroxylicious-admission`: the injected sidecar runs the same shutdown.
- `kroxylicious-app`: the shutdown hook and the exit codes are unchanged.

## Compatibility

### Upgrading

`management.admin` is a new configuration key and the proxy rejects unknown keys, so an instance is upgraded before the key is added to its configuration, and the key is removed again before a downgrade.
Under the operator the kubelet waits longer before it kills a pod that is still shutting down, because the grace period grows from the Kubernetes default to cover the three waits.

### Mixed versions

The change is additive: a configuration without `management.admin` gives today's management server and today's shutdown.
An instance that predates the change has no administrative routes and never reports `cordoned`, `draining` or `drained`.

## Future work

- A cordon and a drain for operator managed pods, which needs certificates for the listener and a way to name one pod in them, and `drainTimeout` on the CRD.
- Operations per caller on the listener, and a change of the list of callers without a restart.
- A deadline for the whole shutdown.
- A counter of connections closed on arrival while the instance or a virtual cluster drains, shaped with the failed connection follow-up of [proposal 154](./154-tls-connection-metrics.md) and with design PR https://github.com/kroxylicious/design/pull/148, which counts the connections its own filter rejects.

## Rejected alternatives

### A delay inside the proxy between not ready and the drain

An earlier draft kept the instance serving for a configured time after it reported not ready, before it unbound its ports or closed connections, so that the routing layer had time to notice.
Rejected because the delay is a stay in `cordoned` that the caller can ask for itself, and because only the caller knows how long its routing layer takes.
A connection that reaches an instance stopped without a cordon is refused, and the Kafka client retries it.
That is the case of every pod the operator manages until it has a cordon.

### A bearer token, or the network alone

Rejected because a token in a file would authenticate the holders of one shared secret and not a caller, would cross the network on every call, and would need TLS on the listener all the same.
A restriction by bind address, firewall, `NetworkPolicy`, loopback or socket permissions authenticates nobody: it limits who can reach the routes.

### The trust store as the whole authorisation

An earlier draft let every certificate the trust store verifies call every operation, and asked for an authority that issues the callers' certificates and nothing else.
Rejected because an organisation seldom keeps an authority for one purpose, and under a shared one any certificate it issues that can serve as a client certificate could stop an instance, a Kafka client's or a proxy's own included.
The transport subject builder of a virtual cluster is not reused for the decision either: it treats a certificate it cannot read as an anonymous client, where the listener has to refuse.

### The routes on the management port

Rejected because TLS is decided per connection, before the path is known: requiring a client certificate on port 9190 would lock out the kubelet's probes, which present none, and a token checked on the administrative paths alone would cross in clear.

### Unbinding the ports during a drain

A shutdown unbinds the ports and a drain does not, because uncordon would then have to bind them again, which can fail when another process has taken a port.

### Cordon and drain as virtual cluster lifecycle transitions

Rejected because the lifecycle of proposal 016 has no edge from `draining` to `serving`, and adding one would give a published state a second meaning.
A draining cluster is on its way out, while a drained instance has stepped aside with its configuration intact.
It would also show `draining` on `kroxylicious_virtual_cluster_state` for a cluster whose configuration has not changed, while the routing layer reads the instance.
