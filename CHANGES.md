# Changes

## v0.7.0 (2026-12-21)

The API, the messages in `braid.moq.v1` and the MoQT draft are unchanged.
Nodes on v0.6.0 and v0.7.0 can share a cluster. moq-go is still
[`draft-22` at 0d93cfd87041](https://github.com/floatdrop/moq-go/commit/0d93cfd870413aa47271899f0fba76bb113afe13),
implementing draft-ietf-moq-transport-22.

Requires Go 1.27.5 and [proc v0.7.0](https://github.com/braid-services/proc/releases/tag/v0.7.0).
`Receive` now reports an exit before queued mail. To finish queued work,
ask the process to stop with a message rather than calling `Exit`.

```sh
go get braid.services/moq@v0.7.0
```

## v0.6.0 (2026-12-16)

This release adds read-only calls to the `moq` process. The messages that
replicate advertisements between nodes are unchanged. moq-go is `draft-22`
at [0d93cfd87041](https://github.com/floatdrop/moq-go/commit/0d93cfd870413aa47271899f0fba76bb113afe13),
still implementing draft-ietf-moq-transport-22.

Requires [proc v0.6.0](https://github.com/braid-services/proc/releases/tag/v0.6.0).
Its wire is compatible with v0.5.0, but `proc.Info` now contains a slice.
Compare individual fields and use `proc.PID` rather than `proc.Info` as a map key.

```sh
go get braid.services/moq@v0.6.0
```

### Breaking

- `Watch` refuses a process with a bounded mailbox. Spawn the watcher
  without `proc.WithMailboxLimit` so it cannot silently miss a namespace
  or its withdrawal. `Subscribe` still accepts bounded mailboxes.
- If an `Authorizer` checks the number or order of setup tokens, allow a
  second Type 0 token beside `braid.moq.peer` before upgrading diallers.
  `braid.moq.node:<name>#<incarnation>` discloses the dialler's node ID to
  the accepting relay. Neither token proves identity. Leave
  `Config.Relay.ReportedRelay` unset: `Start` sets it.

### Added

- `ListTracks` and `ListNamespaces` page through advertisements known to
  one relay. `GetTrack` reports its upstream and downstream registrations
  and local traffic counters, not end-to-end delivery.
- `ListSessions` includes idle connections. Pass a session ID from that
  list or a track leg to `GetSession` on the same relay to see its active
  registrations. An incoming peer's `reported_relay` is self-reported and
  absent for older peers. These [queries](proto/braid/moq/v1/directory.proto)
  can associate track names with a connection; grant them separately in
  the inspector.

### Fixed

- `Subscribe` waits for the routes for streams and datagrams before
  returning success. A cancellation while the feed starts leaves no Down.
- A watch keeps its own prefix and sends each announcement its own copy.
- A track with zero namespace fields reaches the other nodes' discovery
  stores. A namespace containing an empty field is refused.
- A dial overtaken by a newer incarnation fails even after the node is
  forgotten and its retry state expires.
- Concurrent upstream dials can share the options slice returned by
  `UpstreamSessionOptions`.

## v0.5.0 (2026-12-12)

For braid.services/proc v0.5.0, whose wire is new: a cluster moves to it all
at once. moq's API and the messages of `braid.moq.v1` are v0.4.1's, and so
is its moq-go, `draft-22` at 05f4241, which implements
draft-ietf-moq-transport-22: clients see no change.

```sh
go get braid.services/moq@v0.5.0
```

### Breaking

- Requires braid.services/proc v0.5.0. proc v0.5.0 changed the wire: a node
  of proc v0.5 and one of an earlier release refuse each other's links. Stop
  the cluster and start it again on v0.5, or start v0.5 nodes as a cluster
  of their own and move the work to it. [proc's
  notes](https://github.com/braid-services/proc/blob/v0.5.0/CHANGES.md#v050-2026-12-12)
  list what else it breaks.
- `moq.proto` imports `PID` from `braid/proc/v1/pid.proto`, where proc
  v0.5.0 moved it: a program that compiles `moq.proto` itself gives that
  file too. The messages are as they were.

### Fixed

- With moq v0.4.1 and proc v0.5.0, a gRPC reflection client cannot resolve
  `moq.proto`'s descriptor. With v0.5.0 of both it can.

## v0.4.1 (2026-12-11)

Tracks from processes: a process of a node publishes a track, subscribes
to one, and watches namespaces through the node's relay. A track goes with
the process that publishes it, objects come to the subscriber's mailbox,
and a Down is the track's end. v0.4.1 only adds, to the API and to
`braid.moq.v1`: nothing of v0.4.0 changes. It requires proc v0.4.1, and
moq-go's `draft-22` at ece16cd, which implements
draft-ietf-moq-transport-22.

### Added

- `Track` and `Namespace` name a track.
- `Relay.Publish` publishes a track for a process, which ends when the
  process does. While it is open, the node also publishes the track's
  namespace, so that other nodes reach the track. The process writes
  objects with moq-go's `Publication`.
- `Relay.Subscribe` sends a process each object of a track published at
  any node, as a `*moqv1.Object`, and then a Down at the track's end. The
  Down is normal for `TRACK_ENDED`, and `ReasonRelayStopped` when the
  node's relay stopped: a relay that stops ends its node's subscriptions
  and watches at once, not after its GOAWAY timeout. Otherwise it says
  what ended the subscription.
  `Subscription.Cancel` ends it with no Down.
- `Relay.Watch` sends a process a `*moqv1.Announced` for each namespace
  under a prefix that any node publishes, and for its end. `Watch.Cancel`
  ends it.
- `Publish`, `Subscribe` and `Watch` refuse, and send nothing, for a name
  moq-go cannot carry, a process of another node, or a mailbox that cannot
  take what it would be sent.
- `braid.moq.v1`'s `Object` and `Announced`.

### Changed in moq-go

- `relay`: the relay holds its subscribers' `PUBLISH_DONE` until it has
  forwarded the streams the upstream's `PUBLISH_DONE` counts, 5 s at most
  (§9.9): until each subscriber's stream for them is opened, so a
  subscriber that does not read holds back no other. It used to end them
  at once, and the streams still coming were lost. Upstreams that share a
  Track Alias are not waited for, a track bound again to the alias its
  ended subscription held included: their streams cannot be told apart
  (§3.1.3). Nor is a Stream Count the publisher could not set.
- `session`: `Session.HoldInboundTrackAlias` keeps a released Track Alias
  routable for the streams still coming. A registration of another track
  meanwhile binds it anew (`InboundTrack.Binding`), without
  `DUPLICATE_TRACK_ALIAS`; one of the same track shares its binding.

### Known issues

- A stream that a relay counts but resets before its header holds a
  subscriber's Down back by 5 s at each relay, and 5 s at the subscriber.
- moq-go's relay closes a client's session that sends a name its parser
  refuses (§8.7). moq refuses such a name before it is sent.
- moq-go's relay drops a subgroup when the subscriber's session has no
  stream credit left, rather than waiting for credit.

## v0.4.0 (2026-12-10)

The first release of `braid.services/moq`: Media over QUIC for
braid.services/proc, on floatdrop/moq-go. Each node runs a moq-go relay,
and the relays of a cluster serve each other's tracks: a track published
at one node reaches a subscriber connected to another.

It is pre-1.0: a minor release may break the API or the wire, and its
notes say how to move. Its minor is proc's, as every module's is. It
requires proc v0.4.1, and moq-go's `draft-22` at 03e5a59, which
implements draft-ietf-moq-transport-22: moq-go tags no versions yet, so
`go.mod` names a pseudo-version of that commit.

```sh
go get braid.services/moq
```

[pkg.go.dev/braid.services/moq](https://pkg.go.dev/braid.services/moq)
has the API, [docs/DESIGN.md](docs/DESIGN.md) why each part is as it is,
and [docs/INVARIANTS.md](docs/INVARIANTS.md) what the package promises.

### Added

- `Start` runs a node's relay in a process registered as `moq`, and makes
  it the relay's `DiscoveryStore`: each node keeps a copy of every relay's
  advertisements, carried over proc. A relay with no publisher of a track
  finds the node that publishes its namespace, and dials that node's
  relay through `Config.Dial`, over QUIC.
- `Connect`: a session of the node's own program with its relay.
- `Config.Peers`, `Membership`, `Select` and `Retry` say which nodes are
  asked, as in groups. A node lost, gone or come back as a newer
  incarnation has its advertisements dropped; a relay's address names its
  node's incarnation, so a node that comes back is dialed anew, at its new
  `Endpoint`, and the connections to its older incarnations are closed,
  with the subscriptions over them.
- A relay that stops withdraws its advertisements before it sends its
  clients GOAWAY.
- A namespace may be published at several nodes: the sessions a relay
  dials to another node's carry an AUTHORIZATION TOKEN of Token Type 0,
  and a relay serves a session that carries one from its own publishers
  only, so relays do not ask each other back.
- The `moq` process's inspect map: the relay's endpoint, sessions,
  subscriptions, tracks, namespaces and peers, with each peer's state.

### Changed in moq-go

- `relay/discovery/discoverytest`: the `DiscoveryStore` contract as a
  suite, which moq's store and `MemoryStore` run.
- `memconn`: a stream whose open is refused, for want of credit or as its
  connection closes, ends both its halves. A stream refused for credit
  leaked its goroutine for good, and one that a close overtook left the
  peer's half in the accept queue, untracked. moq's fuzzer found it.
- `relay`: `Stop` no longer races a `Start`, an accept or a `Connect` it
  overtakes, and gives a connection still awaiting its `SETUP` the
  `GoawayTimeout` grace rather than waiting for it: one from a relay that
  crashed before sending it held the stop until QUIC's idle timeout.
- `relay`: `Config.PeerRelay` says which accepted sessions are other
  relays'; their requests are served from the relay's own publishers
  only.

### Known issues

- Two relays whose subscribers ask for a track at once can take it from
  each other, and those subscriptions can outlast the subscribers they
  were for (docs/DESIGN.md, Peer relays).
- A relay asks its own publishers of a namespace first, one at a time,
  and waits for each answer. A session that publishes a namespace and
  never answers a `SUBSCRIBE` holds the subscribers at its node until they
  give up, though another node publishes the track: a publisher answers
  each `SUBSCRIBE`, declining a track it does not have.
