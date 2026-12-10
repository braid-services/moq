# Changes

## v0.4.0 (unreleased)

The first release of `braid.services/moq`: Media over QUIC for
braid.services/proc, on floatdrop/moq-go. Each node runs a moq-go relay,
and the relays of a cluster serve each other's tracks: a track published
at one node reaches a subscriber connected to another.

It is pre-1.0: a minor release may break the API or the wire, and its
notes say how to move. Its minor is proc's, as every module's is. It
requires proc v0.4.0, and moq-go's `draft-22`,
which implements draft-ietf-moq-transport-22.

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
  overtakes.

### Known issues

- Relays that both advertise a namespace ask each other for its tracks:
  moq-go detects no loop, so a `SUBSCRIBE` for a track that neither has a
  publisher of goes back and forth until
  `relay.Config.MaxSubscriptionsPerSession` refuses one. Publish a
  namespace at one node, and set it.
- A node's `moq` process stops only once each connection its relay
  accepted has sent its `SETUP` or ended: one from a relay that crashed
  before sending it holds the stop until QUIC's idle timeout.
