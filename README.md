<p align="center"><img src="https://raw.githubusercontent.com/braid-services/.github/main/braid.svg" alt="" width="100%"></p>

# moq

[![CI](https://github.com/braid-services/moq/actions/workflows/ci.yml/badge.svg)](https://github.com/braid-services/moq/actions/workflows/ci.yml)
[![Coverage: 100%](https://img.shields.io/badge/coverage-100%25-brightgreen)](https://github.com/braid-services/moq/actions/workflows/ci.yml)

Media over QUIC for [braid.services/proc](https://github.com/braid-services/proc),
on [floatdrop/moq-go](https://github.com/floatdrop/moq-go). Each node runs
a moq-go relay, and the relays of a cluster serve each other's tracks: a
track published at one node reaches a subscriber connected to another. One
node alone is a plain relay, so an application bundled as one program
splits across nodes with no change to what publishes or subscribes.

```sh
go get braid.services/moq
```

Go 1.27.1 or later, as for proc.

**Pre-1.0.** Until 1.0 a minor release may change the API and the wire,
and move to a newer MoQT draft, which changes what clients speak. moq-go's
types are moq's API where moq-go is the subject: a moq-go release that
changes `relay.Config` changes moq's.

```go
r, err := moq.Start(node, moq.Config{
	Listener:   quicconn.NewListener(ql), // clients and other nodes' relays; you own TLS and ALPN
	Endpoint:   "edge-1.internal:4433",   // where other nodes' relays dial this one
	Dial:       dial,                     // func(ctx, peer proc.NodeID, endpoint string) (session.Conn, error)
	Membership: members,                  // the node's own proc Membership
	Relay:      relay.Config{Authorizer: auth},
})

// the node's own program, as relay.Relay.Connect: what it publishes, every
// node's subscribers reach, and it may subscribe to any track of the cluster
own, err := r.Connect(ctx)
```

## A relay on a node

`Start` runs the node's relay in a process registered as `moq`, which
lasts until it is asked to exit or the node stops. The relay accepts the
sessions of clients, and of other nodes' relays, from `Config.Listener`,
and the node's own program reaches it with `Connect`. moq sets
`relay.Config`'s `Discovery`, `RelayAddr` and `Dialer`; every other field
of `Config.Relay` is moq-go's to explain.

`Start` fails when the node is stopping or already runs a relay, when
`Config.Relay` sets `Discovery`, `RelayAddr` or `Dialer`, when `Peers`
holds an empty name, or when there is an `Endpoint` and no `Listener`.
It closes the `Listener` when it fails.

## Tracks across nodes

A relay that has no publisher of a track asks which relay of the cluster
has its namespace, dials it, and subscribes to the track there, as
moq-go's relay does with any `DiscoveryStore`. So:
- **A publisher whose tracks other nodes reach publishes their namespace**
  (`PUBLISH_NAMESPACE`) as well as the tracks. A track published alone is
  served on its own node only.
- A subscriber that comes first, with `RENDEZVOUS_TIMEOUT`, is held until
  some node publishes the namespace, and a `SUBSCRIBE_NAMESPACE` holder
  hears of a namespace published at any node, and of its end.
- A relay advertises only what its own sessions publish, so a track never
  travels through a third relay: it goes from the publisher's node to the
  subscriber's.
- A namespace may be published at several nodes. A relay asks each node
  that advertises it, and a relay asked by another asks only its own
  publishers: moq marks the sessions its relays dial each other
  (`relay.Config.PeerRelay`).

Objects travel over QUIC, from relay to relay, through `Config.Dial`.
proc's links carry only what tells a relay where a track is: each relay's
namespaces and tracks, and its `Endpoint`. A node that publishes to other
nodes needs a `Listener` and an `Endpoint` they reach; a node with neither
serves its own program, and dials out.

## Tracks from processes

A process of a node publishes, subscribes and watches through the node's
relay, on proc's terms: a track goes with the process that publishes it,
objects come to the subscriber's mailbox, and a Down says the track ended.

```go
t := moq.Track{Namespace: moq.Namespace("room", "42"), Name: "audio"}

// at one node: p's track, which ends when p does; moq-go's Publication
// writes the objects
pub, err := r.Publish(ctx, p, t)
sg, err := pub.OpenSubgroup(message.SubgroupHeader{SubgroupIDMode: message.SubgroupIDExplicit})
err = sg.WriteObjectAt(0, &message.SubgroupObject{Payload: frame})
err = sg.Close()

// at any node: each object comes to q, then the Down
sub, err := r2.Subscribe(ctx, q, t)
for {
	m, err := q.Receive()
	if err != nil {
		return err
	}
	if obj, ok := m.Body.(*moqv1.Object); ok {
		play(obj.Payload)
	}
	if m.Down != nil && m.Down.Ref == sub.Ref {
		return nil // the track ended; m.Down.Reason says how
	}
}
```

- `Publish` also publishes the track's namespace while the publication is
  open, so that other nodes reach the track. The publication ends with
  `Close`, `Done`, or its process, with `PUBLISH_DONE` `TRACK_ENDED`.
  While the relay pauses a track nobody watches, `OpenSubgroup` and
  `SendDatagram` fail with `session.ErrForwardPaused`.
- `Subscribe` sends each object of the track's streams as a
  `*moqv1.Object`, in order within a subgroup, and each of its datagrams
  that reaches the node once the subscription runs. One that a full
  mailbox refuses (`proc.WithMailboxLimit`) is missed, with no Down. The
  Down with `sub.Ref` comes after the last object. Its reason is normal
  for `TRACK_ENDED`, `moq.ReasonRelayStopped` when the node's relay
  stopped, names the code of any other `PUBLISH_DONE`, and otherwise says
  what ended the node's session or the subscription. After
  `sub.Cancel(q)` no Down comes.
- `Watch` sends a `*moqv1.Announced` for each namespace under a prefix
  that any node publishes, then for its end (`Done`). Each watch has a
  session of its own. The watcher needs an unbounded mailbox: a full
  one would silently drop announcements.
- A name moq-go cannot carry is refused before it is sent: more than 32
  namespace fields, an empty field, or more than 4096 bytes. So is a
  process of another node, or one whose mailbox cannot take what it would
  be sent.

Each subscriber gets a copy of each object. With one subscriber, 50 audio
frames of 160 bytes take 1.9 µs an object, against `Connect`'s 1.7 to 1.9
µs. A program that must not pay for the copy uses `Connect`.

## Peers

Each node keeps a copy of every relay's advertisements, its own and the
other nodes'. A node finds the others through:

| Config | The nodes it asks |
| --- | --- |
| `Peers` | these, from the start, whatever Membership reports |
| `Membership` | each node it reports up, and forgets each it reports gone, unless `Peers` names it |
| `Select` | of those Membership reports up, only the ones it takes: by their `Metadata`, say, to keep the mesh to the nodes that run a relay. One it stops taking is only answered, as a node that asks this one is |

Pass the `Membership` the node was configured with. With neither it nor
`Peers`, a node knows only the nodes that ask it.

| What happens to another node | Its advertisements on this node |
| --- | --- |
| its relay answers, and syncs | are its list, then its changes |
| it runs no relay, its relay ends, or it refuses the Hello | dropped: it is `absent` |
| it cannot be reached | dropped: it is `unreachable` |
| Membership reports it gone | dropped, and the node forgotten; one `Peers` names is still asked, and keeps them while its relay answers |
| it comes back, as a newer incarnation | the older one's dropped; the newer is dialed at its new `Endpoint` |

An `absent` or `unreachable` node is asked again after `Config.Retry`
(1s), twice as late with each loss in a row, up to 32 times as late. There
is no lease: a node's advertisements go when proc says it is gone. A node
proc cannot reach is not dialed for new subscribers, even if its QUIC
endpoint still answers; sessions already open to it go on until their
connection ends.

A relay that stops, asked to exit or with its node, withdraws its
advertisements and sends the other nodes the withdrawal, then sends its
clients GOAWAY and waits `Config.Relay.GoawayTimeout` for its sessions to
go. The publications, subscriptions and watches of its node's processes
end at once.

## Trust between relays

A relay that dials another is served as any client is, and judged by
`relay.Config.Authorizer`. moq adds no check of its own: the dialing relay
proves itself as the application's clients do, with a token in its
session's SETUP, say:

```go
cfg.Relay.UpstreamSessionOptions = func(relayAddr string) []session.Option {
	return []session.Option{session.WithSetupToken(message.Token{
		AliasType: message.AliasTypeUseValue, TokenType: clusterToken, TokenValue: credential(),
	})}
}

// in the Authorizer: a session that carries a valid peer token is a relay
// of the cluster, which subscribes on behalf of its own clients
func isPeer(sess *session.Session) bool {
	return slices.ContainsFunc(sess.SetupTokens(), func(t session.ResolvedToken) bool {
		return t.Type == clusterToken && valid(t.Value)
	})
}
```

moq adds a token of its own to the sessions its relays dial each other:
Token Type 0, value `braid.moq.peer`. It proves nothing. A relay serves
the requests of a session that carries it from its own publishers only,
so a client that sends it narrows only its own routing. An `Authorizer`
that reads a session's `SetupTokens` finds it beside the application's.
A second Type 0 token, `braid.moq.node:<name>#<incarnation>`, tells the
accepting relay which node the dialler claims to be. Allow for both tokens
in any checks on the number or order of setup tokens. This discloses the
dialler's node ID to the relay it connects to; it grants no access.

## Inspection

The `moq` process's inspect map, which `Node.Inspect` and the
[Inspector](https://github.com/braid-services/inspect)'s `GetProcess`
return, holds the relay's `endpoint`, its open `sessions` and
`subscriptions`, the `tracks` and `namespaces` this node advertises, its
`peers` and the count in each state (`peers synced`, say), and each
peer's state under `peer <node>`: `syncing`, `synced`, `absent` or
`unreachable`.

The read-only calls `braid.moq.v1.ListTracks` and `ListNamespaces` return
a [Directory](proto/braid/moq/v1/directory.proto) from that process. An
application can allow the registration and session queries separately:

```go
inspect.AllowQueries(moq.Label,
    &moqv1.ListTracks{}, &moqv1.ListNamespaces{}, &moqv1.GetTrack{},
    &moqv1.ListSessions{}, &moqv1.GetSession{})
```

Each page lists distinct names known here, not a census of the cluster.
It groups advertisers by node and incarnation. A namespace announcement
is independent of any tracks. Neither proves delivery. The names can
identify publishers, so allow these reads only where appropriate.

Filter by whole leading namespace fields or a literal substring of a
single field or name. Use the last entry's key as `after` or the first
as `before`; each page reads afresh. A page holds at most 32 names and
48 KiB. It names up to eight relays for each and up to eight unsynced
peers. Compare the lengths with `relay_count` and `peers - synced`
for omitted names.

Pass the key of a track to `GetTrack`. The answer, `TrackFlow`, counts
upstream and downstream registrations on this relay, not distinct users.
Each side names at most eight, with process-local subscription ID, Forward
flag and peer role. A peer this relay dialled is named by node and
incarnation in `relay_addr`, not by endpoint. An incoming peer may have
a separate, unverified `reported_relay` on its sessions and legs. Older
peers send just the role marker, so the name can be absent. The answer
may be empty even for a track the directory lists.

Where the relay has a local entry, `traffic` counts accepted live objects,
payload bytes, downstream enqueues, drops and stream and slow-reader
resets. A datagram may drop after it is queued. Use differences in
`elapsed_millis` and the counters for rates, only within the same relay
process, key and epoch. The last object's age is measured at the relay
when at least one object has arrived. A leg counts receipts upstream
(unless its alias is shared) or enqueues downstream, not delivery.

`ListSessions` returns a `SessionPage` including idle connections.
Use a session ID from that page or from a flow leg with `GetSession`
on the same relay process. Its `SessionDetail` lists active registrations,
including paused ones, with their track names and counters. No session
field means that connection is unknown or has closed, not that it is idle.
There is no client address, token or payload. These reads can associate
tracks with one connection, so grant them with care.

Both pages hold at most 16 rows and 48 KiB. While `more` is set, pass
the last session ID (list) or last leg ID (detail) as `after`. Each
page is a new read. A closed registration leaves no history here.

## How it is checked

Each promise has a test, on a `proctest` cluster whose relays dial each
other over in-memory connections, in a `synctest` bubble. moq-go's
`DiscoveryStore` contract suite runs against moq's store. A fuzz target
partitions, kills and restarts nodes and relays under sessions and
processes that publish, subscribe and watch, and checks every node's
copy, every watch, that objects reach subscribers at other nodes, and that
relays never ask each other without end. `scripts/bugs.sh` puts
known bugs back, one at a time, and each must fail a test.

The guide is [Media over QUIC](https://braid.services/docs/media) on
braid.services.

[docs/DESIGN.md](docs/DESIGN.md) says why it works as it does, and
[docs/INVARIANTS.md](docs/INVARIANTS.md) what it promises and which tests
hold it to that.
