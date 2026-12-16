# Design

A Media over QUIC relay serves tracks: a publisher sends objects to it, and
it fans them out to subscribers. moq-go's relay routes across instances: a
relay that has no publisher of a track asks its `DiscoveryStore` which relay
does, dials that relay through its `Dialer`, and subscribes upstream. moq-go
ships `MemoryStore`, which knows one instance, and leaves the distributed
store out of tree. `moq` is that store, built from what a braid cluster
already has: membership, links that notice a dead node, and messages. Each
node runs a relay in a process, and the relays of a cluster serve each
other's tracks.

What it promises, and the tests that hold it to that, are in
[INVARIANTS.md](INVARIANTS.md).

```go
r, err := moq.Start(node, moq.Config{
	Listener:   quicconn.NewListener(ql), // clients and peer relays; the caller owns TLS and ALPN
	Endpoint:   "edge-1.internal:4433",   // what peers hand their Dial to reach Listener
	Dial:       dial,                     // func(ctx, peer proc.NodeID, endpoint string) (session.Conn, error)
	Membership: members,                  // the nodes to mesh with
	Relay:      relay.Config{Authorizer: auth},
})
own, err := r.Connect(ctx) // the node's own program's session with its relay
```

## Objects over QUIC, advertisements over proc

proc's links carry protobuf messages in order, one link for each pair of
nodes, each message bounded by `MaxMessageSize`. Media needs something
else: independent streams, so that a lost packet of one group does not hold
up the next; datagrams; priorities; and congestion control the receiver
feels. QUIC gives all of these, and MoQT is built on it. So the relays dial
each other over QUIC, with `Config.Dial`, and speak MoQT as moq-go's relay
speaks it to any upstream. proc carries only what tells a relay where a
track is: each relay's advertisements, and the endpoint it listens at.
A node whose tracks other nodes serve needs a `Listener` and an
`Endpoint` its peers reach. A node with neither serves its own program, and
dials out.

A payload is bytes, as in moq-go. Messages between services, typed,
travel through proc.

## A copy on every node, read under a lock

moq-go's registries call the store while holding their own locks:
`PublishTrack` when a track gets its first publisher, `UnpublishNamespace`
when a namespace loses its last. A store that waited on a peer there would
stall the relay. So the store never waits. `Publish*`, `Unpublish*`
and `Withdraw` change the node's copy under a lock, record the change, and
wake the moq process, which sends it. `Find*` and watches read the copy.

The copy is a moq-go `MemoryStore`, and holds every relay's advertisements,
the node's own and its peers'. Its finds and watches are moq-go's, and so is
their contract: a watch gets a snapshot, `OpSnapshotDone`, then each change,
and a watch that falls behind is ended, not left with a gap. moq-go's
`discoverytest` suite checks that contract, and moq's store runs it
(`TestStoreContract`). Beside the copy, the store keeps the node's own
advertisements, which a Sync sends, and the changes not yet sent. The copy
is eventually consistent. The node's own advertisements are in it when
`Publish*` returns. A peer's are in it once its message arrives.

## The mesh

The relays mesh as groups' scopes do, with a protocol of their own,
`braid.moq.v1`. Each node's moq process reaches each other node's through a
courier, a process of its own that alone waits on a dial or a send. The
courier calls the other moq process by name (Hello), monitors the process
that answers, and carries what its own process gives it: first a Sync of
every advertisement, in parts of at most 32 KiB, then an Update for each
change. A moq process that is said hello to sends its Sync again, so a node
that lost the other's advertisements gets them back, whichever side
noticed. A courier whose Hello fails, whose peer process ends, or whose
send fails ends with a Lost. The node's advertisements are dropped, and it
is asked again after `Config.Retry`, twice as late with each loss in a row,
up to 32 times as late.

```mermaid
sequenceDiagram
    participant MA as moq on a
    participant CA as a's courier to b
    participant MB as moq on b
    participant CB as b's courier to a
    MA->>CA: spawned when b is declared, by Peers or Membership
    CA->>MB: Hello call, by name, naming moq a
    Note over MB: no courier to a yet: b starts one
    MB-->>CA: Hello, naming moq b
    CA->>MA: Found(moq b), and CA monitors moq b
    MA->>CA: Sync (a's advertisements and endpoint), in parts
    CA->>MB: Sync
    MB->>CB: spawned on a's Hello
    CB->>MA: Hello call
    MA-->>CB: Hello
    CB->>MB: Found(moq a)
    MB->>CB: Sync (b's advertisements and endpoint)
    CB->>MA: Sync
    Note over MA,MB: from then on each change goes as an Update, through the couriers
    Note over CA: moq b ends, or b cannot be reached: Down to CA
    CA->>MA: Lost(moq b, reason), and CA ends
    Note over MA: b's advertisements dropped: absent, or unreachable and asked again later
```

`Peers` names nodes asked from the start. `Membership` reports the others,
and `Select` keeps the mesh to the nodes whose metadata says they run moq.
A node that says hello is answered whatever these say. groups'
[DESIGN](https://github.com/braid-services/groups/blob/main/docs/DESIGN.md)
explains the waits, the backoff and the fences this protocol shares with
it. What follows is what moq adds.

### A Sync carries the endpoint

A relay's endpoint travels in the first part of its Sync, so it is
fenced as its advertisements are: the endpoint a node dials is the one its
peer's last counted Sync gave, and any `Membership` serves, since nothing
about relays is asked of it. A Sync with no endpoint is that of a relay no
one dials, and its advertisements are not taken: a node that cannot be
dialed has nothing to route to.

### Fences, and a process that ended

What a peer takes is fenced by the courier it comes over. A Sync counts only
over a courier no older than the one the last came over, its parts only
over the courier its first came over, and an Update only over the courier
of the Sync that counted. Couriers are ordered by incarnation, then by
process id.

That fence leaves one gap, which moq's fuzz target and a flaky test found.
A moq process that ends, while its node lives on, may have messages still on
the way: a late Update or Sync over its courier. When it arrives after its
process was seen to end, no courier of that node runs here, and a message
from a node with no courier makes the receiver ask that node again. groups
does this so that a node forgotten and writing again is reached. Here it
re-reached a node whose moq process had just ended, so a node that should
be `absent` came back as `syncing`. So a node's wait records the newest
process seen to end, and the courier its last Sync came over. A Sync that
names that process or an older one changes nothing. A write over that
courier, or an older one, does not make the node be asked again. Writes
over a newer courier still do.

## Addresses name the incarnation

A relay's `RelayAddr` is its node's name and incarnation, as proc prints a
`NodeID`: `a#2`. moq takes it from the link a Sync came over, never
from the message, so a node advertises for itself only. The store
refuses any other address from its own relay.

The incarnation is in the address because of moq-go's upstream pool.
The pool keeps a session to a relay until its connection ends, whatever
Discovery says after. A peer whose relay stops ends that connection with
GOAWAY. A peer whose host crashes leaves it open until QUIC's idle timeout,
which may be long. If the address were only the node's name, a node that
came back would be found under the address of the crashed one, and new
subscriptions would go over the dead session. With the incarnation in it,
the node that came back is a new entry in the pool.

That is not enough for a track the relay already takes from the crashed
incarnation: moq-go keeps one upstream subscription for a track, and adds
each new subscriber to it. So once moq knows a newer incarnation of a
node, from its hello or from proc, it closes the connections it dialed to
the older incarnations' relays. Their sessions end, and so do the
subscriptions over them, and a new subscriber's relay finds the track
anew. A dial that a newer incarnation overtakes is closed, and fails. A
peer that is only unreachable keeps its connections: sessions already
open go on.

The `Dialer` moq gives moq-go takes the endpoint from the peer's last Sync,
if that Sync came from the incarnation the address names, and calls
`Config.Dial` with it and the peer's `NodeID`, from which `Dial` takes a TLS
server name. A peer whose endpoint is empty, or that has since come back as
another incarnation, is not dialed.

## Liveness is proc's

No advertisement has a TTL or a lease. A peer's advertisements go when proc
says its moq process ended or its node cannot be reached, when Membership
says it is gone, or when a newer incarnation of it says hello. A node
proc cannot reach is not resolved by new subscribers, even if its QUIC
endpoint still answers. Sessions already open go on until their connection
ends.

## Stopping

A relay whose process is asked to exit, or whose node stops, withdraws its
advertisements and hands the withdrawal to its couriers before it stops the
relay, so the withdrawal leaves for its peers before its clients get
GOAWAY and move to another node's relay. It then waits
`relay.Config.GoawayTimeout` for its sessions to go, and closes the store,
which ends its watches. `Node.Stop` waits for processes before it closes
links, so the peers hear the withdrawal. If they do not, they drop the
advertisements once the process has ended.

## Tracks from processes

`Publish`, `Subscribe` and `Watch` give a process of the node what
`Connect` gives a program, on proc's terms: a track goes with its process,
objects come to a mailbox, and a Down is a track's end.

**One session for the node's processes.** `Publish` and `Subscribe` share
one session of the node's own with its relay. It starts with the first
call, and again with the next once it ended, so that a session the relay
closed does not end the node's tracks for good. A session for each call
would cost a SETUP each. The session sorts objects by Track Alias: streams through moq-go's
demux, datagrams by `own.route`. The namespaces that publications hold
are published from this session, so the relay sends it a `SUBSCRIBE` for
any track of them. It declines one, `DOES_NOT_EXIST`, for a track no
publication has.

**A watch has a session of its own.** moq-go's relay refuses a
`SUBSCRIBE_NAMESPACE` whose prefix overlaps another of the same session's
(`PREFIX_OVERLAP`). Two processes of a node may watch overlapping
prefixes, so each watch connects its own session, which ends with it.

**The node's sessions end as the relay stops.** moq-go's relay stops with
`GOAWAY`, then waits `GoawayTimeout` for its sessions to go. A program
that heeds `GOAWAY` reconnects elsewhere; the node's own session and the
watches' have nowhere to go, so moq closes them as the relay begins to
stop, and the stop does not wait the timeout for them.

**A publication is held by its process.** `Publish` adds three things to
moq-go's: the publication ends when its process does; it holds the
track's namespace, counted, so the namespace goes with its last
publication; and a goroutine serves its Broker. moq-go's relay pauses a
track nobody watches with a `REQUEST_UPDATE`, and waits for the answer
holding the track's forward lock: an update left unanswered would stall
the track. The process writes objects with moq-go's `Publication`, as a
program with `Connect` does.

**A subscription is a process.** Objects come to the subscriber from a
process the subscription spawns on the relay's node. The subscriber
monitors it before it runs, so the track's end is that process's Down.
proc's I02 puts a Down after the process's last message, so it comes after
the last object. Each object is a `*moqv1.Object` of its own, sent as any
message: one that a full mailbox refuses is missed, as a pubsub event is,
and the subscription goes on. `BenchmarkAudio` sends 50 frames of 160
bytes. With one subscriber an object takes 1.9 µs, against `Connect`'s
1.7 to 1.9. With eight it takes 746 ns, against 577 to 616, with one
allocation more for each object a subscriber receives. `Connect` stays for
a program that must not pay for the copy.

**The Down comes after every object.** A relay sends `PUBLISH_DONE` on the
request stream, and the streams it counts arrive on their own: it "is
likely to arrive at the receiver before late-arriving objects, and often
even late-opening streams" (§9.9). So at `PUBLISH_DONE` the subscription's
process waits until the streams it counts have come and each has been
read to its end, then for its sends, and only then ends. moq-go's relay
holds its own subscribers' `PUBLISH_DONE` the same way. Each waits 5 s at
most: a stream reset before its header never comes, and it holds the Down
back that long at each relay and at the subscriber.

**A malformed object goes no further.** moq-go's relay ends a track whose
object is malformed (§12.1) and does not forward the object. Should the
node's session read one anyway, the datagram is dropped and the stream
cancelled, and the session goes on: it is every process's.

**A name moq-go cannot carry is refused here.** moq-go's parser refuses a
namespace of more than 32 fields, an empty field, or more than 4096 bytes
in all (§8.7), and its relay closes the session that sends one. On the
node's shared session, that would end every subscription of the node's
processes. So `Publish`, `Subscribe` and `Watch` check the name first, and
the process's node and its mailbox's type, and send nothing when a check
fails.

## What is moq-go's

moq leaves the relay to moq-go, and changes moq-go where it needs something
of it:
- **Routing by namespace.** moq-go's upstream pool resolves a track's
  relay with `FindNamespace`, so a publisher whose tracks other nodes
  reach also publishes their namespace. A relay advertises a
  namespace only for a `PUBLISH_NAMESPACE` of its own sessions, so no
  subscription loops through a third relay.
- **Peer relays.** Two relays that both advertise a namespace take each
  other for publishers of its tracks: "Relays MUST send SUBSCRIBE messages
  to all matching publishers" (§7.6), and moq-go detects no loop, so a
  `SUBSCRIBE` for a track that neither carries would go back and forth
  without end. moq marks each session a relay dials to another node's
  with an AUTHORIZATION TOKEN of Token Type 0, which is "negotiated
  out-of-band" (§8.9) and so needs no registration, and takes a session
  that carries the exact `braid.moq.peer` marker for a peer relay's
  (`relay.Config.PeerRelay`).
  moq-go serves a peer relay's `SUBSCRIBE`, `TRACK_STATUS` and `FETCH`
  from the relay's own publishers only, so a request goes one hop, from
  the subscriber's relay to the publisher's. A client that sends the token
  narrows only its own routing. A track the relay already carries is
  served as it is, from another relay too: two relays whose subscribers
  ask at once can take a track from each other, and those subscriptions
  can outlast the subscribers they were for. An object that comes twice
  is dropped (§7.3).
- **A requester that gives up.** A relay goes on getting a track upstream
  after its subscriber gives up, until every publisher it asked answers. A
  session that publishes a namespace and never answers a `SUBSCRIBE` holds
  the request until the session ends, and with it the upstream
  subscriptions the relay got meanwhile.
- **A SETUP that never comes.** `relay.Stop` gives a connection still
  awaiting its SETUP `relay.Config.GoawayTimeout` to send it, so a peer
  that crashed before it does not hold the `moq` process's stop.
- **Late streams.** An upstream's `PUBLISH_DONE` can come before the
  streams it counts. moq-go's relay holds its subscribers' `PUBLISH_DONE`
  until it has forwarded them, 5 s at most, so that they arrive.
- **A name the parser refuses.** moq-go's relay closes a session that
  sends one. moq refuses such a name before it is sent (see Tracks from
  processes).
- **Authorization.** A session from a peer relay is served as a client's
  is, and judged by `relay.Config.Authorizer`. moq adds nothing:
  `Dial`'s TLS, or a token a dialing relay sends in
  `relay.Config.UpstreamSessionOptions`, proves the peer to the
  application's `Authorizer`.
- **Metrics.** `relay.Config.Metrics` is the application's. moq wraps it to
  count sessions and subscriptions for the inspect map, and calls it as
  moq-go would.

## Inspection

The moq process's inspect map, which `Node.Inspect` and the
[Inspector](https://github.com/braid-services/inspect)'s `GetProcess`
return, holds the relay's endpoint, its open sessions and subscriptions,
the tracks and namespaces this node advertises, and its peers: their
count, the count in each state under `peers <state>`, and each one's state
under `peer <node>`: `syncing`, `synced`, `absent` or `unreachable`.

The calls `ListTracks` and `ListNamespaces` read the local store and each
peer's last completed Sync with its Updates, never a Sync in progress.
No other process is asked. Only the local part of the scan holds the
store lock. A page retains at most 32 distinct names on one side of the
cursor, ordered by byte fields, then name, with up to eight sources each.
Paging back selects in reverse and returns the same order as paging
forward. Each call sees a new copy. No cursor holds state on the node.

The advertisement count counts each matching relay and name, even
off-page. A local entry need not have travelled to any peer. With no
endpoint the directory marks the node's entries local only. It reports
neither sessions per track nor objects, and omits track properties.

`GetTrack` reads moq-go's `Relay.TrackFlow` for the precise namespace
fields and track name. No peer is asked and no session opened. The two
sides count registrations, including paused ones and those past the
eight-leg sample or the byte budget. The relay knows the discovery
address of a peer it dialled. On an accepted session the peer marker
indicates a role, not the identity of a node. SETUP allows more than one
token (§9.1.4). Beside the marker the dialler sends a Type 0 token,
`braid.moq.node:` followed by its proc node ID. The accepting relay's
`ReportedRelay` hook keeps one well-formed claim on a peer session,
separate from the dialled address. An absent, duplicate or invalid
claim leaves the name unknown. Neither discovery, routing nor
authorization relies on this name.

The lifetime of a set of traffic counters is one local track entry.
They cover all legs, including ones no longer registered or outside the
sample. A new epoch separates a recreated entry. The relay measures both
elapsed time and time since receipt; a reader need not share its clock.
No object, property or history crosses proc. Counts are sampled
independently, and an enqueue is not evidence of delivery.

`ListSessions` and `GetSession` ask that same local registry, including
connections without a track. A flow leg carries the ID of its session;
it has meaning only on that instance. Each query reads the current
registrations in one pass. Pages advance by session ID or subscription
ID, not by an offset into a changing list. The totals include any rows
past the 16-row or 48 KiB limit. Only active track registrations are
counted: neither FETCH nor namespace requests are track registrations.

## What is left open

- An `Authorizer` that asks a process, OpenTelemetry metrics from
  `relay.Metrics`, and a `Listener` built by moq.
