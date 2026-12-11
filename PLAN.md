# Plan: braid.services/moq

Media over QUIC for braid.services/proc, on
[github.com/floatdrop/moq-go](https://github.com/floatdrop/moq-go). Every
node that serves or originates tracks runs a moq-go relay as a process, and
the relays of a cluster route across each other: a track published at one
node reaches a subscriber connected to another. One node alone is a plain
relay, so an application bundled as a monolith splits across nodes without
a change to what publishes or subscribes. A track is named by its namespace
and name, never by a node.

moq-go's relay routes across instances through a `DiscoveryStore` and a
`Dialer`, and ships only `MemoryStore`, which knows one instance. Its
STATUS.md leaves the distributed store out of tree. This module is that
store, over what a braid cluster already has: membership, links that notice
a dead node, and messages.

The module pumps media. A payload is bytes, opaque here as in moq-go.
Protobuf messages between services travel through proc.

It ships in two parts:
- **Part 1, v0.4.0**: the relay on a node, and the mesh.
- **Part 2, the next release**: tracks from processes.

This file lives at the repository's root until Part 2 is tagged, then is
deleted; git keeps it.

## Status

Drafted 2026-12-10. D2 to D5 are the user's rulings of that day, and so
is D2's number: Part 1 is v0.4.0, its minor proc's. The other decisions
are the draft's, and stand until questioned.

Phase 0 is done: github.com/braid-services/moq runs CI, and
braid.services lists the module. D11 is checked: a module outside this
one that imports moq-go's `relay`, `quicconn` and `wtconn`, at the
pseudo-version of `draft-22`'s 4547d8c, builds with no `replace`, and
still does at 0558243, though moq-go now replaces webtransport-go with a
fork. moq requires `draft-22`'s 03e5a59, a pseudo-version, as moq-go
tags no versions yet (Q1, D13). moq requires proc v0.4.1, its latest.

Phase 1's code is written, with coverage at 100% in CI: the store, the
mesh (groups' scope, ported), `Start`, `Connect` and the inspect map. A
three-node `proctest` cluster passes each of Phase 1's checks below. Q2,
Q3, Q6 and Q7 are settled, as D18, D14, D15 and D17.

Phase 2, as of 2026-12-10: FuzzRelays and its corpus, `scripts/bugs.sh`
with 100 bugs, each caught by a test and the 13 marked for it by the
fuzzer, `docs/INVARIANTS.md` (I01 to I12) and `scripts/invariants.sh`,
and both mutation passes, with each survivor explained
(`testdata/mutation/equivalent.txt`, `//nomutant`). Q4 and Q5 are settled,
as D19 and D20. Porting groups' tests found one bug, fixed: a newer
incarnation's hello left the older's advertisements until its Sync came.
Two more were found and fixed: connections to a crashed incarnation's
relay kept its subscriptions, and a dial a newer incarnation overtook was
kept. Review found three: a courier that reached a newer incarnation
before its hello left the older's advertisements in the copy, the newest
incarnation known of each node ever seen piled up, and a Sync naming no
process fenced its sender. The fuzzer also found what moq-go did not do:
detect relays asking each other without end, which Q11 settled as D21,
and stop with a connection that never sends its `SETUP`. moq-go's
`draft-22` has both fixed, with `discoverytest` (Q4, D19) and the fix of
a `memconn` leak the fuzzer found, at 03e5a59, which moq requires.
Phase 2 is done: the nightly ran clean on e006406. Its first run showed
that `helloKeepsAds`, which only a test catches since a newer
incarnation's Sync drops the older's advertisements, was still marked
for the fuzzer, and the mutation pass found what `Start`'s peer token
left untested; both are fixed.

Phase 3 is done: the README, the package doc and its example, and
`docs/DESIGN.md`; the site's page is live.

Phase 4 is done: v0.4.0 was tagged on 2026-12-10, on e006406, after CI,
the nightly and the mutation pass. Its GitHub release has the notes,
the module proxy serves it, and braid.services gives it (site b449610).

Phase 5, as of 2026-12-11, is done but for its release, which the
nightly and the mutation pass precede, as for v0.4.0. The code is written
(`tracks.go`): `Track`, `Namespace`, `Publish`, `Subscribe` and `Watch`.
Q8 and Q9 are settled, as D22 and D23, and D24 to D27 record what building
them decided. Each promise has a test, `docs/INVARIANTS.md` has I13 to
I17, and `scripts/bugs.sh` puts back a bug for each. Building it found a
bug in moq-go, fixed in `draft-22` at af64cb1 (D27): the relay ended a
track's subscribers at the upstream's `PUBLISH_DONE`, before the streams
it counts came.

## The API

Part 1:

```go
r, err := moq.Start(node, moq.Config{
	Listener:   quicconn.NewListener(ql), // clients and peer relays; the caller owns TLS and ALPN
	Endpoint:   "edge-1.internal:4433",   // what peers hand their Dial to reach Listener
	Dial:       dial,                     // func(ctx, peer proc.NodeID, endpoint string) (session.Conn, error)
	Membership: members,                  // the nodes to mesh with, as in groups
	Relay:      relay.Config{Authorizer: auth, MaxFanoutLag: time.Second},
})

own, err := r.Connect(ctx) // the relay's in-process *session.Session, as relay.Relay.Connect
```

`Config` also takes `Peers`, `Select` and `Retry`, with groups' meaning.
`Start` returns once the moq process is spawned; it starts the relay.

Part 2, for a process `p` of the relay's node:

```go
t := moq.Track{Namespace: moq.Namespace("room", "42"), Name: "audio"}

pub, err := r.Publish(ctx, p, t)   // a *moq.Publication, moq-go's, owned by p: the track ends when p does
sub, err := r.Subscribe(ctx, p, t) // p receives a *moqv1.Object from sub.From; the Down with sub.Ref is the track's end
w, err := r.Watch(ctx, p, moq.Namespace("room")) // p receives a *moqv1.Announced for each namespace under the prefix

sub.Cancel(p) // no Down with sub.Ref comes; w.Cancel(p) likewise
```

A Down's reason is normal for a track that ended with `TRACK_ENDED`,
`moq.ReasonRelayStopped` when the node's relay stopped, and names the code
of any other `PUBLISH_DONE`.

## Decisions

| # | Decision | Consequence |
|---|---|---|
| D1 | Module `braid.services/moq`, package `moq` at its root. The repository is github.com/braid-services/moq, MIT, and braid.services serves the import path. moq-go is taken under its MIT licence | The site's `src/modules.ts` lists the module, as a prerelease until v0.4.0 |
| D2 | Two releases. Part 1 is v0.4.0: `Start`, the store, the mesh, `Connect`. Part 2, the next release, is `Publish`, `Subscribe` and `Watch` for processes. moq's minor is proc's, as every module's is: Part 2 is v0.4.1 on proc v0.4, or v0.5.0 if proc has moved to v0.5 | Part 2's API is designed in Phase 5, on a mesh that is released and checked |
| D3 | moq-go's types are the public API where moq-go is the subject: `relay.Listener`, `relay.Config`, `relay.Authorizer`, `relay.Metrics`, `session.Conn`, `session.Session`, `session.Option`. What a process handles is moq's own: `Track`, `Namespace`, the messages of `braid.moq.v1` | No wrapper of `relay.Config`'s fields. A moq-go release that changes them changes moq's API, and `CHANGES.md` says so |
| D4 | Relays dial each other over QUIC, through `Config.Dial`. proc's links carry advertisements and endpoints, never an object | A node whose tracks other nodes serve needs a `Listener` and an `Endpoint` its peers reach. A node with neither serves its own program and dials out |
| D5 | No typed tracks: a payload is bytes. No `Track[E]`, and no bridge from a pubsub topic to a track | Events between services stay in proc and pubsub. moq's own messages are the mesh's and, in Part 2, the object a mailbox takes |
| D6 | moq sets `relay.Config`'s `Discovery`, `RelayAddr` and `Dialer`, and `Start` refuses a `Config.Relay` that sets one. `RelayAddr` is the node's `NodeID` as proc prints it, name and incarnation (`a#2`): a node that comes back is a relay moq-go dials anew (D17). A relay's `Endpoint` travels in the first part of its Sync, fenced as its advertisements are, so any `Membership` serves. The `Dialer` takes the endpoint from the peer's last Sync, which the moq process keeps, if that Sync came from the incarnation the `RelayAddr` names, and calls `Config.Dial` with it and the peer's `NodeID` | `Dial` owns TLS, as `relay.Config.Dialer` does: the `NodeID` gives it the server name. A peer whose endpoint is empty is never dialed |
| D7 | The relay is a process: named `moq`, labelled `moq`, with an inspect map of its sessions, subscriptions, tracks, namespaces and peers, each peer with its state. Asked to exit, or when its node stops, it runs `relay.Relay.Stop`: it withdraws its advertisements, sends GOAWAY, and waits `GoawayTimeout`. `Node.Stop` waits for processes before it closes links, so peers hear the withdrawal | One relay on a node (Q6). Its exit reason is the relay's error, or the reason it was asked to exit with |
| D8 | The store replicates as a groups scope does, with a protocol of its own, `braid.moq.v1`: Hello, Sync, Update, a relay process for each peer, `absent` and `unreachable` peers asked again after `Retry`. It is not built on groups: an advertisement carries data (a track's properties, the time it was published), and the relay watches every namespace, where groups watches one group | groups' DESIGN and INVARIANTS are Phase 1's checklist for the protocol. What both need of proc is changed in proc |
| D9 | The store answers from the node's copy. `Publish*`, `Unpublish*` and `Withdraw` change the copy under a lock and tell the process, which sends: moq-go's registries call them holding their own locks, so none waits on a peer. `Find*` read the copy. A watch gets the copy, then each change. A watcher that falls behind has its channel closed, as the contract asks | The copy is eventually consistent, as groups' is. A node's own advertisements are in it when `Publish*` returns |
| D10 | A node advertises for itself only. The store takes the `RelayAddr` of what a peer sends from the link: the node name and incarnation its Sync came from, and drops a peer's advertisements when its relay ends, its node cannot be reached, Membership reports it gone, or a newer incarnation says Hello | No TTL and no lease: liveness is proc's. A node that proc cannot reach is not resolved by new subscribers, even if its QUIC endpoint still answers; sessions already open go on |
| D11 | Dependencies: the standard library, braid.services/proc, protobuf, and moq-go's `relay`, `relay/discovery`, `moqt/session`, `moqt/track`, `moqt/wire` and `moqt/message`. Outside its tests moq imports none of `quicconn`, `wtconn` and `relaynet` | moq compiles without quic-go or webtransport-go. An application that imports `quicconn`, `wtconn` or `relaynet` builds with no `replace` (checked in Phase 0). Against upstream webtransport-go, `wtconn` sends without stream priority, which it asks of moq-go's fork by an interface assertion: an application that wants it copies moq-go's `replace`. What moq needs of moq-go is changed there, not worked around here |
| D12 | Verified on its own, as groups is: <br>• a test per behaviour, on a `proctest` cluster whose relays listen and dial over in-memory connections <br>• a suite of the `DiscoveryStore` contract, run against `MemoryStore` and against moq's store (Q4) <br>• a fuzz target over three nodes: sessions that publish and subscribe, partitions, kills, restarts at new endpoints, slow relays. Once quiet it checks that each node's copy is what the live relays advertise, that no watch missed or repeated an event, and that nothing a gone node advertised remains <br>• `docs/INVARIANTS.md`, with the proc invariants it builds on <br>• coverage at 100%, bugs put back (`scripts/bugs.sh`), mutation testing weekly | No model unless Q5 says otherwise |
| D13 | The first tag is v0.4.0, requiring proc's latest release and a pseudo-version of moq-go's `draft-22`, since moq-go tags no versions yet (Q1, the user's ruling of 2026-12-10). A release names the MoQT draft its moq-go implements, and the commit while moq-go is untagged | Before 1.0, a minor release may move to a newer draft, which changes the wire clients speak. Never tag a version not meant to exist |
| D14 | No loop through a third relay (Q3). moq-go's upstream pool resolves by namespace (`FindNamespace`) alone, and a relay advertises a namespace only for a `PUBLISH_NAMESPACE` of its own sessions: one it announces to a `SUBSCRIBE_NAMESPACE` holder, or a track it fetches upstream, adds no namespace. `TestNoRelayThroughAnother` and `TestNamespaceAcrossNodes` hold it | A relay does advertise the tracks it carries (`PublishTrack`), which nothing routes by. Should moq-go ever route by them, Q3 opens again |
| D15 | One relay on a node, its process named `moq` (Q6). `Start` takes no `proc.SpawnOption`: another name would hide it from the other nodes' Hellos | Two listeners are one `relay.Listener` that accepts from both |
| D16 | A publisher whose tracks other nodes reach publishes their namespace: moq-go finds a relay for a track by its namespace, so a `PUBLISH` alone is served only on its own node | The README says so, and Part 2's `Publish` publishes the namespace for its process |
| D17 | moq-go's upstream pool keeps a session to a relay until its connection ends, whatever Discovery says since (Q7). A peer whose relay stops ends it with GOAWAY; one whose host crashes leaves it open until QUIC's idle timeout. So that no subscriber waits that long, a `RelayAddr` names the incarnation, and a node that comes back is a new entry in the pool. `TestCrashedPeerSession` holds it, over a test network a cut silences | The old entry lingers until the idle timeout, unused. Nothing changes in moq-go |
| D18 | A session from a peer relay is served as a client's is, and judged by `relay.Config.Authorizer` (Q2). moq adds no check: a token the dialing relay sends in its SETUP, from `relay.Config.UpstreamSessionOptions`, proves it to the application's `Authorizer`, which reads it with `Session.SetupTokens`, as proc's `Admit` judges a link | The README shows the pattern. An `Authorizer` that asks a process is not in Part 1 or Part 2 |
| D19 | The `DiscoveryStore` contract is a suite in moq-go, `relay/discovery/discoverytest`, which `MemoryStore`'s tests and moq's `TestStoreContract` run (Q4) | A second store anywhere runs the same suite. moq-go's `memconn` fix, a refused stream open that ended neither half, came with it |
| D20 | No Quint model of the Hello, Sync and Update protocol in v0.4.0 (Q5): FuzzRelays, whose checker checks each promise on every run, and the bugs put back check it | A model follows if a bug put back escapes the fuzzer and the tests, groups' rule |
| D21 | moq-go's `relay.Config.PeerRelay` says which accepted sessions are other relays', whose `SUBSCRIBE`, `TRACK_STATUS` and `FETCH` are served from the relay's own publishers only; moq marks the sessions its relays dial each other with an AUTHORIZATION TOKEN of Token Type 0, "negotiated out-of-band" (§8.9), through `UpstreamSessionOptions` (Q11, the user's ruling of 2026-12-10) | No wire change in moq-go, and no registration. A client that sends the token narrows only its own routing. A namespace may be published at several nodes |
| D22 | An object reaches a mailbox as a `*moqv1.Object`, one for each subscriber, and one a full mailbox refuses is missed with no `Down`, as a pubsub event is (Q8). Measured with `BenchmarkAudio`, 50 objects of 160 bytes: with one subscriber, 1.9 µs an object against `Connect`'s 1.7 to 1.9; with eight, 746 ns against 577 to 616, one allocation more for each object a subscriber receives | `Connect` stays for a program that must not pay for the copy |
| D23 | `Publish` adds to moq-go's `Publish` the process's ownership, the hold of the track's namespace (D16) and the serving of the publication's Broker; objects are written with moq-go's `Publication` (Q9) | The relay's `REQUEST_UPDATE`s are answered: while it pauses a track, `OpenSubgroup` and `SendDatagram` fail with `session.ErrForwardPaused` |
| D24 | `Publish` and `Subscribe` share one session of the node's own with its relay, which starts with the first and ends with the relay. It declines, `DOES_NOT_EXIST`, the `SUBSCRIBE`s the relay sends it for the tracks of a held namespace that no publication of it has | One session for all of a node's processes' tracks, their objects demultiplexed by alias |
| D25 | Each `Watch` has a session of its own: moq-go's relay refuses a `SUBSCRIBE_NAMESPACE` whose prefix overlaps one of the same session's (`PREFIX_OVERLAP`) | A watch costs a session, which ends with it |
| D26 | A name moq-go's parser refuses is refused before it is sent (I17): more than 32 namespace fields, an empty field, more than 4096 bytes (§8.7). The relay closes a session that sends one, which would end every subscription of the node's processes | moq-go closes a client's session at such a name; it is reported to moq-go's author |
| D27 | moq-go's relay forwards the streams an upstream's `PUBLISH_DONE` counts before it sends its own (§9.9), waiting 5 s at most, at af64cb1 of `draft-22`; moq requires ece16cd, which also takes golang.org/x/net v0.64.0 for GO-2026-7051. A subscription's process also waits for them before it ends, 5 s at most (`feed.drain`) | The `Down` comes after every object (I14). A stream that never comes holds it back 5 s at each relay and 5 s at the subscriber |

## Open questions

A question goes here with its default until decided and the phase that
settles it, and moves to the decisions once settled.

None is open.

Not in Part 1 or Part 2: an `Authorizer` that calls a process, OpenTelemetry
metrics from `relay.Metrics` (an application passes its own in
`Config.Relay`), and a `Listener` built by moq.

## Phase 0: bootstrap

1. The public GitHub repository `braid-services/moq`.
2. `go.mod`: `module braid.services/moq`, `go 1.27.1`, requiring proc and a
   pseudo-version of moq-go's `draft-22` (Q1); `doc.go`, the package clause
   and its doc.
3. `LICENSE` (MIT), groups' `.golangci.yml`, a README that points here.
4. `CLAUDE.md`: groups' working rules, with D8 to D12.
5. CI: gofmt, vet, lint and tests.
6. braid.services serves `braid.services/moq` (D1).
7. D11 checked: a module outside the repository that imports moq-go's
   `relay`, `quicconn` and `wtconn` builds with no `replace`. Phase 1
   checks it again with moq itself.

Done when CI runs on the empty module, and
`GOPROXY=direct go list -m braid.services/moq@main` resolves from a module
outside the repository.

## Phase 1: the store and the mesh

- `braid.moq.v1`: Hello with the endpoint, Sync, Update.
- The store (D9): the copy, the `DiscoveryStore` methods over it, watches.
- The process and its relays to peers (D8, D10): `Peers`, `Membership`,
  `Select`, `Retry`, and the peer states.
- `Start`, `Config`, the `Dialer` (D6), `Connect`, the inspect map and the
  stop (D7).
- moq-go's cross-instance path read against the mesh. Each finding is fixed
  there, with a test.
- Q2, Q3, Q6 and Q7 settled.

Done when coverage is 100% in CI, and a three-node `proctest` cluster, each
node with a relay:
- carries a track published at one node to a subscriber at another;
- wakes a subscriber that came first, held by `RENDEZVOUS_TIMEOUT`, when
  the track's namespace is published at another node;
- tells a `SUBSCRIBE_NAMESPACE` holder of a namespace another node
  publishes, and of its end;
- drops a killed node's advertisements on the others;
- dials a node that came back, as a newer incarnation, at its new endpoint;
- has a stopping node withdraw before its clients get GOAWAY;
- and one node alone behaves as a relay with no `Discovery`.

## Phase 2: verification

D12's fuzz target in CI's corpus, and nightly. `scripts/bugs.sh` puts each
bug back in turn, and a test or the fuzzer must find it. The list starts
with:
- `keptAfterGone`: a node Membership reports gone keeps its advertisements;
- `olderHello`: a Hello of an older incarnation replaces a newer one's;
- `foreignAddr`: a peer's advertisement keeps the `RelayAddr` it claims;
- `watchGap`: an event between a watch's snapshot and its follow is lost;
- `slowWatcherDrops`: a watcher that falls behind loses an event and stays
  open;
- `publishAfterWithdraw`: an advertisement made after `Withdraw` is sent;
- `staleEndpoint`: a peer that restarted is dialed at its old endpoint;
- `syncOnce`: a peer whose relay process restarted is not synced again.

`docs/INVARIANTS.md` and `scripts/invariants.sh`; mutation testing weekly.
Q4 and Q5 settled.

Done when the fuzzer runs a night clean, every bug is caught, and the
mutation pass leaves no survivor unexplained.

## Phase 3: documentation

- The README: the relay on a node, the mesh, peers and trust (Q2), what
  happens when a node goes, limits, what is promised, how it is checked.
- The package doc, with an example of two nodes: a publisher at one, a
  subscriber at the other.
- `docs/DESIGN.md`: why QUIC between relays (D4), the store (D8 to D10),
  and what is left to moq-go.
- The site's page for the module.

Done when each claim of the README, the package doc and `docs/DESIGN.md`
has been checked against the code.

## Phase 4: release v0.4.0

`RELEASING.md`, as groups', with the nightly fuzz and the bugs put back
among the slow checks, and the moq-go version and draft it names (D13).
`CHANGES.md` for v0.4.0. v0.4.0 is tagged when Q1 to Q7 are settled and
every check passes on the commit tagged.

## Phase 5: tracks from processes, Part 2

Designed when v0.4.0 is out, from the sketch above: `Track` and
`Namespace`, `Publish` owned by a process, `Subscribe` into a mailbox with
the `Down` as the track's end, `Watch` of a namespace prefix. Q8 and Q9 are
settled first, Q8 by measuring an audio track through a mailbox against
`Connect`. Then the same four steps: the code, its verification, its
documentation, and the release, after which this file goes.
