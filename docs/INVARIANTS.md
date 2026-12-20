# Invariants

What `moq` promises, a section each, as the code keeps it now. Each says
where the code keeps the promise, the invariants of
[proc](https://github.com/braid-services/proc/blob/main/docs/INVARIANTS.md)
it **Builds on**, and which tests fail when it does not: every test named
under **Guards** failed when the invariant was broken on purpose (the edit
is under **Broken on purpose**), and says so in the line above its func
(`// Guards I07.`). **FuzzRelays** names the promises its checker reports
broken, `"Name: how"`. `scripts/invariants.sh` fails CI when no test
guards an invariant, a guard names none, two sections share an ID, or a
section's **Guards** item differs from the tests marked for it.

IDs are stable: an invariant that goes keeps its number retired, and a new
one takes the next.

The mesh is groups' scope, ported: I01 to I03 and I07 to I10
are groups' I01 to I03 and I07 to I10, for advertisements in place of
members, and their bugs are groups' bugs, renamed. What moq adds is a
fence for a process that ended (I02), the address (I04), the store's
contract (I05), the stop (I06) and the endpoint (I08).

The breaks were made on 2026-12-11, each put back by `scripts/bugs.sh`,
which runs `go test -race` over the package with it. A break marked for
the fuzzer is found by FuzzRelays too: its time, its build included, is a
run of `scripts/bugs.sh fuzz`, which replays the corpus in `testdata` and
then fuzzes from it, each bug alone. The fuzzer's runs are random: a time
is one run's.

- [I01](#i01-every-nodes-copy-is-the-union-of-what-the-relays-it-reaches-advertise): Every node's copy is the union of what the relays it reaches advertise
- [I02](#i02-a-nodes-advertisements-are-what-its-running-moq-process-said-last): A node's advertisements are what its running moq process said last
- [I03](#i03-a-node-lost-is-dropped-and-asked-again): A node lost is dropped, and asked again
- [I04](#i04-a-node-advertises-for-itself-only): A node advertises for itself only
- [I05](#i05-a-watch-gets-the-copy-then-each-change-until-it-ends): A watch gets the copy, then each change, until it ends
- [I06](#i06-a-relay-that-stops-withdraws-first): A relay that stops withdraws first
- [I07](#i07-peers-and-membership-say-which-nodes-are-asked): Peers and Membership say which nodes are asked
- [I08](#i08-a-relay-is-dialed-at-the-endpoint-its-own-incarnation-gave): A relay is dialed at the endpoint its own incarnation gave
- [I09](#i09-nothing-a-moq-process-timed-reaches-it-after-it-ends): Nothing a moq process timed reaches it after it ends
- [I10](#i10-a-retry-counts-only-for-a-wait-the-process-has): A Retry counts only for a wait the process has
- [I11](#i11-the-inspect-map-names-each-peers-state): The inspect map names each peer's state
- [I12](#i12-a-relay-asks-no-other-relay-for-a-peer-relay): A relay asks no other relay for a peer relay
- [I13](#i13-a-publication-is-held-by-its-process): A publication is held by its process
- [I14](#i14-a-subscriber-gets-each-object-then-the-down): A subscriber gets each object, then the Down
- [I15](#i15-a-subscription-ends-with-its-process-cancel-or-the-relay-and-leaves-nothing): A subscription ends with its process, Cancel or the relay, and leaves nothing
- [I16](#i16-a-watch-hears-each-namespace-under-its-prefix-and-its-end): A watch hears each namespace under its prefix, and its end
- [I17](#i17-a-request-that-cannot-work-is-refused-before-it-is-sent): A request that cannot work is refused before it is sent
- [I18](#i18-a-directory-page-belongs-to-its-caller): A directory page belongs to its caller
- [I19](#i19-track-flow-names-only-registrations-at-the-queried-relay): Track flow names only registrations at the queried relay

## I01 Every node's copy is the union of what the relays it reaches advertise

Once the cluster is whole and quiet, each node's store finds, for each
track and namespace, the relays that advertise it among the nodes whose
moq process it reaches, its own included, and no others: each until the
relay unpublishes it or withdraws.

- **Enforced by:** the store records each change of the node's own
  relay and wakes the moq process (`changed`, `listen`), which sends it
  as an Update to each peer reached (`flush`). A moq process sends its own
  advertisements over its courier to each node whose process the courier
  found, as a Sync in parts (`sync`), and again when that node's courier
  says hello (`hello`). A peer's advertisements are its last Sync and the
  Updates since. A Sync replaces the peer's advertisements, those of
  an older incarnation included (`synced`, `apply`); an Update changes
  only the keys it names (`updated`). Both publish only new or changed
  entries (`publish`). `syncs` and `updates` cut them into parts that any
  link takes
- **Builds on:** proc's I01 (per-sender order), I21 (a monitor fires once,
  when it is due)
- **Guards:** FuzzRelays, TestCodecRefuses, TestForgottenPeerKeepsConns, TestListenLate, TestPartsFitALink, TestRootTrack, TestUpdateChanges
- **FuzzRelays:** Copy, Peers
- **Broken on purpose:** `updatesUntold` (a node's changes are not told to its peers): TestPartsFitALink, and 25 others; FuzzRelays (Copy, 4 s). `syncOnce` (a hello from a process already reached sends no Sync: a peer that lost this node's advertisements gets none again): TestForgottenPeerKeepsConns, and 8 others; FuzzRelays (Peers, 3 s). `emptyNoSync` (a node that advertises nothing sends no Sync): TestForgottenPeerKeepsConns, and 41 others; FuzzRelays (Peers, 3 s). `syncPartsAlone` (each part of a Sync is taken as the whole of it): TestPartsFitALink, and 2 others. `oneBigPart` (a Sync or an Update goes in one part, however large): TestPartsFitALink, and 1 other. `tooLargeKept` (a track too large to send keeps the version peers hold): TestCodecRefuses. `changeUntold` (a change does not wake the moq process): TestPartsFitALink, and 25 others; FuzzRelays (Copy, 2 s). `listenLate` (changes made before the moq process ran wait for the next): TestListenLate.

## I02 A node's advertisements are what its running moq process said last

A node's part of the copy is what its moq process sent last over the
courier that brings it: its last Sync, whole, and the Updates after it. A
Sync of an older incarnation than the node is known to have, or over an
older courier than the last Sync came over, a part of a Sync without its
first or over another courier than its first's, and an Update before a
Sync or over another courier than the Sync's, change nothing. Once a moq
process of a node is seen to end, a Sync it sent changes nothing, and a
write over the courier its last Sync came over, or an older one, does not
have the node asked again. So a moq process that ended, even of the
incarnation its successor runs in, does not speak for it.

- **Enforced by:** `synced` takes a Sync's first part only over a courier
  no older than `peer.via` and `peer.incomingVia`, its other parts only
  over `incomingVia`, and drops one of an older incarnation (`saw`) or of
  a process `gone` says ended; `updated` takes an Update only over `via`,
  once a Sync counted. `lost` records a process that ended, not one cut
  off, in `wait.gone` and `wait.goneVia`, which `wrote` heeds. `newer`
  orders couriers by incarnation, then id
- **Builds on:** proc's I01 (per-sender order), I09 (an older incarnation
  is fenced for good); and a node's process ids growing in spawn order,
  which proc's `Node` keeps and no proc invariant states yet
- **Guards:** FuzzRelays, TestLateWriteAfterUnlist, TestLateWriteOverANewerCourier, TestOlderIncarnation, TestRestart, TestStrays, TestSyncOverAnOlderCourier, TestSyncPartsOverOneCourier, TestUnnamedNotGone, TestUnreachable, TestWaitsDropped
- **FuzzRelays:** Copy, Peers
- **Broken on purpose:** `updateOfEndedProcess` (an Update counts over any courier of the incarnation whose Sync counted: a process that ended, of the same incarnation, is heeded): TestStrays; FuzzRelays (Copy, 124 s). `syncOverOlderCourier` (a Sync counts over a courier older than the one the last came over): TestSyncOverAnOlderCourier; FuzzRelays (Copy, 151 s). `olderFirstMidSync` (a Sync's first part over a courier older than one whose Sync is under way starts it again): TestSyncPartsOverOneCourier. `partOverAnotherCourier` (a part of a Sync counts over another courier than its first's): TestSyncPartsOverOneCourier. `olderSync` (a Sync of an older incarnation replaces a newer one's advertisements): TestOlderIncarnation, and 1 other. `idFirst` (couriers are ordered by id, then incarnation: a restarted node's first courier is older than its last incarnation's): TestRestart, and 1 other. `partWithoutStart` (a part of a Sync counts without its first): TestStrays, and 2 others. `endedUnrecorded` (a process seen to end is not recorded: its late Sync counts): TestLateWriteOverANewerCourier, and 2 others. `goneViaUnraised` (a late Sync of an ended process does not fence its courier's next): TestLateWriteOverANewerCourier. `goneViaUnset` (the courier an ended process's last Sync came over is not recorded): TestLateWriteAfterUnlist, and 1 other. `lateWriteHeeded` (a late write of an ended process has its node asked again): TestLateWriteAfterUnlist, TestLateWriteOverANewerCourier, and 1 other. `unnamedGone` (a Sync that names no process, from a node that waits, is taken for one of a process seen to end, and fences the process that sent it): TestUnnamedNotGone. `writesFenced` (once a process is seen to end, no write has its node asked again): TestWaitsDropped, and 5 others. `cutTakenForEnd` (a courier that could not send is taken for its process's end): TestUnreachable, and 1 other.

## I03 A node lost is dropped, and asked again

A node whose moq process cannot be reached, runs no moq process, refuses
the Hello, or ends, has its advertisements dropped, and is `unreachable`
(the first) or `absent` (the others); so does one whose newer incarnation
says hello, before its Sync comes. A node this one asks is asked again
`Config.Retry` later, twice as late with each loss in a row up to 32 times
as late, or at once when it says hello, unless the hello names a process
of an older incarnation than the node is known to have. The count starts
over when a courier reaches the node's process and outlasts the wait
before it, when the node is asked again after 32 times `Retry` unasked,
or when an incarnation newer than one known is learned. A node that only
asked this one is forgotten when its process ends, or after five tries in
vain, and asked again when it writes: at once, or once its wait is over.

- **Enforced by:** a courier ends with a `Lost` when its Hello fails, the
  process it watches goes, or a send fails (`courier`); `lost` drops the
  peer's advertisements and starts its wait; `hello` drops the
  advertisements of an older incarnation than its sender's, and reaches a
  node at once, or keeps its process in `peer.hailed` while the courier
  asks; `member` drops the advertisements of an older incarnation;
  `outlasted` starts the count over; `reach` starts the count of a wait
  that is `over` over, and `saw` that of a newer incarnation; `release`
  keeps the node's incarnation in its wait, and `forget` when it was last
  asked, and `add` starts a new peer at it; `prune` drops old waits;
  `Start` bounds `Retry`
- **Builds on:** proc's I21 (a monitor fires once, when it is due), I36
  (an unanswered call fails with the sentinel)
- **Guards:** FuzzRelays, TestApplyMoved, TestAskerLostAndRevived, TestCourierCannotSend, TestFirstFoundKeepsCount, TestForgottenCourierOutlastsWait, TestFutureHello, TestGoneOlderHello, TestGoneWaitDropped, TestHelloEndsWait, TestHelloWhileAsking, TestHungCourierForgotten, TestHungCourierReplaced, TestLongestRetry, TestLostBeforeSync, TestLostOfAnOlderProcess, TestNewerHelloDropsOlder, TestNewerIncarnationReported, TestPruneDropsIncarnation, TestReplacedCourierOutlastsWait, TestRevivedOlderHello, TestWaitDroppedOnLoss, TestWaitsDropped
- **FuzzRelays:** Copy, Peers
- **Broken on purpose:** `keptOnLost` (a lost node's advertisements stay): TestAskerLostAndRevived, and 8 others; FuzzRelays (Copy, 7 s). `helloDropped` (a hello while the courier asks is forgotten, so the node waits out its Retry): TestHelloWhileAsking. `noBackoff` (a node lost again waits no longer than the first time): TestAskerLostAndRevived, TestFirstFoundKeepsCount, TestHungCourierForgotten, and 3 others. `cutIsAbsent` (a node that cannot be reached is absent, not unreachable): TestAskerLostAndRevived, TestCourierCannotSend, TestHungCourierForgotten, TestHungCourierReplaced, TestRevivedOlderHello, and 7 others. `timeoutIsAbsent` (a Hello that times out is taken for a moq process that is not there): TestHungCourierForgotten, TestHungCourierReplaced, TestRevivedOlderHello, and 2 others. `refusedIsCut` (a hello to no moq process, or refused, is taken for a node that cannot be reached): TestForgottenCourierOutlastsWait, TestLongestRetry, TestReplacedCourierOutlastsWait, TestWaitsDropped, and 13 others. `askerKept` (a node that asked this one, and cannot be reached for long, is kept): TestAskerLostAndRevived. `courierGoesOn` (a courier that cannot send goes on): TestCourierCannotSend. `forgottenEarly` (a node that only asked this one is forgotten after five tries in vain): TestAskerLostAndRevived. `staleCourierHeard` (a Found or a Lost from a courier that is no longer the node's counts): TestHungCourierReplaced, and 2 others. `writesIgnored` (a node with no courier that writes is not asked again): TestRevivedOlderHello, TestWaitsDropped, and 5 others. `noProcessHelloIgnored` (a hello that names no process of the node's is taken for an older one's): TestHelloEndsWait. `newerProcessFollowed` (a courier that watched another process than the last Sync's, a newer one or one before any Sync, which ended, is followed at once, its advertisements kept): TestLostBeforeSync, and 2 others. `olderProcessDropped` (a courier that watched an older process than the last Sync's is a loss): TestLostOfAnOlderProcess. `newsKeepsAds` (membership's news of a newer incarnation keeps the older's advertisements): TestNewerIncarnationReported, and 1 other. `movedTrackKept` (a Sync of a newer incarnation, over the older's advertisements, keeps the older's tracks it also advertises, at the older's address): TestApplyMoved. `movedSpaceKept` (a Sync of a newer incarnation, over the older's advertisements, keeps the older's namespaces it also advertises, at the older's address): TestApplyMoved. `helloKeepsAds` (a newer incarnation's hello keeps the older's advertisements until its Sync comes): TestNewerHelloDropsOlder. `ownWaitPruned` (the wait of a node whose courier ran long is dropped as over for long): TestHungCourierForgotten, and 1 other. `incsKept` (a forgotten node's wait stays for good if its incarnation is known): TestPruneDropsIncarnation. `othersWaitsPruned` (waits over for long are dropped while a courier to their node waits on its Hello): TestHungCourierForgotten, and 1 other. `forgottenIncIgnored` (a hello from an older incarnation of a forgotten node asks it at once): TestGoneOlderHello, and 1 other. `retryUnbounded` (a Retry too long to take 32 times overflows): TestLongestRetry. `runningWaitsPruned` (a forgotten node's wait is dropped while it still runs, when another node is lost): TestPruneDropsIncarnation, and 1 other. `forgetKeepsTime` (a node forgotten while a courier to it runs was asked when its last wait was over): TestHungCourierForgotten. `forgetKeepsInc` (a node forgotten keeps no incarnation unless it was lost): TestGoneOlderHello. `lostUnpruned` (a forgotten node's wait is not dropped when another node is lost): TestWaitDroppedOnLoss, and 1 other. `forgetUnpruned` (a forgotten node's wait is not dropped when another node is forgotten): TestGoneWaitDropped. `unseeded` (a new peer knows no incarnation of its node's): TestRevivedOlderHello. `futureProcessTaken` (a hello may name a process of a newer incarnation than its sender's): TestFutureHello. `newerKeepsCount` (a newer incarnation keeps the older's count of losses): TestHungCourierReplaced, and 2 others. `firstFoundResets` (the first incarnation found starts the count over): TestFirstFoundKeepsCount. `askResets` (a node asked during its wait starts its count over): TestHungCourierForgotten, and 1 other. `oldWaitKept` (a node asked again long after its wait keeps its count): TestWaitsDropped. `replaceKeepsCount` (a courier that another follows at once keeps the count of losses, however long it lasted): TestReplacedCourierOutlastsWait. `forgetKeepsCount` (a courier whose node is forgotten keeps the count of losses, however long it lasted): TestForgottenCourierOutlastsWait.

## I04 A node advertises for itself only

The store takes from its own relay only advertisements of the node's
`RelayAddr`, its name and incarnation, and refuses any other. What a peer
sends is the peer's: its address is the node and incarnation of the
courier it came over, whatever the message says.

- **Enforced by:** `PublishTrack`, `UnpublishTrack`, `PublishNamespace`,
  `UnpublishNamespace` and `Withdraw` refuse another address
  (`errForeign`); `synced` and `updated` make the address from `from`,
  the courier's PID
- **Builds on:** proc's I05 (a message's sender is the process that sent
  it)
- **Guards:** TestAddressFromTheLink, TestStoreRefuses
- **Broken on purpose:** `foreignAddr` (the store takes a track of another relay's address): TestStoreRefuses. `addrFromMessage` (a Sync's advertisements take their address from the process it names, not from the link): TestAddressFromTheLink.

## I05 A watch gets the copy, then each change, until it ends

A watch of tracks or of namespaces gets every entry of the copy, then
`OpSnapshotDone`, then each change after, with no gap and none twice. A
watcher that falls behind has its channel closed rather than miss an
event, as moq-go's `DiscoveryStore` contract asks; so does every watch
when the relay stops.

- **Enforced by:** the copy is moq-go's `MemoryStore`, whose watches keep
  the contract; `stop` closes the store once the relay has stopped
- **Builds on:** nothing of proc's
- **Guards:** FuzzRelays, TestStoreContract, TestUpdateChanges
- **FuzzRelays:** Watched, WatchEnd
- **Broken on purpose:** `watchGap` (an event published as a watch starts is lost: the watch follows the copy a moment after its snapshot): TestStoreContract, and 1 other; FuzzRelays (Watched, 4 s). `slowWatcherDrops` (a watcher that falls behind loses an event and stays open): TestStoreContract. `watchesOutliveRelay` (a relay that stops leaves its store's watches open): FuzzRelays; FuzzRelays (WatchEnd, 2 s).

## I06 A relay that stops withdraws first

A relay whose process is asked to exit, or whose node stops, withdraws its
advertisements, hands the withdrawal to its couriers, and only then stops
the relay: GOAWAY, then `GoawayTimeout`. After `Withdraw` the store takes
no advertisement of its relay.

- **Enforced by:** `stop` withdraws and flushes before `relay.Stop`;
  `Withdraw` withdraws the store's copy, whose `Publish*` methods then
  refuse this relay's advertisements
- **Builds on:** proc's I22 (a node that stops ends its processes before
  its links)
- **Guards:** TestExitWithdraws, TestStoreRefuses, TestWithdrawLeavesNothing
- **Broken on purpose:** `publishAfterWithdraw` (Withdraw neither ends this relay's advertisements nor refuses new ones): TestStoreRefuses, and 1 other. `withdrawUnsent` (a relay that stops leaves its withdrawal to the peers' loss of its process): TestExitWithdraws. `withdrawLate` (a relay that stops sends GOAWAY before its withdrawal): TestExitWithdraws. `withdrawnKept` (the store keeps what it withdrew, for the next Sync to say): TestWithdrawLeavesNothing.

## I07 Peers and Membership say which nodes are asked

Every node `Peers` names is asked, whatever `Membership` says. A node
`Membership` reports up that `Select` takes is asked; one it reports gone,
that `Select` no longer takes, or that a new watch's list leaves out, is
asked no more unless `Peers` names it, and is answered while it asks. A
report of an incarnation older than one the node is known to have changes
nothing, as does one naming no node; one `Select` does not take tells
nothing of its incarnation; `Start` refuses a `Peers` entry naming none.
Of a node `Select` takes, one of that incarnation leaves a node that waits
to be asked again waiting, and one of a newer incarnation than one it is
known to have, by a report `Select` takes, a hello, the process a courier
finds or a Sync, has it asked at once, its count of losses started over,
by a new courier if one runs; no other report replaces a courier. A watch
that fails or ends starts again `Config.Retry` later.

- **Enforced by:** `member`, `listing`, `unlist`, `forget` and `replace`;
  `hello` records the incarnation it tells of; `Start` checks `Peers`;
  `down` starts the wait to watch again when the watch ends
- **Builds on:** nothing of proc's beyond its `Membership` interface
- **Guards:** FuzzRelays, TestHelloTellsIncarnation, TestHungCourierReplaced, TestLostBeforeSync, TestMembership, TestMembershipWhileWaiting, TestNamelessMember, TestPeersAndMembership, TestStartRefuses, TestUnselectedNewerReport
- **FuzzRelays:** Copy, Peers
- **Broken on purpose:** `keptAfterGone` (a node Membership reports gone keeps its advertisements): TestMembership, and 1 other; FuzzRelays (Copy, 12 s). `pinnedForgotten` (a node Peers names is forgotten when Membership says it is gone): TestPeersAndMembership, and 1 other. `listsAdd` (a new membership watch's list adds to the last): TestMembership. `sameIncNow` (Membership reporting the incarnation a node is known to have ends its wait): TestMembershipWhileWaiting. `firstReportUnrecorded` (the first report of a node records no incarnation): TestHungCourierReplaced, TestMembershipWhileWaiting, and 1 other. `foundUnseen` (the incarnation a courier finds is not taken as the node's): TestLostBeforeSync. `newsKeepsCourier` (membership's news of a newer incarnation leaves a courier to an older one running): TestHungCourierReplaced, and 2 others. `anyNewsReplaces` (any report of a node Select takes replaces a courier that runs to it): TestHelloTellsIncarnation, and 1 other. `writeEndsWait` (a node that waits is asked at once when Membership reports it up, or it writes): TestMembershipWhileWaiting, and 3 others. `helloUnrecorded` (a hello records no incarnation): TestHelloTellsIncarnation, and 1 other. `unselectedRecorded` (a report Select does not take records its incarnation): TestUnselectedNewerReport. `namelessAsked` (membership's news of a member with no name has it asked): TestNamelessMember. `emptyPeerStarts` (a relay starts with an empty name in Peers): TestStartRefuses.

## I08 A relay is dialed at the endpoint its own incarnation gave

A relay's address names its node's incarnation, and the `Dialer` dials it
at the endpoint of that incarnation's last Sync, and no other: not an
older incarnation's, and not that of a newer incarnation under the older
one's address. A Sync with no endpoint, and the Updates after it, put
nothing in the copy, since no relay could dial what they advertise. A
connection dialed to an incarnation's relay is closed once a newer
incarnation of its node is known, and one dialed after is not kept; a
connection to another node's relay stays. So a
track published at one node reaches a subscriber at another once the
cluster is quiet, though a node came back at a new endpoint, or crashed
while another node's relay took the track from it.

- **Enforced by:** `relayAddr`; `synced` keeps a Sync's endpoint with the
  courier it came over (`peer.endpoint`, `peer.viaOf`) and takes no
  advertisement with none; `updated` likewise; `dial` checks the
  incarnation and records the dial in `mesh.conns` before `Config.Dial`.
  On a newer incarnation `saw` calls `hangUp`, which closes older
  connections and removes pending dials to older incarnations. A dial
  removed fails and closes its connection, even after the node's wait goes
- **Builds on:** proc's I09 (an older incarnation is fenced for good)
- **Guards:** FuzzRelays, TestCrashedPeerSameTrack, TestDialOvertakenForgotten, TestForgottenPeerKeepsConns, TestPartsAndNoEndpoint, TestRelayRestartBeforeLoss, TestUndialedAds
- **FuzzRelays:** Delivered
- **Broken on purpose:** `staleEndpoint` (a peer whose relay restarted is dialed at its old endpoint): TestRelayRestartBeforeLoss; FuzzRelays (Delivered, 9 s). `dialAnyIncarnation` (a relay of any incarnation of a node is dialed at the endpoint its newest gave): TestPartsAndNoEndpoint. `addrNoIncarnation` (a relay's address leaves its incarnation out: moq-go keeps a crashed incarnation's session for the next. Not one the fuzzer finds: the hang-up closes that session anyway): TestPartsAndNoEndpoint. `oldConnsKept` (the connections to a node's older incarnation stay open once a newer one is seen: a crashed host's, silent, keep their subscriptions until QUIC's idle timeout, and take new subscribers to them. Not one the fuzzer has found): TestCrashedPeerSameTrack. `sameIncHungUp` (the connections to the incarnation a node forgotten comes back as are closed with those to older ones): TestForgottenPeerKeepsConns, and 1 other. `lateDialKept` (a connection dialed to an older incarnation than one seen since it began is kept): TestDialOvertakenForgotten, and 1 other. `forgottenDialKept` (a dial overtaken while its node was forgotten is kept: the peer, which went with it, held the newer incarnation): TestDialOvertakenForgotten. `undialedAdsTaken` (a Sync with no endpoint has its advertisements taken): TestUndialedAds. `updateOfUndialed` (an Update of a relay with no endpoint counts): TestUndialedAds.

## I09 Nothing a moq process timed reaches it after it ends

A moq process that ends stops every wait it started: before asking a node
again, and before watching `Membership` again.

- **Enforced by:** `stop` stops `mesh.waits` and `mesh.rewatch`
- **Builds on:** nothing of proc's
- **Guards:** TestEndStopsWaits
- **Broken on purpose:** `waitsOutlive` (a moq process that ends leaves its waits running): TestEndStopsWaits, and 1 other. `rewatchOutlives` (a moq process that ends leaves the wait to watch again running): TestEndStopsWaits.

## I10 A Retry counts only for a wait the process has

Anything on a node may send as the node. A `Retry` counts only from the
node's PID, naming a node the moq process waits on with that wait's
sequence, or naming none while the membership watch waits to start again;
any other changes nothing.

- **Enforced by:** `handle` takes a `Retry` only from `Node.PID`; `retry`
  checks the wait's timer and its sequence, which no other wait of the
  process has, or `mesh.rewatch`
- **Builds on:** nothing of proc's
- **Guards:** TestStaleRetry, TestStrays
- **Broken on purpose:** `anySeq` (a Retry with another sequence than its wait's ends the wait): TestStaleRetry, TestStrays. `anyRewatch` (a Retry with no node starts the membership watch, whether it waits to or not): TestStrays, and 1 other. `perWaitSeq` (a wait's sequence is counted per wait: one made again repeats it): TestStaleRetry. `oneSeq` (every wait has the same sequence): TestStrays.

## I11 The inspect map names each peer's state

The moq process's inspect map, which `Node.Inspect` and the Inspector's
`GetProcess` return, holds the relay's endpoint, its open sessions and
subscriptions, the tracks and namespaces this node advertises, the count
of peers, the count in each state under `peers <state>`, and each peer's
state under `peer <node>`: `syncing`, `synced`, `absent` or
`unreachable`.

- **Enforced by:** `mesh.inspect`, run on the moq process's goroutine;
  `counts.wrap` counts sessions and subscriptions
- **Builds on:** proc's I41 (the map Inspect returns is the caller's)
- **Guards:** TestInspect
- **Broken on purpose:** `inspectNoPeers` (the inspect map names no peer): TestInspect, and 71 others. `uncounted` (the relay's sessions and subscriptions are not counted): TestInspect, and 3 others.

## I12 A relay asks no other relay for a peer relay

A request one node's relay sends another's, a `SUBSCRIBE`,
`TRACK_STATUS` or `FETCH`, is served from the other relay's own
publishers: that relay asks no third relay, and not the first back. So
relays that both advertise a namespace answer a `SUBSCRIBE` for a track
neither carries, each asking its own publishers once, and a track of a
namespace published at several nodes reaches a subscriber at any of
them. What `Config.Relay`'s `UpstreamSessionOptions` and `PeerRelay` do
goes on beside. Adding the token does not write into the application's
options.

- **Enforced by:** `Start` adds `peerToken` to the options of each
  session the relay dials (`marked`), and takes a session that carries it
  for a peer relay's (`peerRelay`), whose requests moq-go serves from the
  relay's own publishers
- **Builds on:** moq-go's `relay.Config.PeerRelay`
- **Guards:** FuzzRelays, TestPeerTokenExact, TestRelayHooksKept, TestReportedRelay
- **Broken on purpose:** `peersUnmarked` (the sessions a relay dials to another node's are not marked: two relays that both advertise a namespace ask each other for its tracks without end): TestRelayHooksKept, and 1 other; FuzzRelays (Refused, 3 s). `peersUnrecognized` (a session marked as a peer relay's is not taken for one): TestPeerTokenExact, and 1 other; FuzzRelays (Refused, 3 s). `appOptionsDropped` (the UpstreamSessionOptions of Config.Relay go unsent): TestRelayHooksKept. `appPeerIgnored` (the PeerRelay of Config.Relay goes unasked): TestRelayHooksKept.

## I13 A publication is held by its process

A track a process publishes stays published until `Close`, `Done`, or
the process's end, which ends it with `PUBLISH_DONE` `TRACK_ENDED`. While
a publication of a namespace is open, the node's own session publishes
the namespace, so that subscribers at other nodes reach its tracks, and
declines the `SUBSCRIBE`s the relay sends it for the namespace's other
tracks; the namespace goes with its last publication. A publication's
Broker is served, so the relay's `REQUEST_UPDATE`s are answered: a track
the relay paused for want of a subscriber resumes for the next. The
node's own session, which `Publish` and `Subscribe` share, starts anew
with the next of them once it ended.

- **Enforced by:** `Publish`, whose `context.AfterFunc` on the process's
  context ends the publication, and which serves its Broker until it
  ends, then releases its namespace; `own.hold`, which counts each
  namespace's publications;
  `own.decline`; `Relay.self`, which starts the own session again once
  it is done
- **Builds on:** moq-go's `session.Publication` and its Broker
- **Guards:** TestOwnSessionAnew, TestPausedPublication, TestPublicationEndsWithItsProcess, TestPublicationsHoldTheirNamespace, TestPublishDoneCode, TestRequestsFail
- **Broken on purpose:** `pubOutlivesProcess` (a publication outlives its process): TestPublicationEndsWithItsProcess. `spaceReleasedEarly` (a namespace is unpublished when any publication of it ends): TestPublicationsHoldTheirNamespace. `spaceKept` (a namespace stays published after its last publication ends): TestPublicationEndsWithItsProcess, TestPublicationsHoldTheirNamespace, TestRequestsFail, and 2 others. `failedPublishHolds` (a Publish that fails keeps its namespace published): TestRequestsFail. `brokerUnserved` (a publication's Broker is not served: the relay's REQUEST_UPDATEs go unanswered): TestPausedPublication. `endedSpaceKept` (a namespace whose last publication ended is taken for published): TestPublicationsHoldTheirNamespace. `ownOnce` (the node's session that Publish and Subscribe share is not started anew once it ended): TestOwnSessionAnew.

## I14 A subscriber gets each object, then the Down

Each object of a subscription's streams comes to the subscriber as a
`*moqv1.Object` from the subscription's process, in order within a
subgroup, unless a full mailbox refuses it; so does each of its
datagrams that the node's session receives once the process has routed
its alias: a datagram may be lost on the way, and one that comes before
is dropped (§3.1.3.1). An object that makes the track malformed, which
moq-go's relay does not forward (§12.1), is not sent: its datagram is
dropped, its stream cancelled. The Down with the subscription's `Ref`
comes after the last: after a `PUBLISH_DONE`, once the streams it counts
came and each was read to its end (§9.9), or after 5 s, so that a stream
the relay counts but never sends cannot hold it back for good. Its
reason is normal for `TRACK_ENDED`, `moq: publish done, code …: …` for
another code, `ReasonRelayStopped` when the node's relay stopped, and
`moq: subscription ended: …` when the node's session or the subscription's
request ended otherwise.

- **Enforced by:** `feed.take`, which reads each stream on a goroutine of
  its own, and cancels it at a malformed object; `own.datagrams`, which
  routes a datagram by its alias, and drops a malformed one;
  `feed.run`, which registers both routes before `Subscribe` returns,
  waits for the streams the `PUBLISH_DONE` counts
  (`feed.drain`) and for its sends before it returns, and picks the
  reason (`downReason`), the relay's stop first
- **Builds on:** proc's I01 (per-sender order) and I02 (a process's last
  message comes before its Down); moq-go's relay, which forwards the
  streams an upstream's `PUBLISH_DONE` counts before its own
- **Guards:** FuzzRelays, TestDrain, TestFeedReason, TestFeedStop, TestMalformedDatagram, TestMalformedStream, TestSubscribeReady, TestTakeAfterStop
- **Broken on purpose:** `objectsUnsent` (a subscriber is sent no object of a stream): TestMalformedStream, and 4 others; FuzzRelays (Delivered, 3 s). `datagramsUnrouted` (a datagram goes to no subscriber): TestMalformedDatagram, and 1 other. `drainSkipped` (a PUBLISH_DONE ends a subscription before the streams it counts): TestFeedReason, and 1 other. `drainUnbounded` (a stream the relay counts but never sends holds the Down back for good): TestDrain. `openStreamsIgnored` (a stream still read does not hold the Down back): TestDrain. `doneReasonLost` (the Down of a PUBLISH_DONE other than TRACK_ENDED is normal): TestFeedReason, and 1 other. `sessionEndTakenForStop` (a subscription its session's end ends is taken for one the relay's stop ended): TestFeedReason, and 1 other. `stopReasonLost` (a subscription the relay's stop ends is taken for one its publisher ended): TestFeedReason. `sendsUnawaited` (the Down can come before objects still being sent): TestFeedStop. `malformedDatagramEnds` (a malformed datagram ends the routing of every datagram): TestMalformedDatagram.

## I15 A subscription ends with its process, Cancel or the relay, and leaves nothing

A subscription ends with its track, its subscriber, `Cancel`, the relay,
or an exit of its process, and leaves no `SUBSCRIBE`, stream or route of
its own open: a stream handed to it as it ends is cancelled, not read.
After `Cancel` no Down with its `Ref` is received, not even one in the
mailbox already. A subscription that waits for its track's last streams
still ends at once with its subscriber or `Cancel`. A relay that stops
ends its node's subscriptions and watches at once, not after its GOAWAY
timeout. The process of a subscription or a watch exits with the reason
it is asked to exit with. As its node stops, it exits with `shutdown`,
`normal` or `ReasonRelayStopped`, as the stop reaches it, its
subscriber or the relay first: proc cancels a node's processes one by
one. A `Subscribe` that fails leaves nothing, and no Down.

- **Enforced by:** `spawnFor`, whose process's context ends with the
  subscriber's or the process, and which monitors it before it runs;
  `Subscription.Cancel`,
  which demonitors, then stops it; `feed.run`, which retires its alias,
  drops its datagrams' route, cancels its streams and closes its
  `SUBSCRIBE`; `feed.take`'s `over`;
  `Subscribe`, which retires the alias and closes the `SUBSCRIBE` if
  spawning fails or its context ends before the feed starts;
  `mesh.local`, which closes the node's own session and each
  watch's as the relay begins to stop
- **Builds on:** proc's I21 (a monitor fires once, when it is due) and
  I37 (no Down is received once demonitored)
- **Guards:** TestCancelOpenStream, TestDrain, TestFeedEnds, TestFromEndsWithItsNode, TestLateStream, TestMalformedStream, TestSpawnFails, TestSpawnFailsDropsStreams, TestSpawnForEnds, TestSpawnForGates, TestSpawnForShutsDown, TestStopEndsOwnSessions, TestSubscribeCancelledBeforeReady, TestSubscriptionCancel, TestSubscriptionEndsWithItsProcess, TestTakeAfterStop
- **Broken on purpose:** `cancelKeepsDown` (cancel leaves the Down to come): TestSubscriptionCancel. `cancelKeepsFeed` (cancel leaves the subscription running): TestSubscriptionCancel. `feedOutlivesSubscriber` (a subscription or a watch outlives its process): TestSubscriptionEndsWithItsProcess. `lateStreamRead` (a stream handed over as the subscription ends is read): TestLateStream. `openStreamsKept` (a subscription that ends leaves its streams open): TestCancelOpenStream. `subscriptionKept` (a subscription that ends leaves its SUBSCRIBE open): TestCancelOpenStream, TestSubscriptionCancel, TestSubscriptionEndsWithItsProcess, and 1 other. `subscribeLeaks` (a Subscribe whose process fails to spawn leaves its SUBSCRIBE open): TestSpawnFails. `spawnFailKeepsAlias` (a Subscribe whose process fails to spawn leaves the streams sent for it held at the node): TestSpawnFailsDropsStreams. `spawnForKeepsContext` (a subscription that ends leaves its context on its subscriber's): TestSpawnForEnds. `drainOutlivesSubscriber` (a subscription its process ends while it drains waits out the streams): TestDrain. `malformedStreamKept` (a stream with a malformed object is left open): TestMalformedStream. `stopWaitsOwnSessions` (a relay that stops waits the GOAWAY timeout for the sessions of its node's processes): TestStopEndsOwnSessions.

## I16 A watch hears each namespace under its prefix, and its end

A watch's process sends the watcher a `*moqv1.Announced` for each
namespace under the prefix that a relay of the cluster publishes, first
those published already, then each change: its own copy of the whole
namespace, and `Done` at its end. Each watch has a session of its own, ended with the
watch, so that one node's processes watch overlapping prefixes, each
hearing its own. A watch the relay's stop ends gives a Down with
`ReasonRelayStopped`, one that ends otherwise `moq: watch ended: …`.

- **Enforced by:** `Watch`, which requires an unbounded mailbox, connects
  a session for the watch, sends `SUBSCRIBE_NAMESPACE`, and ends the
  session with the watch's process; `watchNamespace` copies the prefix
- **Builds on:** I05; proc's I01 (per-sender order)
- **Guards:** TestSpawnFails, TestSubscriptionEndsWithTheRelay, TestWatch, TestWatchCancel, TestWatchOwnsPrefix
- **Broken on purpose:** `watchPrefixLost` (a watch is told the suffix of a namespace for the namespace): TestWatch, TestWatchCancel, and 1 other. `watchDoneLost` (a watch is told of no namespace's end): TestWatch. `watchEndsQuiet` (a watch the relay's stop ends is taken for one its process ended): TestSubscriptionEndsWithTheRelay, and 1 other. `watchSessionLeaks` (a watch that ends leaves its session open): TestWatchCancel. `cancelMonitors` (Cancel leaves the watcher's monitor): TestWatchCancel. `watchSpawnLeaks` (a Watch that fails to spawn leaves its session open): TestSpawnFails. `watchesShareSession` (watches share the node's own session): TestSpawnFails, and 3 others.

## I17 A request that cannot work is refused before it is sent

`Publish`, `Subscribe` and `Watch` refuse, sending the relay nothing: a
name moq-go's parser refuses (more than 32 namespace fields, an empty
field, or more than 4096 bytes in all, §8.7), at which the relay would
close the node's own session and end every subscription of the node's
processes; a process of another node than the relay's; and a subscriber
or a watcher whose mailbox does not take what it would be sent. A
watcher with a bounded mailbox is refused: a full one silently drops
announcements.

- **Enforced by:** `validName`, `Relay.check`, the type checks of
  `Subscribe` and `Watch`, and `Watch`'s check of the mailbox limit
- **Builds on:** proc's I14 (a wrong type is a dead letter, never a panic)
- **Guards:** TestNamesRefused, TestSubscribeRefuses
- **Broken on purpose:** `fieldsUnchecked` (a namespace of too many fields goes to the relay): TestNamesRefused. `emptyFieldsUnchecked` (a namespace with an empty field goes to the relay): TestNamesRefused. `lengthUnchecked` (a name too long goes to the relay): TestNamesRefused. `otherNodeServed` (a process of another node is served): TestSubscribeRefuses. `typeUnchecked` (a process whose mailbox refuses objects subscribes): TestSubscribeRefuses. `watchTypeUnchecked` (a process whose mailbox refuses what a watch sends watches): TestSubscribeRefuses.

## I18 A directory page belongs to its caller

A directory page holds distinct binary names in order with the relays
that advertise them here, from the node and its completed peer copies.
It holds at most 32 names and 48 KiB. Editing the answer changes nothing
of any copy or any later answer.

- **Enforced by:** `mesh.directory`, `page.add` and `page.finish`
- **Builds on:** I01; the process alone changes peer advertisements
- **Guards:** TestDirectory, TestDirectoryBounds, TestDirectoryExactFit, TestDirectoryPages
- **Broken on purpose:** `directoryShared` (a reply shares names with the store): TestDirectory. `directoryPastCursor` (pages repeat the cursor): TestDirectoryPages.

## I19 Track flow names only registrations at the queried relay

A flow is for one binary key. Its totals include all registrations here,
even paused ones. At most eight legs per side and 48 KiB in all come
back. Only a dialled peer has a discovery address. Traffic counts live
activity at this relay for the lifetime of the local entry, not deliveries.

- **Enforced by:** `mesh.getTrack` and `flowSide`
- **Builds on:** moq-go's `Relay.TrackFlow`; I04 for discovery addresses
- **Guards:** TestTrackFlow, TestTrackFlowBounds, TestTrackFlowExactFit
- **Broken on purpose:** `flowWrongNamespace` (the tuple is lost): TestTrackFlow. `flowUnbounded` (long addresses exceed the budget): TestTrackFlowBounds. `flowLostBytes` (wrong payload count): TestTrackFlow. `flowSlowLost` (slow resets omitted): TestTrackFlowBounds.

## I20 Session inspection is local and counts active registrations only

An open connection may have no registrations. Each registration has the
same session ID and leg as in its track flow. Pages count all rows and
return at most 16 and 48 KiB, strictly after the cursor. An inbound
peer can report a name and incarnation, never a discovery address.

- **Enforced by:** `sessionPage`, `sessionDetail`, `flowLeg`, `reportedRelay`
- **Builds on:** moq-go's `Relay.ListSessions` and `Relay.GetSession`
- **Guards:** TestSessions, TestSessionBounds, TestSessionExactFit, TestReportedRelay
- **Broken on purpose:** `sessionLost` (leg loses its connection): TestSessions. `sessionCursor` (cursor ignored): TestSessions. `sessionUnbounded` (oversized reply): TestSessionBounds. `peerUnnamed` (name omitted): TestTrackFlow. `peerDuplicate` (conflicting claims): TestReportedRelay. `peerTrusted` (claim used as address): TestReportedRelay.
