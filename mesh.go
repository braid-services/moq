package moq

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/relay"
	"github.com/floatdrop/moq-go/pkg/relay/discovery"

	"braid.services/proc"

	moqv1 "braid.services/moq/proto/braid/moq/v1"
)

const (
	// helloTimeout bounds a courier's Hello, its dial included.
	helloTimeout = 10 * time.Second
	// maxBackoff is how many times Retry doubles at most.
	maxBackoff = 5
)

// state is where a peer stands with this node's moq process.
type state uint8

const (
	syncing state = iota + 1
	synced
	absent
	unreachable
)

var states = [...]string{"", "syncing", "synced", "absent", "unreachable"}

func (s state) String() string { return states[s] }

// peer is another node's moq process, as this one knows it. Its ads are
// what its last Sync said, and the Updates since.
type peer struct {
	state       state
	pinned      bool        // Peers names it
	listed      bool        // Membership reports it up, and Select takes it
	incarnation uint64      // the newest it is known to have
	found       time.Time   // when its courier reached its process
	courier     proc.PID    // the courier to it, while one runs
	reached     proc.PID    // its process, as the courier found it
	hailed      proc.PID    // the newest process that said hello while the courier reached none
	process     proc.PID    // its process, as its last Sync named it
	via         proc.PID    // the courier its last Sync came over, which its Updates follow
	viaOf       proc.PID    // the process that Sync named, whose courier via is
	endpoint    string      // where its relay is dialed, as its last Sync said
	relay       proc.NodeID // its relay: the node incarnation its last Sync came from
	ads         *ads
	incoming    *ads     // a Sync under way
	incomingVia proc.PID // the courier it comes over
	incomingEnd string   // its endpoint
}

// asked says whether this node asks pr for its advertisements, rather than
// only answering it.
func (pr *peer) asked() bool { return pr.pinned || pr.listed }

// wait is a node's backoff: it outlives the node's peer, so that a peer
// forgotten and made again waits as long as the last one would have.
type wait struct {
	failures int         // losses in a row
	timer    *time.Timer // asks it again; nil when nothing waits
	seq      uint64      // the timer's, in its Retry
	until    time.Time   // when it is asked again, or was last asked
	state    state       // what it was when lost
	inc      uint64      // the newest incarnation it was known to have
	gone     proc.PID    // the newest process seen to end: a Sync naming it, or an older one, is stale
	goneVia  proc.PID    // the courier the last Sync of that process or an older one came over
}

// stop ends w's wait early.
func (w *wait) stop() {
	if w != nil && w.timer != nil {
		w.timer.Stop()
		w.timer = nil
	}
}

// mesh is the state of a node's moq process. Only its process writes it;
// mu guards what the relay's Dialer reads on other goroutines.
type mesh struct {
	cfg    Config
	n      *proc.Node
	here   string
	st     *store
	relay  *relay.Relay
	counts *counts
	// stopping is closed as the process begins to stop its relay.
	stopping chan struct{}
	p        *proc.Process[proto.Message]

	bridge   proc.PID            // the membership watch, while it runs
	rewatch  *time.Timer         // starts it again
	couriers map[proc.PID]string // a courier, and the node it is to
	waits    map[string]*wait    // nodes lost or forgotten, by name
	seq      uint64              // the last wait's: no two waits share one

	// mu guards what the relay's goroutines read: peers, conns, incs, and
	// a peer's ads, process, endpoint and relay, which the moq process
	// writes under it and reads without.
	mu    sync.RWMutex
	peers map[string]*peer
	incs  map[string]uint64 // each node's newest incarnation known, which outlives its peer until its wait
	conns map[uint64]dialed // what dial made, until it ends, by a sequence
	next  uint64            // the last conn's sequence
}

// dialed is a connection dial made to the relay of node's incarnation inc,
// its newest known as it was made.
type dialed struct {
	node string
	inc  uint64
	conn session.Conn
}

func newMesh(n *proc.Node, cfg Config, st *store) *mesh {
	return &mesh{
		cfg: cfg, n: n, here: n.ID().Name, st: st, counts: &counts{},
		couriers: map[proc.PID]string{}, waits: map[string]*wait{}, peers: map[string]*peer{},
		incs: map[string]uint64{}, conns: map[uint64]dialed{}, stopping: make(chan struct{}),
	}
}

func (s *mesh) run(p *proc.Process[proto.Message]) error {
	s.p = p
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		// Stop's error is Start's nil: only a listener that fails ends it.
		if err := s.relay.Start(context.Background()); err != nil {
			_ = s.n.Exit(context.Background(), p.PID(), "moq: "+err.Error())
		}
	}()
	defer s.stop(ended)
	s.st.listen(func() { _ = p.Addr().Send(context.Background(), s.n, &moqv1.Flush{}) })
	if s.cfg.Membership != nil {
		s.watchMembers()
	}
	for _, node := range s.cfg.Peers {
		s.declare(node, true, false)
	}
	for {
		m, err := p.Receive()
		if err != nil {
			return err
		}
		s.handle(m)
	}
}

// stop withdraws this node's advertisements, tells the peers, and stops the
// relay: GOAWAY, then Config.Relay.GoawayTimeout for its sessions to go.
// The couriers carry the withdrawal meanwhile; the peers drop what is left
// when this process ends.
func (s *mesh) stop(ended <-chan struct{}) {
	close(s.stopping)
	_ = s.st.Withdraw(context.Background(), s.st.here)
	s.flush()
	_ = s.relay.Stop(context.Background())
	<-ended
	_ = s.st.Close()
	for _, w := range s.waits {
		w.stop()
	}
	if s.rewatch != nil {
		s.rewatch.Stop()
	}
	s.locked(func() { clear(s.peers) })
}

// local closes sess, a session of the node's own processes with the
// relay, as the relay begins to stop, so that the stop does not wait the
// GOAWAY timeout for it.
func (s *mesh) local(sess *session.Session) {
	go func() {
		select {
		case <-s.stopping:
			_ = sess.Close(moqt.SessionNoError, "moq: relay stopping")
		case <-sess.Done():
		}
	}()
}

func (s *mesh) handle(m proc.Msg[proto.Message]) {
	if m.Down != nil {
		s.down(*m.Down)
		return
	}
	switch b := m.Body.(type) {
	case *moqv1.Flush:
		s.flush()
	case *moqv1.Hello:
		s.hello(m, proc.PIDFromProto(b.GetProcess()))
	case *moqv1.Found:
		if node, pr := s.couried(m.From); pr != nil {
			s.found(node, pr, proc.PIDFromProto(b.GetProcess()))
		}
	case *moqv1.Lost:
		if node, pr := s.couried(m.From); pr != nil {
			s.lost(node, pr, proc.PIDFromProto(b.GetProcess()), b.GetReason())
		}
	case *moqv1.Sync:
		s.synced(m.From, b)
	case *moqv1.Update:
		s.updated(m.From, b)
	case *moqv1.Listing:
		if m.From == s.bridge {
			s.listing()
		}
	case *moqv1.MemberEvent:
		if m.From == s.bridge {
			s.member(b)
		}
	case *moqv1.Retry:
		if m.From == s.n.PID() {
			s.retry(b.GetNode(), b.GetSeq())
		}
	default:
		s.p.Log().Warn("moq: dropped a message the moq process does not take", "from", m.From, "type", proto.MessageName(m.Body))
		s.reply(m, nil, proc.ErrType)
	}
}

// reply answers m, if it is a call, with resp or err. A caller of another
// node is answered from a process of its own: an answer to a node this one
// has no link to yet waits for a dial.
func (s *mesh) reply(m proc.Msg[proto.Message], resp proto.Message, err error) {
	if !m.IsCall() {
		return
	}
	answer := func() { _ = m.Reply(resp, err) }
	if m.From.Node == s.here { //nomutant:conditionals-negation the caller is answered either way: the spawn keeps a dial off the moq process
		answer()
		return
	}
	_, _ = s.p.Spawn(func(*proc.Process[proto.Message]) error {
		answer()
		return nil
	}, proc.WithLabel(ReplyLabel))
}

// ---- this node's advertisements ----

// flush sends the peers whose processes their couriers reached this node's
// changes since the last flush. A node with no Endpoint sends none: its
// relay is not dialed.
func (s *mesh) flush() {
	tracks, spaces := s.st.take()
	if s.cfg.Endpoint == "" {
		return
	}
	for _, up := range updates(tracks, spaces) {
		for _, pr := range s.peers {
			if !pr.reached.IsZero() {
				_ = s.p.SendTo(pr.courier, up)
			}
		}
	}
}

// sync sends this node's advertisements over pr's courier, in parts. The
// changes before them are sent first, so that none sent after is older.
func (s *mesh) sync(pr *peer) {
	s.flush()
	var tracks []discovery.TrackInfo
	var spaces []discovery.NamespaceInfo
	if s.cfg.Endpoint != "" {
		tracks, spaces = s.st.own()
	}
	parts := syncs(tracks, spaces)
	for i, part := range parts {
		part.Process, part.First, part.More = s.p.PID().Proto(), i == 0, i < len(parts)-1
		if i == 0 {
			part.Endpoint = s.cfg.Endpoint
		}
		_ = s.p.SendTo(pr.courier, part)
	}
}

// ---- other nodes' moq processes ----

// saw records that node, of peer pr, has an incarnation of inc, and says
// whether that is older than the newest it is known to have. One newer than
// one known starts its count of losses over.
func (s *mesh) saw(node string, pr *peer, inc uint64) (older bool) {
	if inc > pr.incarnation {
		if w := s.waits[node]; w != nil && pr.incarnation != 0 {
			w.failures = 0
		}
		pr.incarnation = inc
		s.locked(func() {
			if inc > s.incs[node] { //nomutant:conditionals-boundary each conn older than incs was hung up as incs passed it, and dial keeps none after: the same inc again closes nothing new
				s.incs[node] = inc
				s.hangUp(node, inc)
			}
		})
	}
	return inc < pr.incarnation
}

// declare has node asked for its advertisements: pinned, by Peers, or
// listed, by Membership. It returns the peer, nil for this node.
func (s *mesh) declare(node string, pinned, now bool) *peer {
	pr := s.reach(node, now)
	if pr != nil && pinned {
		pr.pinned = true
	} else if pr != nil {
		pr.listed = true
	}
	return pr
}

// reach has a courier to node run, starting one if none does, unless node
// waits to be asked again and now is false, and returns node's peer, nil
// for this node.
func (s *mesh) reach(node string, now bool) *peer {
	if node == s.here {
		return nil
	}
	pr := s.peers[node]
	if pr == nil {
		pr = s.add(node)
	}
	switch w := s.waits[node]; {
	case !pr.courier.IsZero():
	case !now && w != nil && w.timer != nil:
		pr.state = cmp.Or(pr.state, w.state)
	default:
		if w != nil && s.over(w) {
			w.failures = 0 // not asked for long
		}
		s.connect(node, pr)
	}
	return pr
}

// member is Membership's word on a node: up, and taken by Select or not,
// or gone.
func (s *mesh) member(b *moqv1.MemberEvent) {
	node, inc := b.GetNode(), b.GetIncarnation()
	pr := s.peers[node]
	known := s.known(node, pr)
	switch {
	case node == "":
		// News of no node: proc sends to none.
	case inc != 0 && inc < known:
		// News of an incarnation older than one the node is known to have.
	case b.GetSelected(): // up, and taken by Select
		if pr != nil && !pr.courier.IsZero() && known != 0 && inc > known {
			// Its advertisements are an older incarnation's, and its courier
			// began while only older ones were known.
			s.dropPeer(pr)
			s.replace(node, pr)
		}
		// A newer incarnation ends its wait, as it ends the core's backoff.
		if pr = s.declare(node, false, inc > known); pr != nil {
			s.saw(node, pr, inc)
		}
	case pr == nil:
	case !b.GetUp() && !pr.pinned:
		s.forget(node, pr)
	default:
		// Not taken by Select any more, or gone though Peers names it.
		s.unlist(node, pr)
	}
}

// known is the newest incarnation node is known to have, by its peer pr
// or by its wait, which outlives the peer.
func (s *mesh) known(node string, pr *peer) uint64 {
	if pr != nil {
		return pr.incarnation // at least its wait's: add starts it there
	}
	if w := s.waits[node]; w != nil {
		return w.inc
	}
	return 0
}

// listing is the start of a new membership watch's list: a node it does
// not list again is asked for no more.
func (s *mesh) listing() {
	for node, pr := range s.peers {
		s.unlist(node, pr)
	}
}

// unlist takes Membership's word for node back. A node that is then not
// asked, and has no courier to it running, is forgotten.
func (s *mesh) unlist(node string, pr *peer) {
	pr.listed = false
	if !pr.asked() && pr.courier.IsZero() {
		s.locked(func() { delete(s.peers, node) }) // its wait knows what it did
	}
}

func (s *mesh) add(node string) *peer {
	pr := &peer{}
	if w := s.waits[node]; w != nil {
		pr.incarnation = w.inc // what node's last peer knew
	}
	s.locked(func() { s.peers[node] = pr })
	return pr
}

// connect starts a courier to node's moq process, which says hello to it.
func (s *mesh) connect(node string, pr *peer) {
	s.outlasted(node, pr)
	s.waits[node].stop()
	// A spawn fails only as the node stops, which ends this process too.
	a, _, _ := s.p.SpawnMonitor(courier(node, s.p.PID()), proc.LinkParent(), proc.WithLabel(CourierLabel))
	s.couriers[a.PID()] = node
	pr.courier, pr.reached, pr.hailed, pr.found = a.PID(), proc.PID{}, proc.PID{}, time.Time{}
	if pr.process.IsZero() {
		pr.state = syncing
	}
}

// couried is the peer whose courier from is, if it still is.
func (s *mesh) couried(from proc.PID) (string, *peer) {
	node := s.couriers[from]
	if pr := s.peers[node]; pr != nil && pr.courier == from {
		return node, pr
	}
	return "", nil
}

// hello answers another node's courier, and sends that node this one's
// advertisements: at once over a courier that reaches its process, or once
// one does.
func (s *mesh) hello(m proc.Msg[proto.Message], from proc.PID) {
	s.reply(m, &moqv1.Hello{Process: s.p.PID().Proto()}, nil)
	node := m.From.Node
	if node == s.here {
		return
	}
	if from.Node != node || from.Incarnation > m.From.Incarnation {
		from = proc.PID{} // a process of another node's, or of none yet, is none of node's
	}
	pr := s.peers[node]
	if from.Incarnation != 0 && from.Incarnation < s.known(node, pr) {
		return // a late hello from an incarnation older than one it is known to have
	}
	if pr != nil && pr.ads != nil && from.Incarnation > pr.relay.Incarnation {
		s.dropPeer(pr) // an older incarnation's: no relay answers at their address
	}
	switch {
	case pr == nil || pr.courier.IsZero():
		pr = s.reach(node, true)
	case pr.reached.IsZero():
		// Its courier is saying hello: what it finds, or its failure, is
		// weighed against this hello then, as if the hello came after.
		pr.hailed = newest(pr.hailed, from)
	case pr.reached == from:
		s.sync(pr)
	case newer(from, pr.reached):
		// Its courier reaches an older process of node's: reach this one.
		s.replace(node, pr)
	}
	s.saw(node, pr, from.Incarnation)
}

// replace ends pr's courier, which reaches an older process than one that
// said hello, or began while only older incarnations than one Membership
// reported were known, and starts another.
func (s *mesh) replace(node string, pr *peer) {
	_ = s.p.Exit(pr.courier, "replaced")
	s.connect(node, pr)
}

// wait is node's wait, made if it has none: it keeps what the node's peers
// knew, from one to the next.
func (s *mesh) wait(node string) *wait {
	w := s.waits[node]
	if w == nil {
		w = &wait{until: time.Now()}
		s.waits[node] = w
	}
	return w
}

// prune drops the waits of forgotten nodes over for long, and the newest
// incarnation known of each, so that they do not pile up.
func (s *mesh) prune() {
	maps.DeleteFunc(s.waits, func(n string, w *wait) bool {
		if s.peers[n] != nil || !s.over(w) {
			return false
		}
		s.locked(func() { delete(s.incs, n) })
		return true
	})
}

// over says whether w has been over for so long, 32 times Retry, that the
// node, asked again only now, starts its count of losses over.
func (s *mesh) over(w *wait) bool {
	return time.Since(w.until) > s.cfg.Retry<<maxBackoff //nomutant:conditionals-boundary a nanosecond at the boundary decides nothing promised
}

// outlasted starts node's count of losses in a row over if pr's courier,
// which ends, lasted longer than the wait before it.
func (s *mesh) outlasted(node string, pr *peer) {
	if w := s.waits[node]; w != nil && w.failures > 0 && !pr.found.IsZero() {
		if time.Since(pr.found) >= s.cfg.Retry<<min(w.failures-1, maxBackoff) { //nomutant:conditionals-boundary a nanosecond at the boundary decides nothing promised
			w.failures = 0
		}
	}
	pr.found = time.Time{}
}

// newer says whether a is a later process of its node than b: of a later
// incarnation, or spawned after it.
func newer(a, b proc.PID) bool {
	return a.Incarnation > b.Incarnation || a.Incarnation == b.Incarnation && a.ID > b.ID
}

// newest is the later process of a and b, as newer says.
func newest(a, b proc.PID) proc.PID {
	if newer(b, a) {
		return b
	}
	return a
}

// wrote is node writing to this process, over from, with no courier to it
// running: one forgotten, or lost. It is asked again, at once unless it
// waits to be, and syncs again; a write over the courier a Sync of a
// process seen to end came over, or an older one, changes nothing.
func (s *mesh) wrote(node string, from proc.PID) {
	if w := s.waits[node]; w == nil || newer(from, w.goneVia) {
		s.reach(node, false)
	}
}

// gone says whether process, of node's, is one seen to end, or older.
func (s *mesh) gone(node string, process proc.PID) bool {
	w := s.waits[node]
	return w != nil && !w.gone.IsZero() && !newer(process, w.gone)
}

// found is pr's courier reaching its process: it is sent this one's
// advertisements, unless a newer process of node's said hello meanwhile,
// which is reached.
func (s *mesh) found(node string, pr *peer, process proc.PID) {
	s.saw(node, pr, process.Incarnation)
	if newer(pr.hailed, process) {
		s.replace(node, pr)
		return
	}
	pr.reached, pr.found, pr.hailed = process, time.Now(), proc.PID{}
	s.sync(pr)
}

// lost is a courier's end: node's process did not answer it, or the one it
// watched is gone, or it could not send.
func (s *mesh) lost(node string, pr *peer, process proc.PID, reason string) {
	pr.courier, pr.reached = proc.PID{}, proc.PID{}
	if !process.IsZero() && newer(pr.process, process) {
		// It watched an older process than the one whose advertisements these are.
		s.connect(node, pr)
		return
	}
	if hailed := pr.hailed; !hailed.IsZero() {
		// node's process said hello while the courier asked: as if it said it now.
		defer func() { s.saw(node, s.reach(node, true), hailed.Incarnation) }()
	}
	if !process.IsZero() && reason != proc.ReasonNoConnection {
		// process ended, and with it its couriers.
		w := s.wait(node)
		w.gone = newest(w.gone, process)
		if !newer(pr.viaOf, process) {
			w.goneVia = newest(w.goneVia, pr.via)
		}
	}
	s.dropPeer(pr)
	s.prune()
	s.outlasted(node, pr)
	w := s.wait(node)
	cut := reason == proc.ReasonNoConnection
	w.state, w.inc = absent, max(w.inc, pr.incarnation)
	if cut {
		w.state = unreachable
	}
	delay := s.cfg.Retry << min(w.failures, maxBackoff)
	s.seq++ //nomutant:increment-decrement a wait's seq need only differ from those before it
	w.seq, w.until = s.seq, time.Now().Add(delay)
	w.timer = s.after(delay, &moqv1.Retry{Node: node, Seq: w.seq})
	w.failures++
	if !pr.asked() && (!cut || w.failures > maxBackoff) {
		// It asked this one, and is gone, or the sixth ask in a row failed:
		// it is asked again when it writes, once its wait is over.
		s.release(node, pr)
		return
	}
	pr.state = w.state
}

// after sends this process msg once d has passed, as its node.
func (s *mesh) after(d time.Duration, msg *moqv1.Retry) *time.Timer {
	to := s.p.Addr()
	return time.AfterFunc(d, func() { _ = to.Send(context.Background(), s.n, msg) })
}

// locked runs f with s.mu held: for what other goroutines read.
func (s *mesh) locked(f func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	f()
}

// retry ends node's wait seq, if it still waits: it is asked again, unless
// it was forgotten while it waited. With no node, the membership watch
// starts again, if it waits to. Anything on the node may send as the node:
// a retry that names no wait this process has changes nothing.
func (s *mesh) retry(node string, seq uint64) {
	if node == "" {
		if s.rewatch != nil {
			s.rewatch.Stop()
			s.rewatch = nil
			s.watchMembers()
		}
		return
	}
	if w := s.waits[node]; w != nil && w.timer != nil && w.seq == seq {
		w.stop()
		if pr := s.peers[node]; pr != nil && pr.courier.IsZero() {
			s.connect(node, pr)
		}
	}
}

// forget drops node, which left the cluster; its wait stays, so that a
// node that comes back as the same incarnation waits it out.
func (s *mesh) forget(node string, pr *peer) {
	s.prune()
	asked := !pr.courier.IsZero()
	if asked {
		_ = s.p.Exit(pr.courier, proc.ReasonShutdown)
		s.outlasted(node, pr)
	}
	s.dropPeer(pr)
	if w := s.release(node, pr); asked {
		w.until = time.Now() // asked until now
	}
}

// release deletes node's peer pr, whose newest incarnation node's wait
// keeps.
func (s *mesh) release(node string, pr *peer) *wait {
	w := s.wait(node)
	w.inc = max(w.inc, pr.incarnation)
	s.locked(func() { delete(s.peers, node) })
	return w
}

// dropPeer forgets the advertisements pr kept.
func (s *mesh) dropPeer(pr *peer) {
	old := pr.ads
	s.locked(func() {
		pr.ads, pr.incoming, pr.process, pr.endpoint, pr.relay = nil, nil, proc.PID{}, "", proc.NodeID{}
	})
	if old != nil {
		s.apply(old, newAds())
	}
}

// apply changes the copy from what a peer advertised, old, to what it
// advertises, now, each under the RelayAddr it came with: a courier may
// reach a newer incarnation, whose Sync replaces the older's, before its
// hello drops them.
func (s *mesh) apply(old, now *ads) {
	ctx := context.Background()
	for k, was := range old.tracks {
		if info, ok := now.tracks[k]; !ok || info.RelayAddr != was.RelayAddr {
			_ = s.st.copy.UnpublishTrack(ctx, k, was.RelayAddr)
		}
	}
	for k, was := range old.spaces {
		if info, ok := now.spaces[k]; !ok || info.RelayAddr != was.RelayAddr {
			_ = s.st.copy.UnpublishNamespace(ctx, was.Prefix, was.RelayAddr)
		}
	}
	for k, info := range now.tracks {
		if was, ok := old.tracks[k]; !ok || !sameTrack(was, info) {
			_ = s.st.copy.PublishTrack(ctx, info)
		}
	}
	for k, info := range now.spaces {
		if was, ok := old.spaces[k]; !ok || was.RelayAddr != info.RelayAddr || !was.PublishedAt.Equal(info.PublishedAt) {
			_ = s.st.copy.PublishNamespace(ctx, info)
		}
	}
}

// sameTrack says whether a and b are one version of a track at one relay.
func sameTrack(a, b discovery.TrackInfo) bool {
	return a.RelayAddr == b.RelayAddr && string(a.Properties) == string(b.Properties) && a.PublishedAt.Equal(b.PublishedAt)
}

// relayAddr is the RelayAddr of the relay of node id: its name and
// incarnation, so that a node that comes back is a relay moq-go dials anew.
func relayAddr(id proc.NodeID) string { return id.String() }

// synced takes a Sync from another node's moq process, from its courier.
func (s *mesh) synced(from proc.PID, b *moqv1.Sync) {
	node := from.Node
	if s.gone(node, proc.PIDFromProto(b.GetProcess())) {
		// Of a process seen to end, sent before it did, as is what its courier sends next.
		w := s.waits[node]
		w.goneVia = newest(w.goneVia, from)
		return
	}
	pr := s.peers[node]
	if pr == nil || pr.courier.IsZero() {
		s.wrote(node, from)
		return
	}
	switch {
	case b.GetFirst() && (newer(pr.via, from) || newer(pr.incomingVia, from)):
		return // over a courier older than one a Sync came over: a process that since ended, or a courier replaced
	case b.GetFirst():
		pr.incoming, pr.incomingVia, pr.incomingEnd = newAds(), from, b.GetEndpoint()
	case pr.incoming == nil || from != pr.incomingVia:
		return // a part of a Sync whose start this one did not take: another follows the courier's hello
	}
	if pr.incomingEnd != "" {
		addr := relayAddr(proc.NodeID{Name: node, Incarnation: from.Incarnation})
		for _, t := range b.GetTracks() {
			if info, ok := trackInfo(t, addr); ok {
				pr.incoming.tracks[info.Key] = info
			}
		}
		for _, n := range b.GetNamespaces() {
			if info, ok := namespaceInfo(n, addr); ok {
				pr.incoming.spaces[namespaceKey(info.Prefix)] = info
			}
		}
	}
	if b.GetMore() {
		return
	}
	if s.saw(node, pr, from.Incarnation) {
		pr.incoming, pr.incomingVia, pr.incomingEnd = nil, proc.PID{}, ""
		return // a Sync of an incarnation older than one it is known to have
	}
	old, now := cmp.Or(pr.ads, newAds()), pr.incoming
	s.locked(func() {
		pr.ads, pr.incoming, pr.process, pr.endpoint = now, nil, proc.PIDFromProto(b.GetProcess()), pr.incomingEnd
		pr.relay = proc.NodeID{Name: node, Incarnation: from.Incarnation}
	})
	pr.state, pr.via, pr.viaOf, pr.incomingVia, pr.incomingEnd = synced, from, pr.process, proc.PID{}, ""
	s.apply(old, now)
}

// updated takes an Update from another node's moq process, after its Sync.
func (s *mesh) updated(from proc.PID, b *moqv1.Update) {
	node := from.Node
	pr := s.peers[node]
	if pr == nil || pr.courier.IsZero() {
		s.wrote(node, from)
		return
	}
	if pr.ads == nil || from != pr.via || pr.endpoint == "" {
		return // before its Sync, over a courier a later Sync superseded, or of a relay not dialed
	}
	addr := relayAddr(pr.relay)
	now := &ads{tracks: maps.Clone(pr.ads.tracks), spaces: maps.Clone(pr.ads.spaces)}
	for _, t := range b.GetPublishedTracks() {
		if info, ok := trackInfo(t, addr); ok {
			now.tracks[info.Key] = info
		}
	}
	for _, t := range b.GetUnpublishedTracks() {
		if info, ok := trackInfo(t, addr); ok {
			delete(now.tracks, info.Key)
		}
	}
	for _, n := range b.GetPublishedNamespaces() {
		if info, ok := namespaceInfo(n, addr); ok {
			now.spaces[namespaceKey(info.Prefix)] = info
		}
	}
	for _, n := range b.GetUnpublishedNamespaces() {
		if info, ok := namespaceInfo(n, addr); ok {
			delete(now.spaces, namespaceKey(info.Prefix))
		}
	}
	old := pr.ads
	s.locked(func() { pr.ads = now })
	s.apply(old, now)
}

func (s *mesh) down(d proc.Down) {
	if node, ok := s.couriers[d.PID]; ok {
		delete(s.couriers, d.PID)
		if pr := s.peers[node]; pr != nil && pr.courier == d.PID {
			// It ended without a word: asked to, or it panicked.
			s.lost(node, pr, proc.PID{}, proc.ReasonNoConnection)
		}
		return
	}
	if d.PID == s.bridge {
		s.bridge = proc.PID{}
		s.p.Log().Warn("moq: the Membership watch ended; watching again later", "reason", d.Reason)
		s.rewatch = s.after(s.cfg.Retry, &moqv1.Retry{})
	}
}

// watchMembers starts the membership watch, which reports each node
// Membership reports up, and whether Select takes it, and each it reports
// gone. Once watching, it starts a new list, so a node an earlier watch
// listed and this one does not is asked for no more.
func (s *mesh) watchMembers() {
	membership, sel := s.cfg.Membership, s.cfg.Select
	// A spawn fails only as the node stops, which ends this process too.
	a, _, _ := s.p.SpawnMonitor(func(p *proc.Process[proto.Message]) error {
		events, err := membership.Watch(p.Context())
		if err != nil {
			return err
		}
		_ = p.SendTo(p.Parent(), &moqv1.Listing{})
		for ev := range events {
			selected := ev.Up && (sel == nil || sel(ev.Member))
			_ = p.SendTo(p.Parent(), &moqv1.MemberEvent{Node: ev.Member.Name, Up: ev.Up, Selected: selected, Incarnation: ev.Member.Incarnation})
		}
		return p.Context().Err()
	}, proc.LinkParent(), proc.WithLabel(MembershipLabel))
	s.bridge = a.PID()
}

// courier is the process through which a node's moq process reaches that
// of node: a send or a monitor that waits for a dial holds up the courier,
// not the moq process. It says hello, watches the process that answers,
// sends on what its own process gives it, and ends with a Lost when the
// other is gone or a send to it fails, since what it could not send is
// missing there.
func courier(node string, process proc.PID) func(*proc.Process[proto.Message]) error {
	return func(p *proc.Process[proto.Message]) error {
		ctx, cancel := context.WithTimeout(p.Context(), helloTimeout)
		r, err := proc.Named[proto.Message](node, Name).Call[*moqv1.Hello](ctx, p, &moqv1.Hello{Process: process.Proto()})
		cancel()
		if err != nil {
			reason := err.Error() // no moq process, or one that refused: absent
			if errors.Is(err, proc.ErrNoConnection) || errors.Is(err, context.DeadlineExceeded) {
				reason = proc.ReasonNoConnection
			}
			return p.SendTo(process, &moqv1.Lost{Reason: reason})
		}
		to := proc.PIDFromProto(r.GetProcess())
		p.Monitor(to)
		_ = p.SendTo(process, &moqv1.Found{Process: r.GetProcess()})
		for {
			m, err := p.Receive()
			switch {
			case err != nil:
				return err
			case m.Down != nil: // its one monitor's
				return p.SendTo(process, &moqv1.Lost{Process: m.Down.PID.Proto(), Reason: m.Down.Reason})
			case m.From != process:
			case p.SendTo(to, m.Body) != nil:
				return p.SendTo(process, &moqv1.Lost{Process: r.GetProcess(), Reason: proc.ReasonNoConnection})
			}
		}
	}
}

// dial is the relay's Dialer: it dials the relay at addr at the endpoint
// its node's last Sync gave, if that Sync came from the incarnation addr
// names.
func (s *mesh) dial(ctx context.Context, addr string) (session.Conn, error) {
	node, _, _ := strings.CutLast(addr, "#")
	s.mu.RLock()
	var endpoint string
	var id proc.NodeID
	if pr := s.peers[node]; pr != nil && relayAddr(pr.relay) == addr {
		endpoint, id = pr.endpoint, pr.relay
	}
	s.mu.RUnlock()
	switch {
	case endpoint == "":
		return nil, fmt.Errorf("moq: no endpoint known for relay %q", addr)
	case s.cfg.Dial == nil:
		return nil, fmt.Errorf("moq: dial relay %q: Config.Dial is not set", addr)
	}
	conn, err := s.cfg.Dial(ctx, id, endpoint)
	if err != nil {
		return nil, err
	}
	var seq uint64
	s.locked(func() {
		if s.incs[node] <= id.Incarnation {
			s.next++ //nomutant:increment-decrement a conn's sequence need only differ from those before it, and from 0
			seq = s.next
			s.conns[seq] = dialed{node, id.Incarnation, conn}
		}
	})
	if seq == 0 {
		_ = conn.CloseWithError(0, "moq: a newer incarnation runs")
		return nil, fmt.Errorf("moq: dial relay %q: its node came back since", addr)
	}
	context.AfterFunc(conn.Context(), func() { s.locked(func() { delete(s.conns, seq) }) })
	return conn, nil
}

// hangUp closes the connections dial made to the relays of node's
// incarnations older than inc, as inc is seen: a host that crashed leaves
// them open and silent until QUIC's idle timeout, and moq-go would keep
// their subscriptions, and add new subscribers to them, until then. Those
// to inc stay: a node forgotten comes back as the incarnation it was. s.mu
// is held.
func (s *mesh) hangUp(node string, inc uint64) {
	for _, d := range s.conns {
		if d.node == node && d.inc < inc {
			go func() { _ = d.conn.CloseWithError(0, "moq: a newer incarnation runs") }()
		}
	}
}

func (s *mesh) inspect() map[string]string {
	tracks, spaces := s.st.counts()
	info := map[string]string{
		"endpoint":      s.cfg.Endpoint,
		"sessions":      strconv.FormatInt(s.counts.sessions.Load(), 10),
		"subscriptions": strconv.FormatInt(s.counts.subscriptions.Load(), 10),
		"tracks":        strconv.Itoa(tracks),
		"namespaces":    strconv.Itoa(spaces),
		"peers":         strconv.Itoa(len(s.peers)),
	}
	count := map[state]int{}
	for node, pr := range s.peers {
		count[pr.state]++
		info["peer "+node] = pr.state.String()
	}
	for st, c := range count {
		info["peers "+st.String()] = strconv.Itoa(c)
	}
	return info
}
