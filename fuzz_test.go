package moq_test

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/moqt/track"
	"github.com/floatdrop/moq-go/pkg/moqt/wire"
	"github.com/floatdrop/moq-go/pkg/relay"
	"github.com/floatdrop/moq-go/pkg/relay/discovery"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/proctest"

	"braid.services/moq"
	moqv1 "braid.services/moq/proto/braid/moq/v1"
)

// FuzzRelays runs three nodes, each with a relay that asks the others its
// Membership reports, and, as the input's first byte says, the others by
// Peers, through the operations the rest spells, two bytes each: sessions
// that connect, publish namespaces and tracks, end them, subscribe to
// tracks, and close; processes that publish a track with Relay.Publish, and
// exit; watches of a node's store, of tracks or of namespaces,
// and their cancels; partitions, crashes, stops and restarts at new
// endpoints; relays that exit and start again; Membership reporting a node
// up, taken by Select or not, gone, or as an older incarnation, and its
// watch ending; waits; and moq processes slow to take what reaches them,
// and to send. Then it heals the cluster, has each Membership report every
// node as it is, lets it go quiet, and checks each node's copy and a new
// watch's start, what a process's Relay.Watch hears first, each watch's
// view, each relay's peers, and that what a track's publisher writes
// reaches a subscriber at each other node, a session and a process
// subscribed with Relay.Subscribe; a watch's events too, as they come, and
// that no SUBSCRIBE is refused for fuzzMaxSubscriptions.
// Guards I01, I02, I03, I05, I07, I08, I12, I14.
func FuzzRelays(f *testing.F) {
	for _, seed := range [][]byte{
		{},                                // nothing
		{0, 4, 4, 4, 1, 0, 0, 1, 0, 2, 0}, // watches at b, then a namespace and a track at a
		{0, 0, 0, 1, 32, 2, 16},           // a track under a nested namespace, delivered to b and c
		{0, 0, 0, 0, 1, 1, 0, 1, 1, 2, 0}, // r0 at a and b: no delivery is checked
		{0, 0, 0, 6, 3, 1, 0, 2, 0, 11, 200, 7, 3},                                         // a partition, then a publication on its far side
		{0, 4, 1, 0, 0, 1, 0, 2, 0, 8, 0, 9, 0, 0, 0, 1, 0},                                // a crash and a restart at a new endpoint, watched from b
		{0, 0, 1, 1, 0, 8, 4, 9, 1},                                                        // a stop and a restart
		{0, 0, 2, 1, 16, 2, 32, 4, 2, 10, 2, 0, 2, 1, 16},                                  // a relay that exits and starts again, watched
		{0, 12, 3, 0, 0, 1, 0, 13, 21, 11, 200, 13, 3, 2, 0},                               // a slow node; Membership reports b gone, then up
		{1, 13, 36, 0, 1, 1, 0, 13, 22, 11, 200},                                           // a pins the others; its watch ends, and b's Membership does not take c
		{0, 4, 1, 5, 0, 0, 0, 1, 0, 3, 0},                                                  // a watch cancelled; a session closed
		{0, 0, 0, 1, 0, 2, 0, 8, 0, 9, 0, 10, 1, 0, 0, 1, 0, 2, 0},                         // a's crash and restart, b's relay restarted: delivery again
		{0, 0, 0, 0, 1, 1, 0, 2, 0, 11, 200, 14, 1, 11, 200, 8, 0, 9, 0, 0, 0, 1, 1, 2, 1}, // b subscribes to a's track, then a crashes and comes back with it
		{0, 15, 0, 11, 200},                                                                // a process at a publishes t0
		{0, 15, 0, 15, 0, 11, 200},                                                         // a process at a publishes t0, then exits
		{0, 15, 0, 10, 0, 15, 0},                                                           // a's relay restarts under a process's publication; another publishes
		{0, 15, 3, 15, 1, 8, 0, 9, 0},                                                      // processes at a and b publish t1 and t0; a crashes and comes back
	} {
		f.Add(seed)
	}
	f.Fuzz(func(t *testing.T, ops []byte) {
		synctest.Test(t, func(t *testing.T) { newRelaysWorld(t, ops).run(ops) })
	})
}

// fuzzName is a track's namespace and name.
type fuzzName struct {
	fields []string
	name   string
}

var (
	fuzzNodes  = []string{"a", "b", "c"}
	fuzzSpaces = [][]string{{"r0"}, {"r1"}, {"r0", "x"}}
	fuzzTracks = []fuzzName{{[]string{"r0"}, "t0"}, {[]string{"r0", "x"}, "t1"}, {[]string{"r1"}, "t2"}}
)

// The operations, an input's even bytes modulo opCount.
const (
	opConnect = iota
	opAnnounce
	opPublish
	opClose
	opWatch
	opCancel
	opPartition
	opHeal
	opKill
	opRestart
	opRestartRelay
	opSleep
	opSlow
	opMember
	opSubscribe
	opProcess
	opCount
)

// relaysWorld is the cluster FuzzRelays drives, and what it saw.
type relaysWorld struct {
	t         *testing.T
	c         *proctest.Cluster
	nw        *network
	ends      int // endpoints listened at, each a new name
	up        map[string]bool
	incs      map[string]uint64        // each node's latest incarnation
	relays    map[string]*moq.Relay    // each node's running relay
	endpoints map[string]string        // where each running relay listens
	pinned    map[string]bool          // the nodes whose relays ask the others by Peers
	lists     map[string][]proc.Member // what each node's Membership reports up
	mems      map[string]*members      // each running relay's Membership
	sessions  []*fuzzSession
	watches   []*fuzzWatch
	announced map[int]map[string]bool // the nodes whose sessions announced each of fuzzSpaces
	asked     map[int]map[string]bool // the nodes whose sessions subscribed to each of fuzzTracks

	mu     sync.Mutex
	seed   uint64
	rngs   map[string]*rand.Rand
	slow   map[string]time.Duration // the longest a moq process of a node takes over an item
	broken []string
}

// fuzzSession is a session of a node's program with its relay, and what it
// publishes; or a process that publishes a track with Relay.Publish, which
// holds the track's namespace.
type fuzzSession struct {
	id     int
	node   string
	sess   *session.Session                      // nil for a process
	owner  proc.PID                              // the process, if one publishes
	alive  bool                                  // its relay runs, and it did not close or exit
	spaces map[int]*session.NamespacePublication // by index in fuzzSpaces; nil for a process's
	tracks map[int]*fuzzTrack                    // by index in fuzzTracks
}

type fuzzTrack struct {
	pub    *session.Publication
	groups uint64 // groups written
}

// fuzzWatch is a watch of a relay's store, watched again each time it ends
// while the store is open, as moq-go's relay does.
type fuzzWatch struct {
	id     int
	node   string
	run    proc.PID // the moq process of the relay whose store it watches
	tracks bool     // of tracks, else of namespaces
	cancel context.CancelFunc

	// Under relaysWorld.mu.
	held      map[string]string // the advertisements it holds, by key
	done      bool              // OpSnapshotDone came on its latest watch
	cancelled bool
	ended     bool // it stopped watching
}

func newRelaysWorld(t *testing.T, ops []byte) *relaysWorld {
	h := fnv.New64a()
	h.Write(ops)
	w := &relaysWorld{
		t:         t,
		nw:        newNetwork(),
		up:        map[string]bool{},
		incs:      map[string]uint64{},
		relays:    map[string]*moq.Relay{},
		endpoints: map[string]string{},
		pinned:    map[string]bool{},
		lists:     map[string][]proc.Member{},
		mems:      map[string]*members{},
		announced: map[int]map[string]bool{},
		asked:     map[int]map[string]bool{},
		seed:      h.Sum64(),
		rngs:      map[string]*rand.Rand{},
		slow:      map[string]time.Duration{},
	}
	w.c = proctest.NewWith(t, []proctest.Option{proctest.WithConfig(func(name string, cfg *proc.Config) {
		cfg.Hooks = []proc.Hooks{relaysHooks{w: w, node: name}.hooks()}
	})}, fuzzNodes...)
	for _, n := range fuzzNodes {
		w.incs[n] = w.c.Node(n).PID().Incarnation
	}
	for i, n := range fuzzNodes {
		w.up[n] = true
		w.pinned[n] = len(ops) > 0 && ops[0]>>i&1 == 1
		for _, o := range fuzzNodes {
			w.lists[n] = append(w.lists[n], w.listed(o, 0))
		}
	}
	for _, n := range fuzzNodes {
		w.startRelay(n)
	}
	return w
}

// listed is node as Membership lists it, taken by Select, older
// incarnations before its own.
func (w *relaysWorld) listed(node string, older uint64) proc.Member {
	mb := selected(node)
	mb.Incarnation = w.incs[node] - older
	return mb
}

// startRelay starts node's relay at a new endpoint, with a Membership that
// reports what node's lists, and the other nodes as Peers if node pins
// them.
func (w *relaysWorld) startRelay(node string) {
	w.ends++
	endpoint := fmt.Sprintf("%s.%d", node, w.ends)
	cfg := moq.Config{
		Listener: w.nw.listen(endpoint), Endpoint: endpoint, Dial: w.nw.dial,
		Membership: &members{up: slices.Clone(w.lists[node])}, Select: takesSelected,
		Relay: relay.Config{Logger: quiet, MaxSubscriptionsPerSession: fuzzMaxSubscriptions},
	}
	if w.pinned[node] {
		cfg.Peers = slices.DeleteFunc(slices.Clone(fuzzNodes), func(n string) bool { return n == node })
	}
	r, err := moq.Start(w.c.Node(node), cfg)
	if err != nil {
		w.t.Fatalf("start %s's relay: %v", node, err)
	}
	w.relays[node], w.endpoints[node], w.mems[node] = r, endpoint, cfg.Membership.(*members)
}

// report has node's Membership report mb up, or gone: to its relay's watch,
// and to those of the relays it starts later.
func (w *relaysWorld) report(node string, mb proc.Member, up bool) {
	w.lists[node] = slices.DeleteFunc(w.lists[node], func(x proc.Member) bool { return x.Name == mb.Name })
	if up {
		w.lists[node] = append(w.lists[node], mb)
	}
	if m := w.mems[node]; m != nil {
		m.emit(mb, up)
	}
}

// run carries out ops, makes the cluster whole and quiet, and checks it.
func (w *relaysWorld) run(ops []byte) {
	if len(ops) > 0 {
		ops = ops[1:]
	}
	ops = ops[:min(len(ops), 128)]
	for ; len(ops) >= 2; ops = ops[2:] {
		w.do(ops[0], ops[1])
	}
	for i, n := range fuzzNodes {
		for _, o := range fuzzNodes[i+1:] {
			w.c.Heal(n, o)
		}
	}
	for _, n := range fuzzNodes {
		if !w.up[n] {
			continue
		}
		for _, o := range fuzzNodes {
			w.report(n, w.listed(o, 0), w.up[o])
		}
	}
	w.mu.Lock()
	clear(w.slow)
	w.mu.Unlock()
	// Past the longest wait before a node is asked again, or its
	// membership watch started again, twice.
	time.Sleep(2 * time.Minute)
	synctest.Wait()
	w.check()
}

// do carries out the operation op with arg.
func (w *relaysWorld) do(op, arg byte) {
	n := fuzzNodes[arg%3]
	switch op % opCount {
	case opConnect:
		w.connect(n)
	case opAnnounce:
		if s := w.session(arg & 15); s != nil {
			w.announce(s, int(arg>>4)%len(fuzzSpaces))
		}
	case opPublish:
		if s := w.session(arg & 15); s != nil {
			w.publish(s, int(arg>>4)%len(fuzzTracks))
		}
	case opSubscribe:
		if s := w.session(arg & 15); s != nil {
			w.subscribe(s, int(arg>>4)%len(fuzzTracks))
		}
	case opProcess:
		w.process(n, int(arg/3)%len(fuzzTracks))
	case opClose:
		if s := w.session(arg); s != nil {
			_ = s.sess.Close(0, "done")
			s.alive = false
		}
	case opWatch:
		w.watch(n, arg/3%2 == 1)
	case opCancel:
		if v := w.watch1(arg); v != nil {
			w.mu.Lock()
			v.cancelled = true
			w.mu.Unlock()
			v.cancel()
		}
	case opPartition, opHeal:
		if o := fuzzNodes[arg/3%3]; n != o {
			if op%opCount == opPartition {
				w.c.Partition(n, o)
			} else {
				w.c.Heal(n, o)
			}
		}
	case opKill:
		w.kill(n, arg/3%2 == 1)
	case opRestart:
		if !w.up[n] {
			w.incs[n] = w.c.Restart(n).PID().Incarnation
			w.up[n] = true
			for _, v := range fuzzNodes {
				if w.up[v] {
					w.report(v, w.listed(n, 0), true)
				}
			}
			w.startRelay(n)
		}
	case opRestartRelay:
		if w.up[n] {
			r := w.relays[n]
			delete(w.mems, n)
			if err := w.c.Node(n).Exit(w.t.Context(), r.PID(), "again"); err != nil {
				w.t.Fatal(err)
			}
			w.waitExit(n, r.PID())
			w.ended(n)
			w.startRelay(n)
		}
	case opSleep:
		d := time.Duration(arg%64+1) * time.Millisecond
		if arg >= 192 {
			d = time.Duration(arg%16+1) * time.Second
		}
		time.Sleep(d)
	case opSlow:
		w.mu.Lock()
		w.slow[n] = time.Duration(arg/3%5) * 4 * time.Millisecond
		w.mu.Unlock()
	case opMember:
		if o := fuzzNodes[arg/3%3]; w.up[n] {
			switch arg / 9 % 5 {
			case 0:
				w.report(n, w.listed(o, 0), true)
			case 1:
				w.report(n, proc.Member{Name: o, Incarnation: w.listed(o, 0).Incarnation}, true)
			case 2:
				w.report(n, w.listed(o, 0), false)
			case 3:
				if older := w.listed(o, 1); older.Incarnation > 0 {
					w.report(n, older, true)
				}
			case 4:
				w.mems[n].end(nil)
			}
		}
	}
}

// session is the live session arg picks, or nil when there is none.
func (w *relaysWorld) session(arg byte) *fuzzSession {
	live := slices.DeleteFunc(slices.Clone(w.sessions), func(s *fuzzSession) bool { return !s.alive || s.sess == nil })
	if len(live) == 0 {
		return nil
	}
	return live[int(arg)%len(live)]
}

// watch1 is the watch arg picks that was not cancelled, or nil when there
// is none.
func (w *relaysWorld) watch1(arg byte) *fuzzWatch {
	w.mu.Lock()
	defer w.mu.Unlock()
	open := slices.DeleteFunc(slices.Clone(w.watches), func(v *fuzzWatch) bool { return v.cancelled })
	if len(open) == 0 {
		return nil
	}
	return open[int(arg)%len(open)]
}

// waitExit waits until pid, of node, has exited: ErrNoProc says it has.
func (w *relaysWorld) waitExit(node string, pid proc.PID) {
	if _, err := w.c.Node(node).Wait(w.t.Context(), pid); err != nil && !errors.Is(err, proc.ErrNoProc) {
		w.t.Fatalf("wait for %v: %v", pid, err)
	}
}

// connect starts a session with node's relay.
func (w *relaysWorld) connect(node string) {
	if !w.up[node] {
		return
	}
	sess, err := w.relays[node].Connect(w.t.Context())
	if err != nil {
		w.broke("Refused: a session with %s's relay: %v", node, err)
		return
	}
	w.t.Cleanup(func() { _ = sess.Close(0, "done") })
	w.sessions = append(w.sessions, &fuzzSession{
		id: len(w.sessions), node: node, sess: sess, alive: true,
		spaces: map[int]*session.NamespacePublication{}, tracks: map[int]*fuzzTrack{},
	})
}

// announce has s publish the namespace i of fuzzSpaces, or end it if it
// does.
func (w *relaysWorld) announce(s *fuzzSession, i int) {
	if p := s.spaces[i]; p != nil {
		delete(s.spaces, i)
		if err := p.Close(); err != nil {
			w.broke("Refused: session %d's PUBLISH_NAMESPACE_DONE of %v: %v", s.id, fuzzSpaces[i], err)
		}
		return
	}
	p, err := s.sess.PublishNamespace(w.t.Context(), &message.PublishNamespace{Namespace: ns(fuzzSpaces[i]...)})
	if err != nil {
		w.broke("Refused: session %d's PUBLISH_NAMESPACE of %v: %v", s.id, fuzzSpaces[i], err)
		return
	}
	s.spaces[i] = p
	mark(w.announced, i, s.node)
}

// mark adds node to the set of index i in sets.
func mark(sets map[int]map[string]bool, i int, node string) {
	if sets[i] == nil {
		sets[i] = map[string]bool{}
	}
	sets[i][node] = true
}

// publish has s publish the track i of fuzzTracks, or end it if it does.
func (w *relaysWorld) publish(s *fuzzSession, i int) {
	tr := fuzzTracks[i]
	if p := s.tracks[i]; p != nil {
		delete(s.tracks, i)
		if err := p.pub.Close(); err != nil {
			w.broke("Refused: session %d's PUBLISH_DONE of %s: %v", s.id, tr.name, err)
		}
		return
	}
	pub, err := s.sess.Publish(w.t.Context(), &message.Publish{Namespace: ns(tr.fields...), Name: []byte(tr.name)})
	if err != nil {
		w.broke("Refused: session %d's PUBLISH of %s: %v", s.id, tr.name, err)
		return
	}
	s.tracks[i] = &fuzzTrack{pub: pub}
}

// process has a process at node publish the track i of fuzzTracks with
// Relay.Publish, or, if one does, exits it.
func (w *relaysWorld) process(node string, i int) {
	if !w.up[node] {
		return
	}
	for _, s := range w.sessions {
		if s.alive && s.owner != (proc.PID{}) && s.node == node && s.tracks[i] != nil {
			s.alive = false
			if err := w.c.Node(node).Exit(w.t.Context(), s.owner, "done"); err != nil {
				w.t.Fatal(err)
			}
			w.waitExit(node, s.owner)
			return
		}
	}
	tr, r := fuzzTracks[i], w.relays[node]
	pubs := make(chan *moq.Publication, 1)
	a, err := w.c.Node(node).Spawn(func(p *proc.Process[proto.Message]) error {
		pub, err := r.Publish(w.t.Context(), p, moq.Track{Namespace: ns(tr.fields...), Name: tr.name})
		if err != nil {
			pubs <- nil
			return err
		}
		pubs <- pub
		_, err = p.Receive()
		return err
	})
	if err != nil {
		w.t.Fatal(err)
	}
	pub := <-pubs
	if pub == nil {
		w.broke("Refused: a process's Publish of %s at %s", tr.name, node)
		return
	}
	space := slices.IndexFunc(fuzzSpaces, func(f []string) bool { return slices.Equal(f, tr.fields) })
	mark(w.announced, space, node)
	w.sessions = append(w.sessions, &fuzzSession{
		id: len(w.sessions), node: node, owner: a.PID(), alive: true,
		spaces: map[int]*session.NamespacePublication{space: nil}, tracks: map[int]*fuzzTrack{i: {pub: pub.Publication}},
	})
}

// fuzzMaxSubscriptions bounds the subscriptions a session holds at a fuzz
// relay, far above what the operations of an input open: relays that asked
// each other without end (I12) are refused at it, and fail, rather than
// run away.
const fuzzMaxSubscriptions = 256

// subscribe has s subscribe to the track i of fuzzTracks, wherever it is
// published, for a minute at most, its objects unread: its relay may dial
// another node's, whose session it keeps for what subscribes later. A
// SUBSCRIBE refused for fuzzMaxSubscriptions breaks a promise.
func (w *relaysWorld) subscribe(s *fuzzSession, i int) {
	tr := fuzzTracks[i]
	mark(w.asked, i, s.node)
	go func() {
		ctx, cancel := context.WithTimeout(w.t.Context(), time.Minute)
		defer cancel()
		sub, err := s.sess.Subscribe(ctx, &message.Subscribe{Namespace: ns(tr.fields...), Name: []byte(tr.name)})
		if rej, ok := errors.AsType[*session.RequestRejectedError](err); ok && rej.Code == moqt.RequestExcessiveLoad {
			w.broke("Refused: session %d's SUBSCRIBE of %s: %v", s.id, tr.name, err)
		}
		if err == nil {
			<-ctx.Done()
			_ = sub.Close()
		}
	}()
}

// kill crashes node, its connections silenced, or stops it.
func (w *relaysWorld) kill(node string, stop bool) {
	if !w.up[node] {
		return
	}
	w.ended(node)
	if stop {
		w.c.Stop(node)
	} else {
		w.nw.cut(w.t, w.endpoints[node])
		w.c.Kill(node)
	}
	w.up[node] = false
	delete(w.relays, node)
	delete(w.mems, node)
	delete(w.endpoints, node)
}

// ended records that node's relay ended: its sessions are gone.
func (w *relaysWorld) ended(node string) {
	for _, s := range w.sessions {
		if s.node == node {
			s.alive = false
		}
	}
}

// watch starts a watch of node's store, of tracks or of namespaces.
func (w *relaysWorld) watch(node string, tracks bool) {
	if !w.up[node] {
		return
	}
	r := w.relays[node]
	ctx, cancel := context.WithCancel(w.t.Context())
	v := &fuzzWatch{id: len(w.watches), node: node, run: r.PID(), tracks: tracks, cancel: cancel, held: map[string]string{}}
	w.mu.Lock()
	w.watches = append(w.watches, v)
	w.mu.Unlock()
	st := moq.Store(r)
	if tracks {
		go follow(w, v, ctx, st.WatchTracks, trackEvent)
	} else {
		go follow(w, v, ctx, st.WatchNamespaces, namespaceEvent)
	}
}

// follow takes the events of v's watch into its view, and watches again
// each time the watch ends, until ctx does or the store is closed.
func follow[E any](w *relaysWorld, v *fuzzWatch, ctx context.Context, watch func(context.Context) (<-chan E, error), event func(E) (discovery.Op, string, string)) {
	defer func() {
		w.mu.Lock()
		v.ended = true
		w.mu.Unlock()
	}()
	for ctx.Err() == nil {
		events, err := watch(ctx)
		if err != nil {
			if !errors.Is(err, discovery.ErrClosed) && ctx.Err() == nil {
				w.broke("Refused: watch %d: %v", v.id, err)
			}
			return
		}
		w.mu.Lock()
		clear(v.held)
		v.done = false
		w.mu.Unlock()
		for ev := range events {
			op, key, val := event(ev)
			w.mu.Lock()
			w.apply(v, op, key, val)
			w.mu.Unlock()
		}
	}
}

// apply takes an event into v's view, and records what breaks the
// contract: a second OpSnapshotDone, an OpPublish of what v holds already,
// the same, and an OpUnpublish of what it does not hold. Called with w.mu
// held.
func (w *relaysWorld) apply(v *fuzzWatch, op discovery.Op, key, val string) {
	switch op {
	case discovery.OpSnapshotDone:
		if v.done {
			w.brokeLocked("Watched: watch %d received a second OpSnapshotDone", v.id)
		}
		v.done = true
	case discovery.OpPublish:
		if was, ok := v.held[key]; ok && was == val {
			w.brokeLocked("Watched: watch %d received an OpPublish of %s, which it held already", v.id, key)
		}
		v.held[key] = val
	case discovery.OpUnpublish:
		if _, ok := v.held[key]; !ok {
			w.brokeLocked("Watched: watch %d received an OpUnpublish of %s, which it did not hold", v.id, key)
		}
		delete(v.held, key)
	}
}

// trackEvent is ev's op, the track's key as "a#1 /r0 t0", and its value.
func trackEvent(ev discovery.TrackEvent) (discovery.Op, string, string) {
	i := ev.Info
	return ev.Op, fmt.Sprintf("%s %v %s", i.RelayAddr, i.FullName.Namespace, i.FullName.Name),
		hex.EncodeToString(i.Properties) + " " + i.PublishedAt.String()
}

// namespaceEvent is ev's op, the namespace's key as "a#1 /r0", and its
// value.
func namespaceEvent(ev discovery.NamespaceEvent) (discovery.Op, string, string) {
	i := ev.Info
	return ev.Op, fmt.Sprintf("%s %v", i.RelayAddr, i.Prefix), i.PublishedAt.String()
}

// relaysHooks hold each item a moq process takes, and each it sends, as
// long as its node's slowness says.
type relaysHooks struct {
	w    *relaysWorld
	node string
}

var moqLabels = []string{moq.Label, moq.CourierLabel, moq.MembershipLabel, moq.ReplyLabel}

func (h relaysHooks) hooks() proc.Hooks {
	return proc.Hooks{
		OnReceive: func(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
			if slices.Contains(moqLabels, r.Label) {
				h.hold("take " + r.PID.String())
			}
			return md, nil
		},
		OnSend: func(s proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
			if slices.Contains(moqLabels, s.FromLabel) {
				h.hold("send " + s.From.String())
			}
			return md, nil
		},
	}
}

// hold sleeps for a random time below the node's slowness, from the
// stream key names.
func (h relaysHooks) hold(key string) {
	h.w.mu.Lock()
	d := h.w.slow[h.node]
	if d > 0 {
		d = h.w.draw(key, d)
	}
	h.w.mu.Unlock()
	time.Sleep(d)
}

// draw is a random duration below n from the stream key names, seeded from
// the input. Called with w.mu held.
func (w *relaysWorld) draw(key string, n time.Duration) time.Duration {
	r, ok := w.rngs[key]
	if !ok {
		h := fnv.New64a()
		h.Write([]byte(key))
		r = rand.New(rand.NewPCG(w.seed, h.Sum64()))
		w.rngs[key] = r
	}
	return time.Duration(r.Int64N(int64(n)))
}

// broke records a promise broken, named first.
func (w *relaysWorld) broke(format string, args ...any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.brokeLocked(format, args...)
}

// brokeLocked is broke, called with w.mu held.
func (w *relaysWorld) brokeLocked(format string, args ...any) {
	w.broken = append(w.broken, fmt.Sprintf(format, args...))
}

// copyOf is what st holds, by key and value as the watch events give
// them: the tracks of fuzzTracks, and every namespace.
func copyOf(st discovery.DiscoveryStore) (tracks, spaces map[string]string) {
	ctx := context.Background()
	tracks, spaces = map[string]string{}, map[string]string{}
	for _, tr := range fuzzTracks {
		found, _ := st.FindTrack(ctx, track.NewKey(ns(tr.fields...), []byte(tr.name)))
		for _, info := range found {
			_, k, v := trackEvent(discovery.TrackEvent{Info: info})
			tracks[k] = v
		}
	}
	found, _ := st.FindNamespacesUnder(ctx, nil)
	for _, info := range found {
		_, k, v := namespaceEvent(discovery.NamespaceEvent{Info: info})
		spaces[k] = v
	}
	return tracks, spaces
}

// snapshot is what a new watch of st starts from, up to its OpSnapshotDone.
func snapshot[E any](st func(context.Context) (<-chan E, error), event func(E) (discovery.Op, string, string)) map[string]string {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	out := map[string]string{}
	events, err := st(ctx)
	if err != nil {
		return nil
	}
	for ev := range events {
		op, k, v := event(ev)
		if op == discovery.OpSnapshotDone {
			return out
		}
		out[k] = v
	}
	return nil
}

// check compares what each running relay's store holds, each watch saw and
// each relay's peers with what the sessions did, then has a subscriber at
// each other node take each track whose relay alone advertises its
// namespace.
func (w *relaysWorld) check() {
	wantTracks, wantSpaces := w.advertised()
	copies := map[string][2]map[string]string{}
	var first string // a running node, whose copy each other's is
	for _, node := range fuzzNodes {
		if !w.up[node] {
			continue
		}
		st := moq.Store(w.relays[node])
		tracks, spaces := copyOf(st)
		copies[node] = [2]map[string]string{tracks, spaces}
		if first == "" {
			first = node
		} else if got, was := slices.Sorted(maps.Keys(tracks)), slices.Sorted(maps.Keys(copies[first][0])); !slices.Equal(got, was) {
			w.broke("Copy: %s's tracks are %q, %s's are %q", node, got, first, was)
		}
		got := slices.DeleteFunc(slices.Sorted(maps.Keys(tracks)), func(k string) bool {
			return !slices.Contains(wantTracks, k) && w.carried(k)
		})
		if !slices.Equal(got, wantTracks) {
			w.broke("Copy: %s's tracks are %q, want %q", node, got, wantTracks)
		}
		if got := slices.Sorted(maps.Keys(spaces)); !slices.Equal(got, wantSpaces) {
			w.broke("Copy: %s's namespaces are %q, want %q", node, got, wantSpaces)
		}
		if got := snapshot(st.WatchTracks, trackEvent); !maps.Equal(got, tracks) {
			w.broke("Watched: a new watch of %s's tracks starts from %q, its copy is %q", node, got, tracks)
		}
		if got := snapshot(st.WatchNamespaces, namespaceEvent); !maps.Equal(got, spaces) {
			w.broke("Watched: a new watch of %s's namespaces starts from %q, its copy is %q", node, got, spaces)
		}
		w.watchedBy(node, spaces)
		info := inspect(w.t, w.c.Node(node), w.relays[node])
		for _, o := range fuzzNodes {
			state := info["peer "+o]
			switch {
			case o == node:
			case w.up[o] && state != "synced":
				w.broke("Peers: %s's peer %s is %q, want synced", node, o, state)
			case !w.up[o] && state == "synced":
				w.broke("Peers: %s's peer %s, which is down, is synced", node, o)
			}
		}
	}
	w.mu.Lock()
	for _, v := range w.watches {
		r := w.relays[v.node]
		running := r != nil && r.PID() == v.run
		switch {
		case (v.cancelled || !running) && !v.ended:
			w.brokeLocked("WatchEnd: watch %d is open, its ctx done or its relay stopped", v.id)
		case v.cancelled || !running:
		case v.ended:
			w.brokeLocked("WatchEnd: watch %d of %s's running relay ended", v.id, v.node)
		case !v.done:
			w.brokeLocked("Watched: watch %d of %s received no OpSnapshotDone", v.id, v.node)
		default:
			want := copies[v.node][1]
			if v.tracks {
				want = copies[v.node][0]
			}
			if !maps.Equal(v.held, want) {
				w.brokeLocked("Watched: watch %d of %s holds %q, its copy %q", v.id, v.node, v.held, want)
			}
		}
	}
	w.mu.Unlock()
	w.deliveries()
	if len(w.broken) > 0 {
		w.t.Fatalf("%q", w.broken)
	}
}

// watchedBy has a process at node watch every namespace with Relay.Watch,
// and checks that it hears of those in spaces, node's copy, at first.
func (w *relaysWorld) watchedBy(node string, spaces map[string]string) {
	heard := make(chan string, 64)
	watching := make(chan error, 1)
	r := w.relays[node]
	a, err := w.c.Node(node).Spawn(func(p *proc.Process[proto.Message]) error {
		_, err := r.Watch(w.t.Context(), p, ns())
		watching <- err
		for err == nil {
			var m proc.Msg[proto.Message]
			if m, err = p.Receive(); err == nil {
				if an, ok := m.Body.(*moqv1.Announced); ok && !an.Done {
					heard <- fmt.Sprint(wire.TrackNamespace(an.Namespace))
				}
			}
		}
		return nil
	})
	if err != nil {
		w.t.Fatal(err)
	}
	defer func() { _ = w.c.Node(node).Exit(w.t.Context(), a.PID(), "done") }()
	if err := <-watching; err != nil {
		w.broke("Watched: a process's Watch at %s: %v", node, err)
		return
	}
	synctest.Wait()
	var got, want []string
	for range len(heard) {
		got = append(got, <-heard)
	}
	for k := range spaces {
		_, space, _ := strings.Cut(k, " ")
		want = append(want, space)
	}
	slices.Sort(got)
	slices.Sort(want)
	if want = slices.Compact(want); !slices.Equal(got, want) {
		w.broke("Watched: a process's Watch at %s hears of %q, its copy holds %q", node, got, want)
	}
}

// advertised is what the live sessions publish, as the copies' keys,
// sorted: their tracks, and their namespaces.
func (w *relaysWorld) advertised() (tracks, spaces []string) {
	for _, s := range w.sessions {
		if !s.alive {
			continue
		}
		addr := moq.RelayAddr(w.c.Node(s.node).ID())
		for i := range s.tracks {
			tr := fuzzTracks[i]
			tracks = append(tracks, fmt.Sprintf("%s %v %s", addr, ns(tr.fields...), tr.name))
		}
		for i := range s.spaces {
			spaces = append(spaces, fmt.Sprintf("%s %v", addr, ns(fuzzSpaces[i]...)))
		}
	}
	slices.Sort(tracks)
	slices.Sort(spaces)
	return slices.Compact(tracks), slices.Compact(spaces)
}

// carried reports whether the advertisement k, "b#2 /r0 t0", may be of a
// track its relay carries for a subscription, which moq-go's relay
// advertises as its own: its node's sessions subscribed to the track, or
// announced its namespace or one above it, which a peer's subscription
// takes. moq-go may keep such a subscription after its subscribers have
// gone (docs/DESIGN.md, What is moq-go's).
func (w *relaysWorld) carried(k string) bool {
	f := strings.Fields(k)
	if len(f) != 3 {
		return false
	}
	node, _, _ := strings.Cut(f[0], "#")
	for t, tr := range fuzzTracks {
		if fmt.Sprint(ns(tr.fields...)) != f[1] || tr.name != f[2] {
			continue
		}
		if w.asked[t][node] {
			return true
		}
		for i, at := range w.announced {
			if at[node] && ns(tr.fields...).HasPrefix(ns(fuzzSpaces[i]...)) {
				return true
			}
		}
	}
	return false
}

// deliveries has a subscriber at each other node take each track that one
// session publishes at a node whose relay alone advertises its namespace,
// or one above it, unless a session at the subscriber's node publishes it
// too: its relay serves that one.
func (w *relaysWorld) deliveries() {
	for _, s := range w.sessions {
		if !s.alive {
			continue
		}
		for _, i := range slices.Sorted(maps.Keys(s.tracks)) {
			if !w.routed(s, i) {
				continue
			}
			for _, y := range fuzzNodes {
				if y != s.node && w.up[y] && !w.publishes(y, i) {
					w.deliver(s, i, y)
				}
			}
		}
	}
}

// publishes reports whether a live session at node publishes the track i.
func (w *relaysWorld) publishes(node string, i int) bool {
	return slices.ContainsFunc(w.sessions, func(s *fuzzSession) bool { return s.alive && s.node == node && s.tracks[i] != nil })
}

// routed reports whether only s publishes the track i at s's node, and only
// s's node's relay advertises its namespace or one above it.
func (w *relaysWorld) routed(s *fuzzSession, i int) bool {
	publishers := 0
	for _, o := range w.sessions {
		if o.alive && o.node == s.node && o.tracks[i] != nil {
			publishers++
		}
	}
	relays := w.advertisers(i)
	return publishers == 1 && len(relays) == 1 && relays[s.node]
}

// advertisers are the nodes whose relays advertise the namespace of the
// track i, or one above it.
func (w *relaysWorld) advertisers(i int) map[string]bool {
	fields := fuzzTracks[i].fields
	relays := map[string]bool{}
	for _, o := range w.sessions {
		if !o.alive {
			continue
		}
		for j := range o.spaces {
			if above := fuzzSpaces[j]; len(above) <= len(fields) && slices.Equal(above, fields[:len(above)]) {
				relays[o.node] = true
			}
		}
	}
	return relays
}

// deliver has a new session at y subscribe to the track i that s
// publishes, then has s write a group, which the subscriber must receive.
func (w *relaysWorld) deliver(s *fuzzSession, i int, y string) {
	tr, pub := fuzzTracks[i], s.tracks[i]
	what := fmt.Sprintf("%s of session %d at %s, to %s", tr.name, s.id, s.node, y)
	ctx, cancel := context.WithTimeout(w.t.Context(), time.Minute)
	defer cancel()
	sess, err := w.relays[y].Connect(ctx)
	if err != nil {
		w.broke("Refused: a session with %s's relay: %v", y, err)
		return
	}
	defer func() { _ = sess.Close(0, "done") }()
	sub, err := sess.Subscribe(ctx, subscription(tr.name, tr.fields...))
	if err != nil {
		w.broke("Delivered: %s: SUBSCRIBE: %v", what, err)
		return
	}
	defer func() { _ = sub.Close() }()
	got := receives(ctx, sess, what)
	heard, by := w.hears(ctx, y, tr, what)
	if by == (proc.PID{}) {
		return
	}
	defer func() { _ = w.c.Node(y).Exit(w.t.Context(), by, "done") }()
	if err := writeGroup(pub.pub, pub.groups, what); err != nil {
		w.broke("Delivered: %s: write: %v", what, err)
		return
	}
	pub.groups++
	for _, at := range []struct {
		name string
		ok   <-chan bool
	}{{"a session", got}, {"a process", heard}} {
		select {
		case ok := <-at.ok:
			if !ok {
				w.broke("Delivered: %s, to %s: its subscription ended first", what, at.name)
			}
		case <-ctx.Done():
			w.broke("Delivered: %s, to %s: nothing came", what, at.name)
		}
	}
}

// hears has a process at y subscribe to tr with Relay.Subscribe, and says
// whether an object of payload want comes before the subscription's Down.
// It returns the process, or no PID if Subscribe failed.
func (w *relaysWorld) hears(ctx context.Context, y string, tr fuzzName, want string) (<-chan bool, proc.PID) {
	out := make(chan bool, 1)
	subscribed := make(chan error, 1)
	r := w.relays[y]
	a, err := w.c.Node(y).Spawn(func(p *proc.Process[proto.Message]) error {
		_, err := r.Subscribe(ctx, p, moq.Track{Namespace: ns(tr.fields...), Name: tr.name})
		subscribed <- err
		for err == nil {
			var m proc.Msg[proto.Message]
			if m, err = p.Receive(); err == nil && m.Down != nil {
				out <- false
				return nil
			}
			if obj, ok := m.Body.(*moqv1.Object); ok && string(obj.Payload) == want {
				out <- true
				return nil
			}
		}
		return nil
	})
	if err != nil {
		w.t.Fatal(err)
	}
	if err := <-subscribed; err != nil {
		w.broke("Delivered: %s to a process at %s: Subscribe: %v", tr.name, y, err)
		return nil, proc.PID{}
	}
	return out, a.PID()
}

// receives reads the subgroup streams sess accepts until an object of
// payload want comes, and says whether one did.
func receives(ctx context.Context, sess *session.Session, want string) <-chan bool {
	out := make(chan bool, 1)
	go func() {
		for {
			ds, err := sess.AcceptDataStream(ctx)
			if err != nil {
				out <- false
				return
			}
			in, ok := ds.(*session.IncomingSubgroupStream)
			if !ok {
				continue
			}
			for {
				o, err := in.ReadDecoded()
				if err != nil {
					break
				}
				if string(o.Payload) == want {
					out <- true
					return
				}
			}
		}
	}()
	return out
}
