package moq_test

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/floatdrop/moq-go/pkg/relay/discovery"

	"braid.services/proc"
	"braid.services/proc/proctest"

	"braid.services/moq"
	moqv1 "braid.services/moq/proto/braid/moq/v1"
)

// syncStalling makes a cluster of names, with opts, and stall, which has
// the next message of kind that a process labelled label on node takes wait
// d before it is handled, so that what comes meanwhile piles up behind it.
// The test ends once every stall begun has, and drops the rest.
func syncStalling(t *testing.T, opts []proctest.Option, names ...string) (*proctest.Cluster, func(node, label string, kind proto.Message, d time.Duration)) {
	var mu sync.Mutex
	stalls := map[string]time.Duration{}
	var last time.Time // when the last stall begun ends
	key := func(node, label string, kind proto.Message) string {
		return node + " " + label + " " + string(proto.MessageName(kind))
	}
	hooks := proctest.WithHooks(proc.Hooks{OnReceive: func(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
		if r.Body == nil {
			return md, nil
		}
		k := key(r.PID.Node, r.Label, r.Body)
		mu.Lock()
		d, ok := stalls[k]
		delete(stalls, k)
		if end := time.Now().Add(d); ok && end.After(last) {
			last = end
		}
		mu.Unlock()
		if ok {
			time.Sleep(d)
		}
		return md, nil
	}})
	c := proctest.NewWith(t, append(slices.Clone(opts), hooks), names...)
	t.Cleanup(func() {
		mu.Lock()
		clear(stalls)
		end := last
		mu.Unlock()
		time.Sleep(time.Until(end))
	})
	return c, func(node, label string, kind proto.Message, d time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		stalls[key(node, label, kind)] = d
	}
}

// syncRooms is a Namespace message for each of rooms: /room/<room>.
func syncRooms(rooms ...string) []*moqv1.Namespace {
	var out []*moqv1.Namespace
	for _, room := range rooms {
		out = append(out, &moqv1.Namespace{Prefix: [][]byte{[]byte("room"), []byte(room)}})
	}
	return out
}

// syncRelays is the RelayAddr of each advertisement of the namespace fields
// that r's node's copy holds, sorted.
func syncRelays(t *testing.T, r *moq.Relay, fields ...string) []string {
	t.Helper()
	found, err := moq.Store(r).FindNamespace(t.Context(), ns(fields...))
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, info := range found {
		if info.Prefix.String() == ns(fields...).String() {
			out = append(out, info.RelayAddr)
		}
	}
	slices.Sort(out)
	return out
}

// A Sync and an Update too large for one message go in parts that any link
// takes: here 100 namespaces of 1000 bytes, over links that take at most 64
// KiB, the least a node may set.
// Guards I01.
func TestPartsFitALink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		small := proctest.WithConfig(func(_ string, cfg *proc.Config) { cfg.MaxMessageSize = 64 << 10 })
		c, stall := syncStalling(t, []proctest.Option{small}, "a", "b")
		nw := newNetwork()
		ra := start(t, nw, c.Node("a"), "a")
		pub := connect(t, ra)
		room := func(i int) string { return fmt.Sprintf("%04d", i) + strings.Repeat("x", 996) }
		for i := range 100 {
			announce(t, pub, "room", room(i))
		}
		rb := start(t, nw, c.Node("b"), "b", "a")
		synctest.Wait()
		if got := len(moq.Advertised(rb)); got != 100 {
			t.Fatalf("b holds %d namespaces of a's Sync, want 100", got)
		}

		// 100 more while a's moq process waits on its Flush: one Update, in
		// parts.
		stall("a", moq.Label, &moqv1.Flush{}, time.Second)
		for i := range 100 {
			announce(t, pub, "room", room(100+i))
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if got := len(moq.Advertised(rb)); got != 200 {
			t.Fatalf("b holds %d namespaces after a's Update, want 200", got)
		}
	})
}

// A Sync of many tracks and namespaces goes in parts.
func TestSyncInParts(t *testing.T) {
	defer moq.SetBudget(64)()
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		nw := newNetwork()
		ra := start(t, nw, c.Node("a"), "a")
		pub := connect(t, ra)
		var want []string
		for i := range 10 {
			room := strconv.Itoa(i)
			announce(t, pub, "room", room)
			publish(t, pub, "cam", "room", room)
			want = append(want, "a /room/"+room, "a /room/"+room+" cam ")
		}
		rb := start(t, nw, c.Node("b"), "b", "a")
		synctest.Wait()
		slices.Sort(want)
		advertised(t, rb, want...)
	})
}

// A node that sends a Sync to one that does not know it is asked, as one
// that writes after it was forgotten is: here b, which asks no one, and
// which a was not told of.
func TestSyncOfUnknown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		nw := newNetwork()
		ra := start(t, nw, c.Node("a"), "a")
		rb := start(t, nw, c.Node("b"), "b")
		synctest.Wait()
		wantPeers(t, c.Node("a"), ra, "")
		sender(t, c.Node("b"))(ra.PID(), &moqv1.Sync{Process: rb.PID().Proto(), First: true})
		synctest.Wait()
		wantPeers(t, c.Node("a"), ra, "b synced")
	})
}

// A Sync from a node this one waits to ask again counts for nothing: what
// a node advertises is taken only over a courier, which watches its
// process. Here b runs no moq process, and another process of b's sends a
// Sync.
func TestSyncWhileWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		ra := start(t, newNetwork(), a, "a", "b")
		synctest.Wait()
		wantPeers(t, a, ra, "b absent")
		sender(t, b)(ra.PID(), &moqv1.Sync{Process: idle(t, b).Proto(), First: true, Endpoint: "b", Namespaces: syncRooms("1")})
		synctest.Wait()
		advertised(t, ra)
		wantPeers(t, a, ra, "b absent")
	})
}

// Many changes at once go to the other nodes as an Update in parts: here
// a's moq process waits on its Flush while a session publishes, and then
// ends, many tracks and namespaces.
func TestUpdateInParts(t *testing.T) {
	defer moq.SetBudget(64)()
	synctest.Test(t, func(t *testing.T) {
		c, stall := syncStalling(t, nil, "a", "b")
		nw := newNetwork()
		ra := start(t, nw, c.Node("a"), "a", "b")
		rb := start(t, nw, c.Node("b"), "b", "a")
		synctest.Wait()
		wantPeers(t, c.Node("a"), ra, "b synced")

		pub := connect(t, ra)
		stall("a", moq.Label, &moqv1.Flush{}, time.Second)
		var want []string
		for i := range 10 {
			room := strconv.Itoa(i)
			announce(t, pub, "room", room)
			publish(t, pub, "cam", "room", room)
			want = append(want, "a /room/"+room, "a /room/"+room+" cam ")
		}
		time.Sleep(time.Second)
		synctest.Wait()
		slices.Sort(want)
		advertised(t, rb, want...)

		stall("a", moq.Label, &moqv1.Flush{}, time.Second)
		_ = pub.Close(0, "done") // its tracks and namespaces end
		time.Sleep(time.Second)
		synctest.Wait()
		advertised(t, rb)
	})
}

// An Update leaves other keys alone, its replay changes nothing, and a
// Sync that follows replaces what the Update left.
// Guards I01, I05.
func TestUpdateChanges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		nw := newNetwork()
		rb := start(t, nw, b, "b")
		ra := start(t, nw, a, "a", "b")
		synctest.Wait()
		send := sender(t, b)
		cam := func(room string) *moqv1.Track {
			return &moqv1.Track{Namespace: ns("room", room), Name: []byte("cam")}
		}
		initial := &moqv1.Sync{
			Process: rb.PID().Proto(), First: true, Endpoint: "b",
			Tracks: []*moqv1.Track{cam("1"), cam("2")}, Namespaces: syncRooms("1", "2"),
		}
		send(ra.PID(), initial)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		tracks, _ := moq.Store(ra).WatchTracks(ctx)
		spaces, _ := moq.Store(ra).WatchNamespaces(ctx)
		up := &moqv1.Update{
			PublishedTracks: []*moqv1.Track{cam("3")}, PublishedNamespaces: syncRooms("3"),
			UnpublishedTracks: []*moqv1.Track{cam("1")}, UnpublishedNamespaces: syncRooms("1"),
		}
		send(ra.PID(), up)
		send(ra.PID(), up)
		advertised(t, ra, "b /room/2", "b /room/2 cam ", "b /room/3", "b /room/3 cam ")
		send(ra.PID(), initial)
		advertised(t, ra, "b /room/1", "b /room/1 cam ", "b /room/2", "b /room/2 cam ")

		cancel()
		var trackOps, spaceOps []discovery.Op
		for e := range tracks {
			trackOps = append(trackOps, e.Op)
		}
		for e := range spaces {
			spaceOps = append(spaceOps, e.Op)
		}
		want := []discovery.Op{
			discovery.OpPublish, discovery.OpPublish, discovery.OpSnapshotDone,
			discovery.OpUnpublish, discovery.OpPublish,
			discovery.OpUnpublish, discovery.OpPublish,
		}
		is(t, "track events", trackOps, want)
		is(t, "namespace events", spaceOps, want)
	})
}

// A Sync's parts count over the courier its first came over, and a first
// over a courier older than that one's changes nothing; a whole Sync
// replaces what the last said: here processes of b's newer than its
// courier to a send them.
// Guards I02.
func TestSyncPartsOverOneCourier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		nw := newNetwork()
		rb := start(t, nw, b, "b")
		announce(t, connect(t, rb), "room", "b")
		ra := start(t, nw, a, "a", "b")
		synctest.Wait()
		advertised(t, ra, "b /room/b")
		older, newer := sender(t, b), sender(t, b)
		part := func(first, more bool, rooms ...string) *moqv1.Sync {
			s := &moqv1.Sync{Process: rb.PID().Proto(), First: first, More: more, Namespaces: syncRooms(rooms...)}
			if first {
				s.Endpoint = "b"
			}
			return s
		}
		newer(ra.PID(), part(true, true, "1"))
		older(ra.PID(), part(true, true, "x"))  // a first over an older courier
		older(ra.PID(), part(false, true, "x")) // a part over another courier
		newer(ra.PID(), part(false, false, "2"))
		advertised(t, ra, "b /room/1", "b /room/2")
		newer(ra.PID(), part(true, false, "2", "x"))
		advertised(t, ra, "b /room/2", "b /room/x")
	})
}

// A process of b's other than its courier may send as b's moq process:
// once a Sync of its counted, b's courier is fenced out, and a part or an
// Update it sends after a drops b counts for nothing until a Sync starts
// again.
func TestStrayWritesAfterDrop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		nw := newNetwork()
		rb := start(t, nw, b, "b")
		ra := start(t, nw, a, "a", "b")
		synctest.Wait()
		send := sender(t, b)
		send(ra.PID(), &moqv1.Sync{Process: rb.PID().Proto(), First: true, Endpoint: "b"})
		send(ra.PID(), &moqv1.Sync{Process: rb.PID().Proto(), First: true, More: true, Endpoint: "b"})
		exit(t, a, couriers(a)[0]) // a drops b, and asks it again a second later
		time.Sleep(time.Second)
		synctest.Wait()
		wantPeers(t, a, ra, "b syncing")
		send(ra.PID(), &moqv1.Sync{Namespaces: syncRooms("x")})
		send(ra.PID(), &moqv1.Update{PublishedNamespaces: syncRooms("x")})
		wantPeers(t, a, ra, "b syncing")
		advertised(t, ra)
	})
}

// An Update from a node whose Sync has not come yet changes nothing.
func TestUpdateBeforeSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		if _, err := b.Spawn(func(p *proc.Process[proto.Message]) error { // takes a's hello, and never answers
			<-p.Context().Done()
			return nil
		}, proc.WithName(moq.Name)); err != nil {
			t.Fatal(err)
		}
		ra := start(t, newNetwork(), a, "a", "b")
		synctest.Wait()
		tell(t, b, ra.PID(), &moqv1.Update{PublishedNamespaces: syncRooms("x")})
		synctest.Wait()
		wantPeers(t, a, ra, "b syncing")
		advertised(t, ra)
	})
}

// A node that restarts, whose new moq process says hello before a's courier
// hears that the old one ended, is replaced with no loss: what the old
// advertised goes from its address as the new Sync advertises it under the
// new one, and the relay is dialed at the new Sync's endpoint.
func TestRestartBeforeLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "b")
		a := c.Node("a")
		nw := newNetwork()
		ra := start(t, nw, a, "a")
		rb := start(t, nw, c.Node("b"), "b", "a")
		announce(t, connect(t, rb), "room", "x")
		synctest.Wait()
		advertised(t, ra, "b /room/x")

		hold("a", &moqv1.Lost{}, time.Minute)  // a's courier tells of b's end late
		hold("b", &moqv1.Hello{}, time.Second) // b's next process says hello once it advertises
		c.Kill("b")
		b := c.Restart("b")
		rb = start(t, nw, b, "b2", "a")
		announce(t, connect(t, rb), "room", "x")
		time.Sleep(time.Second)
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		advertised(t, ra, "b /room/x")
		is(t, "relays of /room/x at a", syncRelays(t, ra, "room", "x"), []string{moq.RelayAddr(b.ID())})

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		conn, err := moq.Dial(ctx, ra, moq.RelayAddr(b.ID()))
		if err != nil {
			t.Fatalf("a dialed b's new relay: %v", err)
		}
		_ = conn.CloseWithError(0, "")
		is(t, "dials of b's old endpoint", nw.dialed("b"), 0)
		is(t, "dials of b2", nw.dialed("b2"), 1)
	})
}

// A node forgotten after one of its processes was seen to end is asked
// again when it writes over a courier newer than the one that process's
// last Sync came over: here c's next process, which pins a, publishes
// after Membership drops c.
func TestNewerWriteAfterAnEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		nw := newNetwork()
		mem := &members{up: []proc.Member{selected("a"), selected("c")}}
		ra := run(t, a, moq.Config{Listener: nw.listen("a"), Endpoint: "a", Dial: nw.dial, Membership: mem, Select: takesSelected})
		rc := start(t, nw, cn, "c", "a")
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")
		exit(t, cn, rc.PID())
		wantPeers(t, a, ra, "c absent")

		rc = start(t, nw, cn, "c", "a")
		pub := connect(t, rc)
		announce(t, pub, "room", "1")
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")
		advertised(t, ra, "c /room/1")

		mem.emit(selected("c"), false)
		synctest.Wait()
		wantPeers(t, a, ra, "")
		announce(t, pub, "room", "2")
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")
		advertised(t, ra, "c /room/1", "c /room/2")
	})
}

// A Sync's advertisements take the address of the incarnation whose link
// it came over, whatever process it names: here a process of b's sends one
// that names a process of b's next incarnation.
// Guards I04.
func TestAddressFromTheLink(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		nw := newNetwork()
		rb := start(t, nw, b, "b")
		ra := start(t, nw, a, "a", "b")
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		later := proc.PID{Node: "b", Incarnation: b.ID().Incarnation + 1, ID: rb.PID().ID}
		sender(t, b)(ra.PID(), &moqv1.Sync{Process: later.Proto(), First: true, Endpoint: "b", Namespaces: syncRooms("x")})
		advertised(t, ra, "b /room/x")
		is(t, "relays of /room/x at a", syncRelays(t, ra, "room", "x"), []string{moq.RelayAddr(b.ID())})
	})
}

// A relay with no endpoint has nothing to route to: what its node's Sync
// or Update advertises is not taken, though a process of the node sends
// them by hand.
// Guards I08.
func TestUndialedAds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		nw := newNetwork()
		ra := start(t, nw, a, "a")
		rb := run(t, b, moq.Config{Peers: []string{"a"}, Dial: nw.dial})
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		cam := []*moqv1.Track{{Namespace: [][]byte{[]byte("room"), []byte("x")}, Name: []byte("cam")}}
		send := sender(t, b)
		send(ra.PID(), &moqv1.Sync{Process: rb.PID().Proto(), First: true, Namespaces: syncRooms("x"), Tracks: cam})
		wantPeers(t, a, ra, "b synced")
		advertised(t, ra)
		send(ra.PID(), &moqv1.Update{PublishedNamespaces: syncRooms("y"), PublishedTracks: cam})
		advertised(t, ra)
	})
}

// A relay that restarts at a new endpoint, its node running on, whose new
// moq process says hello before a's courier hears that the old one ended,
// is dialed at the new Sync's endpoint.
// Guards I08.
func TestRelayRestartBeforeLoss(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		nw := newNetwork()
		ra := start(t, nw, a, "a")
		rb := start(t, nw, b, "b", "a")
		announce(t, connect(t, rb), "room", "x")
		synctest.Wait()
		advertised(t, ra, "b /room/x")

		hold("a", &moqv1.Lost{}, time.Minute) // a's courier tells of the old process's end late
		exit(t, b, rb.PID())
		rb = start(t, nw, b, "b2", "a")
		announce(t, connect(t, rb), "room", "x")
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		advertised(t, ra, "b /room/x")

		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		conn, err := moq.Dial(ctx, ra, moq.RelayAddr(b.ID()))
		if err != nil {
			t.Fatalf("a dialed b's new relay: %v", err)
		}
		_ = conn.CloseWithError(0, "")
		is(t, "dials of b's old endpoint", nw.dialed("b"), 0)
		is(t, "dials of b2", nw.dialed("b2"), 1)
	})
}
