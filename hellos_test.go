package moq_test

import (
	"errors"
	"slices"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/proctest"

	"braid.services/moq"
	moqv1 "braid.services/moq/proto/braid/moq/v1"
)

// hiImpostor is a process on n, named as its moq process, that answers
// every call with err, or none when err is nil.
func hiImpostor(t *testing.T, n *proc.Node, err error) {
	t.Helper()
	if _, serr := n.Spawn(func(p *proc.Process[proto.Message]) error {
		for {
			m, rerr := p.Receive()
			if rerr != nil {
				return rerr
			}
			if err != nil && m.IsCall() {
				_ = m.Reply(nil, err)
			}
		}
	}, proc.WithName(moq.Name)); serr != nil {
		t.Fatal(serr)
	}
}

// A node that restarts comes back with what its new relay advertises, and
// without what its old one did. b's first relay, and its courier, have
// larger ids than its next's: newer goes by incarnation first.
// Guards I02.
func TestRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		nw := newNetwork()
		ra := start(t, nw, c.Node("a"), "a", "b")
		for range 10 {
			idle(t, c.Node("b"))
		}
		rb := start(t, nw, c.Node("b"), "b", "a")
		announce(t, connect(t, rb), "room", "1")
		synctest.Wait()
		advertised(t, ra, "b /room/1")
		c.Kill("b")
		synctest.Wait()
		advertised(t, ra)
		rb = start(t, nw, c.Restart("b"), "b", "a")
		announce(t, connect(t, rb), "room", "2")
		synctest.Wait()
		advertised(t, ra, "b /room/2")
	})
}

// A hello naming a process of a newer incarnation than its sender's names
// none: it replaces no courier, and b stays synced.
// Guards I03.
func TestFutureHello(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		nw := newNetwork()
		start(t, nw, b, "b")
		ra := start(t, nw, a, "a", "b")
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		before := couriers(a)
		hello(t, b, ra.PID(), proc.PID{Node: "b", Incarnation: b.PID().Incarnation + 1, ID: 1})
		synctest.Wait()
		if after := couriers(a); !slices.Equal(before, after) {
			t.Fatalf("a hello naming a future process replaced a courier: %v, then %v", before, after)
		}
		wantPeers(t, a, ra, "b synced")
	})
}

// A node forgotten, then asked again, is known to have the incarnation it
// had: a hello from an older one, while its courier asks, changes nothing.
// Here b's moq process ends, and a process that answers nothing takes its
// name.
// Guards I03.
func TestRevivedOlderHello(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		old := c.Node("b").PID()
		c.Kill("b")
		b := c.Restart("b")
		nw := newNetwork()
		ra := start(t, nw, a, "a")
		rb := start(t, nw, b, "b", "a")
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		exit(t, b, rb.PID())
		wantPeers(t, a, ra, "")
		hiImpostor(t, b, nil)
		time.Sleep(time.Second)
		// A write from a process newer than b's courier: asked again, in vain
		// for 10s.
		sender(t, b)(ra.PID(), &moqv1.Update{})
		hello(t, b, ra.PID(), proc.PID{Node: "b", Incarnation: old.Incarnation, ID: 1})
		time.Sleep(10100 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "b unreachable")
	})
}

// A moq process that answers a Hello with an error refuses it: its node is
// absent, not unreachable.
func TestHelloRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		hiImpostor(t, c.Node("b"), errors.New("not a relay"))
		ra := start(t, newNetwork(), a, "a", "b")
		synctest.Wait()
		wantPeers(t, a, ra, "b absent")
	})
}

// A Hello and a Sync of an incarnation older than one the node is known to
// have change nothing: here Membership says b is newer than it is.
// Guards I02.
func TestOlderIncarnation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		nw := newNetwork()
		newer := proc.Member{Name: "b", Incarnation: b.PID().Incarnation + 1}
		// b's relay first, its first hello done (no moq process on a), so
		// b's next hello comes once a knows of the newer incarnation.
		rb := start(t, nw, b, "b", "a")
		synctest.Wait()
		ra := run(t, a, moq.Config{Membership: &members{up: []proc.Member{newer}}, Dial: nw.dial})
		announce(t, connect(t, rb), "room", "b")
		synctest.Wait()
		wantPeers(t, a, ra, "b syncing")
		advertised(t, ra)
	})
}

// A hello from a node that waits to be asked again ends the wait, whatever
// process it names: here one of another node's, which names none of b's.
// Guards I03.
func TestHelloEndsWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		nw := newNetwork()
		rb := start(t, nw, b, "b")
		ra := run(t, a, moq.Config{Peers: []string{"b"}, Retry: time.Hour})
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		exit(t, b, rb.PID())
		wantPeers(t, a, ra, "b absent")
		start(t, nw, b, "b")
		hello(t, b, ra.PID(), proc.PID{Node: "c", Incarnation: 1, ID: 1})
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
	})
}

// A courier that watched an older process than the one whose Sync counted
// last is followed at once by another: here that Sync came from a process
// of c's, and c's moq process ends and comes back while the courier's word
// of the end is held.
// Guards I03.
func TestLostOfAnOlderProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		nw := newNetwork()
		rc := start(t, nw, cn, "c")
		ra := start(t, nw, a, "a", "c")
		synctest.Wait()
		other := idle(t, cn)
		sender(t, cn)(ra.PID(), &moqv1.Sync{Process: other.Proto(), First: true})
		hold("a", &moqv1.Lost{}, time.Minute)
		exit(t, cn, rc.PID())
		start(t, nw, cn, "c")
		time.Sleep(time.Minute)
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")
	})
}

// A courier that watched a newer process than the one whose Sync counted
// last, which ended before its own Sync came, is a loss as any: the
// advertisements are dropped, and the node asked again a Retry later. Here
// c's next moq process says hello, so a's courier is replaced, and ends
// while its Sync, and word of its end, are held, as a third process
// starts; the first's withdrawal is held too.
func TestLostOfANewerProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		nw := newNetwork()
		rc := start(t, nw, cn, "c")
		announce(t, connect(t, rc), "room", "c")
		ra := start(t, nw, a, "a", "c")
		synctest.Wait()
		hold("a", &moqv1.Lost{}, time.Minute)
		hold("c", &moqv1.Sync{}, 5*time.Minute)
		hold("c", &moqv1.Update{}, 5*time.Minute)
		exit(t, cn, rc.PID())
		next := start(t, nw, cn, "c", "a")
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")
		advertised(t, ra, "c /room/c")
		hold("a", &moqv1.Lost{}, 30*time.Second)
		exit(t, cn, next.PID())
		start(t, nw, cn, "c")
		time.Sleep(30 * time.Second)
		synctest.Wait()
		wantPeers(t, a, ra, "c absent")
		advertised(t, ra)
		time.Sleep(5 * time.Minute) // a asks c again, and finds its third process
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")
	})
}

// A courier replaced is not heard: here a's first courier to c, replaced
// when c's next moq process said hello, tells of the end of the process it
// watched after that, and the next process's Sync comes later still; the
// first's withdrawal later than that.
func TestReplacedCourierUnheard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		nw := newNetwork()
		rc := start(t, nw, cn, "c")
		announce(t, connect(t, rc), "room", "c")
		ra := start(t, nw, a, "a", "c")
		synctest.Wait()
		hold("a", &moqv1.Lost{}, time.Minute)
		hold("c", &moqv1.Sync{}, 2*time.Minute)
		hold("c", &moqv1.Update{}, 3*time.Minute)
		exit(t, cn, rc.PID())
		start(t, nw, cn, "c", "a")
		time.Sleep(time.Minute)
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")
		advertised(t, ra, "c /room/c")
		time.Sleep(time.Minute)
		synctest.Wait()
		advertised(t, ra)
		wantPeers(t, a, ra, "c synced")
	})
}

// A node whose moq process does not answer the Hello in time cannot be
// reached: here b's takes it 11s after it came.
func TestHelloTimesOut(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var once atomic.Bool
		hooks := proctest.WithHooks(proc.Hooks{OnReceive: func(r proc.ReceiveInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
			if _, ok := r.Body.(*moqv1.Hello); ok && r.Label == moq.Label && once.CompareAndSwap(false, true) {
				time.Sleep(11 * time.Second)
			}
			return md, nil
		}})
		c := proctest.NewWith(t, []proctest.Option{hooks}, "a", "b")
		a := c.Node("a")
		nw := newNetwork()
		start(t, nw, c.Node("b"), "b")
		ra := start(t, nw, a, "a", "b")
		time.Sleep(10500 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "b unreachable")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
	})
}

// A hello from a newer incarnation of a node drops what the older one
// advertised at once, before its Sync comes: no relay answers at the older
// one's address.
// Guards I03.
func TestNewerHelloDropsOlder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "b")
		a := c.Node("a")
		nw := newNetwork()
		ra := start(t, nw, a, "a")
		rb := start(t, nw, c.Node("b"), "b", "a")
		announce(t, connect(t, rb), "room", "x")
		synctest.Wait()
		advertised(t, ra, "b /room/x")

		hold("a", &moqv1.Lost{}, time.Minute) // a's courier tells of b's end late
		hold("b", &moqv1.Sync{}, time.Minute) // and b's next process syncs late
		c.Kill("b")
		start(t, nw, c.Restart("b"), "b2", "a")
		synctest.Wait()
		wantPeers(t, a, ra, "b syncing")
		advertised(t, ra)
	})
}
