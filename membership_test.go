package moq_test

import (
	"testing"
	"testing/synctest"
	"time"

	"braid.services/proc"
	"braid.services/proc/proctest"

	"braid.services/moq"
	moqv1 "braid.services/moq/proto/braid/moq/v1"
)

// Membership says which nodes to ask, Select which of them; a node that
// leaves the cluster is forgotten, with what it advertised, and a watch
// that fails or ends is started again.
// Guards I07.
func TestMembership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c", "d")
		a := c.Node("a")
		nw := newNetwork()
		mem := &members{failures: 1, up: []proc.Member{selected("a"), selected("b"), {Name: "c"}}}
		ra := run(t, a, moq.Config{Listener: nw.listen("a"), Endpoint: "a", Dial: nw.dial, Membership: mem, Select: takesSelected})
		rb := start(t, nw, c.Node("b"), "b")
		start(t, nw, c.Node("c"), "c", "a") // not selected, but it says hello
		announce(t, connect(t, rb), "room", "b")
		synctest.Wait()
		wantPeers(t, a, ra, "c synced") // the watch failed; c said hello
		time.Sleep(time.Second)
		synctest.Wait()
		wantPeers(t, a, ra, "b synced, c synced")
		advertised(t, ra, "b /room/b")
		mem.emit(proc.Member{Name: "c"}, true) // still not selected: a goes on answering it
		synctest.Wait()
		wantPeers(t, a, ra, "b synced, c synced")
		wantPeers(t, c.Node("b"), rb, "a synced")

		mem.emit(selected("b"), true) // known
		mem.emit(selected("d"), true) // runs no moq process
		synctest.Wait()
		wantPeers(t, a, ra, "b synced, c synced, d absent")
		mem.emit(selected("d"), false)
		mem.emit(selected("b"), false)
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")
		is(t, "couriers, once b and d are gone", len(couriers(a)), 1)
		advertised(t, ra)

		mem.emit(selected("b"), true)
		mem.emit(selected("d"), true)
		synctest.Wait()
		wantPeers(t, a, ra, "b synced, c synced, d absent")
		advertised(t, ra, "b /room/b")
		mem.vanish("d") // it leaves while the watch is down
		mem.end(nil)
		synctest.Wait()
		time.Sleep(time.Second) // watched again, which lists b and not d
		synctest.Wait()
		wantPeers(t, a, ra, "b synced, c synced")
	})
}

// Peers are asked whatever Membership says; a node Select stops taking is
// asked no more; the end of an incarnation older than the one reported up
// changes nothing.
// Guards I07.
func TestPeersAndMembership(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c", "d")
		a := c.Node("a")
		nw := newNetwork()
		inc := func(name string, older uint64) proc.Member {
			m := selected(name)
			m.Incarnation = c.Node(name).PID().Incarnation - older
			return m
		}
		mem := &members{up: []proc.Member{inc("b", 0), inc("c", 0), inc("d", 0)}}
		// b and c ask nothing of a, so theirs start first: a's first hello
		// finds them.
		start(t, nw, c.Node("b"), "b")
		start(t, nw, c.Node("c"), "c")
		ra := run(t, a, moq.Config{Peers: []string{"b"}, Membership: mem, Select: takesSelected})
		synctest.Wait()
		wantPeers(t, a, ra, "b synced, c synced, d absent")

		mem.emit(inc("c", 1), false) // an older incarnation's end
		mem.emit(inc("b", 0), false) // gone, but Peers names it
		synctest.Wait()
		wantPeers(t, a, ra, "b synced, c synced, d absent")
		mem.emit(proc.Member{Name: "d", Incarnation: c.Node("d").PID().Incarnation}, true) // up, and not taken
		mem.emit(proc.Member{Name: "e"}, true)                                             // never asked
		synctest.Wait()
		wantPeers(t, a, ra, "b synced, c synced")
		mem.emit(inc("c", 0), false)
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
	})
}

// Membership's news of a newer incarnation of a node drops what the older
// one advertised, and replaces the courier to it.
// Guards I03.
func TestNewerIncarnationReported(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		nw := newNetwork()
		rb := start(t, nw, c.Node("b"), "b")
		incB := c.Node("b").PID().Incarnation
		mem := &members{up: []proc.Member{{Name: "b", Incarnation: incB, Metadata: map[string]string{"moq": "yes"}}}}
		ra := run(t, c.Node("a"), moq.Config{Membership: mem, Select: takesSelected, Dial: nw.dial})
		announce(t, connect(t, rb), "room", "b")
		synctest.Wait()
		advertised(t, ra, "b /room/b")
		before := couriers(c.Node("a"))

		mem.emit(proc.Member{Name: "b", Incarnation: incB + 1, Metadata: map[string]string{"moq": "yes"}}, true)
		synctest.Wait()
		if after := couriers(c.Node("a")); len(after) != 1 || after[0] == before[0] {
			t.Fatalf("couriers: %v, then %v", before, after)
		}
		// The courier reaches b's process, of the older incarnation, whose
		// Sync counts for nothing now.
		advertised(t, ra)
		mem.emit(proc.Member{Name: "", Incarnation: 1}, true) // news of no node
		mem.emit(proc.Member{Name: "b", Incarnation: incB, Metadata: map[string]string{"moq": "yes"}}, false)
		synctest.Wait()
		wantPeers(t, c.Node("a"), ra, "b syncing") // an older incarnation's end changes nothing
	})
}

// A node Membership reports gone, whose process still runs and writes, is
// asked again and syncs: here c, which pins a, publishes after a drops it.
func TestForgottenWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "c")
		a := c.Node("a")
		nw := newNetwork()
		mem := &members{up: []proc.Member{selected("a"), selected("c")}}
		ra := run(t, a, moq.Config{Listener: nw.listen("a"), Endpoint: "a", Dial: nw.dial, Membership: mem, Select: takesSelected})
		rc := start(t, nw, c.Node("c"), "c", "a")
		pub := connect(t, rc)
		announce(t, pub, "room", "1")
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")
		advertised(t, ra, "c /room/1")

		mem.emit(selected("c"), false)
		synctest.Wait()
		wantPeers(t, a, ra, "")
		advertised(t, ra)
		announce(t, pub, "room", "2")
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")
		advertised(t, ra, "c /room/1", "c /room/2")
	})
}

// A late write of a listed node's ended process changes nothing, though
// Membership drops the node before it comes: the node's wait keeps the
// courier that ended.
// Guards I02.
func TestLateWriteAfterUnlist(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		nw := newNetwork()
		mem := &members{up: []proc.Member{selected("a"), selected("c")}}
		rc := start(t, nw, cn, "c") // c does not ask a: a's first hello must find it
		ra := run(t, a, moq.Config{Listener: nw.listen("a"), Endpoint: "a", Dial: nw.dial, Membership: mem, Select: takesSelected})
		announce(t, connect(t, rc), "room", "c")
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")
		hold("c", &moqv1.Update{}, 500*time.Millisecond)
		exit(t, cn, rc.PID())
		wantPeers(t, a, ra, "c absent")
		mem.emit(proc.Member{Name: "c"}, true) // up, and not selected
		synctest.Wait()
		wantPeers(t, a, ra, "")
		time.Sleep(500 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "")
		if got := couriers(a); len(got) != 0 {
			t.Fatalf("a asks c again: couriers %v", got)
		}
	})
}

// A late write over a courier whose Sync named a process seen to end changes
// nothing, though no Sync over that courier was taken: here c's process,
// which pins a, syncs over its next courier, held past its end, and its
// withdrawal follows, held longer, once Membership drops c and c runs a
// process that asks no one.
// Guards I02.
func TestLateWriteOverANewerCourier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		nw := newNetwork()
		mem := &members{up: []proc.Member{selected("a"), selected("c")}}
		ra := run(t, a, moq.Config{Listener: nw.listen("a"), Endpoint: "a", Dial: nw.dial, Membership: mem, Select: takesSelected})
		rc := start(t, nw, cn, "c", "a")
		announce(t, connect(t, rc), "room", "c")
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")

		hold("c", &moqv1.Sync{}, 3*time.Second)
		hold("c", &moqv1.Update{}, 5*time.Second)
		exit(t, cn, couriers(cn)[0]) // c asks a again at 1s, and syncs over its next courier, held
		time.Sleep(1500 * time.Millisecond)
		synctest.Wait()
		exit(t, cn, rc.PID())
		wantPeers(t, a, ra, "c absent")
		mem.emit(proc.Member{Name: "c"}, true) // up, and not selected
		synctest.Wait()
		wantPeers(t, a, ra, "")
		start(t, nw, cn, "c")
		time.Sleep(10 * time.Second) // the Sync comes at 4s, the withdrawal at 9s
		synctest.Wait()
		wantPeers(t, a, ra, "")
	})
}
