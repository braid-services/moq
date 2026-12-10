package moq_test

import (
	"testing"
	"testing/synctest"
	"time"

	"braid.services/proc"
	"braid.services/proc/proctest"

	"braid.services/moq"
)

// Membership says which nodes to ask, Select which of them; a node that
// leaves the cluster is forgotten, with what it advertised, and a watch
// that fails or ends is started again.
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
