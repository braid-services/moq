package moq_test

import (
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/proctest"

	"braid.services/moq"
	moqv1 "braid.services/moq/proto/braid/moq/v1"
)

// memMute runs a process on n under the moq process's name that answers
// nothing, so that each Hello to it times out.
func memMute(t *testing.T, n *proc.Node) {
	t.Helper()
	if _, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
		for {
			if _, err := p.Receive(); err != nil {
				return err
			}
		}
	}, proc.WithName(moq.Name)); err != nil {
		t.Fatal(err)
	}
}

// memRunning is how many watches of m run.
func memRunning(m *members) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.watches)
}

// A node that waits to be asked again waits on when Membership reports it
// up as the incarnation it is known to have, though it was forgotten
// meanwhile; a newer one is asked at once, and so is one whose wait a
// hello ended.
// Guards I07.
func TestMembershipWhileWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "d")
		a := c.Node("a")
		up := func() proc.Member {
			m := selected("d")
			m.Incarnation = c.Node("d").PID().Incarnation
			return m
		}
		mem := &members{up: []proc.Member{up()}}
		ra := run(t, a, moq.Config{Membership: mem, Select: takesSelected, Retry: time.Hour})
		synctest.Wait()
		wantPeers(t, a, ra, "d absent")
		rd := run(t, c.Node("d"), moq.Config{})
		mem.emit(up(), true)
		synctest.Wait()
		wantPeers(t, a, ra, "d absent")
		// again has Membership report d gone, then up as the same incarnation.
		again := func(want string) {
			t.Helper()
			mem.emit(up(), false)
			synctest.Wait()
			wantPeers(t, a, ra, "")
			mem.emit(up(), true)
			synctest.Wait()
			wantPeers(t, a, ra, want)
		}
		again("d absent")
		hello(t, c.Node("d"), ra.PID(), rd.PID())
		synctest.Wait()
		wantPeers(t, a, ra, "d synced")
		again("d synced")
		gone := up()
		c.Kill("d")
		synctest.Wait()
		wantPeers(t, a, ra, "d unreachable")
		mem.emit(gone, false)
		synctest.Wait()
		wantPeers(t, a, ra, "")
		c.Restart("d")
		run(t, c.Node("d"), moq.Config{})
		mem.emit(up(), true)
		synctest.Wait()
		wantPeers(t, a, ra, "d synced")
	})
}

// A node Peers names stays asked when Membership reports it gone while it
// waits to be asked again.
func TestPinnedGoneWhileWaiting(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "d")
		a := c.Node("a")
		mem := &members{up: []proc.Member{selected("d")}}
		ra := run(t, a, moq.Config{Peers: []string{"d"}, Membership: mem, Select: takesSelected})
		synctest.Wait()
		wantPeers(t, a, ra, "d absent")
		mem.emit(selected("d"), false)
		synctest.Wait()
		wantPeers(t, a, ra, "d absent")
		run(t, c.Node("d"), moq.Config{})
		time.Sleep(time.Second)
		synctest.Wait()
		wantPeers(t, a, ra, "d synced")
	})
}

// A Retry from the moq process's node starts an ended membership watch at
// once, and the watch's own timer then starts none; once a watch runs, a
// Retry starts no other.
func TestRewatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		mem := &members{}
		ra := run(t, a, moq.Config{Membership: mem})
		want := func(n int) {
			t.Helper()
			synctest.Wait()
			if got := memRunning(mem); got != n {
				t.Fatalf("%d membership watches, want %d", got, n)
			}
		}
		want(1)
		mem.end(nil) // watched again in 1s
		want(0)
		time.Sleep(500 * time.Millisecond)
		tell(t, a, ra.PID(), &moqv1.Retry{})
		want(1)
		mem.end(nil) // watched again in 1s: not at the first timer's second
		want(0)
		time.Sleep(700 * time.Millisecond)
		want(0)
		time.Sleep(time.Second)
		want(1)
		tell(t, a, ra.PID(), &moqv1.Retry{})
		want(1)
	})
}

// Membership's news of a newer incarnation drops the older's
// advertisements, and replaces the courier to it at once: here d restarts,
// a's courier's word of the loss is held until after the news, and the new
// courier's Hello a while; the old courier's word, when it comes, changes
// nothing, and only the new courier runs.
func TestNewerIncarnationWhileCourierRuns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "d")
		a := c.Node("a")
		nw := newNetwork()
		up := func() proc.Member {
			m := selected("d")
			m.Incarnation = c.Node("d").PID().Incarnation
			return m
		}
		mem := &members{up: []proc.Member{up()}}
		rd := start(t, nw, c.Node("d"), "d")
		announce(t, connect(t, rd), "room", "d")
		ra := run(t, a, moq.Config{Membership: mem, Select: takesSelected, Retry: time.Hour})
		synctest.Wait()
		wantPeers(t, a, ra, "d synced")
		advertised(t, ra, "d /room/d")
		old := couriers(a)
		hold("a", &moqv1.Lost{}, time.Minute)
		c.Kill("d")
		synctest.Wait()
		c.Restart("d")
		start(t, nw, c.Node("d"), "d")
		hold("a", &moqv1.Hello{}, 5*time.Second)
		mem.emit(up(), true)
		synctest.Wait()
		wantPeers(t, a, ra, "d syncing")
		advertised(t, ra)
		time.Sleep(5 * time.Second)
		synctest.Wait()
		wantPeers(t, a, ra, "d synced")
		time.Sleep(time.Minute) // the old courier's Lost comes
		synctest.Wait()
		wantPeers(t, a, ra, "d synced")
		if got := couriers(a); len(got) != 1 || slices.Contains(old, got[0]) {
			t.Fatalf("couriers %v once the replaced one's Lost came, want one other than %v", got, old)
		}
	})
}

// Membership's news of the incarnation a node is known to have, or of the
// first one known, keeps the courier that runs to it: here d's is asking,
// its Hello held, and then has reached d's moq process.
func TestCourierKeptOnNews(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "d")
		a := c.Node("a")
		up := selected("d")
		up.Incarnation = c.Node("d").PID().Incarnation
		mem := &members{}
		run(t, c.Node("d"), moq.Config{})
		hold("a", &moqv1.Hello{}, 5*time.Second)
		ra := run(t, a, moq.Config{Peers: []string{"d"}, Membership: mem, Select: takesSelected})
		synctest.Wait()
		asking := couriers(a)
		mem.emit(up, true)
		synctest.Wait()
		if now := couriers(a); !slices.Equal(now, asking) {
			t.Fatalf("news of d's first known incarnation replaced a's courier: %v, then %v", asking, now)
		}
		time.Sleep(5 * time.Second)
		synctest.Wait()
		wantPeers(t, a, ra, "d synced")
		mem.emit(up, true)
		synctest.Wait()
		if now := couriers(a); !slices.Equal(now, asking) {
			t.Fatalf("news of d's known incarnation replaced a's courier: %v, then %v", asking, now)
		}
	})
}

// A hello tells of its node's incarnation: Membership's news of the same
// one, after it, replaces no courier. Here b restarts, and says hello
// while a's courier waits on the Hello of a process that answers nothing.
// Guards I07.
func TestHelloTellsIncarnation(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		run(t, c.Node("b"), moq.Config{})
		up := selected("b")
		up.Incarnation = c.Node("b").PID().Incarnation
		mem := &members{up: []proc.Member{up}}
		ra := run(t, a, moq.Config{Membership: mem, Select: takesSelected})
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		c.Kill("b")
		c.Restart("b")
		b := c.Node("b")
		memMute(t, b)
		time.Sleep(1500 * time.Millisecond) // a's courier asks again at 1s
		synctest.Wait()
		hello(t, b, ra.PID(), proc.PID{Node: "b", Incarnation: b.PID().Incarnation, ID: 1})
		synctest.Wait()
		before := couriers(a)
		up.Incarnation = b.PID().Incarnation
		mem.emit(up, true)
		synctest.Wait()
		if after := couriers(a); !slices.Equal(before, after) {
			t.Fatalf("news of the incarnation a hello told of replaced a courier: %v, then %v", before, after)
		}
	})
}

// A report Select does not take tells nothing of the node's incarnation: a
// report of the same newer one that Select takes still has the node asked
// at once. Here b, which Peers names, restarts with a moq process.
// Guards I07.
func TestUnselectedNewerReport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		run(t, c.Node("b"), moq.Config{})
		up := selected("b")
		up.Incarnation = c.Node("b").PID().Incarnation
		mem := &members{up: []proc.Member{up}}
		ra := run(t, a, moq.Config{Peers: []string{"b"}, Membership: mem, Select: takesSelected})
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		c.Kill("b")
		c.Restart("b")
		b := c.Node("b")
		synctest.Wait()
		wantPeers(t, a, ra, "b unreachable")
		run(t, b, moq.Config{})
		mem.emit(proc.Member{Name: "b", Incarnation: b.PID().Incarnation}, true)
		synctest.Wait()
		up.Incarnation = b.PID().Incarnation
		mem.emit(up, true)
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
	})
}

// A courier whose node's moq process ends before a Sync of it counted has
// the node dropped and asked again a Retry later, as any loss, and the
// incarnation the courier found is the one the node is known to have:
// Membership's news of an older one changes nothing. Here c's hello to a
// is held, so that none of c's Syncs comes, and a's courier's word of the
// end too, while c's moq process comes back.
// Guards I03, I07.
func TestLostBeforeSync(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		older := selected("c")
		if older.Incarnation = cn.PID().Incarnation - 1; older.Incarnation == 0 {
			t.Fatal("c has no older incarnation than its own")
		}
		mem := &members{}
		hold("c", &moqv1.Hello{}, 2*time.Minute)
		rc := run(t, cn, moq.Config{})
		ra := run(t, a, moq.Config{Peers: []string{"c"}, Membership: mem, Select: takesSelected, Retry: time.Hour})
		synctest.Wait()
		wantPeers(t, a, ra, "c syncing")
		hold("a", &moqv1.Lost{}, time.Minute)
		exit(t, cn, rc.PID())
		run(t, cn, moq.Config{})
		time.Sleep(time.Minute)
		synctest.Wait()
		wantPeers(t, a, ra, "c absent")
		mem.emit(older, true)
		synctest.Wait()
		wantPeers(t, a, ra, "c absent")
	})
}

// Membership's news of a member with no name changes nothing: proc sends
// to no such node.
// Guards I07.
func TestNamelessMember(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		mem := &members{up: []proc.Member{selected("")}}
		ra := run(t, a, moq.Config{Membership: mem, Select: takesSelected})
		synctest.Wait()
		wantPeers(t, a, ra, "")
	})
}
