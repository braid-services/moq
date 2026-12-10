package moq_test

import (
	"math"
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

// countMute runs a process on n under the moq process's name that answers
// nothing, so that each Hello to it times out.
func countMute(t *testing.T, n *proc.Node) {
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

// A node that asked this one, and cannot be reached for long, is forgotten
// after its sixth loss in a row, not before, and asked again when it says
// hello again.
// Guards I03.
func TestAskerLostAndRevived(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		nw := newNetwork()
		ra := start(t, nw, a, "a")
		rb := start(t, nw, c.Node("b"), "b", "a")
		announce(t, connect(t, rb), "room", "b")
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		advertised(t, ra, "b /room/b")
		c.Partition("a", "b")
		synctest.Wait()
		wantPeers(t, a, ra, "b unreachable")
		advertised(t, ra)
		time.Sleep(20 * time.Second) // asked again at 1, 3, 7 and 15s, in vain
		synctest.Wait()
		wantPeers(t, a, ra, "b unreachable")
		time.Sleep(40 * time.Second) // and at 31s: forgotten
		synctest.Wait()
		wantPeers(t, a, ra, "")
		c.Heal("a", "b")
		time.Sleep(time.Minute) // b, which asks a, says hello again
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		advertised(t, ra, "b /room/b")
	})
}

// The first incarnation a courier finds is no newer one: the count of
// losses goes on. Here b, which runs no moq process, is absent three times,
// and starts one that ends as soon as a's courier finds it, at 7s; a asks
// again 8s later.
// Guards I03.
func TestFirstFoundKeepsCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		ra := run(t, a, moq.Config{Peers: []string{"b"}})
		time.Sleep(3500 * time.Millisecond) // asked at 0, 1s and 3s
		rb := run(t, b, moq.Config{})
		time.Sleep(3500 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		exit(t, b, rb.PID())
		run(t, b, moq.Config{})
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "b absent")
		time.Sleep(7 * time.Second)
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
	})
}

// A courier that finds a moq process of a newer incarnation than one known
// starts the count of losses over: here b's process ends, b is absent four
// times, restarts at 7.5s with a process that a's courier finds at 15s,
// before b's own Hello comes, and that process ends at once; a asks again
// 1s later, not 16s.
func TestFoundStartsCountOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "b")
		a := c.Node("a")
		rb := run(t, c.Node("b"), moq.Config{})
		ra := run(t, a, moq.Config{Peers: []string{"b"}})
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		exit(t, c.Node("b"), rb.PID()) // asked at 1s, 3s and 7s
		time.Sleep(7500 * time.Millisecond)
		c.Kill("b")
		c.Restart("b")
		b := c.Node("b")
		rb = run(t, b, moq.Config{})
		hold("b", &moqv1.Hello{}, 100*time.Millisecond)
		time.Sleep(7600 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		exit(t, b, rb.PID())
		run(t, b, moq.Config{})
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
	})
}

// A hello during a node's wait asks it at once, and a loss then counts as
// the next in a row: here b runs no moq process when it says hello, 0.5s
// into its 1s wait, and starts one at 0.6s, which a asks 2s after its loss.
func TestHelloKeepsCount(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		ra := run(t, a, moq.Config{Peers: []string{"b"}})
		synctest.Wait()
		wantPeers(t, a, ra, "b absent")
		time.Sleep(500 * time.Millisecond)
		hello(t, b, ra.PID(), proc.PID{})
		synctest.Wait()
		time.Sleep(100 * time.Millisecond)
		run(t, b, moq.Config{})
		time.Sleep(1400 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "b absent")
		time.Sleep(600 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
	})
}

// A hello from a newer incarnation of a node than one known starts its
// count of losses over: here d, which runs no moq process, says hello as
// its first incarnation, and has been lost eight times in a row when it
// restarts and says hello again at 10s; it starts a moq process then,
// which a asks 0.1s later, not 3.2s.
func TestHelloStartsCountOver(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "d")
		a := c.Node("a")
		ra := run(t, a, moq.Config{Peers: []string{"d"}, Retry: 100 * time.Millisecond})
		first := c.Node("d").PID().Incarnation
		hello(t, c.Node("d"), ra.PID(), proc.PID{Node: "d", Incarnation: first, ID: 1})
		time.Sleep(10 * time.Second)
		c.Kill("d")
		c.Restart("d")
		d := c.Node("d")
		hello(t, d, ra.PID(), proc.PID{Node: "d", Incarnation: d.PID().Incarnation, ID: 1})
		synctest.Wait()
		run(t, d, moq.Config{})
		time.Sleep(200 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "d synced")
	})
}

// A Retry too long to take 32 times is taken as the longest that can: here
// b runs no moq process, and says hello after its first loss; its next
// wait is that long, not none, so a's couriers say hello twice in all.
// Guards I03.
func TestLongestRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var hellos atomic.Int32
		gate := make(chan struct{})
		hooks := proctest.WithHooks(proc.Hooks{OnSend: func(s proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
			if _, ok := s.Body.(*moqv1.Hello); ok && s.FromLabel == moq.CourierLabel && hellos.Add(1) > 2 {
				<-gate // asked again at once: hold the rest until the test ends
			}
			return md, nil
		}})
		c := proctest.NewWith(t, []proctest.Option{hooks}, "a", "b")
		t.Cleanup(func() { close(gate) }) // before the cluster stops
		a, b := c.Node("a"), c.Node("b")
		ra := run(t, a, moq.Config{Peers: []string{"b"}, Retry: time.Duration(math.MaxInt64)})
		synctest.Wait()
		wantPeers(t, a, ra, "b absent")
		hello(t, b, ra.PID(), proc.PID{})
		synctest.Wait()
		if n := hellos.Load(); n != 2 {
			t.Fatalf("a's couriers said hello %d times, want 2", n)
		}
		wantPeers(t, a, ra, "b absent")
	})
}

// A courier replaced on a newer process's hello, which lasted longer than
// the wait before it, starts the count of losses over, as one lost does:
// here d is absent three times, then synced for 10s; its process ends, and
// a new one says hello before a's courier has its Lost; that one ends too,
// and d, lost once in a row, is asked again 1s later, not 8s.
// Guards I03.
func TestReplacedCourierOutlastsWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "d")
		a, d := c.Node("a"), c.Node("d")
		ra := run(t, a, moq.Config{Peers: []string{"d"}})
		time.Sleep(3500 * time.Millisecond) // asked at 0, 1s and 3s
		synctest.Wait()
		wantPeers(t, a, ra, "d absent")
		rd := run(t, d, moq.Config{})
		time.Sleep(4 * time.Second) // asked at 7s
		synctest.Wait()
		wantPeers(t, a, ra, "d synced")
		time.Sleep(10 * time.Second)
		hold("a", &moqv1.Lost{}, time.Minute)
		exit(t, d, rd.PID())
		rd = run(t, d, moq.Config{Peers: []string{"a"}})
		synctest.Wait()
		wantPeers(t, a, ra, "d synced")
		exit(t, d, rd.PID())
		run(t, d, moq.Config{})
		time.Sleep(1100 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "d synced")
	})
}

// A courier that lasted longer than the wait before it starts the count of
// losses over when its node is forgotten too: here d is absent three
// times, then synced for 10s, then reported gone; its process ends, and it
// is reported up again, and asked 1s after its loss, not 8s.
// Guards I03.
func TestForgottenCourierOutlastsWait(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "d")
		a, d := c.Node("a"), c.Node("d")
		up := selected("d")
		up.Incarnation = d.PID().Incarnation
		mem := &members{up: []proc.Member{up}}
		ra := run(t, a, moq.Config{Membership: mem, Select: takesSelected})
		time.Sleep(3500 * time.Millisecond) // asked at 0, 1s and 3s
		synctest.Wait()
		wantPeers(t, a, ra, "d absent")
		rd := run(t, d, moq.Config{})
		time.Sleep(4 * time.Second) // asked at 7s
		synctest.Wait()
		wantPeers(t, a, ra, "d synced")
		time.Sleep(10 * time.Second)
		mem.emit(up, false)
		synctest.Wait()
		wantPeers(t, a, ra, "")
		exit(t, d, rd.PID())
		mem.emit(up, true)
		synctest.Wait()
		wantPeers(t, a, ra, "d absent")
		run(t, d, moq.Config{})
		time.Sleep(time.Second)
		synctest.Wait()
		wantPeers(t, a, ra, "d synced")
	})
}

// A node lost before its courier lasted as long as the wait before it
// waits twice as long: here b's moq process ends as soon as a's courier
// finds it.
func TestShortCouriers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		rb := run(t, b, moq.Config{})
		ra := run(t, a, moq.Config{Peers: []string{"b"}})
		synctest.Wait()
		exit(t, b, rb.PID()) // asked again in 1s
		rb = run(t, b, moq.Config{})
		time.Sleep(time.Second)
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		exit(t, b, rb.PID()) // its courier lasted no time: asked again in 2s
		run(t, b, moq.Config{})
		time.Sleep(1500 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "b absent")
		time.Sleep(time.Second)
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
	})
}

// The waits of nodes whose couriers each wait out their Hello are not
// dropped as over for long, by their own losses or each other's, so they
// grow: here b and c each take 10s a courier, and wait 0.1s, 0.2s, 0.4s,
// 0.8s and 1.6s, so the sixth courier to each starts at 53.1s.
func TestSlowHellosBackOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c")
		a := c.Node("a")
		countMute(t, c.Node("b"))
		countMute(t, c.Node("c"))
		ra := run(t, a, moq.Config{Peers: []string{"b", "c"}, Retry: 100 * time.Millisecond})
		time.Sleep(52 * time.Second)
		synctest.Wait()
		wantPeers(t, a, ra, "b unreachable, c unreachable")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		wantPeers(t, a, ra, "b syncing, c syncing")
	})
}

// A Retry from a wait since dropped ends no later wait of the node: here b
// is forgotten, its wait dropped as d is lost at 6.3s, and b, asked in vain
// at 7s, waits again; the first wait's Retry, sent then, leaves it waiting.
// Guards I10.
func TestStaleRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "d")
		a, b := c.Node("a"), c.Node("b")
		ra := run(t, a, moq.Config{Peers: []string{"d"}, Retry: 100 * time.Millisecond})
		rb := run(t, b, moq.Config{Peers: []string{"a"}})
		synctest.Wait()
		wantPeers(t, a, ra, "b synced, d absent")
		exit(t, b, rb.PID())
		time.Sleep(7 * time.Second)
		tell(t, b, ra.PID(), &moqv1.Update{})
		synctest.Wait()
		run(t, b, moq.Config{})
		tell(t, a, ra.PID(), &moqv1.Retry{Node: "b", Seq: 1})
		tell(t, b, ra.PID(), &moqv1.Update{})
		synctest.Wait()
		wantPeers(t, a, ra, "b absent, d absent")
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "b synced, d absent")
	})
}

// Membership's news of a newer incarnation of a node replaces a courier
// that waits long on its Hello, and starts the count of losses over: here
// b's couriers each take 10s, and the news comes at 25s, as the third asks;
// the next, lost at 35s, waits 0.1s, not 0.4s.
// Guards I03, I07.
func TestHungCourierReplaced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		countMute(t, b)
		up := selected("b")
		up.Incarnation = b.PID().Incarnation
		mem := &members{up: []proc.Member{up}}
		ra := run(t, a, moq.Config{Membership: mem, Select: takesSelected, Retry: 100 * time.Millisecond})
		time.Sleep(25 * time.Second) // couriers at 0, 10.1s and 20.3s
		up.Incarnation++
		mem.emit(up, true)
		time.Sleep(10050 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "b unreachable")
		time.Sleep(100 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "b syncing")
	})
}
