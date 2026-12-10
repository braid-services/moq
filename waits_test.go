package moq_test

import (
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/proctest"

	"braid.services/moq"
	moqv1 "braid.services/moq/proto/braid/moq/v1"
)

// waitMute runs a process on n under the moq process's name that answers
// nothing, so that each Hello to it times out.
func waitMute(t *testing.T, n *proc.Node) {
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

// A node forgotten while its courier waits on its Hello was asked until it
// was forgotten: here Membership reports b gone at 25s, as a's third
// courier asks, and up again; the next courier, lost at 35s, waits 0.4s,
// not 0.1s.
// Guards I03.
func TestHungCourierForgotten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		waitMute(t, b)
		up := selected("b")
		up.Incarnation = b.PID().Incarnation
		mem := &members{up: []proc.Member{up}}
		ra := run(t, a, moq.Config{Membership: mem, Select: takesSelected, Retry: 100 * time.Millisecond})
		time.Sleep(25 * time.Second) // couriers at 0, 10.1s and 20.3s
		mem.emit(up, false)
		synctest.Wait()
		mem.emit(up, true)
		time.Sleep(10200 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "b unreachable")
	})
}

// A hello from an older incarnation of a node Membership reports gone
// changes nothing, though it was never lost.
// Guards I03.
func TestGoneOlderHello(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		old := c.Node("b").PID()
		c.Kill("b")
		c.Restart("b")
		b := c.Node("b")
		run(t, b, moq.Config{}) // asks no one
		up := selected("b")
		up.Incarnation = b.PID().Incarnation
		mem := &members{up: []proc.Member{up}}
		ra := run(t, a, moq.Config{Membership: mem, Select: takesSelected})
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		mem.emit(up, false)
		synctest.Wait()
		wantPeers(t, a, ra, "")
		hello(t, b, ra.PID(), proc.PID{Node: "b", Incarnation: old.Incarnation, ID: 1})
		synctest.Wait()
		wantPeers(t, a, ra, "")
	})
}

// A gone node's wait is dropped once over for 32 times Retry, as another
// node goes, so that waits do not pile up: a hello from b's older
// incarnation then asks b, as one from a node never known would.
// Guards I03.
func TestGoneWaitDropped(t *testing.T) {
	waitDropped(t, func(_ *testing.T, _ *proctest.Cluster, mem *members, uc proc.Member, _ *moq.Relay) {
		mem.emit(uc, false)
	}, "b synced")
}

// A gone node's wait is dropped too as another node is lost: here c's moq
// process ends.
// Guards I03.
func TestWaitDroppedOnLoss(t *testing.T) {
	waitDropped(t, func(t *testing.T, c *proctest.Cluster, _ *members, _ proc.Member, rc *moq.Relay) {
		exit(t, c.Node("c"), rc.PID())
	}, "b synced, c absent")
}

// waitDropped reports b gone, then, 3.3s later, has end end c, and wants
// a's peers once b's older incarnation says hello.
func waitDropped(t *testing.T, end func(t *testing.T, c *proctest.Cluster, mem *members, uc proc.Member, rc *moq.Relay), want string) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c")
		a := c.Node("a")
		old := c.Node("b").PID()
		c.Kill("b")
		c.Restart("b")
		b := c.Node("b")
		ub, uc := selected("b"), selected("c")
		ub.Incarnation, uc.Incarnation = b.PID().Incarnation, c.Node("c").PID().Incarnation
		run(t, b, moq.Config{})
		rc := run(t, c.Node("c"), moq.Config{})
		mem := &members{up: []proc.Member{ub, uc}}
		ra := run(t, a, moq.Config{Membership: mem, Select: takesSelected, Retry: 100 * time.Millisecond})
		synctest.Wait()
		wantPeers(t, a, ra, "b synced, c synced")
		mem.emit(ub, false)
		time.Sleep(3300 * time.Millisecond)
		end(t, c, mem, uc, rc)
		synctest.Wait()
		hello(t, b, ra.PID(), proc.PID{Node: "b", Incarnation: old.Incarnation, ID: 1})
		synctest.Wait()
		wantPeers(t, a, ra, want)
	})
}

// A forgotten node's wait outlasts another node's loss: here b, only
// answered, is forgotten as its moq process ends at 0.5s, to wait until
// 1.5s; d, which runs no moq process, is lost again at 1s; b writes at
// 1.1s, and is asked once its wait is over.
// Guards I03.
func TestForgottenWaitOutlastsOtherLosses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "d")
		a, b := c.Node("a"), c.Node("b")
		ra := run(t, a, moq.Config{Peers: []string{"d"}})
		rb := run(t, b, moq.Config{Peers: []string{"a"}})
		synctest.Wait()
		wantPeers(t, a, ra, "b synced, d absent")
		time.Sleep(500 * time.Millisecond)
		exit(t, b, rb.PID())
		wantPeers(t, a, ra, "d absent")
		run(t, b, moq.Config{}) // asks no one
		time.Sleep(600 * time.Millisecond)
		// From a process newer than the courier of b's that ended.
		sender(t, b)(ra.PID(), &moqv1.Update{})
		wantPeers(t, a, ra, "b absent, d absent")
		time.Sleep(500 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "b synced, d absent")
	})
}

// A node asked again only once its wait has been over for 32 times Retry
// starts its count of losses over. Here d, which runs no moq process,
// writes, and a asks it in vain, each time once its wait is over.
// Guards I02, I03.
func TestWaitsDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "d")
		a, d := c.Node("a"), c.Node("d")
		ra := run(t, a, moq.Config{})
		write := func() {
			t.Helper()
			tell(t, d, ra.PID(), &moqv1.Update{})
			synctest.Wait()
		}
		for _, wait := range []time.Duration{1, 2, 4} {
			write()
			wantPeers(t, a, ra, "")
			time.Sleep(wait * time.Second)
		}
		time.Sleep(40 * time.Second)
		write() // asked in vain again: 1s, not 8s, before a write counts
		run(t, d, moq.Config{})
		time.Sleep(1500 * time.Millisecond)
		write()
		wantPeers(t, a, ra, "d synced")
	})
}
