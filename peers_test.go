package moq_test

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"
	"google.golang.org/protobuf/types/known/wrapperspb"

	"braid.services/proc"
	"braid.services/proc/proctest"

	"braid.services/moq"
	moqv1 "braid.services/moq/proto/braid/moq/v1"
)

// A node that cannot be reached has its advertisements dropped, and is
// asked again, less often each time, until it answers.
// Guards I02.
func TestUnreachable(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		nw := newNetwork()
		// b's relay first, so a's first hello finds it: a loss then would
		// double the waits below.
		rb := start(t, nw, b, "b", "a")
		ra := start(t, nw, a, "a", "b")
		announce(t, connect(t, ra), "room", "a")
		announce(t, connect(t, rb), "room", "b")
		synctest.Wait()
		advertised(t, ra, "a /room/a", "b /room/b")

		c.Partition("a", "b")
		synctest.Wait()
		advertised(t, ra, "a /room/a")
		advertised(t, rb, "b /room/b")
		wantPeers(t, a, ra, "b unreachable")
		time.Sleep(3500 * time.Millisecond) // asked again at 1s and 3s, in vain
		synctest.Wait()
		wantPeers(t, a, ra, "b unreachable")
		c.Heal("a", "b")
		time.Sleep(4 * time.Second) // and at 7s
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		advertised(t, ra, "a /room/a", "b /room/b")
		advertised(t, rb, "a /room/a", "b /room/b")

		// A courier that lasted longer than the wait before it starts the
		// count over: the next loss waits a Retry again.
		time.Sleep(10 * time.Second)
		c.Partition("a", "b")
		synctest.Wait()
		c.Heal("a", "b")
		time.Sleep(1500 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
	})
}

// A node that runs no moq process is absent, and asked again, less often
// each time; a node that said hello first, and is not asked, is forgotten
// with its process.
func TestAbsent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c")
		a := c.Node("a")
		nw := newNetwork()
		ra := start(t, nw, a, "a", "b")
		synctest.Wait()
		wantPeers(t, a, ra, "b absent")
		rb := start(t, nw, c.Node("b"), "b") // asks no one
		synctest.Wait()
		wantPeers(t, a, ra, "b absent")
		time.Sleep(time.Second) // a asks again
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		rc := start(t, nw, c.Node("c"), "c", "a")
		announce(t, connect(t, rc), "room", "c")
		synctest.Wait()
		wantPeers(t, a, ra, "b synced, c synced")
		advertised(t, ra, "c /room/c")
		wantPeers(t, c.Node("b"), rb, "a synced")
		exit(t, c.Node("c"), rc.PID())
		wantPeers(t, a, ra, "b synced")
		advertised(t, ra)
		exit(t, c.Node("b"), rb.PID())
		wantPeers(t, a, ra, "b absent")
	})
}

// A moq process ignores what does not come from where it should.
// Guards I02, I10.
func TestStrays(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, log := logged(t, "a", "b", "c", "d")
		a, b, cn := c.Node("a"), c.Node("b"), c.Node("c")
		nw := newNetwork()
		ra, rb := start(t, nw, a, "a", "b", "c"), start(t, nw, b, "b", "a")
		announce(t, connect(t, rb), "room", "b")
		synctest.Wait()
		unchanged := func(what string) {
			t.Helper()
			synctest.Wait()
			wantPeers(t, a, ra, "b synced, c absent")
			advertised(t, ra, "b /room/b")
		}
		x := &moqv1.Namespace{Prefix: [][]byte{[]byte("x")}}

		tell(t, a, ra.PID(), wrapperspb.Int64(1))
		if _, err := proc.AddrOf[proto.Message](ra.PID()).Call[*emptypb.Empty](t.Context(), a, wrapperspb.Int64(1)); !errors.Is(err, proc.ErrType) {
			t.Fatalf("a call of another type: %v", err)
		}
		if _, err := proc.AddrOf[proto.Message](ra.PID()).Call[*emptypb.Empty](t.Context(), b, wrapperspb.Int64(1)); !errors.Is(err, proc.ErrType) {
			t.Fatalf("a call of another type, from another node: %v", err)
		}
		hello(t, a, ra.PID(), proc.PID{})
		unchanged("a hello from its own node")
		before := couriers(a)
		hello(t, b, ra.PID(), proc.PID{Node: "c", Incarnation: rb.PID().Incarnation + 1, ID: 1})
		unchanged("a hello naming another node's process")
		if after := couriers(a); !slices.Equal(before, after) {
			t.Fatalf("a hello naming another node's process replaced a courier: %v, then %v", before, after)
		}
		tell(t, a, ra.PID(), &moqv1.Found{Process: rb.PID().Proto()})
		tell(t, a, ra.PID(), &moqv1.Lost{Reason: proc.ReasonNoConnection})
		unchanged("a Found and a Lost from no courier")
		tell(t, cn, ra.PID(), &moqv1.Sync{First: true, Endpoint: "c", Namespaces: []*moqv1.Namespace{x}})
		tell(t, cn, ra.PID(), &moqv1.Update{PublishedNamespaces: []*moqv1.Namespace{x}})
		unchanged("a Sync and an Update from a node that runs no moq process, asked again")
		tell(t, b, ra.PID(), &moqv1.Sync{Namespaces: []*moqv1.Namespace{x}})
		unchanged("a part of a Sync whose start a did not take")
		tell(t, c.Node("d"), ra.PID(), &moqv1.Update{PublishedNamespaces: []*moqv1.Namespace{x}})
		tell(t, a, ra.PID(), &moqv1.Update{PublishedNamespaces: []*moqv1.Namespace{x}})
		unchanged("an Update from a node it never heard of, asked and forgotten, and one from its own")
		tell(t, a, ra.PID(), &moqv1.MemberEvent{Node: "b", Up: false})
		tell(t, b, ra.PID(), &moqv1.MemberEvent{Node: "x", Up: true})
		tell(t, a, ra.PID(), &moqv1.Listing{})
		tell(t, b, ra.PID(), &moqv1.Retry{Node: "b"})
		tell(t, b, ra.PID(), &moqv1.Flush{})
		unchanged("membership news, a retry and a flush from strangers")
		tell(t, a, ra.PID(), &moqv1.Retry{})
		tell(t, a, ra.PID(), &moqv1.Retry{Node: "b", Seq: 7})
		unchanged("retries from its node that no wait sent")
		time.Sleep(time.Second)
		synctest.Wait()
		if strings.Contains(log.String(), moq.MembershipLabel) || strings.Contains(log.String(), "Membership watch") {
			t.Fatalf("a membership watch, with no Membership:\n%s", log)
		}
		tell(t, a, couriers(a)[0], &moqv1.Update{PublishedNamespaces: []*moqv1.Namespace{x}})
		synctest.Wait()
		advertised(t, rb, "b /room/b")

		// An Update from b's node, which b's courier did not send, changes
		// nothing.
		tell(t, b, ra.PID(), &moqv1.Update{UnpublishedNamespaces: []*moqv1.Namespace{{Prefix: [][]byte{[]byte("room"), []byte("b")}}}})
		unchanged("an Update over no courier")

		// A retry of a sequence no wait has, and a write from c, leave the
		// wait: c, which runs a moq process now, is asked once the wait is
		// over.
		start(t, nw, cn, "c")
		tell(t, a, ra.PID(), &moqv1.Retry{Node: "c"})
		tell(t, cn, ra.PID(), &moqv1.Update{})
		unchanged("a retry of another sequence, and a write from c")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		wantPeers(t, a, ra, "b synced, c synced")
	})
}

// A moq process keeps up with a peer whose courier ends, whose process
// says hello anew, and whose process is not the one it watched.
func TestReplaced(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a, b := c.Node("a"), c.Node("b")
		nw := newNetwork()
		rb := start(t, nw, b, "b", "a")
		ra := start(t, nw, a, "a", "b")
		announce(t, connect(t, rb), "room", "b")
		synctest.Wait()

		// a's courier ends without a word: b is asked again a Retry later.
		exit(t, a, couriers(a)[0])
		wantPeers(t, a, ra, "b unreachable")
		time.Sleep(time.Second)
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		advertised(t, ra, "b /room/b")

		// A hello from an older process than the one a's courier reaches
		// changes nothing.
		before := couriers(a)
		hello(t, b, ra.PID(), proc.PID{Node: "b", Incarnation: rb.PID().Incarnation})
		synctest.Wait()
		if after := couriers(a); !slices.Equal(before, after) {
			t.Fatalf("a stale hello replaced a's courier: %v, then %v", before, after)
		}

		// A hello from a process a's courier does not reach: a reaches it
		// anew.
		other := idle(t, b)
		hello(t, b, ra.PID(), other)
		synctest.Wait()
		if after := couriers(a); len(after) != 1 || slices.Equal(before, after) {
			t.Fatalf("a hello from a newer process: couriers %v, then %v", before, after)
		}
		wantPeers(t, a, ra, "b synced")
		advertised(t, ra, "b /room/b")

		// A Sync, from a process of b's newer than the courier the last one
		// came over, names a process that is not the one a's courier
		// watches: when that one goes, a looks again, and finds none.
		sender(t, b)(ra.PID(), &moqv1.Sync{Process: other.Proto(), First: true})
		exit(t, b, rb.PID())
		wantPeers(t, a, ra, "b absent")
		advertised(t, ra)
	})
}

// A long Sync, and a long Update, come in parts; a node with no endpoint
// advertises nothing to the others, and dials them all the same.
// Guards I08.
func TestPartsAndNoEndpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		defer moq.SetBudget(40)()
		c := proctest.New(t, "a", "b")
		nw := newNetwork()
		ra := start(t, nw, c.Node("a"), "a")
		pub := connect(t, ra)
		for _, room := range []string{"1", "2", "3"} {
			announce(t, pub, "room", room)
		}
		rb := run(t, c.Node("b"), moq.Config{Peers: []string{"a"}, Dial: nw.dial})
		announce(t, connect(t, rb), "room", "b")
		synctest.Wait()
		advertised(t, rb, "a /room/1", "a /room/2", "a /room/3", "b /room/b")
		advertised(t, ra, "a /room/1", "a /room/2", "a /room/3")

		for _, room := range []string{"4", "5", "6"} {
			announce(t, pub, "room", room)
		}
		synctest.Wait()
		advertised(t, rb, "a /room/1", "a /room/2", "a /room/3", "a /room/4", "a /room/5", "a /room/6", "b /room/b")

		if _, err := moq.Dial(t.Context(), ra, moq.RelayAddr(c.Node("b").ID())); err == nil {
			t.Fatal("a dialed b, which has no endpoint")
		}
		if _, err := moq.Dial(t.Context(), rb, moq.RelayAddr(proc.NodeID{Name: "a", Incarnation: c.Node("a").ID().Incarnation + 1})); err == nil {
			t.Fatal("b dialed a relay of an incarnation of a's it does not know")
		}
		conn, err := moq.Dial(t.Context(), rb, moq.RelayAddr(c.Node("a").ID()))
		if err != nil {
			t.Fatalf("b dialed a: %v", err)
		}
		_ = conn.CloseWithError(0, "")
	})
}

// A node that cannot dial serves what its own program publishes, and only
// that.
func TestNoDial(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		nw := newNetwork()
		ra := start(t, nw, c.Node("a"), "a")
		rb := run(t, c.Node("b"), moq.Config{Peers: []string{"a"}})
		pub := connect(t, ra)
		announce(t, pub, "video")
		publish(t, pub, "cam1", "video")
		synctest.Wait()
		advertised(t, rb, "a /video", "a /video cam1 ")
		if _, err := moq.Dial(t.Context(), rb, moq.RelayAddr(c.Node("a").ID())); err == nil {
			t.Fatal("b dialed a with no Dial")
		}
		_, err := connect(t, rb).Subscribe(t.Context(), subscription("cam1", "video"))
		if err == nil {
			t.Fatal("b subscribed to a's track with no Dial")
		}
	})
}

// A hello that comes while the courier to its node is still asking counts
// once that courier is done: b's policy holds a's first hello until then.
// If the hello fails, b has a moq process now, and is asked again at once;
// if it finds an older process than the one that said hello, that one is
// reached.
// Guards I03.
func TestHelloWhileAsking(t *testing.T) {
	for _, tc := range []struct {
		name   string
		refuse bool
	}{{"refused", true}, {"older process", false}} {
		refuse := tc.refuse
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				gate := make(chan struct{})
				open := sync.OnceFunc(func() { close(gate) })
				defer open() // a failure before the gate opens leaves no link stuck
				var first atomic.Bool
				hold := proctest.WithConfig(func(name string, cfg *proc.Config) {
					if name != "b" {
						return
					}
					cfg.Admit = func(context.Context, proc.NodeID) (proc.Policy, error) {
						return func(op proc.Op, to string) bool {
							if op == proc.OpCall && to == moq.Name && first.CompareAndSwap(false, true) {
								<-gate
								return !refuse
							}
							return true
						}, nil
					}
				})
				c := proctest.NewWith(t, []proctest.Option{hold}, "a", "b")
				a, b := c.Node("a"), c.Node("b")
				nw := newNetwork()
				var rb *moq.Relay
				if !refuse {
					rb = start(t, nw, b, "b")
				}
				ra := start(t, nw, a, "a", "b")
				announce(t, connect(t, ra), "room", "a")
				synctest.Wait()
				begun, asking := time.Now(), couriers(a)
				if refuse {
					rb = start(t, nw, b, "b", "a")
				} else {
					// A newer process than the one a's courier is about to
					// find. Its answer comes back once the gate opens.
					newer := idle(t, b)
					go func() {
						_, _ = proc.AddrOf[proto.Message](ra.PID()).Call[*moqv1.Hello](t.Context(), b, &moqv1.Hello{Process: newer.Proto()})
					}()
				}
				synctest.Wait()
				open()
				synctest.Wait()
				wantPeers(t, a, ra, "b synced")
				advertised(t, rb, "a /room/a")
				if now := couriers(a); len(now) != 1 || slices.Equal(now, asking) {
					t.Fatalf("couriers %v, then %v: b not asked again", asking, now)
				}
				if waited := time.Since(begun); waited != 0 {
					t.Fatalf("waited %v: a timeout, not the policy, ended the hello", waited)
				}
			})
		})
	}
}

// A hello from an older incarnation of a forgotten node changes nothing,
// though only the node's wait knows the newer: here b restarts, is
// forgotten as its new process ends, and runs one that asks no one.
func TestForgottenOlderHello(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		a := c.Node("a")
		nw := newNetwork()
		ra := start(t, nw, a, "a")
		old := start(t, nw, c.Node("b"), "b", "a")
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		c.Kill("b")
		c.Restart("b")
		b := c.Node("b")
		rb := start(t, nw, b, "b", "a")
		synctest.Wait()
		wantPeers(t, a, ra, "b synced")
		exit(t, b, rb.PID())
		wantPeers(t, a, ra, "")
		start(t, nw, b, "b") // asks no one
		hello(t, b, ra.PID(), old.PID())
		synctest.Wait()
		wantPeers(t, a, ra, "")
	})
}

// A node forgotten long ago, which says hello, starts its count of losses
// over: here c's process ends, and c says hello again 40s later; when it
// ends again, a waits a Retry, not two.
func TestLongForgotten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		nw := newNetwork()
		ra := start(t, nw, a, "a")
		rc := start(t, nw, cn, "c", "a")
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")
		exit(t, cn, rc.PID())
		wantPeers(t, a, ra, "")
		time.Sleep(40 * time.Second)
		rc = start(t, nw, cn, "c", "a")
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")
		exit(t, cn, rc.PID())
		wantPeers(t, a, ra, "")
	})
}

// holding makes a cluster of names, and hold, which has the next message of
// kind that a courier on node sends wait d before it goes, so that it comes
// after what follows it. The test ends once every hold begun has, and
// drops the rest, so that none blocks the cluster's stop.
func holding(t *testing.T, names ...string) (*proctest.Cluster, func(node string, kind proto.Message, d time.Duration)) {
	var mu sync.Mutex
	holds := map[string]time.Duration{}
	var last time.Time // when the last hold begun ends
	key := func(node string, kind proto.Message) string { return node + " " + string(proto.MessageName(kind)) }
	c := proctest.NewWith(t, []proctest.Option{proctest.WithHooks(proc.Hooks{OnSend: func(s proc.SendInfo, md proc.Metadata) (proc.Metadata, proc.Done) {
		if s.FromLabel != moq.CourierLabel {
			return md, nil
		}
		mu.Lock()
		d, ok := holds[key(s.From.Node, s.Body)]
		delete(holds, key(s.From.Node, s.Body))
		if end := time.Now().Add(d); end.After(last) {
			last = end
		}
		mu.Unlock()
		if ok {
			time.Sleep(d)
		}
		return md, nil
	}})}, names...)
	t.Cleanup(func() {
		mu.Lock()
		clear(holds)
		end := last
		mu.Unlock()
		time.Sleep(time.Until(end))
	})
	return c, func(node string, kind proto.Message, d time.Duration) {
		mu.Lock()
		defer mu.Unlock()
		holds[key(node, kind)] = d
	}
}

// An Update a moq process sent before it ended, which comes after its
// successor's Sync, changes nothing: the successor does not advertise
// what it said.
func TestUpdateOfAnEndedProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		nw := newNetwork()
		ra, rc := start(t, nw, a, "a", "c"), start(t, nw, cn, "c", "a")
		synctest.Wait()
		hold("c", &moqv1.Update{}, time.Minute)
		announce(t, connect(t, rc), "room", "c")
		synctest.Wait()
		exit(t, cn, rc.PID())
		start(t, nw, cn, "c", "a")
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")
		time.Sleep(time.Minute)
		synctest.Wait()
		advertised(t, ra)
	})
}

// A Sync over a courier older than the one the last Sync came over changes
// nothing: here the courier of c's ended process.
func TestSyncOfAnEndedProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		nw := newNetwork()
		rc := start(t, nw, cn, "c")
		announce(t, connect(t, rc), "room", "c")
		synctest.Wait()
		hold("c", &moqv1.Sync{}, time.Minute)
		ra := start(t, nw, a, "a", "c")
		synctest.Wait()
		exit(t, cn, rc.PID())
		start(t, nw, cn, "c", "a")
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")
		time.Sleep(time.Minute)
		synctest.Wait()
		advertised(t, ra)
		wantPeers(t, a, ra, "c synced")
	})
}

// A courier that cannot send ends, and the node it is to is asked again:
// here a's Sync is larger than a link takes, as a budget too large lets it
// be.
// Guards I03.
func TestCourierCannotSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		defer moq.SetBudget(1 << 20)()
		small := proctest.WithConfig(func(name string, cfg *proc.Config) { cfg.MaxMessageSize = 64 << 10 })
		c := proctest.NewWith(t, []proctest.Option{small}, "a", "b")
		nw := newNetwork()
		ra := start(t, nw, c.Node("a"), "a")
		pub := connect(t, ra)
		for i := range 20 {
			announce(t, pub, "room", strings.Repeat("x", 4000), strconv.Itoa(i))
		}
		rb := start(t, nw, c.Node("b"), "b", "a")
		synctest.Wait()
		wantPeers(t, c.Node("a"), ra, "b unreachable")
		advertised(t, rb)
	})
}

// A moq process that ends stops its waits: nothing it timed reaches it
// after.
// Guards I09.
func TestEndStopsWaits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var late atomic.Int32
		hooks := proctest.WithHooks(proc.Hooks{OnDeadLetter: func(_, _ proc.PID, body proto.Message, _ string) {
			if _, ok := body.(*moqv1.Retry); ok {
				late.Add(1)
			}
		}})
		c := proctest.NewWith(t, []proctest.Option{hooks}, "a", "b")
		a := c.Node("a")
		mem := &members{}
		ra := run(t, a, moq.Config{Peers: []string{"b"}, Membership: mem}) // b runs no moq process: a waits to ask again
		synctest.Wait()
		wantPeers(t, a, ra, "b absent")
		mem.end(nil) // the watch ends: a waits to watch again
		synctest.Wait()
		exit(t, a, ra.PID())
		time.Sleep(time.Minute)
		synctest.Wait()
		if n := late.Load(); n != 0 {
			t.Fatalf("%d retries reached the ended process", n)
		}
	})
}

// A write that a forgotten node's ended process sent, and that comes late,
// changes nothing: here c's withdrawal, which its courier carries, comes
// after the end of c's process, which a's courier sees.
func TestLateWriteOfAnEndedProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		nw := newNetwork()
		ra := start(t, nw, a, "a")
		rc := start(t, nw, cn, "c", "a")
		announce(t, connect(t, rc), "room", "c")
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")
		hold("c", &moqv1.Update{}, 500*time.Millisecond)
		exit(t, cn, rc.PID())
		wantPeers(t, a, ra, "")
		advertised(t, ra)
		time.Sleep(500 * time.Millisecond)
		synctest.Wait()
		wantPeers(t, a, ra, "")
		if got := couriers(a); len(got) != 0 {
			t.Fatalf("a asks c again: couriers %v", got)
		}
	})
}

// A first Sync of an ended process that comes late, while a's next courier
// to its node runs, changes nothing: here c's process resends its Sync, held
// past its end, and its withdrawal longer, while a's courier reaches c's next
// process, whose Sync is held longer still.
func TestLateSyncOfAnEndedProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		nw := newNetwork()
		rc := start(t, nw, cn, "c")
		announce(t, connect(t, rc), "room", "1")
		ra := start(t, nw, a, "a", "c")
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")
		advertised(t, ra, "c /room/1")

		hold("c", &moqv1.Sync{}, 3*time.Second)
		hold("c", &moqv1.Update{}, time.Minute)
		exit(t, a, couriers(a)[0]) // asked again at 1s: c resends its Sync, held
		time.Sleep(time.Second)
		synctest.Wait()
		exit(t, cn, rc.PID())
		wantPeers(t, a, ra, "c absent")
		start(t, nw, cn, "c")
		hold("c", &moqv1.Sync{}, 10*time.Second)
		time.Sleep(4 * time.Second) // asked again at 3s, c's next process found; the first Sync comes at 4s
		synctest.Wait()
		if len(couriers(a)) != 1 {
			t.Fatalf("couriers %v, want the one to c's next process", couriers(a))
		}
		advertised(t, ra)
	})
}

// The same, where the late Sync comes over a courier newer than the one
// the last came over: c's process, which pins a, asks it anew.
func TestLateSyncOverANewerCourier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, hold := holding(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		nw := newNetwork()
		ra := start(t, nw, a, "a", "c")
		rc := start(t, nw, cn, "c", "a")
		announce(t, connect(t, rc), "room", "1")
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")
		advertised(t, ra, "c /room/1")

		hold("c", &moqv1.Sync{}, 3*time.Second)
		hold("c", &moqv1.Update{}, time.Minute)
		exit(t, cn, couriers(cn)[0]) // c asks a again at 1s, and resends its Sync, held
		time.Sleep(1500 * time.Millisecond)
		synctest.Wait()
		exit(t, cn, rc.PID())
		hold("c", &moqv1.Sync{}, 10*time.Second)
		start(t, nw, cn, "c", "a")
		time.Sleep(3500 * time.Millisecond) // the first Sync comes at 4s
		synctest.Wait()
		advertised(t, ra)
	})
}

// A Sync over a courier older than the one the last Sync came over changes
// nothing, and the Updates over the newer one still count: here one from a
// process of c's older than its courier to a, as a courier that c's process
// replaced would send it.
// Guards I02.
func TestSyncOverAnOlderCourier(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "c")
		a, cn := c.Node("a"), c.Node("c")
		nw := newNetwork()
		early := sender(t, cn)
		rc := start(t, nw, cn, "c") // first, as it asks for nobody: a would wait to ask it again
		ra := start(t, nw, a, "a", "c")
		pub := connect(t, rc)
		announce(t, pub, "room", "1")
		synctest.Wait()
		wantPeers(t, a, ra, "c synced")

		early(ra.PID(), &moqv1.Sync{
			Process: rc.PID().Proto(), Endpoint: "c", First: true,
			Namespaces: []*moqv1.Namespace{{Prefix: [][]byte{[]byte("room"), []byte("x")}}},
		})
		synctest.Wait()
		announce(t, pub, "room", "2")
		synctest.Wait()
		advertised(t, ra, "c /room/1", "c /room/2")
	})
}
