package moq_test

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/relay"
	"github.com/floatdrop/moq-go/pkg/relay/discovery"

	"braid.services/proc/proctest"

	"braid.services/moq"
)

// A track published at one node reaches a subscriber at another.
func TestTrackAcrossNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, _, rs := cluster(t)
		pub := connect(t, rs["a"])
		announce(t, pub, "video")
		cam := publish(t, pub, "cam1", "video")
		synctest.Wait()

		sub := connect(t, rs["b"])
		subscribe(t, sub, "cam1", []string{"video"})
		got := reads(t, sub)
		write(t, cam, 0, "x", "y", "z")
		is(t, "objects at b", <-got, []string{"x", "y", "z"})
	})
}

// A namespace published at one node is announced to a SUBSCRIBE_NAMESPACE
// holder at another, and so is its end.
func TestNamespaceAcrossNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, _, rs := cluster(t)
		seen := namespaces(t, connect(t, rs["b"]), "room")
		room := announce(t, connect(t, rs["a"]), "room", "42")
		synctest.Wait()
		is(t, "announced at b", <-seen, "+/42")
		for _, r := range rs {
			advertised(t, r, "a /room/42") // b's relay announces it, and advertises nothing
		}

		if err := room.Close(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		is(t, "ended at b", <-seen, "-/42")
	})
}

// What a killed node advertised is dropped on the others.
func TestKilledNodeDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		seen := namespaces(t, connect(t, rs["b"]), "room")
		announce(t, connect(t, rs["a"]), "room", "42")
		synctest.Wait()
		is(t, "announced at b", <-seen, "+/42")

		c.Kill("a")
		synctest.Wait()
		is(t, "dropped at b", <-seen, "-/42")
		is(t, "a at b", inspect(t, c.Node("b"), rs["b"])["peer a"], "unreachable")
	})
}

// A subscriber that comes before the track's publisher is held by
// RENDEZVOUS_TIMEOUT until the track's namespace is published at another
// node.
func TestRendezvousAcrossNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, _, rs := cluster(t)
		sub := connect(t, rs["b"])
		subscribed := make(chan error, 1)
		go func() {
			_, err := sub.Subscribe(t.Context(), &message.Subscribe{
				Namespace: ns("room", "42"), Name: []byte("audio"),
				Parameters: message.Parameters{message.RendezvousTimeoutParam(time.Minute)},
			})
			subscribed <- err
		}()
		synctest.Wait()
		select {
		case err := <-subscribed:
			t.Fatalf("Subscribe returned before a publisher came: %v", err)
		default:
		}

		pub := connect(t, rs["a"])
		announce(t, pub, "room", "42")
		audio := publish(t, pub, "audio", "room", "42")
		synctest.Wait()
		if err := <-subscribed; err != nil {
			t.Fatal(err)
		}
		got := reads(t, sub)
		write(t, audio, 0, "x")
		is(t, "objects at b", <-got, []string{"x"})
	})
}

// A node that comes back, as a newer incarnation, is dialed at its new
// endpoint.
func TestRestartAtNewEndpoint(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, nw, rs := cluster(t)
		c.Kill("a")
		synctest.Wait()
		ra := start(t, nw, c.Restart("a"), "a2", "b", "c")
		synctest.Wait()
		is(t, "a at b", inspect(t, c.Node("b"), rs["b"])["peer a"], "synced")

		pub := connect(t, ra)
		announce(t, pub, "video")
		cam := publish(t, pub, "cam1", "video")
		synctest.Wait()
		sub := connect(t, rs["b"])
		subscribe(t, sub, "cam1", []string{"video"})
		got := reads(t, sub)
		write(t, cam, 0, "x")
		is(t, "objects at b", <-got, []string{"x"})
		is(t, "dials of a's old endpoint", nw.dialed("a"), 0)
		is(t, "dials of a2", nw.dialed("a2"), 1)
	})
}

// A node that crashes, and comes back at another endpoint, is a new relay
// to the others: b subscribes over a new session, not over the one it kept
// to a's old relay, which a cut leaves open and silent.
func TestCrashedPeerSession(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, nw, rs := cluster(t)
		pub := connect(t, rs["a"])
		announce(t, pub, "video")
		cam := publish(t, pub, "cam1", "video")
		synctest.Wait()
		sub := connect(t, rs["b"])
		subscribe(t, sub, "cam1", []string{"video"})
		got := reads(t, sub)
		write(t, cam, 0, "x")
		is(t, "objects at b, before", <-got, []string{"x"})

		nw.cut(t, "a")
		c.Kill("a")
		synctest.Wait()
		ra := start(t, nw, c.Restart("a"), "a2", "b", "c")
		pub = connect(t, ra)
		announce(t, pub, "video")
		cam = publish(t, pub, "cam2", "video")
		synctest.Wait()
		subscribe(t, sub, "cam2", []string{"video"})
		got = reads(t, sub)
		write(t, cam, 0, "y")
		is(t, "objects at b, after", <-got, []string{"y"})
		is(t, "dials of a2", nw.dialed("a2"), 1)
	})
}

// A relay whose process is asked to exit withdraws what it advertised, and
// sends its sessions GOAWAY.
func TestExitWithdraws(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		nw := newNetwork()
		ra, err := moq.Start(c.Node("a"), moq.Config{
			Listener: nw.listen("a"), Endpoint: "a", Dial: nw.dial, Peers: []string{"b"},
			Relay: relay.Config{GoawayTimeout: time.Second, Logger: quiet},
		})
		if err != nil {
			t.Fatal(err)
		}
		rb := start(t, nw, c.Node("b"), "b", "a")
		synctest.Wait()
		seen := namespaces(t, connect(t, rb), "room")
		pub := connect(t, ra)
		goaway := make(chan struct{})
		pub.OnGoaway(func(*message.Goaway) { close(goaway) })
		announce(t, pub, "room", "42")
		synctest.Wait()
		is(t, "announced at b", <-seen, "+/42")

		if err := c.Node("a").Exit(t.Context(), ra.PID(), "bye"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		is(t, "withdrawn at b", <-seen, "-/42")
		<-goaway
		reason, err := c.Node("a").Wait(t.Context(), ra.PID())
		if err != nil {
			t.Fatal(err)
		}
		is(t, "exit reason", reason, "bye")
		synctest.Wait()
		is(t, "a at b", inspect(t, c.Node("b"), rb)["peer a"], "absent")
	})
}

// A node alone is a plain relay.
func TestAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		r, err := moq.Start(c.Node("a"), moq.Config{Relay: relay.Config{Logger: quiet}})
		if err != nil {
			t.Fatal(err)
		}
		pub := connect(t, r)
		announce(t, pub, "video")
		cam := publish(t, pub, "cam1", "video")
		sub := connect(t, r)
		subscribe(t, sub, "cam1", []string{"video"})
		got := reads(t, sub)
		write(t, cam, 0, "x", "y")
		is(t, "objects", <-got, []string{"x", "y"})
		info := inspect(t, c.Node("a"), r)
		is(t, "peers", info["peers"], "0")
		is(t, "sessions", info["sessions"], "2")
		is(t, "subscriptions", info["subscriptions"], "1")
		is(t, "namespaces", info["namespaces"], "1")
	})
}

func TestStartRefuses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		nw := newNetwork()
		for name, cfg := range map[string]moq.Config{
			"Discovery":   {Listener: nw.listen("d"), Relay: relay.Config{Discovery: discovery.NewMemoryStore()}},
			"RelayAddr":   {Listener: nw.listen("r"), Relay: relay.Config{RelayAddr: "x"}},
			"empty peer":  {Listener: nw.listen("p"), Peers: []string{"b", ""}},
			"no listener": {Endpoint: "a"},
		} {
			if _, err := moq.Start(n, cfg); err == nil {
				t.Errorf("%s: Start succeeded", name)
			}
			if cfg.Listener != nil {
				if _, err := cfg.Listener.Accept(t.Context()); !errors.Is(err, net.ErrClosed) {
					t.Errorf("%s: the listener of a Start that failed accepts: %v", name, err)
				}
			}
		}
		if _, err := moq.Start(n, moq.Config{Relay: relay.Config{Logger: quiet}}); err != nil {
			t.Fatal(err)
		}
		l := nw.listen("a")
		if _, err := moq.Start(n, moq.Config{Listener: l, Relay: relay.Config{Logger: quiet}}); err == nil {
			t.Error("a second Start on one node succeeded")
		}
		if _, err := l.Accept(t.Context()); !errors.Is(err, net.ErrClosed) {
			t.Errorf("the listener of a Start that failed accepts: %v", err)
		}
	})
}

// A track that subscribers at two other nodes take is fetched from its
// publisher's node by each, never through the other: a relay that carries
// a track it subscribed to upstream does not advertise its namespace.
func TestNoRelayThroughAnother(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, nw, rs := cluster(t)
		pub := connect(t, rs["a"])
		announce(t, pub, "video")
		cam := publish(t, pub, "cam1", "video")
		synctest.Wait()

		subB, subC := connect(t, rs["b"]), connect(t, rs["c"])
		subscribe(t, subB, "cam1", []string{"video"})
		synctest.Wait()
		subscribe(t, subC, "cam1", []string{"video"})
		gotB, gotC := reads(t, subB), reads(t, subC)
		write(t, cam, 0, "x")
		is(t, "objects at b", <-gotB, []string{"x"})
		is(t, "objects at c", <-gotC, []string{"x"})
		is(t, "dials of a", nw.dialed("a"), 2)
		is(t, "dials of b", nw.dialed("b"), 0)
		is(t, "dials of c", nw.dialed("c"), 0)
	})
}

// A relay whose listener fails ends its process, with the failure as its
// reason.
func TestListenerFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		r, err := moq.Start(c.Node("a"), moq.Config{Listener: failing{}, Relay: relay.Config{Logger: quiet}})
		if err != nil {
			t.Fatal(err)
		}
		reason, err := c.Node("a").Wait(t.Context(), r.PID())
		if err != nil {
			t.Fatal(err)
		}
		is(t, "exit reason", reason, "moq: relay: listener accept: no network")
	})
}

type failing struct{}

func (failing) Accept(context.Context) (session.Conn, error) { return nil, errors.New("no network") }
func (failing) Addr() net.Addr                               { return nil }
func (failing) Close() error                                 { return nil }

// Metrics that time the fanout queue still do, and the relay's own counts
// go on.
func TestQueueMetrics(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		m := &queued{}
		r, err := moq.Start(c.Node("a"), moq.Config{Relay: relay.Config{Logger: quiet, Metrics: m}})
		if err != nil {
			t.Fatal(err)
		}
		pub := connect(t, r)
		announce(t, pub, "video")
		cam := publish(t, pub, "cam1", "video")
		sub := connect(t, r)
		subscribe(t, sub, "cam1", []string{"video"})
		got := reads(t, sub)
		write(t, cam, 0, "x")
		is(t, "objects", <-got, []string{"x"})
		if m.dequeued.Load() == 0 {
			t.Fatal("ObjectDequeued never called")
		}
		is(t, "subscriptions", inspect(t, c.Node("a"), r)["subscriptions"], "1")
	})
}

type queued struct {
	relay.NopMetrics
	dequeued atomic.Int32
}

func (q *queued) ObjectDequeued(relay.TrackRef, bool, time.Time, time.Time) { q.dequeued.Add(1) }
