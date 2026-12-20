package moq_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/moqt/session/memconn"
	"github.com/floatdrop/moq-go/pkg/relay"
	"github.com/floatdrop/moq-go/pkg/relay/discovery"

	"braid.services/proc"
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
		is(t, "objects at b", next(t, got), []string{"x", "y", "z"})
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
		is(t, "announced at b", next(t, seen), "+/42")
		for _, r := range rs {
			advertised(t, r, "a /room/42") // b's relay announces it, and advertises nothing
		}

		if err := room.Close(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		is(t, "ended at b", next(t, seen), "-/42")
	})
}

// What a killed node advertised is dropped on the others.
func TestKilledNodeDropped(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		seen := namespaces(t, connect(t, rs["b"]), "room")
		announce(t, connect(t, rs["a"]), "room", "42")
		synctest.Wait()
		is(t, "announced at b", next(t, seen), "+/42")

		c.Kill("a")
		synctest.Wait()
		is(t, "dropped at b", next(t, seen), "-/42")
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
		is(t, "objects at b", next(t, got), []string{"x"})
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
		is(t, "objects at b", next(t, got), []string{"x"})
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
		is(t, "objects at b, before", next(t, got), []string{"x"})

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
		is(t, "objects at b, after", next(t, got), []string{"y"})
		is(t, "dials of a2", nw.dialed("a2"), 1)
	})
}

// A relay whose process is asked to exit withdraws what it advertised, and
// sends its sessions GOAWAY.
// Guards I06.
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
		is(t, "announced at b", next(t, seen), "+/42")

		if err := c.Node("a").Exit(t.Context(), ra.PID(), "bye"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		is(t, "withdrawn at b", next(t, seen), "-/42")
		next(t, goaway)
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
		is(t, "objects", next(t, got), []string{"x", "y"})
		info := inspect(t, c.Node("a"), r)
		is(t, "peers", info["peers"], "0")
		is(t, "sessions", info["sessions"], "2")
		is(t, "subscriptions", info["subscriptions"], "1")
		is(t, "namespaces", info["namespaces"], "1")
	})
}

// Guards I07.
func TestStartRefuses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		n := c.Node("a")
		nw := newNetwork()
		// accept is what l's Accept returns within a second: net.ErrClosed
		// at once, for a listener Start closed.
		accept := func(l relay.Listener) error {
			ctx, cancel := context.WithTimeout(t.Context(), time.Second)
			defer cancel()
			_, err := l.Accept(ctx)
			return err
		}
		for name, cfg := range map[string]moq.Config{
			"Discovery":     {Listener: nw.listen("d"), Relay: relay.Config{Discovery: discovery.NewMemoryStore()}},
			"RelayAddr":     {Listener: nw.listen("r"), Relay: relay.Config{RelayAddr: "x"}},
			"Dialer":        {Listener: nw.listen("x"), Relay: relay.Config{Dialer: nw.dialRelay}},
			"ReportedRelay": {Listener: nw.listen("m"), Relay: relay.Config{ReportedRelay: func(*session.Session) string { return "other" }}},
			"empty peer":    {Listener: nw.listen("p"), Peers: []string{"b", ""}},
			"no listener":   {Endpoint: "a"},
		} {
			if _, err := moq.Start(n, cfg); err == nil {
				t.Errorf("%s: Start succeeded", name)
			}
			if cfg.Listener != nil {
				if err := accept(cfg.Listener); !errors.Is(err, net.ErrClosed) {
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
		if err := accept(l); !errors.Is(err, net.ErrClosed) {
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
		is(t, "objects at b", next(t, gotB), []string{"x"})
		is(t, "objects at c", next(t, gotC), []string{"x"})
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

// Metrics that time the fanout queue still do, the relay's own counts go
// on, and both see sessions and subscriptions end.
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
		subscription := subscribe(t, sub, "cam1", []string{"video"})
		got := reads(t, sub)
		write(t, cam, 0, "x")
		is(t, "objects", next(t, got), []string{"x"})
		if m.dequeued.Load() == 0 {
			t.Fatal("ObjectDequeued never called")
		}
		counted := func(what string, sessions, subscriptions int) {
			t.Helper()
			info := inspect(t, c.Node("a"), r)
			is(t, what+", the relay's", []string{info["sessions"], info["subscriptions"]}, []int{sessions, subscriptions})
			is(t, what+", Metrics'", []int32{m.sessions.Load(), m.subscriptions.Load()}, []int{sessions, subscriptions})
		}
		counted("open", 2, 1)
		if err := subscription.Close(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		counted("the subscription closed", 2, 0)
		if err := sub.Close(0, "done"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		counted("the session closed", 1, 0)
	})
}

type queued struct {
	relay.NopMetrics
	dequeued                atomic.Int32
	sessions, subscriptions atomic.Int32 // open
}

func (q *queued) ObjectDequeued(relay.TrackRef, bool, time.Time, time.Time) { q.dequeued.Add(1) }
func (q *queued) SessionOpened(relay.Leg)                                   { q.sessions.Add(1) }
func (q *queued) SessionClosed(relay.Leg)                                   { q.sessions.Add(-1) }
func (q *queued) SubscriptionOpened(relay.TrackRef)                         { q.subscriptions.Add(1) }
func (q *queued) SubscriptionClosed(relay.TrackRef)                         { q.subscriptions.Add(-1) }

// A node that crashes and comes back with the same track is subscribed to
// anew: b's subscription over the session it kept to a's old relay, which
// a cut leaves open and silent, takes no new subscriber.
// Guards I08.
func TestCrashedPeerSameTrack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, nw, rs := cluster(t)
		pub := connect(t, rs["a"])
		announce(t, pub, "video")
		cam := publish(t, pub, "cam1", "video")
		synctest.Wait()
		old := connect(t, rs["b"])
		subscribe(t, old, "cam1", []string{"video"})
		got := reads(t, old)
		write(t, cam, 0, "x")
		is(t, "objects at b, before", next(t, got), []string{"x"})

		nw.cut(t, "a")
		c.Kill("a")
		synctest.Wait()
		ra := start(t, nw, c.Restart("a"), "a2", "b", "c")
		pub = connect(t, ra)
		announce(t, pub, "video")
		cam = publish(t, pub, "cam1", "video")
		synctest.Wait()
		sub := connect(t, rs["b"])
		subscribe(t, sub, "cam1", []string{"video"})
		got = reads(t, sub)
		write(t, cam, 1, "y") // its groups go on from the last
		is(t, "objects at b, after", next(t, got), []string{"y"})
	})
}

// A node that comes back closes the connections to its older relays only:
// c's subscription to b's track goes on as a crashes and comes back, of an
// incarnation newer than b's.
func TestCrashedPeerOthersKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, nw, rs := cluster(t)
		pub := connect(t, rs["b"])
		announce(t, pub, "video")
		cam := publish(t, pub, "cam1", "video")
		synctest.Wait()
		sub := connect(t, rs["c"])
		subscribe(t, sub, "cam1", []string{"video"})
		got := reads(t, sub)
		write(t, cam, 0, "x")
		is(t, "objects at c, before", next(t, got), []string{"x"})

		nw.cut(t, "a")
		c.Kill("a")
		a := c.Restart("a")
		if a.ID().Incarnation <= c.Node("b").ID().Incarnation {
			t.Fatalf("a came back as %v, not newer than b's %v", a.ID(), c.Node("b").ID())
		}
		start(t, nw, a, "a2", "a", "b", "c")
		synctest.Wait()
		got = reads(t, sub)
		write(t, cam, 1, "y")
		is(t, "objects at c, after", next(t, got), []string{"y"})
	})
}

// A node forgotten for so long that its wait went, then reported up again,
// keeps the connections to its relay: no newer incarnation of it runs.
// Here a's subscriber takes b's track throughout, and c's loss drops b's
// wait.
// Guards I01, I08.
func TestForgottenPeerKeepsConns(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c")
		nw := newNetwork()
		mem := &members{up: []proc.Member{selected("b"), selected("c")}}
		// First b and c, which ask for nobody: a would wait to ask them again.
		rb := start(t, nw, c.Node("b"), "b")
		start(t, nw, c.Node("c"), "c")
		ra := run(t, c.Node("a"), moq.Config{Dial: nw.dial, Membership: mem, Select: takesSelected})
		pub := connect(t, rb)
		announce(t, pub, "video")
		cam := publish(t, pub, "cam1", "video")
		synctest.Wait()
		sub := connect(t, ra)
		subscribe(t, sub, "cam1", []string{"video"})
		group := func(g uint64, payload string) {
			t.Helper()
			got := reads(t, sub)
			write(t, cam, g, payload)
			is(t, "objects at a", next(t, got), []string{payload})
		}
		group(0, "x")

		mem.emit(selected("b"), false)
		synctest.Wait()
		wantPeers(t, c.Node("a"), ra, "c synced")
		time.Sleep(time.Minute)
		mem.emit(selected("c"), false)
		synctest.Wait()
		group(1, "y")
		mem.emit(selected("b"), true)
		synctest.Wait()
		wantPeers(t, c.Node("a"), ra, "b synced")
		group(2, "z")
	})
}

// A dial that a newer incarnation of its node overtakes is closed, and
// fails: no relay answers at the incarnation it was to reach.
func TestDialOvertaken(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		nw := newNetwork()
		start(t, nw, c.Node("a"), "a", "b")
		gate := make(chan struct{})
		var conn session.Conn
		rb, err := moq.Start(c.Node("b"), moq.Config{
			Peers: []string{"a"},
			Dial: func(context.Context, proc.NodeID, string) (session.Conn, error) {
				<-gate
				conn, _ = memconn.Pair(0)
				return conn, nil
			},
			Relay: relay.Config{Logger: quiet},
		})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		dialed := make(chan error, 1)
		go func() {
			_, err := moq.Dial(t.Context(), rb, moq.RelayAddr(c.Node("a").ID()))
			dialed <- err
		}()
		synctest.Wait()
		c.Kill("a")
		start(t, nw, c.Restart("a"), "a2", "b")
		synctest.Wait()
		close(gate)
		if err := next(t, dialed); err == nil {
			t.Fatal("b dialed the relay of a's incarnation that came back since")
		}
		select {
		case <-conn.Context().Done():
		default:
			t.Fatal("the connection to it is open")
		}
	})
}

// A dial that Config.Dial fails returns its error, and keeps nothing.
func TestDialFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		nw := newNetwork()
		start(t, nw, c.Node("a"), "a", "b")
		refused := errors.New("refused")
		rb, err := moq.Start(c.Node("b"), moq.Config{
			Peers: []string{"a"},
			Dial: func(context.Context, proc.NodeID, string) (session.Conn, error) {
				return nil, refused
			},
			Relay: relay.Config{Logger: quiet},
		})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if _, err := moq.Dial(t.Context(), rb, moq.RelayAddr(c.Node("a").ID())); !errors.Is(err, refused) {
			t.Fatalf("dial: %v, want %v", err, refused)
		}
	})
}

// A dial that a newer incarnation of its node overtakes is closed, and
// fails even after the node is forgotten and its wait pruned.
// Guards I08.
func TestDialOvertakenForgotten(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c")
		nw := newNetwork()
		start(t, nw, c.Node("a"), "a", "b")
		member := func() proc.Member {
			m := selected("a")
			m.Incarnation = c.Node("a").ID().Incarnation
			return m
		}
		mem := &members{up: []proc.Member{member()}}
		gate := make(chan struct{})
		var conn session.Conn
		rb, err := moq.Start(c.Node("b"), moq.Config{
			Membership: mem,
			Select:     takesSelected,
			Dial: func(context.Context, proc.NodeID, string) (session.Conn, error) {
				<-gate
				conn, _ = memconn.Pair(0)
				return conn, nil
			},
			Relay: relay.Config{Logger: quiet},
		})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		dialed := make(chan error, 1)
		go func() {
			_, err := moq.Dial(t.Context(), rb, moq.RelayAddr(c.Node("a").ID()))
			dialed <- err
		}()
		synctest.Wait()
		c.Kill("a")
		start(t, nw, c.Restart("a"), "a2", "b")
		synctest.Wait()
		mem.emit(member(), false)
		synctest.Wait()
		time.Sleep(time.Minute)
		mem.emit(selected("c"), true) // c has no relay: its loss prunes a's wait
		synctest.Wait()
		close(gate)
		if err := next(t, dialed); err == nil {
			t.Fatal("b dialed the relay of a's incarnation that came back since")
		}
		select {
		case <-conn.Context().Done():
		default:
			t.Fatal("the connection to it is open")
		}
	})
}

// declining has sess refuse each request it is sent with DOES_NOT_EXIST,
// and counts them.
func declining(t *testing.T, sess *session.Session) *atomic.Int32 {
	t.Helper()
	var n atomic.Int32
	go func() {
		for {
			req, err := sess.AcceptRequest(t.Context())
			if err != nil {
				return
			}
			n.Add(1)
			_ = req.RejectError(moqt.RequestDoesNotExist, "not published here")
		}
	}()
	return &n
}

// peerRelays starts a relay at each of names, all asking one another and
// synced. Each takes a few subscriptions a session at most, so that relays
// that asked each other without end would soon be refused.
func peerRelays(t *testing.T, names ...string) (map[string]*moq.Relay, *network) {
	t.Helper()
	c := proctest.New(t, names...)
	nw := newNetwork()
	rs := map[string]*moq.Relay{}
	for _, name := range names {
		rs[name] = run(t, c.Node(name), moq.Config{
			Listener: nw.listen(name), Endpoint: name, Dial: nw.dial, Peers: names,
			Relay: relay.Config{MaxSubscriptionsPerSession: 8},
		})
	}
	synctest.Wait()
	return rs, nw
}

// Two nodes that both advertise a namespace answer a SUBSCRIBE for a track
// neither carries: each relay asked by the other asks its own publisher
// only, not the first back.
func TestNamespaceAtTwoNodesNoTrack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rs, _ := peerRelays(t, "a", "b")
		asked := map[string]*atomic.Int32{}
		for name, r := range rs {
			pub := connect(t, r)
			announce(t, pub, "video")
			asked[name] = declining(t, pub)
		}
		synctest.Wait()
		_, err := connect(t, rs["a"]).Subscribe(t.Context(), &message.Subscribe{Namespace: ns("video"), Name: []byte("cam1")})
		if rej, ok := errors.AsType[*session.RequestRejectedError](err); !ok || rej.Code != moqt.RequestDoesNotExist {
			t.Fatalf("Subscribe: %v, want DOES_NOT_EXIST", err)
		}
		for name, n := range asked {
			if n.Load() != 1 {
				t.Errorf("%s's publisher was asked %d times, want once", name, n.Load())
			}
		}
	})
}

// A namespace published at two nodes, and a track of it at one, reaches a
// subscriber at the other: its relay asks its own publisher and the other
// relay.
func TestNamespaceAtTwoNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rs, _ := peerRelays(t, "a", "b")
		pubA := connect(t, rs["a"])
		announce(t, pubA, "video")
		declined := declining(t, pubA)
		pubB := connect(t, rs["b"])
		announce(t, pubB, "video")
		cam := publish(t, pubB, "cam1", "video")
		synctest.Wait()
		sub := connect(t, rs["a"])
		subscribe(t, sub, "cam1", []string{"video"})
		got := reads(t, sub)
		write(t, cam, 0, "x")
		is(t, "objects at a", next(t, got), []string{"x"})
		if n := declined.Load(); n != 1 {
			t.Errorf("a's publisher was asked %d times, want once", n)
		}
	})
}

// tokenLog is an Authorizer that keeps the SETUP tokens of each session
// that sends it a SUBSCRIBE.
type tokenLog struct {
	relay.AllowAllAuthorizer

	mu   sync.Mutex
	seen [][]session.ResolvedToken
}

func (l *tokenLog) AuthorizeSubscribe(_ context.Context, sess *session.Session, _ *message.Subscribe) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.seen = append(l.seen, sess.SetupTokens())
	return nil
}

// Config.Relay's UpstreamSessionOptions and PeerRelay go on beside moq's:
// a's relay gets b's token with moq's, and b takes a client its PeerRelay
// names for a peer relay's, asking a for nothing on its behalf, and serves
// one it does not name from a.
// Guards I12.
func TestRelayHooksKept(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b")
		nw := newNetwork()
		app := message.Token{AliasType: message.AliasTypeUseValue, TokenType: 7, TokenValue: []byte("app")}
		opts := []session.Option{session.WithSetupToken(app), nil}
		log := &tokenLog{}
		rs := map[string]*moq.Relay{}
		for _, name := range []string{"a", "b"} {
			rc := relay.Config{
				UpstreamSessionOptions: func(string) []session.Option {
					return opts[:1]
				},
				PeerRelay: func(sess *session.Session) bool {
					toks := sess.SetupTokens()
					return len(toks) == 1 && toks[0].Type == app.TokenType
				},
			}
			if name == "a" {
				rc.Authorizer = log
			}
			rs[name] = run(t, c.Node(name), moq.Config{
				Listener: nw.listen(name), Endpoint: name, Dial: nw.dial, Peers: []string{"a", "b"}, Relay: rc,
			})
		}
		pub := connect(t, rs["a"])
		announce(t, pub, "video")
		publish(t, pub, "cam1", "video")
		synctest.Wait()

		_, err := dialClient(t, nw, "b", app).Subscribe(t.Context(), &message.Subscribe{Namespace: ns("video"), Name: []byte("cam1")})
		if rej, ok := errors.AsType[*session.RequestRejectedError](err); !ok || rej.Code != moqt.RequestDoesNotExist {
			t.Fatalf("the client b takes for a peer relay's: Subscribe %v, want DOES_NOT_EXIST", err)
		}

		subscribe(t, dialClient(t, nw, "b"), "cam1", []string{"video"})
		if opts[1] != nil {
			t.Error("adding moq's token wrote into the application's options")
		}
		log.mu.Lock()
		defer log.mu.Unlock()
		if len(log.seen) != 1 || len(log.seen[0]) != 3 || log.seen[0][0].Type != app.TokenType ||
			log.seen[0][1].Type != 0 || string(log.seen[0][1].Value) != "braid.moq.peer" ||
			log.seen[0][2].Type != 0 || string(log.seen[0][2].Value) != "braid.moq.node:"+c.Node("b").ID().String() {
			t.Fatalf("a's relay was sent SUBSCRIBEs with tokens %+v, want one, with b's and moq's", log.seen)
		}
	})
}

// dialClient is a session with the relay at endpoint, dialed over nw as a
// program outside the cluster would, with toks in its SETUP.
func dialClient(t *testing.T, nw *network, endpoint string, toks ...message.Token) *session.Session {
	t.Helper()
	conn, err := nw.dial(t.Context(), proc.NodeID{}, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	opts := make([]session.Option, 0, len(toks))
	for _, tok := range toks {
		opts = append(opts, session.WithSetupToken(tok))
	}
	sess, err := session.Client(t.Context(), conn, opts...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sess.Close(0, "done") })
	return sess
}

// Only moq's token, of Token Type 0 and its value, makes a client a peer
// relay's: b serves it from b's publishers only, and serves one with no
// token, or a token of another value or type, from a. Each asks for a
// track b does not carry yet, as b serves one it carries to any client.
// Guards I12.
func TestPeerTokenExact(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		rs, nw := peerRelays(t, "a", "b")
		pub := connect(t, rs["a"])
		announce(t, pub, "video")
		for _, name := range []string{"cam0", "cam1", "cam2", "cam3"} {
			publish(t, pub, name, "video")
		}
		synctest.Wait()
		tok := func(typ uint64, value string) message.Token {
			return message.Token{AliasType: message.AliasTypeUseValue, TokenType: typ, TokenValue: []byte(value)}
		}
		_, err := dialClient(t, nw, "b", tok(0, "braid.moq.peer")).Subscribe(t.Context(), &message.Subscribe{Namespace: ns("video"), Name: []byte("cam0")})
		if rej, ok := errors.AsType[*session.RequestRejectedError](err); !ok || rej.Code != moqt.RequestDoesNotExist {
			t.Fatalf("a client with moq's token: Subscribe %v, want DOES_NOT_EXIST", err)
		}
		subscribe(t, dialClient(t, nw, "b"), "cam1", []string{"video"})
		subscribe(t, dialClient(t, nw, "b", tok(0, "braid.moq.other")), "cam2", []string{"video"})
		subscribe(t, dialClient(t, nw, "b", tok(7, "braid.moq.peer")), "cam3", []string{"video"})
	})
}
