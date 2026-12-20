package moq_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/moqt/wire"
	"github.com/floatdrop/moq-go/pkg/relay"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/emptypb"

	"braid.services/proc"
	"braid.services/proc/proctest"

	"braid.services/moq"
	moqv1 "braid.services/moq/proto/braid/moq/v1"
)

var cam = moq.Track{Namespace: moq.Namespace("video"), Name: "cam1"}

// hear spawns a process on n that runs fn, then tells got what it
// receives: an object's payload, "+ns" or "-ns" for an Announced, and
// "down <reason>" for a Down, after which it ends.
func hear(t *testing.T, n *proc.Node, fn func(p *proc.Process[proto.Message]) error, opts ...proc.SpawnOption) (proc.PID, <-chan string) {
	t.Helper()
	got := make(chan string, 64)
	a, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
		if err := fn(p); err != nil {
			got <- "error " + err.Error()
			return nil
		}
		for {
			m, err := p.Receive()
			if err != nil {
				return nil
			}
			switch b := m.Body.(type) {
			case *moqv1.Object:
				got <- string(b.Payload)
			case *moqv1.Announced:
				sign := "+"
				if b.Done {
					sign = "-"
				}
				got <- sign + spaceString(b.Namespace)
			}
			if m.Down != nil {
				got <- "down " + m.Down.Reason
				return nil
			}
		}
	}, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return a.PID(), got
}

func spaceString(fields [][]byte) string {
	s := ""
	for _, f := range fields {
		s += "/" + string(f)
	}
	return s
}

// publisher spawns a process on r's node that publishes tr, and stays
// until it is asked to exit.
func publisher(t *testing.T, n *proc.Node, r *moq.Relay, tr moq.Track) (proc.PID, *moq.Publication) {
	t.Helper()
	pubs := make(chan *moq.Publication, 1)
	pid, got := hear(t, n, func(p *proc.Process[proto.Message]) error {
		pub, err := r.Publish(t.Context(), p, tr)
		if err != nil {
			return err
		}
		pubs <- pub
		return nil
	})
	select {
	case pub := <-pubs:
		return pid, pub
	case line := <-got:
		t.Fatalf("publish %v: %s", tr, line)
	}
	return pid, nil
}

// subscriber spawns a process on n that subscribes to tr through r.
func subscriber(t *testing.T, n *proc.Node, r *moq.Relay, tr moq.Track, opts ...proc.SpawnOption) (proc.PID, <-chan string, <-chan moq.Subscription) {
	t.Helper()
	subs := make(chan moq.Subscription, 1)
	pid, got := hear(t, n, func(p *proc.Process[proto.Message]) error {
		s, err := r.Subscribe(t.Context(), p, tr)
		if err != nil {
			return err
		}
		subs <- s
		return nil
	}, opts...)
	return pid, got, subs
}

// A process at one node publishes a track, and a process at another
// receives its objects, then a Down, normal, when the publisher ends it.
func TestProcessesAcrossNodes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		_, pub := publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		_, got, _ := subscriber(t, c.Node("b"), rs["b"], cam)
		synctest.Wait()
		write(t, pub.Publication, 0, "x", "y")
		is(t, "objects at b", []string{next(t, got), next(t, got)}, []string{"x", "y"})
		if err := pub.Done(moqt.PublishDoneTrackEnded, "over"); err != nil {
			t.Fatal(err)
		}
		is(t, "b's Down", next(t, got), "down normal")
	})
}

// A namespace with no fields names the root, in a Sync and an Update.
// Guards I01.
func TestRootTrack(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "b", "c")
		nw := newNetwork()
		a := start(t, nw, c.Node("a"), "a")
		b := start(t, nw, c.Node("b"), "b", "a")
		synctest.Wait()
		_, pub := publisher(t, c.Node("a"), a, moq.Track{Name: "root"})
		synctest.Wait()
		advertised(t, b, "a /", "a / root ")
		late := start(t, nw, c.Node("c"), "c", "a")
		synctest.Wait()
		advertised(t, late, "a /", "a / root ")
		if err := pub.Close(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		advertised(t, b)
		advertised(t, late)
	})
}

// Subscribe waits for the feed to take streams and datagrams.
// Guards I14.
func TestSubscribeReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		_, pub := publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		gate := make(chan struct{})
		defer moq.DelaySpawns(gate)()
		_, got, subs := subscriber(t, c.Node("b"), rs["b"], cam)
		synctest.Wait()
		select {
		case <-subs:
			close(gate)
			t.Fatal("Subscribe returned before its process ran")
		default:
		}
		close(gate)
		next(t, subs)
		if err := pub.SendDatagram(&message.ObjectDatagram{ObjectPayload: []byte("first")}); err != nil {
			t.Fatal(err)
		}
		is(t, "first datagram", next(t, got), "first")
		write(t, pub.Publication, 1, "second")
		is(t, "first stream", next(t, got), "second")
	})
}

// A Subscribe cancelled while the feed starts leaves no objects or Down.
// Guards I15.
func TestSubscribeCancelledBeforeReady(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		_, pub := publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		gate := make(chan struct{})
		defer moq.DelaySpawns(gate)()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		errs := make(chan error, 1)
		_, got := hear(t, c.Node("b"), func(p *proc.Process[proto.Message]) error {
			_, err := rs["b"].Subscribe(ctx, p, cam)
			errs <- err
			return nil
		})
		synctest.Wait()
		write(t, pub.Publication, 0, "parked")
		synctest.Wait()
		cancel()
		synctest.Wait()
		close(gate)
		if err := next(t, errs); !errors.Is(err, context.Canceled) {
			t.Fatalf("Subscribe: %v, want context.Canceled", err)
		}
		synctest.Wait()
		select {
		case s := <-got:
			t.Errorf("received %q after Subscribe failed", s)
		default:
		}
		is(t, "subscriptions", inspect(t, c.Node("b"), rs["b"])["subscriptions"], "0")
		is(t, "parked streams", moq.Parked(rs["b"]), 0)
	})
}

// Each object a publisher writes before it ends the track reaches the
// subscriber, and then the Down.
func TestObjectsBeforeDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		_, pub := publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		_, got, _ := subscriber(t, c.Node("b"), rs["b"], cam)
		synctest.Wait()
		var want []string
		for g := range uint64(20) {
			payloads := []string{fmt.Sprint(g, ".0"), fmt.Sprint(g, ".1")}
			write(t, pub.Publication, g, payloads...)
			want = append(want, payloads...)
		}
		if err := pub.Done(moqt.PublishDoneTrackEnded, "over"); err != nil {
			t.Fatal(err)
		}
		var objects []string
		for line := next(t, got); line != "down normal"; line = next(t, got) {
			objects = append(objects, line)
		}
		slices.Sort(objects)
		slices.Sort(want)
		is(t, "objects at b before the Down", objects, want)
	})
}

// A publication ends with its process, and its subscribers get a Down,
// normal.
// Guards I13.
func TestPublicationEndsWithItsProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		owner, pub := publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		_, got, _ := subscriber(t, c.Node("b"), rs["b"], cam)
		synctest.Wait()
		write(t, pub.Publication, 0, "x")
		is(t, "objects at b", next(t, got), "x")
		if err := c.Node("a").Exit(t.Context(), owner, "done"); err != nil {
			t.Fatal(err)
		}
		is(t, "b's Down", next(t, got), "down normal")
		synctest.Wait()
		advertised(t, rs["b"])
	})
}

// A track's namespace is published while a publication of it is open.
// Guards I13.
func TestPublicationsHoldTheirNamespace(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		_, one := publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		sessions := inspect(t, c.Node("a"), rs["a"])["sessions"]
		_, two := publisher(t, c.Node("a"), rs["a"], moq.Track{Namespace: ns("video"), Name: "cam2"})
		synctest.Wait()
		is(t, "a's relay's sessions, the node's own shared", inspect(t, c.Node("a"), rs["a"])["sessions"], sessions)
		is(t, "namespaces published", moq.SpacesHeld(rs["a"]), 1)
		advertised(t, rs["b"], "a /video", "a /video cam1 ", "a /video cam2 ")
		if err := one.Close(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		advertised(t, rs["b"], "a /video", "a /video cam2 ")
		if err := two.Close(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		is(t, "namespaces published, once none is open", moq.SpacesHeld(rs["a"]), 0)
		advertised(t, rs["b"])
		publisher(t, c.Node("a"), rs["a"], cam) // anew
		synctest.Wait()
		advertised(t, rs["b"], "a /video", "a /video cam1 ")
	})
}

// Cancel ends a subscription with no Down; what comes after is not sent.
// Guards I15.
func TestSubscriptionCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		_, pub := publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		cancelled := make(chan struct{})
		// The subscriber stays, to hear what comes after Cancel.
		_, got := hear(t, c.Node("b"), func(p *proc.Process[proto.Message]) error {
			s, err := rs["b"].Subscribe(t.Context(), p, cam)
			if err != nil {
				return err
			}
			m, err := p.Receive()
			if err != nil {
				return err
			}
			if x := string(m.Body.(*moqv1.Object).Payload); x != "x" {
				return errors.New("the first object is " + x)
			}
			s.Cancel(p)
			close(cancelled)
			return nil
		})
		synctest.Wait()
		write(t, pub.Publication, 0, "x")
		<-cancelled
		synctest.Wait()
		is(t, "b's relay's subscriptions after Cancel", inspect(t, c.Node("b"), rs["b"])["subscriptions"], "0")
		write(t, pub.Publication, 1, "y")
		if err := pub.Done(moqt.PublishDoneTrackEnded, "over"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case line := <-got:
			t.Fatalf("after Cancel: %s", line)
		default:
		}
		is(t, "b's relay's subscriptions", inspect(t, c.Node("b"), rs["b"])["subscriptions"], "0")
	})
}

// A subscription ends with its subscriber: the relay's subscription goes.
// Guards I15.
func TestSubscriptionEndsWithItsProcess(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		pid, _, subs := subscriber(t, c.Node("b"), rs["b"], cam)
		<-subs
		synctest.Wait()
		is(t, "b's relay's subscriptions", inspect(t, c.Node("b"), rs["b"])["subscriptions"], "1")
		if err := c.Node("b").Exit(t.Context(), pid, "done"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		is(t, "b's relay's subscriptions", inspect(t, c.Node("b"), rs["b"])["subscriptions"], "0")
	})
}

// A subscription to a track no node publishes fails, with no Down.
func TestSubscribeAbsent(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		_, got, _ := subscriber(t, c.Node("b"), rs["b"], cam)
		line := next(t, got)
		if len(line) < 6 || line[:6] != "error " {
			t.Fatalf("subscribe to an absent track: %s", line)
		}
	})
}

// A subscriber's mailbox must take *moqv1.Object, and a watcher's
// *moqv1.Announced; a process of another node is refused.
// Guards I17.
func TestSubscribeRefuses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		errs := make(chan error, 3)
		if _, err := c.Node("b").Spawn(func(p *proc.Process[*emptypb.Empty]) error {
			_, err := rs["b"].Subscribe(t.Context(), p, cam)
			errs <- err
			_, err = rs["b"].Watch(t.Context(), p, ns("video"))
			errs <- err
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := <-errs; !errors.Is(err, proc.ErrType) {
				t.Errorf("a process of *emptypb.Empty: %v, want proc.ErrType", err)
			}
		}
		if _, err := c.Node("b").Spawn(func(p *proc.Process[*moqv1.Announced]) error {
			_, err := rs["b"].Watch(t.Context(), p, ns("video"))
			errs <- err
			return nil
		}, proc.WithMailboxLimit(1)); err != nil {
			t.Fatal(err)
		}
		if err := <-errs; err == nil || !strings.Contains(err.Error(), "unbounded mailbox") {
			t.Errorf("watch with a bounded mailbox: %v", err)
		}
		a := c.Node("a")
		for what, fn := range map[string]func(p *proc.Process[proto.Message]) error{
			"publish": func(p *proc.Process[proto.Message]) error { _, err := rs["b"].Publish(t.Context(), p, cam); return err },
			"watch": func(p *proc.Process[proto.Message]) error {
				_, err := rs["b"].Watch(t.Context(), p, ns("video"))
				return err
			},
			"subscribe": func(p *proc.Process[proto.Message]) error {
				_, err := rs["b"].Subscribe(t.Context(), p, cam)
				return err
			},
		} {
			if err := try(t, a, fn); err == nil || !strings.Contains(err.Error(), "not of the relay's node") {
				t.Errorf("%s by a process of a with b's relay: %v", what, err)
			}
		}
	})
}

// A watcher hears of each namespace published under its prefix, at any
// node, and of its end.
// Guards I16.
func TestWatch(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		_, got := hear(t, c.Node("b"), func(p *proc.Process[proto.Message]) error {
			_, err := rs["b"].Watch(t.Context(), p, ns("video"))
			return err
		})
		synctest.Wait()
		_, pub := publisher(t, c.Node("a"), rs["a"], cam)
		is(t, "b's watch", next(t, got), "+/video")
		if err := pub.Close(); err != nil {
			t.Fatal(err)
		}
		is(t, "b's watch", next(t, got), "-/video")
	})
}

// Neither the caller's prefix nor a previous delivery belongs to the watch.
// Guards I16.
func TestWatchOwnsPrefix(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		prefix := ns("video")
		first := make(chan string, 1)
		_, got := hear(t, c.Node("b"), func(p *proc.Process[proto.Message]) error {
			if _, err := rs["b"].Watch(t.Context(), p, prefix); err != nil {
				return err
			}
			m, err := p.Receive()
			if err != nil {
				return err
			}
			ns := m.Body.(*moqv1.Announced).Namespace
			first <- spaceString(ns)
			ns[0][0] = 'b'
			return nil
		})
		synctest.Wait()
		prefix[0][0] = 'a'
		_, pub := publisher(t, c.Node("a"), rs["a"], moq.Track{Namespace: ns("video", "one"), Name: "cam"})
		is(t, "announced", next(t, first), "/video/one")
		synctest.Wait()
		if err := pub.Close(); err != nil {
			t.Fatal(err)
		}
		is(t, "withdrawn", next(t, got), "-/video/one")
	})
}

// A relay that stops ends its node's subscriptions and watches with a
// Down.
// Guards I16.
func TestSubscriptionEndsWithTheRelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		_, got, subs := subscriber(t, c.Node("b"), rs["b"], cam)
		<-subs
		_, heard := hear(t, c.Node("b"), func(p *proc.Process[proto.Message]) error {
			_, err := rs["b"].Watch(t.Context(), p, ns("audio"))
			return err
		})
		synctest.Wait()
		if err := c.Node("b").Exit(t.Context(), rs["b"].PID(), "done"); err != nil {
			t.Fatal(err)
		}
		is(t, "b's subscriber's Down", next(t, got), "down "+moq.ReasonRelayStopped)
		is(t, "b's watcher's Down", next(t, heard), "down "+moq.ReasonRelayStopped)
	})
}

// Cancel ends a watch with no Down of its Ref, and its session with it:
// w.From exits normal, as another monitor hears.
// Guards I16.
func TestWatchCancel(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		sessions := inspect(t, c.Node("b"), rs["b"])["sessions"]
		first, from, cancel := make(chan string, 1), make(chan proc.PID, 1), make(chan struct{})
		_, got := hear(t, c.Node("b"), func(p *proc.Process[proto.Message]) error {
			w, err := rs["b"].Watch(t.Context(), p, ns("video"))
			if err != nil {
				return err
			}
			m, err := p.Receive()
			if err != nil {
				return err
			}
			first <- spaceString(m.Body.(*moqv1.Announced).Namespace)
			from <- w.From
			<-cancel
			w.Cancel(p)
			return nil
		})
		synctest.Wait()
		_, pub := publisher(t, c.Node("a"), rs["a"], cam)
		is(t, "b's watch", <-first, "/video")
		watch := <-from
		_, other := hear(t, c.Node("b"), func(p *proc.Process[proto.Message]) error {
			p.Monitor(watch)
			return nil
		})
		synctest.Wait()
		close(cancel)
		is(t, "the watch's exit, to another monitor", next(t, other), "down normal")
		synctest.Wait()
		if err := pub.Close(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case line := <-got:
			t.Fatalf("after Cancel: %s", line)
		default:
		}
		is(t, "b's relay's sessions", inspect(t, c.Node("b"), rs["b"])["sessions"], sessions)
	})
}

// The processes of a node's subscriptions and watches end as it stops,
// with a reason of the stop's, as monitors at another node hear.
// Guards I15.
func TestFromEndsWithItsNode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		_, _, subs := subscriber(t, c.Node("b"), rs["b"], cam)
		watches := make(chan proc.PID, 1)
		hear(t, c.Node("b"), func(p *proc.Process[proto.Message]) error {
			w, err := rs["b"].Watch(t.Context(), p, ns("video"))
			if err != nil {
				return err
			}
			watches <- w.From
			return nil
		})
		heard := map[string]<-chan string{}
		for what, from := range map[string]proc.PID{"subscription": (<-subs).From, "watch": <-watches} {
			_, heard[what] = hear(t, c.Node("c"), func(p *proc.Process[proto.Message]) error {
				p.Monitor(from)
				return nil
			})
		}
		synctest.Wait()
		c.Stop("b")
		for what, got := range heard {
			switch line := next(t, got); line {
			case "down " + proc.ReasonShutdown, "down " + proc.ReasonNormal, "down " + moq.ReasonRelayStopped:
			default:
				t.Errorf("the exit of b's %s, at c: %s", what, line)
			}
		}
	})
}

// A full mailbox misses an object, with no Down.
func TestFullMailboxMisses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		_, pub := publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		ready := make(chan struct{})
		release := make(chan struct{})
		_, got := hear(t, c.Node("b"), func(p *proc.Process[proto.Message]) error {
			if _, err := rs["b"].Subscribe(t.Context(), p, cam); err != nil {
				return err
			}
			close(ready)
			<-release
			return nil
		}, proc.WithMailboxLimit(1))
		<-ready
		synctest.Wait()
		write(t, pub.Publication, 0, "x", "y")
		synctest.Wait()
		close(release)
		is(t, "b's mailbox", next(t, got), "x")
		write(t, pub.Publication, 1, "z")
		is(t, "b's mailbox", next(t, got), "z")
	})
}

// try runs fn in a process of n and returns its error.
func try(t *testing.T, n *proc.Node, fn func(p *proc.Process[proto.Message]) error) error {
	t.Helper()
	errs := make(chan error, 1)
	if _, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
		errs <- fn(p)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return <-errs
}

// Names moq-go's parser refuses are refused before they are sent: the
// node's session, which the relay would close at them, still carries the
// publications and subscriptions of its processes.
// Guards I17.
func TestNamesRefused(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		a := c.Node("a")
		_, pub := publisher(t, a, rs["a"], cam)
		_, got, _ := subscriber(t, a, rs["a"], cam)
		synctest.Wait()
		many := make([]string, 33)
		for i := range many {
			many[i] = "x"
		}
		refused := func(what string, err error, why string) {
			t.Helper()
			if err == nil || !strings.HasSuffix(err.Error(), ": "+why) {
				t.Errorf("%s: %v, want it refused: %s", what, err, why)
			}
		}
		for _, tc := range []struct {
			tr  moq.Track
			why string
		}{
			{moq.Track{Namespace: ns(many...), Name: "x"}, "33 namespace fields, max 32"},
			{moq.Track{Namespace: ns("video", ""), Name: "x"}, "an empty namespace field"},
			{moq.Track{Namespace: ns("video"), Name: strings.Repeat("n", 4092)}, "4097 bytes, max 4096"},
		} {
			refused(fmt.Sprintf("publish %.40v", tc.tr), try(t, a, func(p *proc.Process[proto.Message]) error {
				_, err := rs["a"].Publish(t.Context(), p, tc.tr)
				return err
			}), tc.why)
			refused(fmt.Sprintf("subscribe to %.40v", tc.tr), try(t, a, func(p *proc.Process[proto.Message]) error {
				_, err := rs["a"].Subscribe(t.Context(), p, tc.tr)
				return err
			}), tc.why)
			if tc.tr.Name == "x" {
				refused(fmt.Sprintf("watch %.40v", tc.tr.Namespace), try(t, a, func(p *proc.Process[proto.Message]) error {
					_, err := rs["a"].Watch(t.Context(), p, tc.tr.Namespace)
					return err
				}), tc.why)
			}
		}
		for _, tr := range []moq.Track{
			{Namespace: ns(many[:32]...), Name: "x"},
			{Namespace: ns("video"), Name: strings.Repeat("n", 4091)},
		} {
			_, at := publisher(t, a, rs["a"], tr)
			_ = at.Close()
		}
		synctest.Wait()
		write(t, pub.Publication, 0, "x")
		is(t, "objects at a", next(t, got), "x")
	})
}

// Processes of one node watch overlapping prefixes, each hearing its own.
func TestWatchesOverlap(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		var gots []<-chan string
		for _, prefix := range []wire.TrackNamespace{ns("video"), ns("video"), ns("video", "x"), ns()} {
			_, got := hear(t, c.Node("b"), func(p *proc.Process[proto.Message]) error {
				_, err := rs["b"].Watch(t.Context(), p, prefix)
				return err
			})
			gots = append(gots, got)
		}
		synctest.Wait()
		publisher(t, c.Node("a"), rs["a"], moq.Track{Namespace: ns("video", "x"), Name: "cam"})
		for i, got := range gots {
			is(t, fmt.Sprintf("watch %d", i), next(t, got), "+/video/x")
		}
	})
}

// A SUBSCRIBE to a track the node does not publish, in a namespace it
// does, is declined.
func TestSubscribeDeclined(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		_, got, _ := subscriber(t, c.Node("b"), rs["b"], moq.Track{Namespace: ns("video"), Name: "cam9"})
		if line := next(t, got); !strings.Contains(line, "no such track published here") {
			t.Fatalf("subscribe to /video/cam9: %s", line)
		}
	})
}

// A datagram reaches the subscriber as an object.
func TestDatagrams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		_, pub := publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		_, got, _ := subscriber(t, c.Node("b"), rs["b"], cam)
		synctest.Wait()
		if err := pub.SendDatagram(&message.ObjectDatagram{GroupID: 1, ObjectPayload: []byte("d")}); err != nil {
			t.Fatal(err)
		}
		is(t, "objects at b", next(t, got), "d")
	})
}

// A PUBLISH_DONE other than TRACK_ENDED ends the subscription with its
// code and reason, and the publication's namespace goes.
// Guards I13.
func TestPublishDoneCode(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		_, pub := publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		_, got, _ := subscriber(t, c.Node("b"), rs["b"], cam)
		synctest.Wait()
		if err := pub.Done(moqt.PublishDoneMalformedTrack, "bad"); err != nil {
			t.Fatal(err)
		}
		is(t, "b's Down", next(t, got), fmt.Sprintf("down moq: publish done, code %#x: relay: upstream gone", uint64(moqt.PublishDoneMalformedTrack)))
		synctest.Wait()
		advertised(t, rs["b"])
	})
}

// Cancel ends a subscription with a stream open.
// Guards I15.
func TestCancelOpenStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		_, pub := publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		_, got := hear(t, c.Node("b"), func(p *proc.Process[proto.Message]) error {
			s, err := rs["b"].Subscribe(t.Context(), p, cam)
			if err != nil {
				return err
			}
			if _, err := p.Receive(); err != nil {
				return err
			}
			s.Cancel(p)
			return errors.New("cancelled")
		})
		synctest.Wait()
		sg, err := pub.OpenSubgroup(message.SubgroupHeader{SubgroupIDMode: message.SubgroupIDExplicit})
		if err != nil {
			t.Fatal(err)
		}
		if err := sg.WriteObjectAt(0, &message.SubgroupObject{Payload: []byte("x")}); err != nil {
			t.Fatal(err)
		}
		is(t, "b", next(t, got), "error cancelled")
		synctest.Wait()
		is(t, "b's relay's subscriptions", inspect(t, c.Node("b"), rs["b"])["subscriptions"], "0")
	})
}

// A stream the demux hands a feed that is ending is cancelled, not read.
// Guards I15.
func TestLateStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, nw, rs := cluster(t)
		_, pub := publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		sess := dialClient(t, nw, "b")
		if _, err := sess.Subscribe(t.Context(), &message.Subscribe{Namespace: cam.Namespace, Name: []byte(cam.Name)}); err != nil {
			t.Fatal(err)
		}
		sg, err := pub.OpenSubgroup(message.SubgroupHeader{SubgroupIDMode: message.SubgroupIDExplicit})
		if err != nil {
			t.Fatal(err)
		}
		if err := sg.WriteObjectAt(0, &message.SubgroupObject{Payload: []byte("x")}); err != nil {
			t.Fatal(err)
		}
		ds, err := sess.AcceptDataStream(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		s := ds.(*session.IncomingSubgroupStream)
		sent := moq.TakeLate(s)
		synctest.Wait()
		if n := sent.Load(); n > 0 {
			s.Cancel(moqt.StreamResetCancelled)
			t.Fatalf("the ending feed sent %d objects of the stream", n)
		}
		// The stream stays open: only a cancelled one ends the reads.
		for {
			if _, err := s.ReadDecoded(); err != nil {
				break
			}
		}
	})
}

// Subscribe and Watch fail when their process cannot be spawned, and
// leave nothing at the relay.
// Guards I15, I16.
func TestSpawnFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		b := c.Node("b")
		defer moq.FailSpawns(proc.ErrNodeStopped)()
		if err := try(t, b, func(p *proc.Process[proto.Message]) error {
			_, err := rs["b"].Subscribe(t.Context(), p, cam)
			return err
		}); !errors.Is(err, proc.ErrNodeStopped) {
			t.Errorf("subscribe: %v", err)
		}
		synctest.Wait()
		sessions := inspect(t, b, rs["b"])["sessions"]
		if err := try(t, b, func(p *proc.Process[proto.Message]) error {
			_, err := rs["b"].Watch(t.Context(), p, ns("video"))
			return err
		}); !errors.Is(err, proc.ErrNodeStopped) {
			t.Errorf("watch: %v", err)
		}
		synctest.Wait()
		info := inspect(t, b, rs["b"])
		is(t, "b's relay's subscriptions", info["subscriptions"], "0")
		is(t, "b's relay's sessions after the watch", info["sessions"], sessions)
	})
}

// Publish, Subscribe and Watch fail as moq-go's requests do, with ctx.
// Guards I13.
func TestRequestsFail(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		a := c.Node("a")
		done, cancel := context.WithCancel(t.Context())
		cancel()
		two := moq.Track{Namespace: ns("video"), Name: "cam2"}
		for what, fn := range map[string]func(p *proc.Process[proto.Message]) error{
			"publish":   func(p *proc.Process[proto.Message]) error { _, err := rs["a"].Publish(done, p, cam); return err },
			"watch":     func(p *proc.Process[proto.Message]) error { _, err := rs["a"].Watch(done, p, ns("video")); return err },
			"subscribe": func(p *proc.Process[proto.Message]) error { _, err := rs["a"].Subscribe(done, p, cam); return err },
		} {
			if err := try(t, a, fn); !errors.Is(err, context.Canceled) {
				t.Errorf("%s: %v", what, err)
			}
		}
		_, one := publisher(t, a, rs["a"], cam)
		synctest.Wait()
		sessions := inspect(t, a, rs["a"])["sessions"]
		if err := try(t, a, func(p *proc.Process[proto.Message]) error {
			_, err := rs["a"].Publish(done, p, two)
			return err
		}); !errors.Is(err, context.Canceled) {
			t.Errorf("publish in a namespace held: %v", err)
		}
		if err := try(t, a, func(p *proc.Process[proto.Message]) error {
			_, err := rs["a"].Watch(done, p, ns("video"))
			return err
		}); !errors.Is(err, context.Canceled) {
			t.Errorf("watch: %v", err)
		}
		synctest.Wait()
		is(t, "a's relay's sessions after the failures", inspect(t, a, rs["a"])["sessions"], sessions)
		if err := one.Close(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		advertised(t, rs["b"])
	})
}

// Once the node's session that Publish and Subscribe share has ended, the
// next of them starts another.
// Guards I13.
func TestOwnSessionAnew(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		moq.CloseOwn(rs["a"])
		synctest.Wait()
		_, pub := publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		_, got, _ := subscriber(t, c.Node("b"), rs["b"], cam)
		synctest.Wait()
		write(t, pub.Publication, 0, "x")
		is(t, "objects at b", next(t, got), "x")
	})
}

// A subscription whose session ends while the relay runs gives a Down that
// says so, not ReasonRelayStopped: a new Subscribe still reaches the relay.
func TestOwnSessionClosedDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		_, got, _ := subscriber(t, c.Node("b"), rs["b"], cam)
		synctest.Wait()
		moq.CloseOwn(rs["b"])
		if down := next(t, got); !strings.HasPrefix(down, "down moq: subscription ended: ") {
			t.Errorf("the subscriber's Down: %q, want one that says the subscription ended", down)
		}
	})
}

// A subscription whose process fails to spawn leaves none of the streams
// the relay sent for it held at the node.
// Guards I15.
func TestSpawnFailsDropsStreams(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		_, pub := publisher(t, c.Node("a"), rs["a"], cam)
		synctest.Wait()
		gate := make(chan struct{})
		defer moq.FailSpawnsAfter(gate, proc.ErrNodeStopped)()
		errs := make(chan error, 1)
		if _, err := c.Node("b").Spawn(func(p *proc.Process[proto.Message]) error {
			_, err := rs["b"].Subscribe(t.Context(), p, cam)
			errs <- err
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		// The subscription runs, its process not spawned yet.
		synctest.Wait()
		write(t, pub.Publication, 0, "x")
		write(t, pub.Publication, 1, "y")
		synctest.Wait()
		close(gate)
		if err := <-errs; !errors.Is(err, proc.ErrNodeStopped) {
			t.Fatalf("subscribe: %v", err)
		}
		synctest.Wait()
		is(t, "streams held at b", moq.Parked(rs["b"]), 0)
	})
}

// A relay that stops ends the sessions of its node's publications,
// subscriptions and watches at once: they would hold the stop for the
// GOAWAY timeout.
// Guards I15.
func TestStopEndsOwnSessions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		a := c.Node("a")
		r, err := moq.Start(a, moq.Config{Relay: relay.Config{GoawayTimeout: time.Hour, Logger: quiet}})
		if err != nil {
			t.Fatal(err)
		}
		publisher(t, a, r, cam)
		synctest.Wait()
		_, got, _ := subscriber(t, a, r, cam)
		_, heard := hear(t, a, func(p *proc.Process[proto.Message]) error {
			_, err := r.Watch(t.Context(), p, ns("audio"))
			return err
		})
		synctest.Wait()
		start := time.Now()
		if err := a.Exit(t.Context(), r.PID(), "done"); err != nil {
			t.Fatal(err)
		}
		if _, err := a.Wait(t.Context(), r.PID()); err != nil {
			t.Fatal(err)
		}
		is(t, "the relay's stop", time.Since(start), time.Duration(0))
		is(t, "the subscriber's Down", next(t, got), "down "+moq.ReasonRelayStopped)
		is(t, "the watcher's Down", next(t, heard), "down "+moq.ReasonRelayStopped)
	})
}

// After the relay stopped, Publish, Subscribe and Watch fail, and the Relay
// holds no peer's advertisements.
func TestAfterTheRelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		a := c.Node("a")
		if err := a.Exit(t.Context(), rs["a"].PID(), "done"); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		for what, fn := range map[string]func(p *proc.Process[proto.Message]) error{
			"publish": func(p *proc.Process[proto.Message]) error { _, err := rs["a"].Publish(t.Context(), p, cam); return err },
			"watch": func(p *proc.Process[proto.Message]) error {
				_, err := rs["a"].Watch(t.Context(), p, ns("video"))
				return err
			},
			"subscribe": func(p *proc.Process[proto.Message]) error {
				_, err := rs["a"].Subscribe(t.Context(), p, cam)
				return err
			},
		} {
			if err := try(t, a, fn); err == nil {
				t.Errorf("%s: no error", what)
			}
		}
		is(t, "peers a stopped relay holds", moq.PeersHeld(rs["a"]), 0)
	})
}

// A publication the relay pauses while nobody watches it, as
// relay.Config.PauseUnwatchedPublishes asks, resumes for its next
// subscriber.
// Guards I13.
func TestPausedPublication(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a")
		nw := newNetwork()
		a := c.Node("a")
		r, err := moq.Start(a, moq.Config{
			Listener: nw.listen("a"), Endpoint: "a", Dial: nw.dial,
			Relay: relay.Config{Logger: quiet, PauseUnwatchedPublishes: time.Millisecond},
		})
		if err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		_, pub := publisher(t, a, r, cam)
		for i, payload := range []string{"x", "y"} {
			_, got := hear(t, a, func(p *proc.Process[proto.Message]) error {
				s, err := r.Subscribe(t.Context(), p, cam)
				if err != nil {
					return err
				}
				m, err := p.Receive()
				if err != nil {
					return err
				}
				s.Cancel(p)
				return errors.New(string(m.Body.(*moqv1.Object).Payload))
			})
			synctest.Wait()
			write(t, pub.Publication, uint64(i), payload)
			is(t, "the subscriber", next(t, got), "error "+payload)
			time.Sleep(time.Second)
			synctest.Wait()
			if err := writeGroup(pub.Publication, 9, "unwatched"); !errors.Is(err, session.ErrForwardPaused) {
				t.Fatalf("a write nobody watches: %v, want session.ErrForwardPaused", err)
			}
		}
	})
}
