package moq

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"testing"
	"testing/synctest"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/moqt/session/memconn"
	"github.com/floatdrop/moq-go/pkg/moqt/wire"

	moqv1 "braid.services/moq/proto/braid/moq/v1"
	"braid.services/proc"
	"braid.services/proc/proctest"
	"google.golang.org/protobuf/proto"
)

// drain waits for the streams a PUBLISH_DONE counts, each read to its end,
// and no longer than its session.
// Guards I14, I15.
func TestDrain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &session.IncomingSubgroupStream{}
		f := &feed{streams: map[*session.IncomingSubgroupStream]bool{s: true}, seen: 1, changed: make(chan struct{}, 1)}
		drained := make(chan struct{})
		go func() {
			f.drain(t.Context(), 2, nil)
			close(drained)
		}()
		waits := func(why string) {
			t.Helper()
			synctest.Wait()
			select {
			case <-drained:
				t.Fatal("drained with " + why)
			default:
			}
		}
		waits("a stream to come")
		f.mu.Lock()
		f.seen++
		f.mu.Unlock()
		f.note()
		waits("a stream still read")
		start := time.Now()
		f.ended(s)
		<-drained
		if d := time.Since(start); d != 0 {
			t.Errorf("drained %v after the last stream ended", d)
		}
		closed := make(chan struct{})
		close(closed)
		f.drain(t.Context(), 3, closed)

		start = time.Now()
		f.drain(t.Context(), 3, nil)
		if d := time.Since(start); d != drainWait {
			t.Errorf("drained a stream that never comes in %v, want %v", d, drainWait)
		}
		ended, cancel := context.WithCancel(t.Context())
		cancel()
		start = time.Now()
		f.drain(ended, 3, nil)
		if d := time.Since(start); d != 0 {
			t.Errorf("drained for %v once the subscription ended", d)
		}
	})
}

// The Down's reason: none for a subscription its subscriber ended, the
// relay's stop first, then the PUBLISH_DONE's, once its streams are read,
// else what ended the session or the request.
// Guards I14.
func TestFeedReason(t *testing.T) {
	gone := &message.PublishDone{StatusCode: moqt.PublishDoneInternalError, ErrorReason: "relay: upstream gone"}
	for _, tc := range []struct {
		name     string
		done     *message.PublishDone
		stopping bool
		ended    bool
		served   error
		want     string
	}{
		{name: "ended", done: gone, stopping: true, ended: true, want: ""},
		{name: "stopping", done: gone, stopping: true, want: ReasonRelayStopped},
		{name: "no PUBLISH_DONE, stopping", stopping: true, served: io.EOF, want: ReasonRelayStopped},
		{name: "no PUBLISH_DONE", served: io.EOF, want: "moq: subscription ended: EOF"},
		{name: "track ended", done: &message.PublishDone{StatusCode: moqt.PublishDoneTrackEnded, StreamCount: 1}, want: ""},
		{name: "another code", done: gone, want: "moq: publish done, code 0x0: relay: upstream gone"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				stopping := make(chan struct{})
				if tc.stopping {
					close(stopping)
				}
				f := &feed{o: &own{stopping: stopping}, done: tc.done, streams: map[*session.IncomingSubgroupStream]bool{}, changed: make(chan struct{}, 1)}
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc.ended {
					cancel()
				}
				var err error
				returned := make(chan struct{})
				go func() {
					err = f.reason(ctx, nil, tc.served)
					close(returned)
				}()
				synctest.Wait()
				if tc.done != nil && tc.done.StreamCount > 0 {
					select {
					case <-returned:
						t.Fatal("a reason before the stream the PUBLISH_DONE counts")
					default:
					}
					f.mu.Lock()
					f.seen++
					f.mu.Unlock()
					f.note()
				}
				<-returned
				var got string
				if exit, ok := errors.AsType[*proc.ExitError](err); ok {
					got = exit.Reason
				} else if err != nil {
					t.Fatalf("reason %v, not an ExitError", err)
				}
				if got != tc.want {
					t.Errorf("reason %q, want %q", got, tc.want)
				}
			})
		})
	}
}

// The context spawnFor gives run ends once run returned, though p runs on:
// a subscription that ended leaves nothing on p's context.
// Guards I15.
func TestSpawnForEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		r := &Relay{m: &mesh{n: n}}
		ctxs := make(chan context.Context, 1)
		if _, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
			if _, _, _, err := r.spawnFor(p, func(ctx context.Context, _ *proc.Process[proto.Message]) error {
				ctxs <- ctx
				return nil
			}); err != nil {
				t.Error(err)
			}
			<-p.Context().Done()
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		ctx := <-ctxs
		synctest.Wait()
		if ctx.Err() == nil {
			t.Error("run's context outlived run")
		}
	})
}

// stop waits until the objects of the streams it cancels are sent.
// Guards I14.
func TestFeedStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &feed{streams: map[*session.IncomingSubgroupStream]bool{}}
		sending := make(chan struct{})
		f.sends.Go(func() { <-sending })
		stopped := make(chan struct{})
		go func() {
			f.stop()
			close(stopped)
		}()
		synctest.Wait()
		select {
		case <-stopped:
			t.Fatal("stopped with an object being sent")
		default:
		}
		close(sending)
		<-stopped
	})
}

// pair is a session of the node's program and the relay's end of it, the
// test's, over memory.
func pair(t *testing.T) (relayEnd, sess *session.Session) {
	t.Helper()
	a, b := memconn.Pair(0)
	served := make(chan *session.Session, 1)
	go func() {
		s, err := session.Server(t.Context(), b)
		if err != nil {
			t.Error(err)
		}
		served <- s
	}()
	sess, err := session.Client(t.Context(), a)
	if err != nil {
		t.Fatal(err)
	}
	relayEnd = <-served
	if relayEnd == nil {
		t.FailNow()
	}
	t.Cleanup(func() {
		_ = sess.Close(moqt.SessionNoError, "done")
		_ = relayEnd.Close(moqt.SessionNoError, "done")
	})
	return relayEnd, sess
}

// malformed is Object Properties that make the track malformed in Group 1:
// a Prior Group ID Gap of 5 (§10.8).
var malformed = []byte{0x3C, 0x05}

// A malformed datagram is dropped, and the datagrams after it still routed.
// Guards I14.
func TestMalformedDatagram(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		relayEnd, sess := pair(t)
		o := &own{sess: sess, grams: map[uint64]func(*message.ObjectDatagram){}}
		got := make(chan string, 2)
		o.route(1, func(d *message.ObjectDatagram) { got <- string(d.ObjectPayload) })
		go o.datagrams(t.Context())
		for _, d := range []*message.ObjectDatagram{
			{Type: message.DatagramPropertiesBit, TrackAlias: 1, GroupID: 1, Properties: malformed, ObjectPayload: []byte("malformed")},
			{TrackAlias: 1, GroupID: 1, ObjectID: 1, ObjectPayload: []byte("next")},
		} {
			if err := relayEnd.SendDatagram(d); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		close(got)
		var routed []string
		for p := range got {
			routed = append(routed, p)
		}
		if !slices.Equal(routed, []string{"next"}) {
			t.Errorf("routed %q, want [next]", routed)
		}
	})
}

// A stream with a malformed object is cancelled, and nothing from the
// object on is sent.
// Guards I14, I15.
func TestMalformedStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		relayEnd, sess := pair(t)
		sg, err := relayEnd.OpenSubgroup(message.SubgroupHeader{TrackAlias: 1, GroupID: 1, SubgroupIDMode: message.SubgroupIDExplicit, Properties: true})
		if err != nil {
			t.Fatal(err)
		}
		for id, props := range [][]byte{nil, malformed, nil} {
			if err := sg.WriteObjectAt(uint64(id), &message.SubgroupObject{Properties: props, Payload: fmt.Append(nil, id)}); err != nil {
				t.Fatal(err)
			}
		}
		ds, err := sess.AcceptDataStream(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		var sent []string
		f := &feed{streams: map[*session.IncomingSubgroupStream]bool{}, changed: make(chan struct{}, 1)}
		f.send = func(obj *moqv1.Object) { sent = append(sent, string(obj.Payload)) }
		f.take(ds.(*session.IncomingSubgroupStream))
		f.sends.Wait()
		if !slices.Equal(sent, []string{"0"}) {
			t.Errorf("sent %q, want [0]", sent)
		}
		synctest.Wait()
		if err := sg.WriteObjectAt(3, &message.SubgroupObject{Payload: []byte("3")}); err == nil {
			t.Error("the stream is not cancelled")
		}
	})
}

// A feed cancelled before it starts must not touch the alias's routes,
// even if its process starts after Subscribe has returned.
func TestCancelledFeedLeavesRoutesAlone(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		relayEnd, sess := pair(t)
		o := &own{sess: sess, demux: session.NewDemux(), grams: map[uint64]func(*message.ObjectDatagram){}}
		r := &Relay{m: &mesh{n: n}, o: o}
		gate := make(chan struct{})
		defer DelaySpawns(gate)()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		if _, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
			_, err := r.Subscribe(ctx, p, Track{Name: "cam"})
			result <- err
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		req, err := relayEnd.AcceptRequest(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := req.AcceptSubscribe(&message.SubscribeOK{TrackAlias: 1}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		cancel()
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("Subscribe: %v", err)
		}
		o.route(1, func(*message.ObjectDatagram) {})
		close(gate)
		synctest.Wait()
		if o.grams[1] == nil {
			t.Error("the cancelled feed removed a later route")
		}
	})
}

// The process spawnFor spawns runs only once p monitors it and its
// context is made, however soon it is scheduled.
// Guards I15.
func TestSpawnForGates(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		r := &Relay{m: &mesh{n: n}}
		old := spawn
		defer func() { spawn = old }()
		spawn = func(n *proc.Node, fn func(*proc.Process[proto.Message]) error) (proc.Addr[proto.Message], error) {
			a, err := old(n, fn)
			synctest.Wait() // the process runs as far as it can first
			return a, err
		}
		reasons := make(chan string, 1)
		if _, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
			if _, _, _, err := r.spawnFor(p, func(ctx context.Context, _ *proc.Process[proto.Message]) error {
				if ctx == nil {
					return errors.New("run with no context")
				}
				return nil
			}); err != nil {
				return err
			}
			m, err := p.Receive()
			if err != nil {
				return err
			}
			reasons <- m.Down.Reason
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		if reason := <-reasons; reason != proc.ReasonNormal {
			t.Errorf("the Down of the process spawned: %s, want %s", reason, proc.ReasonNormal)
		}
	})
}

// The process spawnFor spawns exits with its node's shutdown once its own
// context is cancelled, whatever run returns: run returns only then here.
// Guards I15.
func TestSpawnForShutsDown(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c := proctest.New(t, "a", "c")
		n := c.Node("a")
		r := &Relay{m: &mesh{n: n}}
		froms := make(chan proc.PID, 1)
		if _, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
			from, _, _, err := r.spawnFor(p, func(_ context.Context, fp *proc.Process[proto.Message]) error {
				<-fp.Context().Done()
				return nil
			})
			if err != nil {
				return err
			}
			froms <- from
			<-p.Context().Done()
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		from := <-froms
		reasons := make(chan string, 1)
		if _, err := c.Node("c").Spawn(func(p *proc.Process[proto.Message]) error {
			p.Monitor(from)
			m, err := p.Receive()
			if err != nil {
				return err
			}
			reasons <- m.Down.Reason
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		c.Stop("a")
		if reason := <-reasons; reason != proc.ReasonShutdown {
			t.Errorf("the Down of the process spawned, at c: %s, want %s", reason, proc.ReasonShutdown)
		}
	})
}

// A stream taken counts toward a PUBLISH_DONE's count once read; one the
// demux hands over after stop is cancelled, not read.
// Guards I14, I15.
func TestTakeAfterStop(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		relayEnd, sess := pair(t)
		var sent []string
		f := &feed{streams: map[*session.IncomingSubgroupStream]bool{}, changed: make(chan struct{}, 1)}
		f.send = func(obj *moqv1.Object) { sent = append(sent, string(obj.Payload)) }
		stream := func(group uint64, payload string) (*session.OutgoingSubgroupStream, *session.IncomingSubgroupStream) {
			t.Helper()
			sg := openSubgroup(t, relayEnd, group, payload)
			ds, err := sess.AcceptDataStream(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			return sg, ds.(*session.IncomingSubgroupStream)
		}
		sg, s := stream(0, "a")
		if err := sg.Close(); err != nil {
			t.Fatal(err)
		}
		f.take(s)
		f.sends.Wait()
		start := time.Now()
		f.drain(t.Context(), 1, nil)
		if d := time.Since(start); d != 0 {
			t.Errorf("drained a stream read in %v", d)
		}
		if !f.pending(2) {
			t.Error("one stream counted as two")
		}
		f.stop()
		sg, s = stream(1, "b")
		f.take(s)
		f.sends.Wait()
		if !slices.Equal(sent, []string{"a"}) {
			t.Errorf("sent %q, want [a]", sent)
		}
		synctest.Wait()
		if err := sg.WriteObjectAt(1, &message.SubgroupObject{Payload: []byte("c")}); err == nil {
			t.Error("a stream taken after stop is not cancelled")
		}
	})
}

// Once a feed ends, a stream of the subscription still open is cancelled,
// as is a later one, and the alias's datagrams go nowhere.
// Guards I15.
func TestFeedEnds(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		relayEnd, sess := pair(t)
		o := &own{sess: sess, demux: session.NewDemux(), grams: map[uint64]func(*message.ObjectDatagram){}}
		go func() { _ = o.demux.Run(t.Context(), sess) }()
		go o.datagrams(t.Context())
		go func() {
			req, err := relayEnd.AcceptRequest(t.Context())
			if err == nil {
				_, err = req.AcceptSubscribe(&message.SubscribeOK{TrackAlias: 1})
			}
			if err != nil {
				t.Error(err)
			}
		}()
		sub, err := sess.Subscribe(t.Context(), &message.Subscribe{Namespace: wire.Namespace("video"), Name: []byte("cam1")})
		if err != nil {
			t.Fatal(err)
		}
		got := make(chan string, 8)
		to, err := n.Spawn(func(p *proc.Process[*moqv1.Object]) error {
			for {
				m, err := p.Receive()
				if err != nil {
					return nil
				}
				got <- string(m.Body.Payload)
			}
		})
		if err != nil {
			t.Fatal(err)
		}
		f := &feed{o: o, sub: sub, to: to, ready: make(chan struct{})}
		ctx, cancel := context.WithCancel(t.Context())
		ran := make(chan error, 1)
		if _, err := n.Spawn(func(fp *proc.Process[proto.Message]) error {
			ran <- f.run(ctx, fp)
			return nil
		}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		sg := openSubgroup(t, relayEnd, 0, "a")
		if x := <-got; x != "a" {
			t.Fatalf("sent %q, want a", x)
		}
		cancel()
		if err := <-ran; err != nil {
			t.Errorf("run: %v", err)
		}
		synctest.Wait()
		if err := sg.WriteObjectAt(1, &message.SubgroupObject{Payload: []byte("b")}); err == nil {
			t.Error("a stream open as the feed ended is not cancelled")
		}
		late, err := relayEnd.OpenSubgroup(message.SubgroupHeader{TrackAlias: 1, GroupID: 1, SubgroupIDMode: message.SubgroupIDExplicit})
		if err != nil {
			t.Fatal(err)
		}
		if err := relayEnd.SendDatagram(&message.ObjectDatagram{TrackAlias: 1, GroupID: 2, ObjectPayload: []byte("d")}); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := late.WriteObjectAt(1, &message.SubgroupObject{Payload: []byte("e")}); err == nil {
			t.Error("a stream of the alias after the feed ended is not cancelled")
		}
		select {
		case x := <-got:
			t.Errorf("sent %q after the feed ended", x)
		default:
		}
	})
}

// openSubgroup opens a subgroup of alias 1 at the relay's end, with an
// object.
func openSubgroup(t *testing.T, relayEnd *session.Session, group uint64, payload string) *session.OutgoingSubgroupStream {
	t.Helper()
	sg, err := relayEnd.OpenSubgroup(message.SubgroupHeader{TrackAlias: 1, GroupID: group, SubgroupIDMode: message.SubgroupIDExplicit})
	if err != nil {
		t.Fatal(err)
	}
	if err := sg.WriteObjectAt(0, &message.SubgroupObject{Payload: []byte(payload)}); err != nil {
		t.Fatal(err)
	}
	return sg
}
