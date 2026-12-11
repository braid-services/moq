package moq_test

import (
	"context"
	"fmt"
	"testing"

	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/relay"
	"google.golang.org/protobuf/proto"

	"braid.services/proc"
	"braid.services/proc/proctest"

	"braid.services/moq"
	moqv1 "braid.services/moq/proto/braid/moq/v1"
)

// audio is a second of an audio track: 50 objects of 160 bytes, Opus at
// 64 kb/s in 20 ms frames, one group.
const (
	frames    = 50
	frameSize = 160
)

// BenchmarkAudio publishes a second of audio for each op to subs
// subscribers at the publisher's node, read from sessions of Connect or
// received by processes through Subscribe. Each second is sent once
// every subscriber has the one before, as a live track paces it.
func BenchmarkAudio(b *testing.B) {
	for _, subs := range []int{1, 8} {
		b.Run(fmt.Sprintf("Connect/%d", subs), func(b *testing.B) { benchAudio(b, subs, connectReader) })
		b.Run(fmt.Sprintf("Subscribe/%d", subs), func(b *testing.B) { benchAudio(b, subs, processReader) })
	}
}

// a reader subscribes to the track at r and signals seconds each time it
// has a second's last object.
type reader func(b *testing.B, n *proc.Node, r *moq.Relay, seconds chan<- struct{})

func benchAudio(b *testing.B, subs int, read reader) {
	c := proctest.New(b, "a")
	nw := newNetwork()
	n := c.Node("a")
	r, err := moq.Start(n, moq.Config{Listener: nw.listen("a"), Endpoint: "a", Dial: nw.dial, Relay: relay.Config{Logger: quiet}})
	if err != nil {
		b.Fatal(err)
	}
	pubSess, err := r.Connect(b.Context())
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = pubSess.Close(0, "done") }()
	pub, err := pubSess.Publish(b.Context(), &message.Publish{Namespace: cam.Namespace, Name: []byte(cam.Name)})
	if err != nil {
		b.Fatal(err)
	}
	go func() { _ = pub.Broker().Serve(b.Context(), nil) }()
	seconds := make(chan struct{}, subs)
	for range subs {
		read(b, n, r, seconds)
	}
	payload := make([]byte, frameSize)
	b.ReportAllocs()
	b.ResetTimer()
	for g := range uint64(b.N) {
		sg, err := pub.OpenSubgroup(message.SubgroupHeader{SubgroupIDMode: message.SubgroupIDExplicit, GroupID: g})
		if err != nil {
			b.Fatal(err)
		}
		for i := range uint64(frames) {
			if err := sg.WriteObjectAt(i, &message.SubgroupObject{Payload: payload}); err != nil {
				b.Fatal(err)
			}
		}
		if err := sg.Close(); err != nil {
			b.Fatal(err)
		}
		for range subs {
			<-seconds
		}
	}
	b.StopTimer()
	b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*frames*subs), "ns/object")
}

// connectReader reads the track from a session of Connect, as a program
// that must not pay for a copy would.
func connectReader(b *testing.B, _ *proc.Node, r *moq.Relay, seconds chan<- struct{}) {
	sess, err := r.Connect(b.Context())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { _ = sess.Close(0, "done") })
	sub, err := sess.Subscribe(b.Context(), &message.Subscribe{Namespace: cam.Namespace, Name: []byte(cam.Name)})
	if err != nil {
		b.Fatal(err)
	}
	demux := session.NewDemux()
	demux.HandleTrack(sub.TrackAlias(), func(s *session.IncomingSubgroupStream) {
		go func() {
			for {
				obj, err := s.ReadDecoded()
				if err != nil {
					return
				}
				if obj.ObjectID == frames-1 {
					seconds <- struct{}{}
				}
			}
		}()
	})
	go func() { _ = demux.Run(b.Context(), sess) }()
}

// processReader has a process receive the track through Subscribe.
func processReader(b *testing.B, n *proc.Node, r *moq.Relay, seconds chan<- struct{}) {
	subscribed := make(chan error, 1)
	if _, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
		_, err := r.Subscribe(context.Background(), p, cam)
		subscribed <- err
		for {
			m, err := p.Receive()
			if err != nil {
				return nil
			}
			if obj, ok := m.Body.(*moqv1.Object); ok && obj.Id == frames-1 {
				seconds <- struct{}{}
			}
		}
	}); err != nil {
		b.Fatal(err)
	}
	if err := <-subscribed; err != nil {
		b.Fatal(err)
	}
}
