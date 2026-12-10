package moq

import (
	"context"
	"testing"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/relay/discovery"

	"braid.services/proc"

	moqv1 "braid.services/moq/proto/braid/moq/v1"
)

// A relay that went from the copy as the relay dialed it is not dialed:
// one whose node has no peer, one of another incarnation than its peer's
// Sync came from, and one whose Sync gave no endpoint.
func TestDialGone(t *testing.T) {
	dials := 0
	s := &mesh{
		peers: map[string]*peer{"b": {relay: proc.NodeID{Name: "b", Incarnation: 2}}},
		incs:  map[string]uint64{}, conns: map[uint64]dialed{},
		cfg: Config{Dial: func(context.Context, proc.NodeID, string) (session.Conn, error) {
			dials++
			return nil, context.Canceled
		}},
	}
	for _, addr := range []string{"c#1", "b#1", "b#2"} {
		if _, err := s.dial(t.Context(), addr); err == nil || dials != 0 {
			t.Fatalf("%s: dialed %d times, %v", addr, dials, err)
		}
	}
}

// A track a peer advertises again, with other properties or published
// anew, is the copy's as the peer now advertises it.
func TestApplyChanged(t *testing.T) {
	s := &mesh{st: newStore("b")}
	v1 := trackOf("a#1", "cam1", "video")
	v1.PublishedAt = time.Unix(1, 0)
	v2 := v1
	v2.Properties = []byte("p")
	v3 := v2
	v3.PublishedAt = time.Unix(2, 0)
	old := newAds()
	for _, info := range []discovery.TrackInfo{v1, v2, v3} {
		now := newAds()
		now.tracks[info.Key] = info
		s.apply(old, now)
		old = now
		got, err := s.st.copy.FindTrack(t.Context(), info.Key)
		if err != nil || len(got) != 1 || string(got[0].Properties) != string(info.Properties) || !got[0].PublishedAt.Equal(info.PublishedAt) {
			t.Fatalf("the copy holds %v, %v; want %v", got, err, info)
		}
	}
}

// A part of a Sync whose start went with the peer's advertisements, as a
// newer incarnation's hello drops them, counts for nothing.
func TestPartAfterDrop(t *testing.T) {
	courier := proc.PID{Node: "b", Incarnation: 1, ID: 7}
	pr := &peer{courier: proc.PID{Node: "a", Incarnation: 1, ID: 2}, incoming: newAds(), incomingVia: courier, incomingEnd: "b"}
	s := &mesh{st: newStore("a#1"), peers: map[string]*peer{"b": pr}, waits: map[string]*wait{}, incs: map[string]uint64{}, conns: map[uint64]dialed{}}
	s.dropPeer(pr)
	cam := trackOf("b#1", "cam1", "video")
	s.synced(courier, &moqv1.Sync{Process: courier.Proto(), Tracks: []*moqv1.Track{trackProto(cam)}})
	if got, _ := s.st.copy.FindTrack(t.Context(), cam.Key); pr.ads != nil || len(got) != 0 {
		t.Fatalf("a part after the drop was taken: %v, %v", pr.ads, got)
	}
}
