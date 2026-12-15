package moq

import (
	"context"
	"testing"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/moqt/wire"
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
		peers: map[string]*peer{
			"b": {relay: proc.NodeID{Name: "b", Incarnation: 2}, incarnation: 2},
			"d": {relay: proc.NodeID{Name: "d", Incarnation: 1}, incarnation: 2, endpoint: "d1"},
		},
		conns: map[*proc.NodeID]session.Conn{},
		cfg: Config{Dial: func(context.Context, proc.NodeID, string) (session.Conn, error) {
			dials++
			return nil, context.Canceled
		}},
	}
	for _, addr := range []string{"c#1", "b#1", "b#2", "d#1"} {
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
	old = newAds()
	for _, at := range []int64{1, 2} {
		info := discovery.NamespaceInfo{Prefix: wire.Namespace("video"), RelayAddr: "a#1", PublishedAt: time.Unix(at, 0)}
		now := newAds()
		now.spaces[namespaceKey(info.Prefix)] = info
		s.apply(old, now)
		old = now
		got, err := s.st.copy.FindNamespace(t.Context(), info.Prefix)
		if err != nil || len(got) != 1 || !got[0].PublishedAt.Equal(info.PublishedAt) {
			t.Fatalf("the copy holds %v, %v; want %v", got, err, info)
		}
	}
}

// A peer's advertisements that move to another relay, a newer incarnation's,
// leave the older's address: the same key at two relays is two entries.
// Guards I03.
func TestApplyMoved(t *testing.T) {
	s := &mesh{st: newStore("c")}
	ctx := t.Context()
	old, now := newAds(), newAds()
	for _, a := range []struct {
		ads  *ads
		addr string
	}{{old, "a#1"}, {now, "a#2"}} {
		cam := trackOf(a.addr, "cam1", "video")
		a.ads.tracks[cam.Key] = cam
		space := discovery.NamespaceInfo{Prefix: wire.Namespace("video"), RelayAddr: a.addr}
		a.ads.spaces[namespaceKey(space.Prefix)] = space
	}
	s.apply(newAds(), old)
	s.apply(old, now)
	cam := trackOf("a#2", "cam1", "video")
	tracks, _ := s.st.copy.FindTrack(ctx, cam.Key)
	spaces, _ := s.st.copy.FindNamespace(ctx, wire.Namespace("video"))
	if len(tracks) != 1 || tracks[0].RelayAddr != "a#2" || len(spaces) != 1 || spaces[0].RelayAddr != "a#2" {
		t.Fatalf("the copy holds %v and %v, want each at a#2 alone", tracks, spaces)
	}
}

// A Sync that names no process, of no moq process's, is not taken for one
// seen to end, which would fence the process that sent it.
// Guards I02.
func TestUnnamedNotGone(t *testing.T) {
	s := &mesh{waits: map[string]*wait{"b": {}}}
	if s.gone("b", proc.PID{}) {
		t.Fatal("a process unnamed is taken for one seen to end")
	}
}

// A forgotten node's newest incarnation goes with its wait.
// Guards I03.
func TestPruneDropsIncarnation(t *testing.T) {
	s := &mesh{cfg: Config{Retry: time.Second}, waits: map[string]*wait{
		"b": {inc: 2, until: time.Now().Add(-time.Hour)},
		"c": {inc: 3, until: time.Now()},
	}}
	s.prune()
	if b, c := s.known("b", nil), s.known("c", nil); b != 0 || c != 3 {
		t.Fatalf("known incarnations: b#%d, c#%d, want c#3 alone", b, c)
	}
}

// A part of a Sync whose start went with the peer's advertisements, as a
// newer incarnation's hello drops them, counts for nothing.
func TestPartAfterDrop(t *testing.T) {
	courier := proc.PID{Node: "b", Incarnation: 1, ID: 7}
	pr := &peer{courier: proc.PID{Node: "a", Incarnation: 1, ID: 2}, incoming: newAds(), incomingVia: courier, incomingEnd: "b"}
	s := &mesh{st: newStore("a#1"), peers: map[string]*peer{"b": pr}, waits: map[string]*wait{}}
	s.dropPeer(pr)
	cam := trackOf("b#1", "cam1", "video")
	s.synced(courier, &moqv1.Sync{Process: courier.Proto(), Tracks: []*moqv1.Track{trackProto(cam)}})
	if got, _ := s.st.copy.FindTrack(t.Context(), cam.Key); pr.ads != nil || len(got) != 0 {
		t.Fatalf("a part after the drop was taken: %v, %v", pr.ads, got)
	}
}
