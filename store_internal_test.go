package moq

import (
	"context"
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/floatdrop/moq-go/pkg/moqt/track"
	"github.com/floatdrop/moq-go/pkg/moqt/wire"
	"github.com/floatdrop/moq-go/pkg/relay/discovery"

	moqv1 "braid.services/moq/proto/braid/moq/v1"
)

func trackOf(addr string, name string, fields ...string) discovery.TrackInfo {
	ns := wire.Namespace(fields...)
	return discovery.TrackInfo{
		Key: track.NewKey(ns, []byte(name)), FullName: track.FullTrackName{Namespace: ns, Name: []byte(name)}, RelayAddr: addr,
	}
}

// The store takes its own relay's advertisements only, and none once
// withdrawn; what its copy refuses, it refuses.
// Guards I04, I06.
func TestStoreRefuses(t *testing.T) {
	ctx := t.Context()
	s := newStore("a")
	cam := trackOf("a", "cam1", "video")
	room := discovery.NamespaceInfo{Prefix: wire.Namespace("room"), RelayAddr: "a"}
	for what, err := range map[string]error{
		"PublishTrack":       s.PublishTrack(ctx, trackOf("b", "cam1", "video")),
		"UnpublishTrack":     s.UnpublishTrack(ctx, cam.Key, "b"),
		"PublishNamespace":   s.PublishNamespace(ctx, discovery.NamespaceInfo{Prefix: wire.Namespace("room"), RelayAddr: "b"}),
		"UnpublishNamespace": s.UnpublishNamespace(ctx, wire.Namespace("room"), "b"),
		"Withdraw":           s.Withdraw(ctx, "b"),
	} {
		if !errors.Is(err, errForeign) {
			t.Errorf("%s of another relay: %v", what, err)
		}
	}
	if err := s.UnpublishTrack(ctx, cam.Key, "a"); err != nil {
		t.Fatal(err)
	}
	if err := s.UnpublishNamespace(ctx, room.Prefix, "a"); err != nil {
		t.Fatal(err)
	}
	if tracks, spaces := s.take(); len(tracks)+len(spaces) != 0 {
		t.Fatalf("the end of what was never advertised is a change: %v %v", tracks, spaces)
	}

	if err := s.PublishTrack(ctx, cam); err != nil {
		t.Fatal(err)
	}
	if err := s.Withdraw(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if err := s.Withdraw(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if err := s.PublishTrack(ctx, cam); !errors.Is(err, discovery.ErrWithdrawn) {
		t.Fatalf("PublishTrack once withdrawn: %v", err)
	}
	if err := s.PublishNamespace(ctx, room); !errors.Is(err, discovery.ErrWithdrawn) {
		t.Fatalf("PublishNamespace once withdrawn: %v", err)
	}
	if tracks, _ := s.take(); !tracks[cam.Key].gone {
		t.Fatalf("Withdraw's change: %v", tracks)
	}

	closed := newStore("a")
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	for what, err := range map[string]error{
		"PublishTrack":       closed.PublishTrack(ctx, cam),
		"UnpublishTrack":     closed.UnpublishTrack(ctx, cam.Key, "a"),
		"PublishNamespace":   closed.PublishNamespace(ctx, room),
		"UnpublishNamespace": closed.UnpublishNamespace(ctx, room.Prefix, "a"),
		"Withdraw":           closed.Withdraw(ctx, "a"),
	} {
		if !errors.Is(err, discovery.ErrClosed) {
			t.Errorf("%s once closed: %v", what, err)
		}
	}
}

// The store's reads are its copy's, and a watch sees its own relay's
// advertisements first.
func TestStoreReads(t *testing.T) {
	ctx := t.Context()
	s := newStore("a")
	cam := trackOf("a", "cam1", "video")
	if err := s.PublishTrack(ctx, cam); err != nil {
		t.Fatal(err)
	}
	if err := s.PublishNamespace(ctx, discovery.NamespaceInfo{Prefix: wire.Namespace("video"), RelayAddr: "a"}); err != nil {
		t.Fatal(err)
	}
	if found, _ := s.FindTrack(ctx, cam.Key); len(found) != 1 {
		t.Fatalf("FindTrack: %v", found)
	}
	if found, _ := s.FindNamespace(ctx, wire.Namespace("video", "hd")); len(found) != 1 {
		t.Fatalf("FindNamespace: %v", found)
	}
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	tracks, _ := s.WatchTracks(wctx)
	if ev := <-tracks; ev.Op != discovery.OpPublish || ev.Info.Key != cam.Key {
		t.Fatalf("WatchTracks: %v", ev)
	}
	spaces, _ := s.WatchNamespaces(wctx)
	if ev := <-spaces; ev.Op != discovery.OpPublish {
		t.Fatalf("WatchNamespaces: %v", ev)
	}
	if n, m := s.counts(); n != 1 || m != 1 {
		t.Fatalf("counts: %d tracks, %d namespaces", n, m)
	}
}

// An advertisement with no time is of when it was published, and a
// withdrawal leaves none for a Sync or a directory to say.
// Guards I06.
func TestWithdrawLeavesNothing(t *testing.T) {
	ctx := t.Context()
	s := newStore("a")
	cam := trackOf("a", "cam1", "video")
	cam.PublishedAt = time.Time{}
	if err := s.PublishTrack(ctx, cam); err != nil {
		t.Fatal(err)
	}
	if err := s.PublishNamespace(ctx, discovery.NamespaceInfo{Prefix: wire.Namespace("video"), RelayAddr: "a"}); err != nil {
		t.Fatal(err)
	}
	if s.tracks[cam.Key].PublishedAt.IsZero() || s.spaces[namespaceKey(wire.Namespace("video"))].PublishedAt.IsZero() {
		t.Fatalf("published at no time: %v, %v", s.tracks, s.spaces)
	}
	if err := s.Withdraw(ctx, "a"); err != nil {
		t.Fatal(err)
	}
	if len(s.tracks)+len(s.spaces) != 0 {
		t.Fatalf("withdrawn, and kept: %v, %v", s.tracks, s.spaces)
	}
}

// A process that listens late hears of the changes already waiting, and
// one that listens with none waiting hears nothing; a change that joins
// others waiting tells it nothing.
// Guards I01.
func TestListenLate(t *testing.T) {
	told := 0
	newStore("a").listen(func() { told++ })
	if told != 0 {
		t.Fatalf("told %d times of no change", told)
	}
	ctx := t.Context()
	s := newStore("a")
	if err := s.PublishTrack(ctx, trackOf("a", "cam1", "video")); err != nil {
		t.Fatal(err)
	}
	if err := s.PublishNamespace(ctx, discovery.NamespaceInfo{Prefix: wire.Namespace("video"), RelayAddr: "a"}); err != nil {
		t.Fatal(err)
	}
	s.listen(func() { told++ })
	if err := s.PublishTrack(ctx, trackOf("a", "cam2", "video")); err != nil {
		t.Fatal(err)
	}
	if told != 1 {
		t.Fatalf("told %d times, want once: the third change joins the first two", told)
	}
}

// A peer's advertisement that is not a valid track or namespace is
// dropped, one larger than the budget is not sent, and a removal is sent
// as the track's name.
// Guards I01.
func TestCodecRefuses(t *testing.T) {
	long := make([][]byte, wire.MaxTrackNamespaceFields+1)
	for i := range long {
		long[i] = []byte("x")
	}
	big := []byte(strings.Repeat("x", wire.MaxFullTrackNameBytes))
	for what, tr := range map[string]*moqv1.Track{
		"an empty field":  {Namespace: [][]byte{nil}, Name: []byte("cam1")},
		"33 fields":       {Namespace: long, Name: []byte("cam1")},
		"too long a name": {Namespace: [][]byte{[]byte("video")}, Name: big},
	} {
		if _, ok := trackInfo(tr, "b"); ok {
			t.Errorf("a track of %s taken", what)
		}
	}
	for what, prefix := range map[string][][]byte{"an empty field": {nil}, "33 fields": long, "too many bytes": {big, []byte("x")}} {
		if _, ok := namespaceInfo(&moqv1.Namespace{Prefix: prefix}, "b"); ok {
			t.Errorf("a namespace of %s taken", what)
		}
	}
	// At the limits, each is taken.
	if _, ok := trackInfo(&moqv1.Track{Namespace: long[1:], Name: big[len(long)-1:]}, "b"); !ok {
		t.Error("a track of 32 fields and the most bytes refused")
	}
	if _, ok := namespaceInfo(&moqv1.Namespace{Prefix: [][]byte{big}}, "b"); !ok {
		t.Error("a namespace of the most bytes refused")
	}
	info, ok := namespaceInfo(&moqv1.Namespace{Prefix: [][]byte{[]byte("room")}}, "b")
	if !ok || !info.PublishedAt.IsZero() || info.RelayAddr != "b" {
		t.Errorf("a namespace with no time: %v, %v", info, ok)
	}

	defer SetBudget(100)()
	huge := trackOf("a", "cam1", "video")
	huge.Properties = big
	parts := syncs([]discovery.TrackInfo{huge, trackOf("a", "cam2", "video"), trackOf("a", "cam0", "video")}, nil)
	var names []string
	for _, p := range parts {
		for _, tr := range p.GetTracks() {
			names = append(names, string(tr.GetName()))
		}
	}
	if !slices.Equal(names, []string{"cam0", "cam2"}) {
		t.Fatalf("synced %v, want cam0 and cam2 in order, and not the huge cam1", names)
	}
	us := updates(map[track.Key]change[discovery.TrackInfo]{huge.Key: {info: huge}}, nil)
	if len(us) != 1 || len(us[0].GetPublishedTracks()) != 0 || len(us[0].GetUnpublishedTracks()) != 1 {
		t.Fatalf("a huge track published: %v, want it unpublished", us)
	}
	cam := trackOf("a", "cam2", "video")
	cam.Properties = []byte("p")
	SetBudget(proto.Size(trackProto(cam)))
	if us := updates(map[track.Key]change[discovery.TrackInfo]{cam.Key: {info: cam}}, nil); len(us) != 1 || len(us[0].GetPublishedTracks()) != 1 {
		t.Fatalf("a track of the budget's size sent as %v, want it published", us)
	}
	us = updates(map[track.Key]change[discovery.TrackInfo]{cam.Key: {info: cam, gone: true}}, nil)
	if gone := us[0].GetUnpublishedTracks(); len(gone) != 1 || gone[0].GetProperties() != nil || gone[0].GetPublishedAt() != nil {
		t.Fatalf("a removal sent as %v, want the track's name", gone)
	}
}

// The idle listener accepts nothing, and returns once its ctx ends.
func TestIdle(t *testing.T) {
	l := &idle{done: make(chan struct{})}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := l.Accept(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("Accept with its ctx done: %v", err)
	}
	_ = l.Close()
	if _, err := l.Accept(t.Context()); !errors.Is(err, net.ErrClosed) {
		t.Fatalf("Accept once closed: %v", err)
	}
	if l.Addr() != nil {
		t.Fatal("an address")
	}
}

// Parts hold up to budget bytes: an item of budget bytes goes alone, two
// that make budget together share one, and one larger is dropped.
func TestParts(t *testing.T) {
	defer SetBudget(10)()
	var p parts[string]
	for _, it := range []struct {
		s    string
		size int
	}{{"a", 10}, {"b", 4}, {"c", 6}, {"d", 1}, {"e", 11}} {
		p.add(it.s, it.size)
	}
	if got := fmt.Sprint(p.done()); got != "[[a] [b c] [d]]" {
		t.Fatalf("parts %s, want [[a] [b c] [d]]", got)
	}
}
