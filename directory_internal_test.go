package moq

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt/track"
	"github.com/floatdrop/moq-go/pkg/relay"
	"google.golang.org/protobuf/proto"

	moqv1 "braid.services/moq/proto/braid/moq/v1"
	"braid.services/proc"
)

// Guards I18.
func TestDirectoryBounds(t *testing.T) {
	p := page{out: &moqv1.Directory{}, limit: pageNames}
	for i := range 10 {
		node := proc.NodeID{Name: fmt.Sprintf("%02d", 9-i) + strings.Repeat("n", (16<<10)-2)}
		p.add(track.FullTrackName{}, node, false, time.Time{})
		p.out.Missing = append(p.out.Missing, node.Name)
	}
	p.add(track.FullTrackName{}, proc.NodeID{Name: "zz"}, false, time.Time{})
	d := p.finish()
	entry := d.Entries[0]
	if proto.Size(d) > pageBytes || entry.RelayCount != 11 || len(entry.Relays) != 1 || !strings.HasPrefix(entry.Relays[0].Node, "00") || len(d.Missing) != 1 {
		t.Fatalf("page %d bytes, %d of %d sources, %d missing", proto.Size(d), len(entry.Relays), entry.RelayCount, len(d.Missing))
	}
}

// Fill each budget exactly, including the protobuf framing.
// Guards I18.
func TestDirectoryExactFit(t *testing.T) {
	d := &moqv1.Directory{Missing: []string{strings.Repeat("a", 9<<10), strings.Repeat("b", 9<<10)}}
	d.Missing[1] = d.Missing[1][:len(d.Missing[1])+(18<<10)-proto.Size(d)]
	p := page{out: d, limit: pageNames}
	p.add(track.FullTrackName{}, proc.NodeID{Name: strings.Repeat("c", 14<<10)}, false, time.Time{})
	p.add(track.FullTrackName{}, proc.NodeID{Name: strings.Repeat("d", 14<<10)}, false, time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC))
	entry := d.Entries[0]
	for _, ad := range entry.Relays {
		if ad.PublishedAt != nil {
			t.Fatalf("reported a missing or invalid timestamp: %v", ad.PublishedAt)
		}
	}
	last := entry.Relays[1]
	last.Node = last.Node[:len(last.Node)+(28<<10)-proto.Size(entry)]
	p.add(track.FullTrackName{Name: make([]byte, 2<<10)}, proc.NodeID{Name: "e"}, false, time.Time{})
	key := d.Entries[1].Key
	key.Name = key.Name[:len(key.Name)+pageBytes-proto.Size(d)]
	if got := p.finish(); proto.Size(got) != pageBytes || got.Next {
		t.Fatalf("exact fit: %d bytes, next %t", proto.Size(got), got.Next)
	}
}

// Guards I20.
func TestSessionExactFit(t *testing.T) {
	addr := strings.Repeat("a", 15<<10) + "#1"
	p := relay.SessionPage{Total: 3}
	for i := range 3 {
		p.Sessions = append(p.Sessions, relay.SessionInfo{ID: uint64(i + 1), PeerRelay: true, RelayAddr: addr})
	}
	p.Sessions[0].RelayAddr = strings.Repeat("b", 16<<10) + "#1"
	p.Sessions[1].RelayAddr = strings.Repeat("c", 16<<10) + "#1"
	p.Sessions[2].RelayAddr = strings.Repeat("x", pageBytes-proto.Size(sessionPage(p))) + addr
	if got := sessionPage(p); got.More || proto.Size(got) != pageBytes {
		t.Fatalf("session list: %d bytes, more %t", proto.Size(got), got.More)
	}

	d := relay.SessionDetail{Session: relay.SessionInfo{ID: 1, PeerRelay: true, RelayAddr: addr, Upstream: 2}}
	for i := range 2 {
		d.Registrations = append(d.Registrations, relay.SessionRegistration{
			Track: track.FullTrackName{Name: make([]byte, 1024+i)}, Upstream: true,
			Leg: relay.FlowLeg{ID: uint64(i + 1), SessionID: 1, RelayAddr: addr, PeerRelay: true},
		})
	}
	key := &d.Registrations[0].Track
	key.Name = make([]byte, len(key.Name)+pageBytes-proto.Size(sessionDetail(d, true)))
	if got := sessionDetail(d, true); got.More || proto.Size(got) != pageBytes {
		t.Fatalf("session detail: %d bytes, more %t", proto.Size(got), got.More)
	}
}

// Guards I20.
func TestSessionBounds(t *testing.T) {
	addr := strings.Repeat("x", 16<<10) + "#2"
	p := relay.SessionPage{Total: 100}
	d := relay.SessionDetail{Session: relay.SessionInfo{ID: 1, RelayAddr: addr, PeerRelay: true, Upstream: 200}}
	for i := range relay.SessionPageLimit {
		p.Sessions = append(p.Sessions, relay.SessionInfo{ID: uint64(i + 1), PeerRelay: true, RelayAddr: addr})
		d.Registrations = append(d.Registrations, relay.SessionRegistration{
			Track: track.FullTrackName{Name: make([]byte, 4096)}, Upstream: true,
			Leg: relay.FlowLeg{ID: uint64(i + 1), SessionID: 1, RelayAddr: addr, PeerRelay: true},
		})
	}
	page := sessionPage(p)
	if !page.More || proto.Size(page) > pageBytes || len(page.Sessions) != 2 || page.Sessions[0].Id != 1 || page.Total != 100 {
		t.Fatalf("page %d bytes, %d of %d sessions", proto.Size(page), len(page.Sessions), page.Total)
	}
	detail := sessionDetail(d, true)
	if !detail.More || proto.Size(detail) > pageBytes || len(detail.Registrations) != 1 || detail.Registrations[0].Leg.Id != 1 || detail.Session.Upstream != 200 {
		t.Fatalf("detail %d bytes, %d of %d registrations", proto.Size(detail), len(detail.Registrations), detail.Session.Upstream)
	}
}

// Each side leaves half the 128-byte reserve for framing and counters.
// Guards I19.
func TestTrackFlowExactFit(t *testing.T) {
	s := relay.FlowSide{Total: 2, Legs: []relay.FlowLeg{
		{ID: 1, PeerRelay: true, RelayAddr: strings.Repeat("a", 12<<10) + "#1"},
		{ID: 2, PeerRelay: true, RelayAddr: strings.Repeat("b", 11<<10) + "#1"},
	}}
	const limit = (pageBytes - 128) / 2
	s.Legs[1].RelayAddr = strings.Repeat("b", limit-proto.Size(flowSide(s))) + s.Legs[1].RelayAddr
	if got := flowSide(s); proto.Size(got) != limit {
		t.Fatalf("exact fit: %d bytes", proto.Size(got))
	}
	s.Legs[1].RelayAddr = "b" + s.Legs[1].RelayAddr
	if got := flowSide(s); len(got.Legs) != 1 || got.Total != 2 {
		t.Fatalf("one byte over: %d of %d legs", len(got.Legs), got.Total)
	}
}

// Guards I19.
func TestTrackFlowBounds(t *testing.T) {
	side := relay.FlowSide{Total: 42}
	for i := range relay.TrackFlowLimit {
		side.Legs = append(side.Legs, relay.FlowLeg{
			ID: uint64(i + 1), PeerRelay: true, RelayAddr: strings.Repeat("n", 16<<10) + "#2",
			Objects: 4, Shared: true, Dropped: 2, StreamResets: 1,
		})
	}
	f := trackFlow(relay.TrackFlow{Upstream: side, Downstream: side, Traffic: &relay.TrackTraffic{
		Dropped: 5, StreamResets: 3, SlowResets: 2,
	}})
	if proto.Size(f) > pageBytes || f.Upstream.Total != 42 || len(f.Upstream.Legs) != 1 || f.Upstream.Legs[0].Id != 1 {
		t.Fatalf("flow %d bytes, %d of %d upstream", proto.Size(f), len(f.Upstream.Legs), f.Upstream.Total)
	}
	leg := f.Downstream.Legs[0]
	if f.Traffic.Dropped != 5 || f.Traffic.StreamResets != 3 || f.Traffic.SlowResets != 2 ||
		!leg.Shared || leg.Objects != 4 || leg.Dropped != 2 || leg.StreamResets != 1 {
		t.Fatal("omitting registrations changed the counters")
	}
}
