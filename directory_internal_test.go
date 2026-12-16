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
