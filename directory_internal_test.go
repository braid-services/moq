package moq

import (
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt/track"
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
