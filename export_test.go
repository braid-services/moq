package moq

import (
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/relay/discovery"

	"braid.services/proc"
)

// SetBudget sets how large a Sync or an Update grows before the next one
// starts, and returns a function that sets it back.
func SetBudget(n int) func() {
	old := budget
	budget = n
	return func() { budget = old }
}

// Advertised is what r's node's copy holds, ordered: "a /room/42" for a
// namespace the relay of node a advertises, "a /video cam1 <properties>"
// for a track; a relay's incarnation is left out.
func Advertised(r *Relay) []string {
	ctx := context.Background()
	var out []string
	spaces, _ := r.m.st.FindNamespacesUnder(ctx, nil)
	for _, n := range spaces {
		out = append(out, fmt.Sprintf("%s %v", nodeOf(n.RelayAddr), n.Prefix))
	}
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	events, err := r.m.st.WatchTracks(wctx)
	if err == nil {
		for ev := range events {
			if ev.Op == discovery.OpSnapshotDone {
				break
			}
			found, _ := r.m.st.FindTrack(ctx, ev.Info.Key)
			if !slices.ContainsFunc(found, func(i discovery.TrackInfo) bool { return i.RelayAddr == ev.Info.RelayAddr }) {
				continue
			}
			out = append(out, fmt.Sprintf("%s %v %s %x", nodeOf(ev.Info.RelayAddr), ev.Info.FullName.Namespace, ev.Info.FullName.Name, ev.Info.Properties))
		}
	}
	slices.Sort(out)
	return out
}

func nodeOf(addr string) string {
	node, _, _ := strings.CutLast(addr, "#")
	return node
}

// RelayAddr is the RelayAddr of the relay of node id.
func RelayAddr(id proc.NodeID) string { return relayAddr(id) }

// Dial dials relayAddr as r's relay would.
func Dial(ctx context.Context, r *Relay, relayAddr string) (session.Conn, error) {
	return r.m.dial(ctx, relayAddr)
}

// Store is r's node's discovery store.
func Store(r *Relay) discovery.DiscoveryStore { return r.m.st }
