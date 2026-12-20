package moq

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/relay/discovery"

	"google.golang.org/protobuf/proto"

	"braid.services/proc"

	moqv1 "braid.services/moq/proto/braid/moq/v1"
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

// DelaySpawns holds the processes spawned for subscriptions and watches
// at the start of their run until gate closes.
func DelaySpawns(gate <-chan struct{}) func() {
	old := spawn
	spawn = func(n *proc.Node, fn func(*proc.Process[proto.Message]) error) (proc.Addr[proto.Message], error) {
		return old(n, func(p *proc.Process[proto.Message]) error {
			<-gate
			return fn(p)
		})
	}
	return func() { spawn = old }
}

// FailSpawns has the spawns of subscriptions and watches fail with err,
// and returns a function that sets them back.
func FailSpawns(err error) func() {
	old := spawn
	spawn = func(*proc.Node, func(*proc.Process[proto.Message]) error) (proc.Addr[proto.Message], error) {
		return proc.Addr[proto.Message]{}, err
	}
	return func() { spawn = old }
}

// FailSpawnsAfter is FailSpawns, each spawn failing once gate is closed.
func FailSpawnsAfter(gate <-chan struct{}, err error) func() {
	old := spawn
	spawn = func(*proc.Node, func(*proc.Process[proto.Message]) error) (proc.Addr[proto.Message], error) {
		<-gate
		return proc.Addr[proto.Message]{}, err
	}
	return func() { spawn = old }
}

// Parked counts the streams r's node's session holds for Track Aliases
// below 64 that no subscription takes, and drops them.
func Parked(r *Relay) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	n := 0
	for alias := range uint64(64) {
		n += r.o.demux.HandleTrack(alias, func(s *session.IncomingSubgroupStream) { s.Cancel(moqt.StreamResetCancelled) })
	}
	return n
}

// TakeLate hands s to a subscription's feed that is ending, as the demux
// may after HandleTrack retired the subscription's alias, and returns the
// count of the objects the feed sends of it.
func TakeLate(s *session.IncomingSubgroupStream) *atomic.Int64 {
	sent := new(atomic.Int64)
	f := &feed{over: true, streams: map[*session.IncomingSubgroupStream]bool{}, changed: make(chan struct{}, 1)}
	f.send = func(*moqv1.Object) { sent.Add(1) }
	f.take(s)
	return sent
}

// CloseOwn closes the session of r's node that Publish and Subscribe
// share, as the relay may.
func CloseOwn(r *Relay) {
	r.mu.Lock()
	defer r.mu.Unlock()
	_ = r.o.sess.Close(moqt.SessionNoError, "closed")
}

// PeersHeld is how many peers r holds, its process ended or not.
func PeersHeld(r *Relay) (n int) {
	r.m.locked(func() { n = len(r.m.peers) })
	return n
}

// SpacesHeld is how many namespaces r's own session publishes.
func SpacesHeld(r *Relay) int {
	r.o.mu.Lock()
	defer r.o.mu.Unlock()
	return len(r.o.spaces)
}
