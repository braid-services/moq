package moq_test

import (
	"strings"
	"testing"
	"testing/synctest"

	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"google.golang.org/protobuf/proto"

	moqv1 "braid.services/moq/proto/braid/moq/v1"
	"braid.services/proc"
)

// Guards I19.
func TestTrackFlow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		caller := c.Node("c")
		key := &moqv1.DirectoryName{Namespace: ns("room", "42"), Name: []byte("\xff\x00")}
		read := func(node string, k *moqv1.DirectoryName) *moqv1.TrackFlow {
			t.Helper()
			synctest.Wait()
			f, err := proc.AddrOf[proto.Message](rs[node].PID()).Call[*moqv1.TrackFlow](t.Context(), caller, &moqv1.GetTrack{Key: k})
			if err != nil {
				t.Fatal(err)
			}
			return f
		}
		only := func(side *moqv1.FlowSide) *moqv1.FlowLeg {
			t.Helper()
			if side.GetTotal() != 1 || len(side.Legs) != 1 || side.Legs[0].Id == 0 {
				t.Fatalf("want one registration: %v", side)
			}
			return side.Legs[0]
		}
		pub := connect(t, rs["a"])
		announce(t, pub, "room", "42")
		publish(t, pub, "\xff\x00", "room", "42")
		if f := read("b", key); f.Upstream.Total != 0 || f.Downstream.Total != 0 {
			t.Fatalf("advertisement taken for a subscription: %v", f)
		}
		sub := subscribe(t, connect(t, rs["b"]), "\xff\x00", []string{"room", "42"})
		a, b := read("a", key), read("b", key)
		publisher, incoming := only(a.Upstream), only(a.Downstream)
		dialled, subscriber := only(b.Upstream), only(b.Downstream)
		if publisher.PeerRelay || subscriber.PeerRelay || !incoming.PeerRelay || incoming.RelayAddr != "" ||
			!dialled.PeerRelay || dialled.RelayAddr != c.Node("a").ID().String() || !subscriber.Forward {
			t.Fatalf("origin: %v; edge: %v", a, b)
		}
		for _, other := range []*moqv1.DirectoryName{
			{Namespace: ns("room/42"), Name: key.Name},
			{Namespace: key.Namespace, Name: []byte("different")},
		} {
			if f := read("b", other); f.Upstream.Total != 0 || f.Downstream.Total != 0 {
				t.Fatalf("registration for another track: %v", f)
			}
		}
		if _, err := sub.Update(t.Context(), message.Parameters{message.ForwardParam(false)}); err != nil {
			t.Fatal(err)
		}
		if leg := only(read("b", key).Downstream); leg.Forward || leg.Id != subscriber.Id {
			t.Fatalf("paused: %v", leg)
		}
		_ = sub.Close()
		if f := read("b", key); f.Upstream.Total != 0 || f.Downstream.Total != 0 {
			t.Fatalf("after close: %v", f)
		}
		for _, invalid := range []*moqv1.DirectoryName{nil, {Namespace: ns("")}} {
			_, err := proc.AddrOf[proto.Message](rs["c"].PID()).Call[*moqv1.TrackFlow](t.Context(), caller, &moqv1.GetTrack{Key: invalid})
			if err == nil || !strings.HasPrefix(err.Error(), "moq:") {
				t.Fatalf("invalid key %v: %v", invalid, err)
			}
		}
	})
}
