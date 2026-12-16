package moq

import (
	"errors"
	"fmt"

	"github.com/floatdrop/moq-go/pkg/moqt/track"
	"github.com/floatdrop/moq-go/pkg/relay"
	"google.golang.org/protobuf/proto"

	moqv1 "braid.services/moq/proto/braid/moq/v1"
)

func (s *mesh) getTrack(key *moqv1.DirectoryName) (*moqv1.TrackFlow, error) {
	if key == nil {
		return nil, errors.New("moq: get track: missing key")
	}
	if err := validName(key.Namespace, len(key.Name)); err != nil {
		return nil, fmt.Errorf("moq: get track: %w", err)
	}
	f := s.relay.TrackFlow(track.NewKey(key.Namespace, key.Name))
	return trackFlow(f), nil
}

func trackFlow(f relay.TrackFlow) *moqv1.TrackFlow {
	out := &moqv1.TrackFlow{Upstream: flowSide(f.Upstream), Downstream: flowSide(f.Downstream)}
	if t := f.Traffic; t != nil {
		out.Traffic = &moqv1.TrackTraffic{
			Epoch: t.Epoch, ElapsedMillis: t.Elapsed.Milliseconds(), LastObjectAgeMillis: t.LastObjectAgo.Milliseconds(),
			Received: t.Received, PayloadBytes: t.PayloadBytes, Queued: t.Queued,
			Dropped: t.Dropped, StreamResets: t.StreamResets, SlowResets: t.SlowResets,
		}
	}
	return out
}

func flowSide(s relay.FlowSide) *moqv1.FlowSide {
	out := &moqv1.FlowSide{Total: uint64(s.Total)}
	for _, leg := range s.Legs {
		out.Legs = append(out.Legs, &moqv1.FlowLeg{
			Id: leg.ID, Forward: leg.Forward, PeerRelay: leg.PeerRelay, RelayAddr: leg.RelayAddr,
			Objects: leg.Objects, Shared: leg.Shared, Dropped: leg.Dropped, StreamResets: leg.StreamResets,
		})
	}
	// Reserve 128 bytes for the nine traffic counters and all message headers.
	for proto.Size(out) > (pageBytes-128)/2 {
		out.Legs = out.Legs[:len(out.Legs)-1]
	}
	return out
}
