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
	return &moqv1.TrackFlow{Upstream: flowSide(f.Upstream), Downstream: flowSide(f.Downstream)}, nil
}

func flowSide(s relay.FlowSide) *moqv1.FlowSide {
	out := &moqv1.FlowSide{Total: uint64(s.Total)}
	for _, leg := range s.Legs {
		out.Legs = append(out.Legs, &moqv1.FlowLeg{
			Id: leg.ID, Forward: leg.Forward, PeerRelay: leg.PeerRelay, RelayAddr: leg.RelayAddr,
		})
	}
	// Leave room for both sides and their field headers, even with 16 KiB node names.
	for proto.Size(out) > pageBytes/2-8 {
		out.Legs = out.Legs[:len(out.Legs)-1]
	}
	return out
}
