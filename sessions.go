package moq

import (
	"github.com/floatdrop/moq-go/pkg/relay"
	"google.golang.org/protobuf/proto"

	moqv1 "braid.services/moq/proto/braid/moq/v1"
)

func sessionInfo(s relay.SessionInfo) *moqv1.SessionInfo {
	return &moqv1.SessionInfo{
		Id: s.ID, AgeMillis: s.Age.Milliseconds(), InProcess: s.InProcess, PeerRelay: s.PeerRelay,
		RelayAddr: s.RelayAddr, ReportedRelay: s.ReportedRelay,
		Upstream: uint64(s.Upstream), Downstream: uint64(s.Downstream),
	}
}

func sessionPage(p relay.SessionPage) *moqv1.SessionPage {
	out := &moqv1.SessionPage{Total: uint64(p.Total), More: p.More}
	for _, s := range p.Sessions {
		out.Sessions = append(out.Sessions, sessionInfo(s))
	}
	for proto.Size(out) > pageBytes {
		out.More = true
		out.Sessions = out.Sessions[:len(out.Sessions)-1]
	}
	return out
}

func sessionDetail(d relay.SessionDetail, ok bool) *moqv1.SessionDetail {
	if !ok {
		return &moqv1.SessionDetail{}
	}
	out := &moqv1.SessionDetail{Session: sessionInfo(d.Session), More: d.More}
	for _, r := range d.Registrations {
		out.Registrations = append(out.Registrations, &moqv1.SessionRegistration{
			Key:      &moqv1.DirectoryName{Namespace: r.Track.Namespace, Name: r.Track.Name},
			Upstream: r.Upstream, Leg: flowLeg(r.Leg),
		})
	}
	for proto.Size(out) > pageBytes {
		out.More = true
		out.Registrations = out.Registrations[:len(out.Registrations)-1]
	}
	return out
}
