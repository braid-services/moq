package moq_test

import (
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"google.golang.org/protobuf/proto"

	moqv1 "braid.services/moq/proto/braid/moq/v1"
	"braid.services/proc"
)

// Guards I12, I20.
func TestReportedRelay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, nw, rs := cluster(t)
		peer := message.Token{AliasType: message.AliasTypeUseValue, TokenValue: []byte("braid.moq.peer")}
		name := func(s string) message.Token {
			return message.Token{AliasType: message.AliasTypeUseValue, TokenValue: []byte("braid.moq.node:" + s)}
		}
		claim := name("b#west#42")
		other := claim
		other.TokenType = 7
		var after uint64
		check := func(role bool, want string, tokens ...message.Token) {
			t.Helper()
			dialClient(t, nw, "a", tokens...)
			synctest.Wait()
			page, err := proc.AddrOf[proto.Message](rs["a"].PID()).Call[*moqv1.SessionPage](t.Context(), c.Node("c"), &moqv1.ListSessions{After: after})
			if err != nil || len(page.Sessions) != 1 {
				t.Fatalf("sessions: %v, %v", page, err)
			}
			s := page.Sessions[0]
			if s.PeerRelay != role || s.ReportedRelay != want || s.RelayAddr != "" {
				t.Fatalf("want peer %t, name %q; got %v", role, want, s)
			}
			after = s.Id
		}
		check(false, "", claim)
		check(true, "", peer)
		check(true, "", peer, other)
		check(true, "b#west#42", claim, peer)
		maxName := strings.Repeat("x", (16<<10)-2) + " ~#1"
		check(true, maxName, peer, name(maxName))
		check(true, "", peer, claim, name("b#43"))
		for _, bad := range []string{"", "#42", "b", "b#0", "b#01", "b#-1", "b#18446744073709551616",
			" b#2", "b #2", "b\n#2", "a\tb#2", "\xff#1", strings.Repeat("x", 1<<14+1) + "#1"} {
			check(true, "", peer, name(bad))
		}
	})
}

// Guards I20.
func TestSessions(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		caller := c.Node("c")
		list := func(node string, after uint64) *moqv1.SessionPage {
			t.Helper()
			synctest.Wait()
			page, err := proc.AddrOf[proto.Message](rs[node].PID()).Call[*moqv1.SessionPage](t.Context(), caller, &moqv1.ListSessions{After: after})
			if err != nil {
				t.Fatal(err)
			}
			return page
		}
		get := func(node string, id, after uint64) *moqv1.SessionDetail {
			t.Helper()
			synctest.Wait()
			d, err := proc.AddrOf[proto.Message](rs[node].PID()).Call[*moqv1.SessionDetail](t.Context(), caller, &moqv1.GetSession{Id: id, After: after})
			if err != nil {
				t.Fatal(err)
			}
			return d
		}
		a := connect(t, rs["a"])
		announce(t, a, "room", "42")
		p := publish(t, a, "\xff\x00", "room", "42")
		b := connect(t, rs["b"])
		before := list("b", 0)
		if before.Total != 1 || before.More || len(before.Sessions) != 1 || !before.Sessions[0].InProcess || before.Sessions[0].Downstream != 0 {
			t.Fatalf("idle: %v", before)
		}
		id := before.Sessions[0].Id
		sub := subscribe(t, b, "\xff\x00", []string{"room", "42"})
		got := reads(t, b)
		write(t, p, 1, "abc")
		<-got
		if _, err := sub.Update(t.Context(), message.Parameters{message.ForwardParam(false)}); err != nil {
			t.Fatal(err)
		}
		time.Sleep(345 * time.Millisecond)
		page := list("b", id)
		if page.Total != 2 || len(page.Sessions) != 1 || !page.Sessions[0].PeerRelay || page.Sessions[0].Id <= id ||
			page.Sessions[0].RelayAddr != c.Node("a").ID().String() || page.Sessions[0].Upstream != 1 {
			t.Fatalf("dialled: %v", page)
		}
		d := get("b", id, 0)
		if d.Session.GetId() != id || id == 0 || !d.Session.InProcess || d.Session.Downstream != 1 || d.Session.AgeMillis != 345 || d.More || len(d.Registrations) != 1 {
			t.Fatalf("subscriber: %v", d)
		}
		reg := d.Registrations[0]
		key := &moqv1.DirectoryName{Namespace: ns("room", "42"), Name: []byte("\xff\x00")}
		f, err := proc.AddrOf[proto.Message](rs["b"].PID()).Call[*moqv1.TrackFlow](t.Context(), caller, &moqv1.GetTrack{Key: key})
		if err != nil || reg.Upstream || !proto.Equal(reg.Key, key) || reg.Leg.GetSessionId() != id || reg.Leg.Objects != 1 ||
			reg.Leg.Forward || !proto.Equal(reg.Leg, f.Downstream.Legs[0]) {
			t.Fatalf("registration: %v; flow %v, %v", reg, f, err)
		}
		if d := get("b", id, reg.Leg.Id); d.Session.GetDownstream() != 1 || len(d.Registrations) != 0 || d.More {
			t.Fatalf("repeated cursor: %v", d)
		}
		up := get("b", f.Upstream.Legs[0].SessionId, 0)
		if len(up.Registrations) != 1 || !up.Registrations[0].Upstream || !proto.Equal(up.Registrations[0].Leg, f.Upstream.Legs[0]) {
			t.Fatalf("wrong upstream: %v", up)
		}
		origin := list("a", 0)
		if len(origin.Sessions) != 2 || !origin.Sessions[1].PeerRelay || origin.Sessions[1].RelayAddr != "" ||
			origin.Sessions[1].ReportedRelay != c.Node("b").ID().String() {
			t.Fatalf("inbound peer: %v", origin)
		}
		in := get("a", origin.Sessions[1].Id, 0)
		if in.Session.GetReportedRelay() != c.Node("b").ID().String() || len(in.Registrations) != 1 ||
			in.Registrations[0].Leg.GetReportedRelay() != in.Session.ReportedRelay {
			t.Fatalf("inbound session: %v", in)
		}
		_ = sub.Close()
		if d := get("b", id, 0); d.Session == nil || d.Session.Downstream != 0 || len(d.Registrations) != 0 {
			t.Fatalf("ended registration: %v", d)
		}
		_ = b.Close(moqt.SessionNoError, "done")
		if d := get("b", id, 0); d.Session != nil || len(d.Registrations) != 0 {
			t.Fatalf("closed session: %v", d)
		}
	})
}
