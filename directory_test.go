package moq_test

import (
	"bytes"
	"fmt"
	"slices"
	"strings"
	"testing"
	"testing/synctest"

	"google.golang.org/protobuf/proto"

	"braid.services/moq"
	moqv1 "braid.services/moq/proto/braid/moq/v1"
	"braid.services/proc"
	"braid.services/proc/proctest"
)

func directory(t *testing.T, n *proc.Node, r *moq.Relay, query proto.Message) *moqv1.Directory {
	t.Helper()
	synctest.Wait()
	d, err := proc.AddrOf[proto.Message](r.PID()).Call[*moqv1.Directory](t.Context(), n, query)
	if err != nil {
		t.Fatal(err)
	}
	if size := proto.Size(d); size > 48<<10 {
		t.Fatalf("page of %d bytes", size)
	}
	return d
}

// Guards I18.
func TestDirectory(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		a, b := connect(t, rs["a"]), connect(t, rs["b"])
		announce(t, a, "room")
		announce(t, a, "empty")
		announce(t, b, "room")
		publish(t, a, "video", "room", "42")
		publish(t, a, "video", "room/42")
		audio := publish(t, a, "audio", "room")
		publish(t, b, "audio", "room")
		publish(t, b, "\xff\x00", "\xfe")
		read := func(q proto.Message) *moqv1.Directory { return directory(t, c.Node("a"), rs["a"], q) }
		d := read(&moqv1.ListTracks{})
		if d.Peers != 2 || d.Synced != 2 || d.Advertisements != 5 || len(d.Entries) != 4 || d.Next || d.Previous {
			t.Fatalf("directory: %v", d)
		}
		first := d.Entries[0]
		if string(first.Key.Name) != "audio" || first.RelayCount != 2 || len(first.Relays) != 2 {
			t.Fatalf("audio: %v", first)
		}
		for i, node := range []string{"a", "b"} {
			ad := first.Relays[i]
			if ad.Node != node || ad.Incarnation != c.Node(node).ID().Incarnation || ad.LocalOnly || ad.PublishedAt == nil {
				t.Fatalf("advertiser: %v", ad)
			}
		}
		if len(d.Entries[1].Key.Namespace) != 2 || len(d.Entries[2].Key.Namespace) != 1 || string(d.Entries[3].Key.Name) != "\xff\x00" {
			t.Fatalf("track names: %v", d)
		}
		first.Key.Namespace[0][0], first.Key.Name[0], d.Entries[3].Key.Name[0] = 0, 0, 0
		f := &moqv1.DirectoryFilter{Prefix: ns("room")}
		d = read(&moqv1.ListTracks{Filter: f})
		if len(d.Entries) != 2 || string(d.Entries[0].Key.Name) != "audio" || d.Entries[0].RelayCount != 2 {
			t.Fatalf("field prefix, after editing a reply: %v", d)
		}
		f.Search = "42"
		d = read(&moqv1.ListTracks{Filter: f})
		if len(d.Entries) != 1 || string(d.Entries[0].Key.Name) != "video" {
			t.Fatalf("namespace search: %v", d)
		}
		f.Search = "dio"
		if d = read(&moqv1.ListTracks{Filter: f}); len(d.Entries) != 1 || d.Advertisements != 2 {
			t.Fatalf("name search: %v", d)
		}
		d = read(&moqv1.ListNamespaces{})
		if len(d.Entries) != 2 || string(d.Entries[0].Key.Namespace[0]) != "empty" || d.Entries[1].RelayCount != 2 || d.Advertisements != 3 {
			t.Fatalf("announcements: %v", d)
		}
		d = read(&moqv1.ListTracks{Filter: &moqv1.DirectoryFilter{Prefix: ns("\xfe")}})
		if len(d.Entries) != 1 || !bytes.Equal(d.Entries[0].Key.Name, []byte{255, 0}) {
			t.Fatalf("binary name changed: %v", d)
		}
		if err := audio.Close(); err != nil {
			t.Fatal(err)
		}
		d = directory(t, c.Node("c"), rs["b"], &moqv1.ListTracks{Filter: f})
		if len(d.Entries) != 1 || d.Entries[0].RelayCount != 1 || d.Entries[0].Relays[0].Node != "b" {
			t.Fatalf("after withdrawal: %v", d)
		}
		exit(t, c.Node("b"), rs["b"].PID())
		d = read(&moqv1.ListTracks{Filter: f})
		if d.Synced != 1 || !slices.Equal(d.Missing, []string{"b"}) || len(d.Entries) != 0 {
			t.Fatalf("after relay exit: %v", d)
		}
		exit(t, c.Node("c"), rs["c"].PID())
		if d := read(&moqv1.ListTracks{}); d.Synced != 0 || !slices.Equal(d.Missing, []string{"b", "c"}) {
			t.Fatalf("after both relays exit: %v", d)
		}
	})
}

// Guards I18.
func TestDirectoryPages(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		n := proctest.New(t, "a").Node("a")
		r, err := moq.Start(n, moq.Config{})
		if err != nil {
			t.Fatal(err)
		}
		pub := connect(t, r)
		for i := range 40 {
			publish(t, pub, fmt.Sprintf("t%02d", i))
		}
		f := &moqv1.DirectoryFilter{Limit: 1000}
		read := func() *moqv1.Directory { return directory(t, n, r, &moqv1.ListTracks{Filter: f}) }
		first := read()
		if len(first.Entries) != 32 || !first.Next || first.Previous || !first.Entries[0].Relays[0].LocalOnly {
			t.Fatalf("first: %v", first)
		}
		f.Cursor = &moqv1.DirectoryFilter_After{After: first.Entries[31].Key}
		last := read()
		if len(last.Entries) != 8 || last.Next || !last.Previous || string(last.Entries[0].Key.Name) != "t32" {
			t.Fatalf("last: %v", last)
		}
		f.Cursor = &moqv1.DirectoryFilter_Before{Before: last.Entries[0].Key}
		if d := read(); !proto.Equal(first, d) {
			t.Fatalf("previous: %v, want %v", d, first)
		}
		f.Limit = 2
		if d := read(); len(d.Entries) != 2 || !d.Next || !d.Previous || string(d.Entries[0].Key.Name) != "t30" {
			t.Fatalf("middle: %v", d)
		}
		for i := range 14 {
			publish(t, pub, fmt.Sprintf("%02d", i)+strings.Repeat("x", 4094))
		}
		f = &moqv1.DirectoryFilter{Search: "xxx"}
		d := read()
		if len(d.Entries) == 0 || len(d.Entries) >= 14 || !d.Next || d.Advertisements != 14 {
			t.Fatalf("long names: %d entries, next %t, %d ads", len(d.Entries), d.Next, d.Advertisements)
		}
	})
}
