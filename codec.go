package moq

import (
	"cmp"
	"maps"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/floatdrop/moq-go/pkg/moqt/track"
	"github.com/floatdrop/moq-go/pkg/moqt/wire"
	"github.com/floatdrop/moq-go/pkg/relay/discovery"

	moqv1 "braid.services/moq/proto/braid/moq/v1"
)

// budget bounds a Sync or an Update, roughly, in bytes: well under the
// smallest proc.Config.MaxMessageSize a node may have. A track whose
// advertisement alone is larger is not sent.
var budget = 32 << 10

// ads are a relay's advertisements, as a node keeps them.
type ads struct {
	tracks map[track.Key]discovery.TrackInfo
	spaces map[string]discovery.NamespaceInfo // by namespaceKey
}

func newAds() *ads {
	return &ads{tracks: map[track.Key]discovery.TrackInfo{}, spaces: map[string]discovery.NamespaceInfo{}}
}

// add takes the valid advertisements of a Sync or an Update.
func (a *ads) add(addr string, tracks []*moqv1.Track, spaces []*moqv1.Namespace) {
	for _, t := range tracks {
		if info, ok := trackInfo(t, addr); ok {
			a.tracks[info.Key] = info
		}
	}
	for _, n := range spaces {
		if info, ok := namespaceInfo(n, addr); ok {
			a.spaces[namespaceKey(info.Prefix)] = info
		}
	}
}

func trackProto(info discovery.TrackInfo) *moqv1.Track {
	return &moqv1.Track{
		Namespace:   info.FullName.Namespace,
		Name:        info.FullName.Name,
		Properties:  info.Properties,
		PublishedAt: timestamppb.New(info.PublishedAt),
	}
}

// trackName is a track's advertisement with only its name: its end.
func trackName(info discovery.TrackInfo) *moqv1.Track {
	return &moqv1.Track{Namespace: info.FullName.Namespace, Name: info.FullName.Name}
}

func namespaceProto(info discovery.NamespaceInfo) *moqv1.Namespace {
	return &moqv1.Namespace{Prefix: info.Prefix, PublishedAt: timestamppb.New(info.PublishedAt)}
}

// trackInfo is t as the relay at addr advertises it, and whether it is a
// valid full track name.
func trackInfo(t *moqv1.Track, addr string) (discovery.TrackInfo, bool) {
	ns := wire.TrackNamespace(t.GetNamespace())
	name := t.GetName()
	if validName(ns, len(name)) != nil {
		return discovery.TrackInfo{}, false
	}
	return discovery.TrackInfo{
		Key:         track.NewKey(ns, name),
		FullName:    track.FullTrackName{Namespace: ns, Name: name},
		Properties:  t.GetProperties(),
		RelayAddr:   addr,
		PublishedAt: published(t.GetPublishedAt()),
	}, true
}

// namespaceInfo is n as the relay at addr advertises it, and whether it is
// a valid namespace prefix.
func namespaceInfo(n *moqv1.Namespace, addr string) (discovery.NamespaceInfo, bool) {
	ns := wire.TrackNamespace(n.GetPrefix())
	if validName(ns, 0) != nil {
		return discovery.NamespaceInfo{}, false
	}
	return discovery.NamespaceInfo{Prefix: ns, RelayAddr: addr, PublishedAt: published(n.GetPublishedAt())}, true
}

func published(ts *timestamppb.Timestamp) time.Time {
	if ts == nil {
		return time.Time{}
	}
	return ts.AsTime()
}

// parts packs items into parts of at most budget bytes, by their encoded
// size, in order; an item larger than budget alone is dropped.
type parts[T any] struct {
	out  [][]T
	cur  []T
	size int
}

func (p *parts[T]) add(item T, size int) {
	if size > budget {
		return
	}
	if p.size+size > budget {
		p.out, p.cur, p.size = append(p.out, p.cur), nil, 0
	}
	p.cur = append(p.cur, item)
	p.size += size
}

func (p *parts[T]) done() [][]T {
	if p.cur != nil {
		p.out = append(p.out, p.cur)
	}
	return p.out
}

// syncs packs tracks and spaces into the parts of a Sync, at least one;
// the caller sets their process, endpoint, first and more.
func syncs(tracks []discovery.TrackInfo, spaces []discovery.NamespaceInfo) []*moqv1.Sync {
	var ps parts[proto.Message]
	for _, info := range sortedTracks(tracks) {
		t := trackProto(info)
		ps.add(t, proto.Size(t))
	}
	for _, info := range sortedSpaces(spaces) {
		n := namespaceProto(info)
		ps.add(n, proto.Size(n))
	}
	var out []*moqv1.Sync
	for _, part := range ps.done() {
		s := &moqv1.Sync{}
		for _, m := range part {
			switch m := m.(type) {
			case *moqv1.Track:
				s.Tracks = append(s.Tracks, m)
			case *moqv1.Namespace:
				s.Namespaces = append(s.Namespaces, m)
			}
		}
		out = append(out, s)
	}
	if len(out) == 0 {
		out = append(out, &moqv1.Sync{})
	}
	return out
}

// updates packs changes into the parts of an Update; none when there are
// none.
func updates(tracks map[track.Key]change[discovery.TrackInfo], spaces map[string]change[discovery.NamespaceInfo]) []*moqv1.Update {
	type item struct {
		m    proto.Message
		gone bool
	}
	var ps parts[item]
	for _, k := range slices.SortedFunc(maps.Keys(tracks), compareKeys) {
		c := tracks[k]
		t := trackProto(c.info)
		if c.gone || proto.Size(t) > budget {
			// One too large to send ends what peers hold, as a Sync leaves it out.
			c.gone, t = true, trackName(c.info)
		}
		ps.add(item{t, c.gone}, proto.Size(t))
	}
	for _, k := range slices.Sorted(maps.Keys(spaces)) {
		c := spaces[k]
		n := namespaceProto(c.info)
		ps.add(item{n, c.gone}, proto.Size(n))
	}
	var out []*moqv1.Update
	for _, part := range ps.done() {
		u := &moqv1.Update{}
		for _, it := range part {
			switch m := it.m.(type) {
			case *moqv1.Track:
				if it.gone {
					u.UnpublishedTracks = append(u.UnpublishedTracks, m)
				} else {
					u.PublishedTracks = append(u.PublishedTracks, m)
				}
			case *moqv1.Namespace:
				if it.gone {
					u.UnpublishedNamespaces = append(u.UnpublishedNamespaces, m)
				} else {
					u.PublishedNamespaces = append(u.PublishedNamespaces, m)
				}
			}
		}
		out = append(out, u)
	}
	return out
}

func compareKeys(a, b track.Key) int { return slices.Compare(a.Bytes(), b.Bytes()) }

func sortedTracks(ts []discovery.TrackInfo) []discovery.TrackInfo {
	return slices.SortedFunc(slices.Values(ts), func(a, b discovery.TrackInfo) int { return compareKeys(a.Key, b.Key) })
}

func sortedSpaces(ns []discovery.NamespaceInfo) []discovery.NamespaceInfo {
	return slices.SortedFunc(slices.Values(ns), func(a, b discovery.NamespaceInfo) int {
		return cmp.Compare(namespaceKey(a.Prefix), namespaceKey(b.Prefix))
	})
}
