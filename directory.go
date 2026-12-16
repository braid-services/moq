package moq

import (
	"bytes"
	"cmp"
	"slices"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt/track"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	moqv1 "braid.services/moq/proto/braid/moq/v1"
	"braid.services/proc"
)

const (
	pageNames = 32
	pageNodes = 8
	pageBytes = 48 << 10
)

// A page retains only the nearest names on the requested side of the cursor.
type page struct {
	out    *moqv1.Directory
	filter *moqv1.DirectoryFilter
	limit  int
	back   bool
	search []byte
}

// directory runs on the moq process. Only a completed Sync contributes a peer's names.
func (s *mesh) directory(filter *moqv1.DirectoryFilter, namespaces bool) *moqv1.Directory {
	out := &moqv1.Directory{Peers: uint32(len(s.peers))}
	p := page{
		out: out, filter: filter, back: filter.GetBefore() != nil,
		search: []byte(filter.GetSearch()),
		limit:  int(min(cmp.Or(filter.GetLimit(), pageNames), pageNames)),
	}
	s.st.mu.Lock()
	p.read(s.n.ID(), s.cfg.Endpoint == "", namespaces, &ads{tracks: s.st.tracks, spaces: s.st.spaces})
	s.st.mu.Unlock()
	for node, pr := range s.peers {
		if pr.ads == nil {
			out.Missing = firstNodes(out.Missing, node, cmp.Compare[string])
			continue
		}
		out.Synced++
		p.read(pr.relay, false, namespaces, pr.ads)
	}
	return p.finish()
}

func (p *page) read(node proc.NodeID, localOnly, namespaces bool, a *ads) {
	if namespaces {
		for _, info := range a.spaces {
			p.add(track.FullTrackName{Namespace: info.Prefix}, node, localOnly, info.PublishedAt)
		}
		return
	}
	for _, info := range a.tracks {
		p.add(info.FullName, node, localOnly, info.PublishedAt)
	}
}

func (p *page) add(key track.FullTrackName, node proc.NodeID, localOnly bool, at time.Time) {
	ns, name := key.Namespace, key.Name
	if !ns.HasPrefix(p.filter.GetPrefix()) || !bytes.Contains(name, p.search) && !slices.ContainsFunc(ns, func(field []byte) bool {
		return bytes.Contains(field, p.search)
	}) {
		return
	}
	out := p.out
	out.Advertisements++
	if cursor := cmp.Or(p.filter.GetAfter(), p.filter.GetBefore()); cursor != nil && p.compare(cursor, key) >= 0 {
		out.Previous = true
		return
	}
	i, found := slices.BinarySearchFunc(out.Entries, key, func(e *moqv1.DirectoryEntry, k track.FullTrackName) int {
		return p.compare(e.Key, k)
	})
	if !found {
		if len(out.Entries) == p.limit {
			out.Next = true
			if i == p.limit {
				return
			}
			out.Entries = out.Entries[:p.limit-1]
		}
		out.Entries = slices.Insert(out.Entries, i, &moqv1.DirectoryEntry{
			Key: &moqv1.DirectoryName{Namespace: ns, Name: name},
		})
	}
	entry := out.Entries[i]
	entry.RelayCount++
	ad := &moqv1.Advertiser{Node: node.Name, Incarnation: node.Incarnation, LocalOnly: localOnly}
	if ts := timestamppb.New(at); !at.IsZero() && ts.IsValid() {
		ad.PublishedAt = ts
	}
	entry.Relays = firstNodes(entry.Relays, ad, func(a, b *moqv1.Advertiser) int {
		return cmp.Compare(a.Node, b.Node)
	})
}

func (p *page) compare(a *moqv1.DirectoryName, b track.FullTrackName) int {
	order := slices.CompareFunc(a.Namespace, b.Namespace, bytes.Compare)
	if order == 0 {
		order = bytes.Compare(a.Name, b.Name)
	}
	if p.back {
		return -order
	}
	return order
}

func firstNodes[T any](nodes []T, v T, compare func(T, T) int) []T {
	i, _ := slices.BinarySearchFunc(nodes, v, compare)
	if i == pageNodes {
		return nodes
	}
	return slices.Insert(nodes[:min(len(nodes), pageNodes-1)], i, v)
}

// Reserve room for one missing peer and a first entry even with 16 KiB node names.
func (p *page) finish() *moqv1.Directory {
	out := p.out
	for proto.Size(&moqv1.Directory{Missing: out.Missing}) > 18<<10 {
		out.Missing = out.Missing[:len(out.Missing)-1]
	}
	for _, entry := range out.Entries {
		for len(entry.Relays) > 1 && //nomutant:conditionals-boundary a 4 KiB key and one 16 KiB node fit
			proto.Size(entry) > 28<<10 {
			entry.Relays = entry.Relays[:len(entry.Relays)-1]
		}
	}
	for len(out.Entries) > 1 && //nomutant:conditionals-boundary 18 KiB of peers and one 28 KiB entry fit
		proto.Size(out) > pageBytes {
		out.Next = true
		out.Entries = out.Entries[:len(out.Entries)-1]
	}
	if p.back {
		slices.Reverse(out.Entries)
		out.Previous, out.Next = out.Next, out.Previous
	}
	// A local caller may change every byte of its answer.
	return proto.CloneOf(out)
}
