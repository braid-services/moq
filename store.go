package moq

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt/track"
	"github.com/floatdrop/moq-go/pkg/moqt/wire"
	"github.com/floatdrop/moq-go/pkg/relay/discovery"
)

// errForeign is what the store answers for another relay's address: a node
// advertises for itself only.
var errForeign = errors.New("moq: a node's store takes its own relay's advertisements only")

// change is a pending change to an advertisement: its value, or its end.
type change[T any] struct {
	info T
	gone bool
}

// store is a node's discovery.DiscoveryStore. Its copy holds every relay's
// advertisements, this node's and its peers'; beside it, under mu, are this
// node's own, and their changes not yet sent to the peers. Nothing in it
// waits on a peer: moq-go's registries call it holding their locks.
type store struct {
	copy *discovery.MemoryStore
	here string

	mu        sync.Mutex
	tracks    map[track.Key]discovery.TrackInfo
	spaces    map[string]discovery.NamespaceInfo // by namespaceKey
	tracksTo  map[track.Key]change[discovery.TrackInfo]
	spacesTo  map[string]change[discovery.NamespaceInfo]
	withdrawn bool
	notify    func() // tells the moq process that changes wait; nil until it runs
}

var _ discovery.DiscoveryStore = (*store)(nil)

func newStore(here string) *store {
	return &store{
		copy: discovery.NewMemoryStore(), here: here,
		tracks: map[track.Key]discovery.TrackInfo{}, spaces: map[string]discovery.NamespaceInfo{},
		tracksTo: map[track.Key]change[discovery.TrackInfo]{}, spacesTo: map[string]change[discovery.NamespaceInfo]{},
	}
}

// PublishTrack advertises a track of this node's relay.
func (s *store) PublishTrack(ctx context.Context, info discovery.TrackInfo) error {
	if info.RelayAddr != s.here {
		return fmt.Errorf("%w: track %v of %q", errForeign, info.FullName, info.RelayAddr)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.withdrawn {
		return discovery.ErrWithdrawn
	}
	if info.PublishedAt.IsZero() {
		info.PublishedAt = time.Now()
	}
	if err := s.copy.PublishTrack(ctx, info); err != nil {
		return err
	}
	s.tracks[info.Key] = info
	s.changed(func() { s.tracksTo[info.Key] = change[discovery.TrackInfo]{info: info} })
	return nil
}

// UnpublishTrack ends the advertisement of a track of this node's relay.
func (s *store) UnpublishTrack(ctx context.Context, key track.Key, relayAddr string) error {
	if relayAddr != s.here {
		return fmt.Errorf("%w: %q", errForeign, relayAddr)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.copy.UnpublishTrack(ctx, key, relayAddr); err != nil {
		return err
	}
	info, ok := s.tracks[key]
	if !ok {
		return nil
	}
	delete(s.tracks, key)
	s.changed(func() { s.tracksTo[key] = change[discovery.TrackInfo]{info: info, gone: true} })
	return nil
}

// PublishNamespace advertises a namespace prefix of this node's relay.
func (s *store) PublishNamespace(ctx context.Context, info discovery.NamespaceInfo) error {
	if info.RelayAddr != s.here {
		return fmt.Errorf("%w: namespace %v of %q", errForeign, info.Prefix, info.RelayAddr)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.withdrawn {
		return discovery.ErrWithdrawn
	}
	if info.PublishedAt.IsZero() {
		info.PublishedAt = time.Now()
	}
	if err := s.copy.PublishNamespace(ctx, info); err != nil {
		return err
	}
	k := namespaceKey(info.Prefix)
	s.spaces[k] = info
	s.changed(func() { s.spacesTo[k] = change[discovery.NamespaceInfo]{info: info} })
	return nil
}

// UnpublishNamespace ends the advertisement of a namespace prefix of this
// node's relay.
func (s *store) UnpublishNamespace(ctx context.Context, prefix wire.TrackNamespace, relayAddr string) error {
	if relayAddr != s.here {
		return fmt.Errorf("%w: %q", errForeign, relayAddr)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.copy.UnpublishNamespace(ctx, prefix, relayAddr); err != nil {
		return err
	}
	k := namespaceKey(prefix)
	info, ok := s.spaces[k]
	if !ok {
		return nil
	}
	delete(s.spaces, k)
	s.changed(func() { s.spacesTo[k] = change[discovery.NamespaceInfo]{info: info, gone: true} })
	return nil
}

// Withdraw ends every advertisement of this node's relay, for good.
func (s *store) Withdraw(ctx context.Context, relayAddr string) error {
	if relayAddr != s.here {
		return fmt.Errorf("%w: %q", errForeign, relayAddr)
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.withdrawn {
		return nil
	}
	if err := s.copy.Withdraw(ctx, relayAddr); err != nil {
		return err
	}
	s.withdrawn = true
	s.changed(func() {
		for k, info := range s.tracks {
			s.tracksTo[k] = change[discovery.TrackInfo]{info: info, gone: true}
		}
		for k, info := range s.spaces {
			s.spacesTo[k] = change[discovery.NamespaceInfo]{info: info, gone: true}
		}
	})
	clear(s.tracks)
	clear(s.spaces)
	return nil
}

func (s *store) FindTrack(ctx context.Context, key track.Key) ([]discovery.TrackInfo, error) {
	return s.copy.FindTrack(ctx, key)
}

func (s *store) FindNamespace(ctx context.Context, ns wire.TrackNamespace) ([]discovery.NamespaceInfo, error) {
	return s.copy.FindNamespace(ctx, ns)
}

func (s *store) FindNamespacesUnder(ctx context.Context, prefix wire.TrackNamespace) ([]discovery.NamespaceInfo, error) {
	return s.copy.FindNamespacesUnder(ctx, prefix)
}

func (s *store) WatchTracks(ctx context.Context) (<-chan discovery.TrackEvent, error) {
	return s.copy.WatchTracks(ctx)
}

func (s *store) WatchNamespaces(ctx context.Context) (<-chan discovery.NamespaceEvent, error) {
	return s.copy.WatchNamespaces(ctx)
}

// Close ends every watch; the store answers discovery.ErrClosed after.
func (s *store) Close() error { return s.copy.Close() }

// changed records a change with f, under mu, and tells the moq process if
// none waited before it.
func (s *store) changed(f func()) {
	idle := len(s.tracksTo)+len(s.spacesTo) == 0
	f()
	if idle && s.notify != nil {
		s.notify()
	}
}

// listen has notify called once changes wait, and now if some do.
func (s *store) listen(notify func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.notify = notify
	if len(s.tracksTo)+len(s.spacesTo) > 0 {
		notify()
	}
}

// take returns the changes not yet sent, and forgets them.
func (s *store) take() (map[track.Key]change[discovery.TrackInfo], map[string]change[discovery.NamespaceInfo]) {
	s.mu.Lock()
	defer s.mu.Unlock()
	tracks, spaces := s.tracksTo, s.spacesTo
	s.tracksTo, s.spacesTo = map[track.Key]change[discovery.TrackInfo]{}, map[string]change[discovery.NamespaceInfo]{}
	return tracks, spaces
}

// own returns this node's advertisements.
func (s *store) own() ([]discovery.TrackInfo, []discovery.NamespaceInfo) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Collect(maps.Values(s.tracks)), slices.Collect(maps.Values(s.spaces))
}

// counts returns how many tracks and namespaces this node's relay
// advertises.
func (s *store) counts() (tracks, spaces int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.tracks), len(s.spaces)
}

// namespaceKey is a namespace's canonical map key: its wire encoding, so
// that distinct field lists never collide.
func namespaceKey(ns wire.TrackNamespace) string {
	w := wire.NewWriter(nil)
	w.TrackNamespace(ns)
	return string(w.Bytes())
}
