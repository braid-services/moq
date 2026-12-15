package moq

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/relay"

	"braid.services/proc"
)

// Name is the name of a node's moq process, which the moq processes of
// other nodes say hello to.
const Name = "moq"

// Labels of the moq process, by which tools find it, and of the processes
// it runs.
const (
	Label           = "moq"
	CourierLabel    = "moq courier"
	MembershipLabel = "moq membership"
	ReplyLabel      = "moq reply"
)

// Config configures a node's relay, and how it meshes with other nodes'.
type Config struct {
	// Listener accepts the sessions of clients and of other nodes' relays;
	// the caller owns TLS and ALPN, as for relay.New. Start takes it: the
	// relay closes it as it stops, and Start if it fails. Nil accepts none:
	// the relay serves Connect alone.
	Listener relay.Listener
	// Endpoint is where other nodes' relays dial this one: what their Dial
	// is given to reach Listener. Empty, none does, and this node's relay
	// advertises nothing to them; it still dials theirs.
	Endpoint string
	// Dial connects to another node's relay at the endpoint it advertised.
	// The caller owns TLS and ALPN; peer names the node, for a TLS
	// ServerName say. Nil dials none: the relay serves what this node
	// publishes, and only that.
	Dial func(ctx context.Context, peer proc.NodeID, endpoint string) (session.Conn, error)
	// Peers are nodes asked for their relays' advertisements from the start,
	// whatever Membership reports, by name; none may be empty. The node's own
	// name is passed over.
	Peers []string
	// Membership reports the nodes of the cluster: each one it reports up
	// that Select takes is asked for its advertisements, and each one it
	// reports down is forgotten, unless Peers names it. It is usually the
	// node's own proc.Config.Membership. Unset, only Peers are asked, and
	// the nodes that ask this one.
	Membership proc.Membership
	// Select, if set, picks which nodes Membership reports up are asked:
	// those that run moq, by their Metadata, say; one it stops taking is
	// only answered, as a node that asks this one is. It runs on the
	// membership watch, not on the moq process.
	Select func(proc.Member) bool
	// Retry is how long after a node could not be reached, or ran no moq
	// process, it is asked again, doubling with each loss in a row up to 32
	// times as long, and how long after the membership watch ends it is
	// started again. Default 1s.
	Retry time.Duration
	// Relay configures the relay. moq sets its Discovery, RelayAddr and
	// Dialer, which must be unset. It adds to UpstreamSessionOptions and
	// PeerRelay: a session the relay dials to another node's carries an
	// AUTHORIZATION TOKEN of Token Type 0 and value "braid.moq.peer", and a
	// session that carries one is taken for a peer relay's, whose requests
	// are served from the relay's own publishers only. An Authorizer that
	// reads a session's SetupTokens finds it beside the application's.
	Relay relay.Config
}

// Relay is a node's relay, and its moq process.
type Relay struct {
	m   *mesh
	pid proc.PID

	mu sync.Mutex
	o  *own // the node's own session, for Publish and Subscribe, once begun
}

// Start runs n's relay, in a process registered as Name, which lasts until
// it is asked to exit or n stops. It meshes with the relays of the nodes
// cfg names, and of those that ask it. When the process ends, its relay
// withdraws what it advertised and stops: GOAWAY, then
// cfg.Relay.GoawayTimeout for its sessions to go.
func Start(n *proc.Node, cfg Config) (_ *Relay, err error) {
	defer func() {
		if err != nil && cfg.Listener != nil {
			_ = cfg.Listener.Close()
		}
	}()
	switch {
	case cfg.Relay.Discovery != nil || cfg.Relay.RelayAddr != "" || cfg.Relay.Dialer != nil:
		return nil, errors.New("moq: start: Config.Relay sets Discovery, RelayAddr or Dialer, which moq sets")
	case slices.Contains(cfg.Peers, ""):
		return nil, errors.New("moq: start: an empty name in Peers")
	case cfg.Endpoint != "" && cfg.Listener == nil:
		return nil, errors.New("moq: start: an Endpoint and no Listener")
	}
	if cfg.Retry <= 0 {
		cfg.Retry = time.Second
	}
	cfg.Retry = min(cfg.Retry, time.Duration(math.MaxInt64)>>maxBackoff)
	listener := cfg.Listener
	if listener == nil {
		listener = &idle{done: make(chan struct{})}
	}
	st := newStore(relayAddr(n.ID()))
	m := newMesh(n, cfg, st)
	rc := cfg.Relay
	rc.Discovery, rc.RelayAddr, rc.Dialer = st, st.here, m.dial
	rc.UpstreamSessionOptions, rc.PeerRelay = marked(rc.UpstreamSessionOptions), peerRelay(rc.PeerRelay)
	rc.Metrics = m.counts.wrap(rc.Metrics)
	m.relay = relay.New(listener, rc)
	a, err := n.Spawn(m.run, proc.WithName(Name), proc.WithLabel(Label), proc.WithInspect(m.inspect))
	if err != nil {
		return nil, fmt.Errorf("moq: start: %w", err)
	}
	return &Relay{m: m, pid: a.PID()}, nil
}

// peerToken marks the sessions a relay dials to another node's: Token Type
// 0 is "negotiated out-of-band" (§8.9), here among moq's relays.
var peerToken = message.Token{AliasType: message.AliasTypeUseValue, TokenValue: []byte("braid.moq.peer")}

// marked adds peerToken to the options of opts.
func marked(opts func(relayAddr string) []session.Option) func(string) []session.Option {
	return func(relayAddr string) []session.Option {
		var all []session.Option
		if opts != nil {
			all = opts(relayAddr)
		}
		return append(slices.Clip(all), session.WithSetupToken(peerToken))
	}
}

// peerRelay takes a session that carries peerToken for a peer relay's, and
// one peer does.
func peerRelay(peer func(*session.Session) bool) func(*session.Session) bool {
	return func(sess *session.Session) bool {
		return slices.ContainsFunc(sess.SetupTokens(), func(tok session.ResolvedToken) bool {
			return tok.Type == peerToken.TokenType && string(tok.Value) == string(peerToken.TokenValue)
		}) || peer != nil && peer(sess)
	}
}

// PID is the moq process.
func (r *Relay) PID() proc.PID { return r.pid }

// Connect returns a session of the node's own program with its relay, as
// relay.Relay.Connect does: what it publishes, every subscriber reaches,
// on this node or another, and it may subscribe to any track the cluster's
// relays carry. ctx bounds the session, which also ends with the relay.
func (r *Relay) Connect(ctx context.Context, opts ...session.Option) (*session.Session, error) {
	return r.m.relay.Connect(ctx, opts...)
}

// counts are what the moq process's inspect map reports of its relay.
type counts struct {
	sessions, subscriptions atomic.Int64
}

// wrap returns m, which may be nil, counting sessions and subscriptions.
func (c *counts) wrap(m relay.Metrics) relay.Metrics {
	if m == nil {
		m = relay.NopMetrics{}
	}
	cm := counting{m, c}
	if q, ok := m.(relay.ObjectQueueMetrics); ok {
		return countingQueue{cm, q}
	}
	return cm
}

type counting struct {
	relay.Metrics
	c *counts
}

func (m counting) SessionOpened(leg relay.Leg) {
	m.c.sessions.Add(1)
	m.Metrics.SessionOpened(leg)
}

func (m counting) SessionClosed(leg relay.Leg) {
	m.c.sessions.Add(-1)
	m.Metrics.SessionClosed(leg)
}

func (m counting) SubscriptionOpened(t relay.TrackRef) {
	m.c.subscriptions.Add(1)
	m.Metrics.SubscriptionOpened(t)
}

func (m counting) SubscriptionClosed(t relay.TrackRef) {
	m.c.subscriptions.Add(-1)
	m.Metrics.SubscriptionClosed(t)
}

type countingQueue struct {
	counting
	relay.ObjectQueueMetrics
}

// idle is the listener of a relay with none: it accepts nothing.
type idle struct {
	done chan struct{}
	once sync.Once
}

func (l *idle) Accept(ctx context.Context) (session.Conn, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-l.done:
		return nil, net.ErrClosed
	}
}

func (*idle) Addr() net.Addr { return nil }

func (l *idle) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}
