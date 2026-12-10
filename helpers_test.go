package moq_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/moqt/session/memconn"
	"github.com/floatdrop/moq-go/pkg/moqt/wire"
	"github.com/floatdrop/moq-go/pkg/relay"

	"braid.services/proc"
	"braid.services/proc/proctest"

	"braid.services/moq"
	moqv1 "braid.services/moq/proto/braid/moq/v1"
)

// network stands in for QUIC between relays: an endpoint is a name, and a
// dial is an in-memory connection to the listener of that name.
type network struct {
	mu    sync.Mutex
	ls    map[string]*listener
	dials map[string]int     // by endpoint
	lines map[string][]*line // the dialers' sides, by endpoint
	end   chan struct{}      // closed as the test ends, once cut
	once  sync.Once
}

func newNetwork() *network {
	return &network{ls: map[string]*listener{}, dials: map[string]int{}, lines: map[string][]*line{}, end: make(chan struct{})}
}

// cut makes the connections dialed to endpoint go silent, as a crashed
// host's do over QUIC until the idle timeout: the dialer's writes are
// lost, its reads wait, and it sees its connection open until the test
// ends, though a stream it opens anew fails. The host's own half closes,
// for a crashed host keeps none.
func (nw *network) cut(t *testing.T, endpoint string) {
	nw.once.Do(func() { t.Cleanup(func() { close(nw.end) }) })
	nw.mu.Lock()
	defer nw.mu.Unlock()
	for _, l := range nw.lines[endpoint] {
		l.dead.Store(true)
		_ = l.Conn.CloseWithError(0, "cut") // the line hides it from the dialer
	}
}

// listen is a new listener at endpoint, in place of any there.
func (nw *network) listen(endpoint string) *listener {
	l := &listener{conns: make(chan session.Conn), done: make(chan struct{})}
	nw.mu.Lock()
	defer nw.mu.Unlock()
	nw.ls[endpoint] = l
	return l
}

func (nw *network) dial(ctx context.Context, _ proc.NodeID, endpoint string) (session.Conn, error) {
	nw.mu.Lock()
	l := nw.ls[endpoint]
	nw.dials[endpoint]++
	nw.mu.Unlock()
	if l == nil {
		return nil, fmt.Errorf("no listener at %q", endpoint)
	}
	a, b := memconn.Pair(0)
	ln := &line{Conn: a, end: nw.end, closed: make(chan struct{})}
	ln.ctx = ln.alive(a.Context())
	nw.mu.Lock()
	nw.lines[endpoint] = append(nw.lines[endpoint], ln)
	nw.mu.Unlock()
	select {
	case l.conns <- b:
		return ln, nil
	case <-l.done:
		return nil, fmt.Errorf("listener at %q closed", endpoint)
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// dialRelay is a relay.Config.Dialer, which moq sets.
func (*network) dialRelay(context.Context, string) (session.Conn, error) {
	return nil, errors.New("not dialed")
}

func (nw *network) dialed(endpoint string) int {
	nw.mu.Lock()
	defer nw.mu.Unlock()
	return nw.dials[endpoint]
}

type listener struct {
	conns chan session.Conn
	done  chan struct{}
	once  sync.Once
}

func (l *listener) Accept(ctx context.Context) (session.Conn, error) {
	select {
	case c := <-l.conns:
		return c, nil
	case <-l.done:
		return nil, net.ErrClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (*listener) Addr() net.Addr { return nil }

func (l *listener) Close() error {
	l.once.Do(func() { close(l.done) })
	return nil
}

// start runs a relay on n, listening and advertised at endpoint, asking
// peers.
func start(t *testing.T, nw *network, n *proc.Node, endpoint string, peers ...string) *moq.Relay {
	t.Helper()
	r, err := moq.Start(n, moq.Config{
		Listener: nw.listen(endpoint), Endpoint: endpoint, Dial: nw.dial, Peers: peers,
		Relay: relay.Config{Logger: quiet},
	})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// cluster is nodes a, b and c, each with a relay at an endpoint of its
// name, all of them synced. Each has all three as Peers, as one list for
// every node would: a node passes over its own name.
func cluster(t *testing.T) (*proctest.Cluster, *network, map[string]*moq.Relay) {
	t.Helper()
	c := proctest.New(t, "a", "b", "c")
	nw := newNetwork()
	rs := map[string]*moq.Relay{}
	for _, name := range []string{"a", "b", "c"} {
		rs[name] = start(t, nw, c.Node(name), name, "a", "b", "c")
	}
	synctest.Wait()
	for name, r := range rs {
		if got := inspect(t, c.Node(name), r)["peers synced"]; got != "2" {
			t.Fatalf("%s: %s peers synced, want 2", name, got)
		}
	}
	return c, nw, rs
}

// inspect is r's inspect map, on its node n.
func inspect(t *testing.T, n *proc.Node, r *moq.Relay) map[string]string {
	t.Helper()
	info, err := n.Inspect(t.Context(), r.PID())
	if err != nil {
		t.Fatal(err)
	}
	return info
}

// connect is a session of r's node's program with r.
func connect(t *testing.T, r *moq.Relay) *session.Session {
	t.Helper()
	sess, err := r.Connect(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sess.Close(0, "done") })
	return sess
}

// quiet is the relays' logger: the tests check what they do, not what
// they log.
var quiet = slog.New(slog.DiscardHandler)

func ns(fields ...string) wire.TrackNamespace { return wire.Namespace(fields...) }

// announce has sess publish the namespace.
func announce(t *testing.T, sess *session.Session, fields ...string) *session.NamespacePublication {
	t.Helper()
	p, err := sess.PublishNamespace(t.Context(), &message.PublishNamespace{Namespace: ns(fields...)})
	if err != nil {
		t.Fatalf("PublishNamespace %v: %v", fields, err)
	}
	return p
}

// publish has sess publish the track name of the namespace fields.
func publish(t *testing.T, sess *session.Session, name string, fields ...string) *session.Publication {
	t.Helper()
	p, err := sess.Publish(t.Context(), &message.Publish{Namespace: ns(fields...), Name: []byte(name)})
	if err != nil {
		t.Fatalf("Publish %s: %v", name, err)
	}
	t.Cleanup(func() { _ = p.Close() })
	return p
}

// subscribe has sess subscribe to the track name of the namespace fields.
func subscribe(t *testing.T, sess *session.Session, name string, fields []string, params ...message.Parameter) *session.Subscription {
	t.Helper()
	sub, err := sess.Subscribe(t.Context(), &message.Subscribe{Namespace: ns(fields...), Name: []byte(name), Parameters: params})
	if err != nil {
		t.Fatalf("Subscribe %s: %v", name, err)
	}
	t.Cleanup(func() { _ = sub.Close() })
	return sub
}

// write writes payloads as the objects of group, on one subgroup of pub.
func write(t *testing.T, pub *session.Publication, group uint64, payloads ...string) {
	t.Helper()
	if err := writeGroup(pub, group, payloads...); err != nil {
		t.Fatal(err)
	}
}

func writeGroup(pub *session.Publication, group uint64, payloads ...string) error {
	sg, err := pub.OpenSubgroup(message.SubgroupHeader{SubgroupIDMode: message.SubgroupIDExplicit, GroupID: group})
	if err != nil {
		return err
	}
	for i, p := range payloads {
		if err := sg.WriteObjectAt(uint64(i), &message.SubgroupObject{Payload: []byte(p)}); err != nil {
			return err
		}
	}
	return sg.Close()
}

// reads is the payloads of the next subgroup stream sess accepts, once it
// ends.
func reads(t *testing.T, sess *session.Session) <-chan []string {
	t.Helper()
	out := make(chan []string, 1)
	go func() {
		defer close(out)
		ds, err := sess.AcceptDataStream(t.Context())
		if err != nil {
			return
		}
		in, ok := ds.(*session.IncomingSubgroupStream)
		if !ok {
			return
		}
		var got []string
		for {
			o, err := in.ReadDecoded()
			if err != nil {
				out <- got
				return
			}
			got = append(got, string(o.Payload))
		}
	}()
	return out
}

// namespaces reads what a SUBSCRIBE_NAMESPACE's stream says, as
// "+prefix" for a namespace published and "-prefix" for one done.
func namespaces(t *testing.T, sess *session.Session, prefix ...string) <-chan string {
	t.Helper()
	s, err := sess.SubscribeNamespace(t.Context(), &message.SubscribeNamespace{TrackNamespacePrefix: ns(prefix...)})
	if err != nil {
		t.Fatalf("SubscribeNamespace %v: %v", prefix, err)
	}
	t.Cleanup(func() { _ = s.Close() })
	out := make(chan string, 16)
	go func() {
		defer close(out)
		for {
			m, err := message.Parse(s.Stream)
			if err != nil {
				return
			}
			switch m := m.(type) {
			case *message.Namespace:
				out <- "+" + m.TrackNamespaceSuffix.String()
			case *message.NamespaceDone:
				out <- "-" + m.TrackNamespaceSuffix.String()
			}
		}
	}()
	return out
}

// next is what ch gives next, within a minute: a test whose bug leaves ch
// empty fails at once, though the relays' timers keep the bubble's clock
// running.
func next[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(time.Minute):
		t.Fatal("nothing came within a minute")
	}
	var zero T
	return zero
}

func is(t *testing.T, what string, got, want any) {
	t.Helper()
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("%s: %v, want %v", what, got, want)
	}
}

// run starts a relay on n with cfg, quiet.
func run(t *testing.T, n *proc.Node, cfg moq.Config) *moq.Relay {
	t.Helper()
	cfg.Relay.Logger = quiet
	r, err := moq.Start(n, cfg)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// advertised checks what r's node's copy holds: "b /room/b" for a
// namespace node b's relay advertises.
func advertised(t *testing.T, r *moq.Relay, want ...string) {
	t.Helper()
	if got := moq.Advertised(r); !slices.Equal(got, want) {
		t.Fatalf("advertised: %q, want %q", got, want)
	}
}

// wantPeers checks each peer's state as r, on n, reports it: "b synced".
func wantPeers(t *testing.T, n *proc.Node, r *moq.Relay, want string) {
	t.Helper()
	info := inspect(t, n, r)
	var got []string
	for _, k := range slices.Sorted(maps.Keys(info)) {
		if node, ok := strings.CutPrefix(k, "peer "); ok {
			got = append(got, node+" "+info[k])
		}
	}
	if s := strings.Join(got, ", "); s != want {
		t.Fatalf("%s's peers: %q, want %q", n.ID().Name, s, want)
	}
}

// couriers are the couriers of n's moq process.
func couriers(n *proc.Node) []proc.PID {
	var out []proc.PID
	for _, p := range n.Processes() {
		if p.Label == moq.CourierLabel {
			out = append(out, p.PID)
		}
	}
	return out
}

// idle is a process on n that waits until it is asked to exit.
func idle(t *testing.T, n *proc.Node) proc.PID {
	t.Helper()
	a, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
		<-p.Context().Done()
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return a.PID()
}

// sender is a process of n's, spawned now, that sends what it is given.
func sender(t *testing.T, n *proc.Node) func(to proc.PID, m proto.Message) {
	t.Helper()
	sends := make(chan func(*proc.Process[proto.Message]))
	if _, err := n.Spawn(func(p *proc.Process[proto.Message]) error {
		for {
			select {
			case send := <-sends:
				send(p)
			case <-p.Context().Done():
				return nil
			}
		}
	}); err != nil {
		t.Fatal(err)
	}
	return func(to proc.PID, m proto.Message) {
		sends <- func(p *proc.Process[proto.Message]) { _ = p.SendTo(to, m) }
		synctest.Wait()
	}
}

// tell sends m from n to to.
func tell(t *testing.T, n *proc.Node, to proc.Target, m proto.Message) {
	t.Helper()
	if err := proc.AddrOf[proto.Message](to).Send(t.Context(), n, m); err != nil {
		t.Fatal(err)
	}
}

// hello calls the moq process pid from n with a Hello naming process.
func hello(t *testing.T, n *proc.Node, pid, process proc.PID) {
	t.Helper()
	if _, err := proc.AddrOf[proto.Message](pid).Call[*moqv1.Hello](t.Context(), n, &moqv1.Hello{Process: process.Proto()}); err != nil {
		t.Fatal(err)
	}
}

func exit(t *testing.T, n *proc.Node, pid proc.PID) {
	t.Helper()
	if err := n.Exit(t.Context(), pid, "done"); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
}

// logs keeps what a cluster's nodes log, for a test to read.
type logs struct {
	mu sync.Mutex
	b  strings.Builder
}

func (l *logs) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(p)
}

func (l *logs) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// logged is a cluster of names whose nodes log to the logs returned.
func logged(t *testing.T, names ...string) (*proctest.Cluster, *logs) {
	l := &logs{}
	return proctest.NewWith(t, []proctest.Option{proctest.WithLogger(slog.New(slog.NewTextHandler(l, nil)))}, names...), l
}

// members is a Membership the test drives.
type members struct {
	mu       sync.Mutex
	failures int // Watch fails this many times first
	watches  []chan proc.MemberEvent
	up       []proc.Member
}

func (m *members) Watch(ctx context.Context) (<-chan proc.MemberEvent, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.failures > 0 {
		m.failures--
		return nil, errors.New("etcd is down")
	}
	ch := make(chan proc.MemberEvent, 16)
	for _, mb := range m.up {
		ch <- proc.MemberEvent{Member: mb, Up: true}
	}
	m.watches = append(m.watches, ch)
	context.AfterFunc(ctx, func() { m.end(ch) })
	return ch, nil
}

// emit reports mb up or down to every watch.
func (m *members) emit(mb proc.Member, up bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.up = slices.DeleteFunc(m.up, func(x proc.Member) bool { return x.Name == mb.Name })
	if up {
		m.up = append(m.up, mb)
	}
	for _, ch := range m.watches {
		ch <- proc.MemberEvent{Member: mb, Up: up}
	}
}

// vanish takes name out of what a new watch lists, telling no watch.
func (m *members) vanish(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.up = slices.DeleteFunc(m.up, func(x proc.Member) bool { return x.Name == name })
}

// end ends ch, or every watch.
func (m *members) end(ch chan proc.MemberEvent) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ended := func(w chan proc.MemberEvent) bool { return ch == nil || w == ch }
	for _, w := range m.watches {
		if ended(w) {
			close(w)
		}
	}
	m.watches = slices.DeleteFunc(m.watches, ended)
}

func selected(name string) proc.Member {
	return proc.Member{Name: name, Metadata: map[string]string{"moq": "yes"}}
}

// takesSelected is a Select that takes the members selected marks.
func takesSelected(m proc.Member) bool { return m.Metadata["moq"] == "yes" }

func subscription(name string, fields ...string) *message.Subscribe {
	return &message.Subscribe{Namespace: ns(fields...), Name: []byte(name)}
}

// line is the dialer's side of a connection, which a cut silences.
type line struct {
	session.Conn
	dead   atomic.Bool
	end    chan struct{}
	ctx    context.Context
	closed chan struct{} // closed as the dialer closes it
	once   sync.Once
}

// alive is a context done with ctx, unless the line is cut first: then it
// is done as the test ends, or the dialer closes the line.
func (l *line) alive(ctx context.Context) context.Context {
	out, cancel := context.WithCancel(context.Background())
	context.AfterFunc(ctx, func() {
		if l.dead.Load() {
			select {
			case <-l.end:
			case <-l.closed:
			}
		}
		cancel()
	})
	return out
}

// CloseWithError ends the line at once, cut or not, as closing a QUIC
// connection ends it on the side that closes it.
func (l *line) CloseWithError(code uint64, reason string) error {
	l.once.Do(func() { close(l.closed) })
	return l.Conn.CloseWithError(code, reason)
}

// wait, once the line is cut, holds what failed until the test ends.
func (l *line) wait(ctx context.Context, err error) error {
	if err != nil && l.dead.Load() {
		select {
		case <-l.end:
		case <-l.closed:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return err
}

func (l *line) Context() context.Context { return l.ctx }

func (l *line) OpenStream() (session.Stream, error) {
	s, err := l.Conn.OpenStream()
	if err != nil {
		return nil, err
	}
	return l.stream(s, s, l.alive(s.Context())), nil
}

func (l *line) OpenUniStream() (session.SendStream, error) {
	s, err := l.Conn.OpenUniStream()
	if err != nil {
		return nil, err
	}
	return l.stream(nil, s, l.alive(s.Context())), nil
}

func (l *line) AcceptStream(ctx context.Context) (session.Stream, error) {
	s, err := l.Conn.AcceptStream(ctx)
	if err != nil {
		return nil, l.wait(ctx, err)
	}
	return l.stream(s, s, l.alive(s.Context())), nil
}

func (l *line) AcceptUniStream(ctx context.Context) (session.ReceiveStream, error) {
	s, err := l.Conn.AcceptUniStream(ctx)
	if err != nil {
		return nil, l.wait(ctx, err)
	}
	return l.stream(s, nil, nil), nil
}

func (l *line) SendDatagram(p []byte) error {
	if l.dead.Load() {
		return nil
	}
	return l.Conn.SendDatagram(p)
}

func (l *line) ReceiveDatagram(ctx context.Context) ([]byte, error) {
	p, err := l.Conn.ReceiveDatagram(ctx)
	return p, l.wait(ctx, err)
}

// stream is a stream of a line: either half may be nil. reading ends as
// its reader cancels the read, which ends it at once on a cut line too.
type stream struct {
	l       *line
	r       session.ReceiveStream
	w       session.SendStream
	ctx     context.Context
	reading context.Context
	stop    context.CancelFunc
}

func (l *line) stream(r session.ReceiveStream, w session.SendStream, ctx context.Context) *stream {
	reading, stop := context.WithCancel(context.Background())
	return &stream{l: l, r: r, w: w, ctx: ctx, reading: reading, stop: stop}
}

func (s *stream) Read(p []byte) (int, error) {
	n, err := s.r.Read(p)
	return n, s.l.wait(s.reading, err)
}

func (s *stream) Write(p []byte) (int, error) {
	if s.l.dead.Load() {
		return len(p), nil
	}
	return s.w.Write(p)
}

func (s *stream) Close() error            { return s.w.Close() }
func (s *stream) CancelWrite(code uint64) { s.w.CancelWrite(code) }
func (s *stream) CancelRead(code uint64) {
	s.stop()
	s.r.CancelRead(code)
}
func (s *stream) Context() context.Context { return s.ctx }
