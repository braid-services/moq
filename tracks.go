package moq

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt"
	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/moqt/wire"
	"google.golang.org/protobuf/proto"

	"braid.services/proc"

	moqv1 "braid.services/moq/proto/braid/moq/v1"
)

// Track names a track: its namespace and its name.
type Track struct {
	Namespace wire.TrackNamespace
	Name      string
}

func (t Track) String() string { return t.Namespace.String() + "/" + t.Name }

// Namespace is the namespace of fields, one field each, as moq-go's
// wire.Namespace makes it.
func Namespace(fields ...string) wire.TrackNamespace { return wire.Namespace(fields...) }

// ReasonRelayStopped is the reason in the Down of a subscription or a
// watch that ended because its node's relay did.
const ReasonRelayStopped = "moq: relay stopped"

// spawn spawns the process of a subscription or a watch.
var spawn = func(n *proc.Node, fn func(*proc.Process[proto.Message]) error) (proc.Addr[proto.Message], error) {
	return n.Spawn(fn)
}

// own is the session of the node's own program with its relay that
// Publish and Subscribe share. It starts with the first of them, anew
// with the next once it ended, and ends as the relay stops. It declines
// the SUBSCRIBEs the relay sends it for the namespaces its publications
// hold, as their tracks are PUBLISHed.
type own struct {
	sess     *session.Session
	demux    *session.Demux
	stopping <-chan struct{} // the mesh's

	mu     sync.Mutex
	spaces map[string]*space

	gmu   sync.RWMutex
	grams map[uint64]func(*message.ObjectDatagram)
}

// space is a namespace the node's publications hold, published while any
// does.
type space struct {
	pub  *session.NamespacePublication
	held int
}

func (r *Relay) start() (*own, error) {
	sess, err := r.m.relay.Connect(context.Background())
	if err != nil {
		return nil, err
	}
	o := &own{
		sess: sess, demux: session.NewDemux(), stopping: r.m.stopping,
		spaces: map[string]*space{}, grams: map[uint64]func(*message.ObjectDatagram){},
	}
	ctx := context.Background()
	go func() { _ = o.demux.Run(ctx, sess) }()
	go o.datagrams(ctx)
	go o.decline(ctx)
	r.m.local(sess)
	return o, nil
}

// self is the node's own session: the one that runs, else a new one.
func (r *Relay) self() (*own, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.o != nil {
		select {
		case <-r.o.sess.Done():
		default:
			return r.o, nil
		}
	}
	o, err := r.start()
	if err != nil {
		return nil, err
	}
	r.o = o
	return o, nil
}

// ownFor is the node's own session, for a process of the relay's node.
func (r *Relay) ownFor(n *proc.Node) (*own, error) {
	if err := r.check(n); err != nil {
		return nil, err
	}
	return r.self()
}

// check refuses a process of another node than the relay's.
func (r *Relay) check(n *proc.Node) error {
	if n != r.m.n {
		return fmt.Errorf("a process of node %s, not of the relay's node %s", n.ID(), r.m.n.ID())
	}
	return nil
}

// validName refuses a namespace and a name that moq-go's parser refuses
// (§8.7): the relay would close the session that sent them.
func validName(ns wire.TrackNamespace, nameLen int) error {
	switch {
	case len(ns) > wire.MaxTrackNamespaceFields:
		return fmt.Errorf("%d namespace fields, max %d", len(ns), wire.MaxTrackNamespaceFields)
	case slices.ContainsFunc(ns, func(f []byte) bool { return len(f) == 0 }):
		return errors.New("an empty namespace field")
	case ns.ByteLen()+nameLen > wire.MaxFullTrackNameBytes:
		return fmt.Errorf("%d bytes, max %d", ns.ByteLen()+nameLen, wire.MaxFullTrackNameBytes)
	}
	return nil
}

// stopped reports whether the relay is stopping: what ends then, a
// PUBLISH_DONE for an upstream gone among it, ends with the relay.
func (o *own) stopped() bool {
	select {
	case <-o.stopping:
		return true
	default:
		return false
	}
}

func (o *own) decline(ctx context.Context) {
	for {
		req, err := o.sess.AcceptRequest(ctx)
		if err != nil {
			return
		}
		_ = req.RejectError(moqt.RequestDoesNotExist, "moq: no such track published here")
	}
}

// datagrams hands each datagram to the handler of its track alias, under
// gmu, so that a handler unrouted has finished. It drops a malformed one:
// the relay ends a malformed track (§12.1).
func (o *own) datagrams(ctx context.Context) {
	for {
		d, err := o.sess.ReceiveDatagram(ctx)
		switch {
		case errors.Is(err, session.ErrMalformedTrack):
			continue
		case err != nil:
			return
		}
		o.gmu.RLock()
		if h := o.grams[d.TrackAlias]; h != nil {
			h(d)
		}
		o.gmu.RUnlock()
	}
}

func (o *own) route(alias uint64, h func(*message.ObjectDatagram)) {
	o.gmu.Lock()
	defer o.gmu.Unlock()
	if h == nil {
		delete(o.grams, alias)
	} else {
		o.grams[alias] = h
	}
}

// hold publishes ns, unless a publication holds it already, until release
// is called as many times as hold returned it.
func (o *own) hold(ctx context.Context, ns wire.TrackNamespace) (release func(), err error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	key := namespaceKey(ns)
	s := o.spaces[key]
	if s == nil {
		pub, err := o.sess.PublishNamespace(ctx, &message.PublishNamespace{Namespace: ns})
		if err != nil {
			return nil, err
		}
		s = &space{pub: pub}
		o.spaces[key] = s
	}
	s.held++
	return sync.OnceFunc(func() {
		o.mu.Lock()
		defer o.mu.Unlock()
		if s.held--; s.held == 0 {
			delete(o.spaces, key)
			_ = s.pub.Close()
		}
	}), nil
}

// Publication is a track a process publishes: moq-go's publication, which
// writes its objects, ended by Close, by Done, or when the process ends.
type Publication struct {
	*session.Publication

	end func()
}

// Close ends the publication as moq-go's Close does.
func (p *Publication) Close() error {
	defer p.end()
	return p.Publication.Close()
}

// Done ends the publication with PUBLISH_DONE, as moq-go's Done does.
func (p *Publication) Done(code moqt.PublishDoneCode, reason string) error {
	defer p.end()
	return p.Publication.Done(code, reason)
}

// Publish publishes t from the node's own session, for p, a process of
// the relay's node: when p ends, the publication ends with PUBLISH_DONE
// TRACK_ENDED, unless Close or Done ended it first. Publish serves the
// publication's Broker, which answers the relay's REQUEST_UPDATEs as
// moq-go's ApplyUpdate does: while the relay pauses the track
// (relay.Config.PauseUnwatchedPublishes), OpenSubgroup and SendDatagram
// fail with session.ErrForwardPaused. While a publication of
// it is open, the relay publishes t's namespace too, so that subscribers
// at other nodes reach t, and declines the SUBSCRIBEs of the namespace's
// other tracks it is sent. ctx bounds Publish.
func (r *Relay) Publish[M proto.Message](ctx context.Context, p *proc.Process[M], t Track) (*Publication, error) {
	if err := validName(t.Namespace, len(t.Name)); err != nil {
		return nil, fmt.Errorf("moq: publish %v: %w", t, err)
	}
	o, err := r.ownFor(p.Node())
	if err != nil {
		return nil, fmt.Errorf("moq: publish %v: %w", t, err)
	}
	release, err := o.hold(ctx, t.Namespace)
	if err != nil {
		return nil, fmt.Errorf("moq: publish %v: %w", t, err)
	}
	pub, err := o.sess.Publish(ctx, &message.Publish{Namespace: t.Namespace, Name: []byte(t.Name)})
	if err != nil {
		release()
		return nil, fmt.Errorf("moq: publish %v: %w", t, err)
	}
	// The relay's REQUEST_UPDATEs, FORWARD among them, are answered until
	// the publication ends: the relay waits for each answer. The Broker
	// exists before Publish returns, so that PUBLISH_DONE goes through its
	// write lock, not alongside an answer. The namespace is held until
	// Serve returns.
	b := pub.Broker()
	serving, unserve := context.WithCancel(context.Background())
	go func() {
		_ = b.Serve(serving, nil)
		release()
	}()
	stop := context.AfterFunc(p.Context(), func() {
		_ = pub.Done(moqt.PublishDoneTrackEnded, "moq: its process ended")
		unserve()
	})
	return &Publication{Publication: pub, end: func() { stop(); unserve() }}, nil
}

// Subscription is a process's subscription to a track.
type Subscription struct {
	// From is the subscription's process, of the subscriber's node: it
	// sends the subscriber each object of the track as a *moqv1.Object.
	// As its node stops, it exits with proc.ReasonShutdown, normal or
	// ReasonRelayStopped, as the stop reaches it, its subscriber or the
	// relay first.
	From proc.PID
	// Ref is the subscriber's monitor of From. The Down with Ref comes
	// after the last object: its reason is normal when the publisher ended
	// the track with TRACK_ENDED, ReasonRelayStopped when the node's
	// relay stopped, says the code and reason of another PUBLISH_DONE, and
	// otherwise what ended the node's session or the subscription.
	Ref proc.Ref

	stop func()
}

// Cancel ends the subscription: p stops monitoring s.From, so that no Down
// with s.Ref is received, not even one in p's mailbox already. Objects
// already in p's mailbox stay there.
func (s Subscription) Cancel[M proto.Message](p *proc.Process[M]) {
	p.Demonitor(s.Ref)
	s.stop()
}

// Subscribe subscribes p, a process of the relay's node, to t, as the
// node's own session does with SUBSCRIBE: a track the relay carries, of
// this node or another. Each object comes to p as a *moqv1.Object of its
// own, from s.From, in order within a subgroup; one a full mailbox refuses
// is missed (proc.WithMailboxLimit), with no Down. p's mailbox must accept
// *moqv1.Object. Subscribe returns once the feed takes streams and
// datagrams. The subscription ends with the track, the relay, p,
// Cancel, or an exit of s.From. ctx bounds Subscribe, which fails as the
// SUBSCRIBE does, and leaves no Down then.
func (r *Relay) Subscribe[M proto.Message](ctx context.Context, p *proc.Process[M], t Track) (Subscription, error) {
	if !reflect.TypeFor[*moqv1.Object]().AssignableTo(reflect.TypeFor[M]()) {
		return Subscription{}, fmt.Errorf("moq: subscribe to %v: a process of %s cannot receive %s: %w", t, reflect.TypeFor[M](), reflect.TypeFor[*moqv1.Object](), proc.ErrType)
	}
	if err := validName(t.Namespace, len(t.Name)); err != nil {
		return Subscription{}, fmt.Errorf("moq: subscribe to %v: %w", t, err)
	}
	o, err := r.ownFor(p.Node())
	if err != nil {
		return Subscription{}, fmt.Errorf("moq: subscribe to %v: %w", t, err)
	}
	sub, err := o.sess.Subscribe(ctx, &message.Subscribe{Namespace: t.Namespace, Name: []byte(t.Name)})
	if err != nil {
		return Subscription{}, fmt.Errorf("moq: subscribe to %v: %w", t, err)
	}
	f := &feed{o: o, sub: sub, to: proc.AddrOf[*moqv1.Object](p.PID()), ready: make(chan struct{})}
	// Once both sides commit, run may deliver even the streams parked
	// before SUBSCRIBE_OK. Until then ctx can still cancel the request.
	start := make(chan struct{})
	from, ref, stop, err := r.spawnFor(p, func(live context.Context, fp *proc.Process[proto.Message]) error {
		if _, ok := <-start; !ok {
			return nil
		}
		return f.run(live, fp)
	})
	if err == nil {
		select {
		case start <- struct{}{}:
			<-f.ready
			return Subscription{From: from, Ref: ref, stop: stop}, nil
		case <-ctx.Done():
			p.Demonitor(ref)
			stop()
			close(start)
			err = ctx.Err()
		}
	}
	o.demux.HandleTrack(sub.TrackAlias(), nil)
	_ = sub.Close()
	return Subscription{}, fmt.Errorf("moq: subscribe to %v: %w", t, err)
}

// spawnFor spawns the process that run is, on the relay's node, for p,
// which monitors it from before it runs. run's ctx ends when p does, when
// stop is called, when the process is asked to exit or its node stops, or
// once run returned. A process asked to exit exits with that reason, and
// one whose context its node's stop ended with proc.ReasonShutdown,
// whatever run returns.
func (r *Relay) spawnFor[M proto.Message](p *proc.Process[M], run func(ctx context.Context, fp *proc.Process[proto.Message]) error) (proc.PID, proc.Ref, func(), error) {
	var (
		ctx  context.Context
		stop context.CancelFunc
	)
	gate := make(chan struct{}) // ctx and stop are set once it is closed
	a, err := spawn(r.m.n, func(fp *proc.Process[proto.Message]) error {
		<-gate
		defer stop()
		unlink := context.AfterFunc(fp.Context(), stop)
		defer unlink()
		err := run(ctx, fp)
		if fp.Context().Err() != nil {
			return context.Cause(fp.Context()) // an *ExitError, or the node's stop
		}
		return err
	})
	if err != nil {
		return proc.PID{}, proc.Ref{}, nil, err
	}
	ctx, stop = context.WithCancel(p.Context())
	ref := p.Monitor(a.PID())
	close(gate)
	return a.PID(), ref, stop, nil
}

// feed sends a subscriber the objects of its subscription.
type feed struct {
	o     *own
	sub   *session.Subscription
	to    proc.Addr[*moqv1.Object]
	ready chan struct{}

	mu      sync.Mutex
	streams map[*session.IncomingSubgroupStream]bool
	over    bool // the feed is ending: a stream the demux hands it late is cancelled
	seen    atomic.Uint64
	changed chan struct{}
	sends   sync.WaitGroup
	done    *message.PublishDone // what ended the subscription, if a PUBLISH_DONE did
	send    func(*moqv1.Object)
}

func (f *feed) run(ctx context.Context, fp *proc.Process[proto.Message]) error {
	f.streams, f.changed = map[*session.IncomingSubgroupStream]bool{}, make(chan struct{}, 1)
	f.send = func(obj *moqv1.Object) { _ = f.to.Send(context.Background(), fp, obj) }
	alias := f.sub.TrackAlias()
	f.o.route(alias, func(d *message.ObjectDatagram) {
		f.send(&moqv1.Object{Group: d.GroupID, Id: d.ObjectID, Status: d.ObjectStatus, Properties: d.Properties, Payload: d.ObjectPayload})
	})
	f.o.demux.HandleTrack(alias, f.take)
	close(f.ready)
	// Serve ends with PUBLISH_DONE, with the request stream, or with ctx.
	served := f.sub.Broker().Serve(ctx, func(m message.Message) bool {
		d, ok := m.(*message.PublishDone)
		f.done = cmp.Or(d, f.done)
		return !ok
	})
	err := f.reason(ctx, f.o.sess.Done(), cmp.Or(f.o.sess.Err(), served))
	f.o.demux.HandleTrack(alias, nil)
	f.o.route(alias, nil)
	f.stop()
	_ = f.sub.Close()
	return err
}

// reason is the reason of the Down once Serve returned, with served what
// ended it or the session: after a PUBLISH_DONE, once the streams it counts
// are read or closed is.
func (f *feed) reason(ctx context.Context, closed <-chan struct{}, served error) error {
	switch {
	case ctx.Err() != nil:
		return nil
	case f.o.stopped() || f.done == nil:
		return downReason(f.o.stopping, "subscription", served)
	}
	f.drain(ctx, f.done.StreamCount, closed)
	if f.done.StatusCode != moqt.PublishDoneTrackEnded {
		return &proc.ExitError{Reason: fmt.Sprintf("moq: publish done, code %#x: %s", uint64(f.done.StatusCode), f.done.ErrorReason)}
	}
	return nil
}

// downReason is the reason of the Down of a subscription or a watch that
// err ended, with no PUBLISH_DONE: ReasonRelayStopped if the node's relay
// is stopping, which closes their sessions, else err's.
func downReason(stopping <-chan struct{}, what string, err error) error {
	select {
	case <-stopping:
		return &proc.ExitError{Reason: ReasonRelayStopped}
	default:
		return &proc.ExitError{Reason: fmt.Sprintf("moq: %s ended: %v", what, err)}
	}
}

// stop cancels the streams still read, and those handed over after, and
// waits until their objects are sent.
func (f *feed) stop() {
	f.mu.Lock()
	f.over = true
	for s := range f.streams {
		s.Cancel(moqt.StreamResetCancelled)
	}
	f.mu.Unlock()
	f.sends.Wait()
}

// take reads s, a stream of the subscription, and sends its objects. The
// demux may call it after HandleTrack retired the alias: it calls a
// handler outside its lock.
func (f *feed) take(s *session.IncomingSubgroupStream) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.over {
		s.Cancel(moqt.StreamResetCancelled)
		return
	}
	f.streams[s] = true
	f.seen.Add(1) // drain hears of it once it ends: a stream open keeps it pending
	f.sends.Go(func() {
		defer f.ended(s)
		for {
			obj, err := s.ReadDecoded()
			if errors.Is(err, session.ErrMalformedTrack) {
				s.Cancel(moqt.StreamResetMalformedTrack)
			}
			if err != nil {
				return
			}
			f.send(&moqv1.Object{Group: obj.GroupID, Subgroup: obj.SubgroupID, Id: obj.ObjectID, Status: obj.ObjectStatus, Properties: obj.Properties, Payload: obj.Payload})
		}
	})
}

// note tells drain that a stream came or ended.
func (f *feed) note() {
	select {
	case f.changed <- struct{}{}:
	default:
	}
}

func (f *feed) ended(s *session.IncomingSubgroupStream) {
	f.mu.Lock()
	delete(f.streams, s)
	f.mu.Unlock()
	f.note()
}

// drainWait bounds drain: a stream the relay counts but resets before its
// header never comes.
const drainWait = 5 * time.Second

// drain waits until count streams came and each was read to its end, or
// until ctx ends, closed is, or drainWait passed: the relay sends
// PUBLISH_DONE once it has closed every stream of the subscription, and
// counts them (§9.9).
func (f *feed) drain(ctx context.Context, count uint64, closed <-chan struct{}) {
	ctx, cancel := context.WithTimeout(ctx, drainWait)
	defer cancel()
	for f.pending(count) {
		select {
		case <-f.changed:
		case <-ctx.Done():
			return
		case <-closed:
			return
		}
	}
}

// pending reports whether fewer than count streams came, or one is open.
func (f *feed) pending(count uint64) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.seen.Load() < count || len(f.streams) > 0
}

// Watch is a process's watch of the namespaces under a prefix.
type Watch struct {
	// From is the watch's process, of the watcher's node: it sends the
	// watcher a *moqv1.Announced for each namespace under the prefix
	// published at a node's relay, and for its end. As its node stops, it
	// exits with proc.ReasonShutdown, normal or ReasonRelayStopped, as the
	// stop reaches it, its watcher or the relay first.
	From proc.PID
	// Ref is the watcher's monitor of From. The Down with Ref comes after
	// the last Announced: its reason is ReasonRelayStopped when the node's
	// relay stopped, and otherwise says what ended the watch's session or
	// request.
	Ref proc.Ref

	stop func()
}

// Cancel ends the watch: p stops monitoring w.From, so that no Down with
// w.Ref is received, not even one in p's mailbox already.
func (w Watch) Cancel[M proto.Message](p *proc.Process[M]) {
	p.Demonitor(w.Ref)
	w.stop()
}

// Watch has p, a process of the relay's node, told of each namespace
// under prefix that a relay of the cluster publishes, and of its end, as a
// session of the node's own is with SUBSCRIBE_NAMESPACE: first those
// published already, then each change. Each watch has a session of its
// own, as a session's prefixes may not overlap. p's mailbox must be
// unbounded and accept *moqv1.Announced. Each announcement owns its
// namespace. The watch ends with the relay, p, Cancel, or an exit of
// w.From. ctx bounds Watch, which leaves no Down if it fails.
func (r *Relay) Watch[M proto.Message](ctx context.Context, p *proc.Process[M], prefix wire.TrackNamespace) (Watch, error) {
	if !reflect.TypeFor[*moqv1.Announced]().AssignableTo(reflect.TypeFor[M]()) {
		return Watch{}, fmt.Errorf("moq: watch %v: a process of %s cannot receive %s: %w", prefix, reflect.TypeFor[M](), reflect.TypeFor[*moqv1.Announced](), proc.ErrType)
	}
	if err := validName(prefix, 0); err != nil {
		return Watch{}, fmt.Errorf("moq: watch %v: %w", prefix, err)
	}
	if err := r.check(p.Node()); err != nil {
		return Watch{}, fmt.Errorf("moq: watch %v: %w", prefix, err)
	}
	if info, _ := p.Node().Process(p.PID()); info.Mailbox.Limit != 0 {
		return Watch{}, fmt.Errorf("moq: watch %v: a watch requires an unbounded mailbox", prefix)
	}
	sess, err := r.m.relay.Connect(context.Background())
	if err != nil {
		return Watch{}, fmt.Errorf("moq: watch %v: %w", prefix, err)
	}
	r.m.local(sess)
	end := func() { _ = sess.Close(moqt.SessionNoError, "moq: watch ended") }
	prefix = watchNamespace(prefix, nil)
	s, err := sess.SubscribeNamespace(ctx, &message.SubscribeNamespace{TrackNamespacePrefix: prefix})
	if err != nil {
		end()
		return Watch{}, fmt.Errorf("moq: watch %v: %w", prefix, err)
	}
	to := proc.AddrOf[*moqv1.Announced](p.PID())
	from, ref, stop, err := r.spawnFor(p, func(ctx context.Context, fp *proc.Process[proto.Message]) error {
		ended := context.AfterFunc(ctx, end)
		defer ended()
		defer end()
		for {
			m, err := message.Parse(s.Stream)
			if err != nil {
				if ctx.Err() != nil {
					return nil
				}
				return downReason(r.m.stopping, "watch", cmp.Or(sess.Err(), err))
			}
			switch m := m.(type) {
			case *message.Namespace:
				_ = to.Send(context.Background(), fp, &moqv1.Announced{Namespace: watchNamespace(prefix, m.TrackNamespaceSuffix)})
			case *message.NamespaceDone:
				_ = to.Send(context.Background(), fp, &moqv1.Announced{Namespace: watchNamespace(prefix, m.TrackNamespaceSuffix), Done: true})
			}
		}
	})
	if err != nil {
		end()
		return Watch{}, fmt.Errorf("moq: watch %v: %w", prefix, err)
	}
	return Watch{From: from, Ref: ref, stop: stop}, nil
}

// watchNamespace copies the prefix and takes ownership of the parsed suffix.
func watchNamespace(prefix, suffix wire.TrackNamespace) wire.TrackNamespace {
	ns := slices.Concat(prefix, suffix)
	for i, field := range prefix {
		ns[i] = bytes.Clone(field)
	}
	return ns
}
