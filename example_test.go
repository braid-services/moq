package moq_test

import (
	"context"
	"fmt"
	"log"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/floatdrop/moq-go/pkg/moqt/message"
	"github.com/floatdrop/moq-go/pkg/moqt/session"
	"github.com/floatdrop/moq-go/pkg/moqt/wire"
	"github.com/floatdrop/moq-go/pkg/relay"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"

	"braid.services/proc"

	"braid.services/moq"
)

// A track published at one node reaches a subscriber at another. Node a
// listens, so its relay serves the other nodes' relays; node b only dials
// out. In production Listener and Dial are QUIC's: here an in-memory
// network stands in for it.
func Example() {
	nodes, stop := startNodes("a", "b")
	defer stop()
	a, b := nodes[0], nodes[1]
	nw := newNetwork()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ra, err := moq.Start(a, moq.Config{
		Listener: nw.listen("a.internal:4433"), // what moq-go's quicconn.NewListener gives
		Endpoint: "a.internal:4433",            // where the other nodes' Dial reaches it
		Dial:     nw.dial,
		Peers:    []string{"b"}, // or Membership, to mesh with every node of the cluster
		Relay:    relay.Config{Logger: slog.New(slog.DiscardHandler)},
	})
	if err != nil {
		log.Fatal(err)
	}
	rb, err := moq.Start(b, moq.Config{Dial: nw.dial, Peers: []string{"a"}, Relay: relay.Config{Logger: slog.New(slog.DiscardHandler)}})
	if err != nil {
		log.Fatal(err)
	}

	// A subscriber at b may come first: RENDEZVOUS_TIMEOUT holds its
	// subscription until a relay of the cluster has the track.
	watcher, err := rb.Connect(ctx)
	if err != nil {
		log.Fatal(err)
	}
	subscribed := make(chan error, 1)
	go func() {
		_, err := watcher.Subscribe(ctx, &message.Subscribe{
			Namespace: wire.Namespace("room", "42"), Name: []byte("audio"),
			Parameters: message.Parameters{message.RendezvousTimeoutParam(5 * time.Second)},
		})
		subscribed <- err
	}()

	// The publisher at a publishes the track's namespace, by which the
	// other relays find it, and then the track.
	speaker, err := ra.Connect(ctx)
	if err != nil {
		log.Fatal(err)
	}
	if _, err := speaker.PublishNamespace(ctx, &message.PublishNamespace{Namespace: wire.Namespace("room", "42")}); err != nil {
		log.Fatal(err)
	}
	audio, err := speaker.Publish(ctx, &message.Publish{Namespace: wire.Namespace("room", "42"), Name: []byte("audio")})
	if err != nil {
		log.Fatal(err)
	}
	if err := <-subscribed; err != nil {
		log.Fatal(err)
	}

	// What a writes from now on, b receives: here a group of two objects.
	sg, err := audio.OpenSubgroup(message.SubgroupHeader{SubgroupIDMode: message.SubgroupIDExplicit})
	if err != nil {
		log.Fatal(err)
	}
	for i, frame := range []string{"frame 0", "frame 1"} {
		if err := sg.WriteObjectAt(uint64(i), &message.SubgroupObject{Payload: []byte(frame)}); err != nil {
			log.Fatal(err)
		}
	}
	if err := sg.Close(); err != nil {
		log.Fatal(err)
	}
	ds, err := watcher.AcceptDataStream(ctx)
	if err != nil {
		log.Fatal(err)
	}
	in := ds.(*session.IncomingSubgroupStream)
	for range 2 {
		o, err := in.ReadDecoded()
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("b got %q\n", o.Payload)
	}
	// Output:
	// b got "frame 0"
	// b got "frame 1"
}

// startNodes runs a node for each name, linked over in-memory connections,
// and returns them with a func that stops them.
func startNodes(names ...string) (nodes []*proc.Node, stop func()) {
	listeners, addrs := map[string]*bufconn.Listener{}, proc.StaticResolver{}
	for _, name := range names {
		listeners[name], addrs[name] = bufconn.Listen(1<<20), "passthrough:///"+name
	}
	dial := grpc.WithContextDialer(func(ctx context.Context, name string) (net.Conn, error) {
		return listeners[name].DialContext(ctx)
	})
	var servers []*grpc.Server
	var serving sync.WaitGroup
	for _, name := range names {
		node, err := proc.NewNode(proc.Config{
			Name:     name,
			Resolver: addrs,
			Admit:    proc.AdmitAll,
			DialOptions: func(string) []grpc.DialOption {
				return []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials()), dial}
			},
			Logger: slog.New(slog.DiscardHandler),
		})
		if err != nil {
			panic(err)
		}
		srv := grpc.NewServer()
		node.Register(srv)
		serving.Go(func() { _ = srv.Serve(listeners[name]) })
		if err := node.Start(context.Background()); err != nil {
			panic(err)
		}
		nodes, servers = append(nodes, node), append(servers, srv)
	}
	return nodes, func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for i, node := range nodes {
			if err := node.Stop(ctx); err != nil {
				panic(err)
			}
			servers[i].Stop()
		}
		serving.Wait()
	}
}
