package moq_test

import (
	"slices"
	"testing"
	"testing/synctest"

	"github.com/floatdrop/moq-go/pkg/relay/discovery"
	"github.com/floatdrop/moq-go/pkg/relay/discovery/discoverytest"

	"braid.services/proc/proctest"

	"braid.services/moq"
)

// TestStoreContract runs moq-go's DiscoveryStore suite on moq's store: a
// relay for each address, on nodes that mesh with each other.
// Guards I05.
func TestStoreContract(t *testing.T) {
	discoverytest.Run(t, func(t *testing.T, n int, test func(*testing.T, discoverytest.Stores)) {
		synctest.Test(t, func(t *testing.T) {
			names := []string{"a", "b", "c"}[:n]
			c := proctest.New(t, names...)
			nw := newNetwork()
			s := discoverytest.Stores{Settle: synctest.Wait}
			for _, name := range names {
				others := slices.DeleteFunc(slices.Clone(names), func(o string) bool { return o == name })
				r := start(t, nw, c.Node(name), name, others...)
				s.Store = append(s.Store, discovery.DiscoveryStore(moq.Store(r)))
				s.Addr = append(s.Addr, moq.RelayAddr(c.Node(name).ID()))
			}
			synctest.Wait()
			test(t, s)
		})
	})
}
