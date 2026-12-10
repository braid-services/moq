package moq_test

import (
	"maps"
	"testing"
	"testing/synctest"
)

// The inspect map holds the relay's endpoint, its sessions and
// subscriptions, what its node advertises, and its peers, each with its
// state.
// Guards I11.
func TestInspect(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		c, _, rs := cluster(t)
		pub := connect(t, rs["a"])
		announce(t, pub, "room", "42")
		publish(t, pub, "audio", "room", "42")
		synctest.Wait()
		// b's relay dials a's and subscribes there: a second session at a.
		subscribe(t, connect(t, rs["b"]), "audio", []string{"room", "42"})
		exit(t, c.Node("c"), rs["c"].PID())
		want := map[string]string{
			"endpoint": "a", "sessions": "2", "subscriptions": "1", "tracks": "1", "namespaces": "1",
			"peers": "2", "peers synced": "1", "peers absent": "1", "peer b": "synced", "peer c": "absent",
		}
		if got := inspect(t, c.Node("a"), rs["a"]); !maps.Equal(got, want) {
			t.Fatalf("a's inspect map: %v, want %v", got, want)
		}
	})
}
