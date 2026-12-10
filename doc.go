// Package moq runs a Media over QUIC relay on each braid.services/proc
// node, on github.com/floatdrop/moq-go, and routes tracks between the
// relays of a cluster: a track published at one node reaches a subscriber
// connected to another, once its publisher publishes the track's namespace
// too, since relays find each other's tracks by namespace.
//
// Nothing is usable yet.
package moq
