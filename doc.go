// Package moq runs a Media over QUIC relay of github.com/floatdrop/moq-go on
// each braid.services/proc node, and routes tracks between the relays of a
// cluster: a track published at one node reaches a subscriber connected to
// another. One node alone is a plain relay.
//
// [Start] runs a node's relay in a process registered as [Name]. Each
// node's moq process keeps a copy of what every relay advertises, carried
// between nodes over proc, and is the relay's discovery store: a relay that
// has no publisher of a track finds the node that publishes its namespace,
// dials that node's relay over QUIC through [Config.Dial], and subscribes
// there. So a publisher whose tracks other nodes reach publishes their
// namespace too (PUBLISH_NAMESPACE): a track published alone is served on
// its own node only. Objects never travel over proc.
//
// A node's advertisements go when proc says its moq process ended or its
// node cannot be reached, when [Config.Membership] reports it gone (unless
// [Config.Peers] names it), or when a newer incarnation of it says hello:
// there is no lease. A relay that stops withdraws its advertisements, then
// sends its sessions GOAWAY.
package moq
