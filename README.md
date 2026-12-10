# moq

Media over QUIC for [braid.services/proc](https://github.com/braid-services/proc),
package `moq`, on [floatdrop/moq-go](https://github.com/floatdrop/moq-go).
Each node runs a relay, and the relays of a cluster route tracks across
each other: a track published at one node reaches a subscriber connected
to another, and one node alone is a plain relay. A relay finds another
relay's tracks by namespace, as moq-go does, so a publisher whose tracks
other nodes reach also publishes their namespace (`PUBLISH_NAMESPACE`);
a track published alone is served on its own node only.

Nothing here is usable yet; [PLAN.md](PLAN.md) says what comes and in what
order.
