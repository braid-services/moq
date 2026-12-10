# CLAUDE.md

Guidance for Claude Code (claude.ai/code) working in this repository.

`braid.services/moq`, package `moq`, runs a Media over QUIC relay of
github.com/floatdrop/moq-go on each braid.services/proc node, as a
process, and routes tracks between the relays of a cluster. moq is the
relays' `DiscoveryStore`: each node's relay process keeps a copy of what
every relay advertises, replicated over proc, and the relays dial each
other over QUIC to carry objects. [PLAN.md](PLAN.md) says what comes and in
what order, until Part 2 is released.

## Working rules

- **Objects never ride proc.** proc's links carry advertisements and
  endpoints; relays carry objects over QUIC, through `Config.Dial` (PLAN.md
  D4). A payload is bytes, opaque here as in moq-go: no typed tracks (D5).
- **The store never waits on a peer.** moq-go's registries call the store
  holding their own locks, so `Publish*`, `Unpublish*` and `Withdraw` change
  the node's copy under a lock and hand the process what to send; `Find*`
  and watches read the copy (D9). Nothing that waits on a peer runs on the
  relay process's goroutine: a send, a monitor or a call to another node
  goes through a process of its own, as in groups.
- **A node advertises for itself only.** The `RelayAddr` of what a peer
  sends is that peer's node name and incarnation (`a#2`), taken from the
  link, never from the message, and a peer's advertisements go when proc
  or Membership says it is gone (D10).
- **moq-go's types are moq's API where moq-go is the subject** (D3):
  `relay.Config`, `relay.Listener`, `session.Conn` and the rest are not
  wrapped. What moq needs of moq-go is changed there, in
  github.com/floatdrop/moq-go, not worked around here.
- **Every promise is checked from outside.** What the package promises
  shows in each node's copy, in what watches deliver, and in what
  subscribers at other nodes receive, so each promise has a test, and the
  fuzzer's checker checks it on every run. One that rests on proc names the
  proc invariant it builds on. There is no model: a model comes if a bug put
  back escapes the fuzzer.
- **Target modern Go.** Invoke the `modern-go-guidelines:use-modern-go` skill
  before writing Go here, and follow it: prefer `slices`, `maps`, `cmp`,
  range-over-func, and the rest of what Go 1.27 offers over legacy patterns.
  (If the skill is not listed, install it:
  `/plugin install modern-go-guidelines@goland-claude-marketplace`.)
- **Never reimplement the standard library.** No hand-rolled `max`/`min`,
  `slices.Contains`, `slices.SortFunc`, `maps.Keys`, `cmp.Or`, `errors.Join`,
  `sync.OnceValue`. If a builtin or stdlib function does it, call it.
- **Dependencies are the standard library, braid.services/proc, protobuf
  and moq-go's `relay`, `relay/discovery` and `moqt` packages** (D11).
  Outside its tests moq imports none of moq-go's `quicconn`, `wtconn` and
  `relaynet`, so it compiles without quic-go. For the tests, proc's
  `proctest` and moq-go's `memconn`.
- **Names on the wire say `braid`, names seen from Go say `moq`:** the
  proto package `braid.moq.v1`; error prefixes `moq: `.
- **Comments are short.** State what the code does or which invariant it
  carries, in one line where possible. Do not narrate the change, justify the
  edit, compare with the previous version, or record history: the deep
  rationale belongs in `docs/DESIGN.md` and in commit messages.
- **Review every change before committing it.** Run the gate below, then run
  the `code-review` skill over the diff, uncommitted changes included, and act
  on its findings; re-run it after a large follow-up change. A change is not
  finished, and not committed, until both pass. Only a trivial edit to prose
  or a test may skip the review.
- **Check behaviour claims against the code.** A README, godoc or DESIGN
  sentence about what the package does is a claim a reviewer verifies line by
  line; write it as one.
- **Before 1.0, prefer the cleaner API and the cleaner wire.** A minor
  release may break either; the release notes say how to move.
- **Before pushing:** fetch `origin/main` and rebase on it, then run the
  gate.

## Commands

```sh
go test -race -count=1 ./...                         # the suite; always with -race
go vet ./... && golangci-lint run ./...              # lint (config in .golangci.yml)
test -z "$(gofmt -l .)"                              # formatting gate
buf lint && buf generate                             # after editing a .proto
```

`buf generate` needs `protoc-gen-go` v1.36.12, the version CI regenerates
with.

The gate, as CI runs it. Run it before committing:

```sh
test -z "$(gofmt -l .)" && go vet ./... && golangci-lint run ./... \
  && scripts/invariants.sh && go test -race -count=1 ./...
```

CI also checks, and so does a change that touches them before it is
committed: that `buf lint` passes and `buf generate` changes no
`.pb.go`, and that `third_party`'s `proc.proto` is that of the proc
`go.mod` requires; coverage at 100%, which prints nothing when no
statement is left unrun; and that each bug of `scripts/bugs.sh`, put
back, fails a test:

```sh
go test -count=1 -coverprofile=cover.out . >/dev/null \
  && awk 'NR > 1 && $2 > 0 { runs[$1] += $NF } END { for (b in runs) if (runs[b] == 0) print b }' cover.out
scripts/bugs.sh
```

A bug in moq-go's code is put back in the moq-go the build uses: the
checkout a `go.work` names, else the module cache's. `scripts/bugs.sh
fuzz` has FuzzRelays find the bugs marked for it, in a copy of the tree
built with `GOWORK=off`, and `.github/workflows/nightly.yml` fuzzes for
hours each night.

The tests run each cluster in a `synctest` bubble, over proc's
`proctest` and an in-memory network of relays (`helpers_test.go`), so
time passes only when every goroutine waits.

To work on moq with proc or moq-go, a `go.work` (ignored by git) in this
directory with `use . ../proc ../../floatdrop/moq-go` builds against the
checkouts.

## Tooling caveats

- **golangci-lint v2** (CI pins v2.15.0) with `revive`'s `unused-receiver`
  and `unused-parameter` only, and `revive` excluded for `_test.go`.
