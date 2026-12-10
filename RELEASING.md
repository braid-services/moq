# Releasing

One module, `braid.services/moq`, released by a tag on main and its notes
in [CHANGES.md](CHANGES.md), as proc, groups and the other modules are. No
script: each step below is one command or one check.

Before 1.0, a release that breaks the API or the wire is a minor one
(v0.N.0), and its notes say how to move; one that breaks neither is a
patch (v0.N.M). The wire is moq's own, `braid.moq.v1`, between the nodes'
moq processes, and the MoQT draft its moq-go implements, between relays
and with clients: a release that moves to another draft changes what
every client speaks, and its notes say so.

## Before the tag

1. **The notes.** CHANGES.md's section for the release, its heading the
   version and the date, says what broke and how to move, what was added,
   and what was fixed, and names the MoQT draft. Pushed to main first, so
   that the checks below run on the commit to tag.
2. **proc is a release.** `go.mod` requires a tagged version of proc,
   not a commit of a branch, and `third_party`'s `proc.proto` is proc's,
   which CI checks. moq-go tags no versions yet: `go.mod` requires a
   pseudo-version of the branch of its draft, `draft-22`, and CHANGES.md
   names its commit and the draft. Once moq-go tags versions, a release
   requires one.
3. **The slow checks** pass on the commit to tag, each dispatched with
   `gh workflow run <file> --ref main`:
   - `nightly.yml`: the suite 25 times on 1, 2, 4 and 8 CPUs, FuzzRelays
     for 45 minutes, and `scripts/bugs.sh fuzz`, in which the corpus,
     replayed, or else the fuzzer within 45 minutes, finds each bug of the
     script's list that the fuzzer is to find, each in a job of its own;
   - `mutation.yml`: both mutation passes over the package, with no
     survivor unexplained.
4. **The import path is served.** From a clean module outside the
   repository, `GOPROXY=direct go list -m braid.services/moq@main`
   resolves, and `curl -fsS 'https://braid.services/moq?go-get=1'`
   answers with `<meta name="go-import" content="braid.services/moq git
   https://github.com/braid-services/moq">`.

## The tag

The commit tagged is the one the checks ran on, which each run's page
names; it is main's head, or a change landed meanwhile and the checks it
touches run again.

```sh
git fetch origin
git tag -a vX.Y.Z -m vX.Y.Z <commit>
git push origin vX.Y.Z
```

Never tag a version not meant to exist: the module proxy keeps every
version it has fetched, and deleting or moving the tag changes nothing
there. A release that was a mistake is retracted by the next one, with a
`retract` directive in `go.mod`.

## After the tag

- The GitHub release, with the notes:
  `gh release create vX.Y.Z --verify-tag --title vX.Y.Z --notes-file notes.md`
  (`--verify-tag`, or a tag missing from origin is made from main), the
  file holding CHANGES.md's section with its links made absolute
  (`https://github.com/braid-services/moq/blob/vX.Y.Z/docs/DESIGN.md`):
  a release page resolves a relative one under `/releases`.
- The proxy fetches it, after which pkg.go.dev lists it:
  `GOPROXY=https://proxy.golang.org go list -m braid.services/moq@vX.Y.Z`.
- The site, braid-services/site, gives the release: `src/modules.ts`'s
  `release` for moq names the version, in place of its `prerelease` at the
  first one, the docs module requires it, and its pages that say which
  version is out say so. Pushing its main publishes braid.services.
