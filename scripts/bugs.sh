#!/usr/bin/env bash
# Puts each bug listed below back, one at a time, with go test -overlay, and
# checks that it is caught. The tree is not touched. It
# exits 0 only when every bug is caught.
#
#   scripts/bugs.sh             each bug: the package's tests fail, and
#                               which did
#   scripts/bugs.sh fuzz [time] each bug the fuzzer is to find (its promises
#                               are not -): FuzzRelays breaks one of them, in
#                               one of 20 replays of the
#                               tracked corpus, or else, when they all pass,
#                               by fuzzing within time (default 10m), in a
#                               copy of the tree whose corpus passes 20
#                               replays, each bug from the tracked corpus
#                               alone
#   scripts/bugs.sh list [fuzz] the names of the bugs, or of those the
#                               fuzzer is to find
#
# BUGS, a comma-separated list of names, puts only those back.
set -uo pipefail

root=$(cd "$(dirname "$0")/.." && pwd)
mode=${1:-tests}
fuzztime=${2:-10m}
fuzzonly=false
usage() {
  echo "usage: scripts/bugs.sh [tests | fuzz [time] | list [fuzz]]" >&2
  exit 2
}
# A positive duration, 1.5m or 2h30m say, or a count of runs, 20x.
duration='^(([0-9]+(\.[0-9]*)?|\.[0-9]+)(ms|s|m|h))+$|^[1-9][0-9]*x$'
[ $# -le 2 ] || usage
case $mode in
tests) [ $# -le 1 ] || usage ;;
fuzz) [[ $fuzztime =~ $duration && $fuzztime =~ [1-9] ]] || usage ;;
list)
  case ${2:-} in
  "") ;;
  fuzz) fuzzonly=true ;;
  *) usage ;;
  esac
  ;;
*) usage ;;
esac
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
failures=0

fail() {
  echo "FAIL $*"
  failures=$((failures + 1))
}

# corpus resets the copy's fuzz corpus to the files git tracks.
corpus() {
  rm -rf "$tree/testdata/fuzz" "$GOCACHE/fuzz"
  git -C "$root" ls-files -z testdata/fuzz | (cd "$root" && xargs -0 -I{} rsync -R {} "$tree/")
}

tree=$root
if [ "$mode" = fuzz ]; then
  tree=$tmp/tree
  rsync -a --exclude .git --exclude .claude --exclude 'go.work*' --exclude testdata/fuzz "$root/" "$tree/"
  export GOWORK=off GOCACHE=$tmp/gocache
  corpus
  if ! (cd "$tree" && go test -count=20 -run '^FuzzRelays$' .) >"$tmp/clean.txt" 2>&1; then
    echo "FAIL the corpus fails with no bug put back"
    tail -20 "$tmp/clean.txt"
    exit 1
  fi
fi

ran=,
# bug <name> <promises> <file> <perl substitution>: the file, of the tree
# or an absolute path, with the substitution made must build, and be caught: by a test that fails, or
# with fuzz, by FuzzRelays breaking one of promises, a |-separated list,
# or - for none.
bug() {
  local name=$1 promises=$2 file=$3 expr=$4
  [[ $file == /* ]] || file=$tree/$file
  if [ "$mode" = list ]; then
    $fuzzonly && [ "$promises" = - ] || echo "$name"
    return 0
  fi
  [[ -z ${BUGS:-} || ,$BUGS, == *,$name,* ]] || return 0
  ran=$ran$name,
  if [ "$mode" = fuzz ] && [ "$promises" = - ]; then
    echo "skip $name: a test is to find it, not the fuzzer"
    return 0
  fi
  perl -0pe "$expr" "$file" >"$tmp/$name.go"
  if cmp -s "$file" "$tmp/$name.go"; then
    fail "$name: the substitution matched nothing"
    return
  fi
  printf '{"Replace": {"%s": "%s"}}' "$file" "$tmp/$name.go" >"$tmp/overlay.json"
  # FuzzRelays fails with the promises it saw broken, as a quoted list of
  # "Name: how"; any other failure is not a catch.
  local caught='--- FAIL|^panic: test timed out'
  [ "$mode" != fuzz ] || caught="\"($promises): "
  local start=$SECONDS
  if [ "$mode" = fuzz ]; then
    corpus # nothing the last bug's fuzzing found
    # The corpus 20 times, every replay run, so that any one may break the
    # bug's promise; then the fuzzer if they all passed, as it stops at the
    # first input that fails.
    (cd "$tree" && go test -count=20 -run '^FuzzRelays$' -overlay "$tmp/overlay.json" .) >"$tmp/$name.txt" 2>&1
    if ! grep -q -- '--- FAIL\|build failed\|setup failed' "$tmp/$name.txt"; then
      (cd "$tree" && go test -run '^$' -fuzz '^FuzzRelays$' -fuzztime "$fuzztime" -overlay "$tmp/overlay.json" .) >>"$tmp/$name.txt" 2>&1
    fi
  else
    # A test the bug leaves waiting is stopped, and named, after 5 minutes.
    (cd "$tree" && go test -race -count=1 -timeout 5m -overlay "$tmp/overlay.json" .) >"$tmp/$name.txt" 2>&1
  fi
  if grep -qE -- "$caught" "$tmp/$name.txt"; then
    echo "ok   $name ($((SECONDS - start)) s)"
    if [ "$mode" = fuzz ]; then
      grep -m1 -oE "\"($promises): ([^\"\\\\]|\\\\.)*\"" "$tmp/$name.txt" | sed -E 's/^"/       /; s/"$//'
    else
      {
        sed -n 's/^--- FAIL: \([A-Za-z0-9_]*\).*/\1/p' "$tmp/$name.txt"
        # A test still running at the timeout, as "TestX (timed out)".
        sed -nE '/^panic: test timed out/,/^$/ s/^[[:space:]]*((Test|Fuzz)[A-Za-z0-9_]*) \(.*/\1 (timed out)/p' "$tmp/$name.txt"
      } | sort -u | paste -sd ' ' - | sed 's/^/       /'
    fi
  elif grep -q 'build failed\|setup failed' "$tmp/$name.txt"; then
    fail "$name: does not build"
    cat "$tmp/$name.txt"
  elif grep -q -- '--- FAIL' "$tmp/$name.txt"; then
    fail "$name: failed otherwise"
    grep -m5 -- 'panic\|--- FAIL\|_test.go' "$tmp/$name.txt"
  else
    fail "$name: not caught"
    tail -3 "$tmp/$name.txt"
  fi
}

mesh=mesh.go
store=store.go
codec=codec.go
moq=moq.go
tracks=tracks.go
# moq's copy is moq-go's MemoryStore: its bugs are put back where it is. Go
# refuses an overlay in the module cache, so a moq-go from there is copied
# out, and the build pointed at the copy by a go.mod of its own.
moqgo=$(cd "$tree" && go list -m -f '{{.Dir}}' github.com/floatdrop/moq-go)
if [ "$mode" != list ] && [[ $moqgo == "$(go env GOMODCACHE)"/* ]]; then
  case $(cd "$tree" && go env GOWORK) in
  "" | off) ;;
  *)
    echo "the go.work names no moq-go checkout, and Go takes no go.mod of the script's beside it: name one, or set GOWORK=off" >&2
    exit 2
    ;;
  esac
  cp -R "$moqgo" "$tmp/moq-go" && chmod -R u+w "$tmp/moq-go"
  cp "$tree/go.mod" "$tmp/moq.mod" && cp "$tree/go.sum" "$tmp/moq.sum"
  go mod edit -replace "github.com/floatdrop/moq-go=$tmp/moq-go" "$tmp/moq.mod"
  export GOFLAGS="${GOFLAGS:+$GOFLAGS }-modfile=$tmp/moq.mod"
  moqgo=$tmp/moq-go
fi
memory=$moqgo/pkg/relay/discovery/memory.go

# A test that fails with no bug put back would take every bug for caught.
if [ "$mode" = tests ] && ! (cd "$tree" && go test -race -count=1 -timeout 5m .) >"$tmp/clean.txt" 2>&1; then
  echo "FAIL the tests fail with no bug put back"
  grep -m5 -- '--- FAIL\|panic\|build failed' "$tmp/clean.txt"
  exit 1
fi

# I01
# A node's changes are not told to its peers.
bug updatesUntold Copy $mesh 's/\t\t\t\t_ = s\.p\.SendTo\(pr\.courier, up\)\n/\t\t\t\t_ = up\n/'
# A hello from a process already reached sends no Sync: a peer that lost
# this node's advertisements gets none again.
bug syncOnce 'Copy|Peers' $mesh 's/\tcase pr\.reached == from:\n\t\ts\.sync\(pr\)\n/\tcase pr.reached == from:\n/'
# A node that advertises nothing sends no Sync.
bug emptyNoSync Peers $codec 's/\tif len\(out\) == 0 \{\n\t\tout = append\(out, &moqv1\.Sync\{\}\)\n\t\}\n//'
# Each part of a Sync is taken as the whole of it.
bug syncPartsAlone - $mesh 's/i == 0, i < len\(parts\)-1/i == 0, false/'
# A Sync or an Update goes in one part, however large.
bug oneBigPart - $codec 's/\tif p\.size\+size > budget \{/\tif false {/'
# A track too large to send keeps the version peers hold.
bug tooLargeKept - $codec 's/if c\.gone \|\| proto\.Size\(t\) > budget \{/if c.gone {/'
# A change does not wake the moq process.
bug changeUntold Copy $store 's/\tidle := len\(s\.tracksTo\)\+len\(s\.spacesTo\) == 0\n/\tidle := false\n/'
# Changes made before the moq process ran wait for the next.
bug listenLate - $store 's/\tif len\(s\.tracksTo\)\+len\(s\.spacesTo\) > 0 \{\n\t\tnotify\(\)\n\t\}\n//'

# I02
# An Update counts over any courier of the incarnation whose Sync counted:
# a process that ended, of the same incarnation, is heeded.
bug updateOfEndedProcess Copy $mesh 's/if pr\.ads == nil \|\| from != pr\.via \|\| pr\.endpoint == ""/if pr.ads == nil || from.Incarnation != pr.via.Incarnation || pr.endpoint == ""/'
# A Sync counts over a courier older than the one the last came over.
bug syncOverOlderCourier Copy $mesh 's/case b\.GetFirst\(\) && \(newer\(pr\.via, from\) \|\| /case b.GetFirst() \&\& (/'
# A Sync's first part over a courier older than one whose Sync is under
# way starts it again.
bug olderFirstMidSync - $mesh 's/ \|\| newer\(pr\.incomingVia, from\)\)/)/'
# A part of a Sync counts over another courier than its first's.
bug partOverAnotherCourier - $mesh 's/\tcase pr\.incoming == nil \|\| from != pr\.incomingVia:/\tcase pr.incoming == nil:/'
# A Sync of an older incarnation replaces a newer one's advertisements.
bug olderSync - $mesh 's/\tif s\.saw\(node, pr, from\.Incarnation\) \{\n\t\tpr\.incoming, /\tif s.saw(node, pr, from.Incarnation) \&\& false {\n\t\tpr.incoming, /'
# Couriers are ordered by id, then incarnation: a restarted node's first
# courier is older than its last incarnation's.
bug idFirst - $mesh 's/return a\.Incarnation > b\.Incarnation \|\| a\.Incarnation == b\.Incarnation \&\& a\.ID > b\.ID/return a.ID > b.ID || a.ID == b.ID \&\& a.Incarnation > b.Incarnation/'
# A part of a Sync counts without its first.
bug partWithoutStart - $mesh 's/\tcase pr\.incoming == nil \|\| from != pr\.incomingVia:\n\t\treturn[^\n]*\n/\tcase pr.incoming == nil:\n\t\tpr.incoming, pr.incomingVia = newAds(), from\n\tcase from != pr.incomingVia:\n\t\treturn\n/'
# A process seen to end is not recorded: its late Sync counts.
bug endedUnrecorded - $mesh 's/\t\tw\.gone = newest\(w\.gone, process\)\n//'
# A late Sync of an ended process does not fence its courier's next.
bug goneViaUnraised - $mesh 's/\t\tw := s\.waits\[node\]\n\t\tw\.goneVia = newest\(w\.goneVia, from\)\n//'
# The courier an ended process's last Sync came over is not recorded.
bug goneViaUnset - $mesh 's/\t\tif !newer\(pr\.viaOf, process\) \{\n\t\t\tw\.goneVia = newest\(w\.goneVia, pr\.via\)\n\t\t\}\n//'
# A late write of an ended process has its node asked again.
bug lateWriteHeeded - $mesh 's/w == nil \|\| newer\(from, w\.goneVia\)/w == nil || true/'
# A Sync that names no process, from a node that waits, is taken for one of
# a process seen to end, and fences the process that sent it.
bug unnamedGone - $mesh 's/return w != nil && !w\.gone\.IsZero\(\) && !newer\(process, w\.gone\)/return w != nil \&\& !newer(process, w.gone)/'
# Once a process is seen to end, no write has its node asked again.
bug writesFenced - $mesh 's/ \|\| newer\(from, w\.goneVia\) \{/ || false {/'
# A courier that could not send is taken for its process's end.
bug cutTakenForEnd - $mesh 's/if !process\.IsZero\(\) && reason != proc\.ReasonNoConnection \{/if !process.IsZero() {/'

# I03
# A lost node's advertisements stay.
bug keptOnLost Copy $mesh 's/\ts\.dropPeer\(pr\)\n\ts\.prune\(\)\n/\ts.prune()\n/'
# A hello while the courier asks is forgotten, so the node waits out its
# Retry.
bug helloDropped - $mesh 's/\t\tpr\.hailed = newest\(pr\.hailed, from\)\n//'
# A node lost again waits no longer than the first time.
bug noBackoff - $mesh 's/\tw\.failures\+\+\n//'
# A node that cannot be reached is absent, not unreachable.
bug cutIsAbsent - $mesh 's/\tcut := reason == proc\.ReasonNoConnection\n/\tcut := false\n/'
# A Hello that times out is taken for a moq process that is not there.
bug timeoutIsAbsent - $mesh 's/errors\.Is\(err, proc\.ErrNoConnection\) \|\| errors\.Is\(err, context\.DeadlineExceeded\)/errors.Is(err, proc.ErrNoConnection)/'
# A hello to no moq process, or refused, is taken for a node that cannot
# be reached.
bug refusedIsCut - $mesh 's/\t\t\treason := err\.Error\(\) \/\/ no moq process, or one that refused: absent\n/\t\t\treason := proc.ReasonNoConnection\n/'
# A node that asked this one, and cannot be reached for long, is kept.
bug askerKept - $mesh 's/if !pr\.asked\(\) && \(!cut \|\| w\.failures > maxBackoff\) \{/if !pr.asked() \&\& !cut {/'
# A courier that cannot send goes on.
bug courierGoesOn - $mesh 's/\t\t\tcase p\.SendTo\(to, m\.Body\) != nil:/\t\t\tcase p.SendTo(to, m.Body) != nil \&\& false:/'
# A node that only asked this one is forgotten after five tries in vain.
bug forgottenEarly - $mesh 's/w\.failures > maxBackoff\) \{/w.failures >= maxBackoff) {/'
# A Found or a Lost from a courier that is no longer the node's counts.
bug staleCourierHeard - $mesh 's/if pr := s\.peers\[node\]; pr != nil && pr\.courier == from \{/if pr := s.peers[node]; pr != nil {/'
# A node with no courier that writes is not asked again.
bug writesIgnored - $mesh 's/\tif w := s\.waits\[node\]; w == nil \|\| newer\(from, w\.goneVia\) \{\n\t\ts\.reach\(node, false\)\n\t\}/\t_ = from/'
# A hello that names no process of the node's is taken for an older one's.
bug noProcessHelloIgnored - $mesh 's/if from\.Incarnation != 0 && from\.Incarnation < s\.known\(node, pr\) \{/if from.Incarnation < s.known(node, pr) {/'
# A courier that watched another process than the last Sync's, a newer one
# or one before any Sync, which ended, is followed at once, its
# advertisements kept.
bug newerProcessFollowed - $mesh 's/if !process\.IsZero\(\) && newer\(pr\.process, process\) \{/if !process.IsZero() \&\& process != pr.process {/'
# A courier that watched an older process than the last Sync's is a loss.
bug olderProcessDropped - $mesh 's/(\t\t\/\/ It watched an older process than the one whose advertisements these are\.\n)\t\ts\.connect\(node, pr\)\n\t\treturn\n/$1/'
# Membership's news of a newer incarnation keeps the older's
# advertisements.
bug newsKeepsAds - $mesh 's/\t\t\ts\.dropPeer\(pr\)\n\t\t\ts\.replace\(node, pr\)/\t\t\ts.replace(node, pr)/'
# A Sync of a newer incarnation, over the older's advertisements, keeps the
# older's tracks it also advertises, at the older's address.
bug movedTrackKept - $mesh 's/if info, ok := now\.tracks\[k\]; !ok \|\| info\.RelayAddr != was\.RelayAddr \{/if _, ok := now.tracks[k]; !ok {/'
# A Sync of a newer incarnation, over the older's advertisements, keeps the
# older's namespaces it also advertises, at the older's address.
bug movedSpaceKept - $mesh 's/if info, ok := now\.spaces\[k\]; !ok \|\| info\.RelayAddr != was\.RelayAddr \{/if _, ok := now.spaces[k]; !ok {/'
# A newer incarnation's hello keeps the older's advertisements until its
# Sync comes.
bug helloKeepsAds - $mesh 's/\tif pr != nil \&\& pr\.ads != nil \&\& from\.Incarnation > pr\.relay\.Incarnation \{\n\t\ts\.dropPeer\(pr\)[^\n]*\n\t\}\n//'
# The wait of a node whose courier ran long is dropped as over for long.
bug ownWaitPruned - $mesh 's/return s\.peers\[n\] == nil && s\.over\(w\)/return s.over(w)/'
# A forgotten node's wait stays for good if its incarnation is known.
bug incsKept - $mesh 's/return s\.peers\[n\] == nil && s\.over\(w\)/return s.peers[n] == nil \&\& w.inc == 0 \&\& s.over(w)/'
# Waits over for long are dropped while a courier to their node waits on
# its Hello.
bug othersWaitsPruned - $mesh 's/return s\.peers\[n\] == nil && s\.over\(w\)/return (s.peers[n] == nil || !s.peers[n].courier.IsZero()) \&\& s.over(w)/'
# A hello from an older incarnation of a forgotten node asks it at once.
bug forgottenIncIgnored - $mesh 's/if from\.Incarnation != 0 && from\.Incarnation < s\.known\(node, pr\) \{/if pr != nil \&\& from.Incarnation != 0 \&\& from.Incarnation < pr.incarnation {/'
# A Retry too long to take 32 times overflows.
bug retryUnbounded - $moq 's/\tcfg\.Retry = min\(cfg\.Retry, time\.Duration\(math\.MaxInt64\)>>maxBackoff\)\n/\t_ = math.MaxInt64\n/'
# A forgotten node's wait is dropped while it still runs, when another
# node is lost.
bug runningWaitsPruned - $mesh 's/return s\.peers\[n\] == nil && s\.over\(w\)/return s.peers[n] == nil/'
# A node forgotten while a courier to it runs was asked when its last wait
# was over.
bug forgetKeepsTime - $mesh 's/\t\tw\.until = time\.Now\(\) \/\/ asked until now\n/\t\t_ = w\n/'
# A node forgotten keeps no incarnation unless it was lost.
bug forgetKeepsInc - $mesh 's/\tw := s\.wait\(node\)\n\tw\.inc = max\(w\.inc, pr\.incarnation\)\n\ts\.locked/\tw := s.wait(node)\n\ts.locked/'
# A forgotten node's wait is not dropped when another node is lost.
bug lostUnpruned - $mesh 's/\ts\.dropPeer\(pr\)\n\ts\.prune\(\)\n\ts\.outlasted\(node, pr\)\n/\ts.dropPeer(pr)\n\ts.outlasted(node, pr)\n/'
# A forgotten node's wait is not dropped when another node is forgotten.
bug forgetUnpruned - $mesh 's/(func \(s \*mesh\) forget\(node string, pr \*peer\) \{\n)\ts\.prune\(\)\n/$1/'
# A new peer knows no incarnation of its node's.
bug unseeded - $mesh 's/\tif w := s\.waits\[node\]; w != nil \{\n\t\tpr\.incarnation = w\.inc [^\n]*\n\t\}\n//'
# A hello may name a process of a newer incarnation than its sender's.
bug futureProcessTaken - $mesh 's/from\.Node != node \|\| from\.Incarnation > m\.From\.Incarnation/from.Node != node/'
# A newer incarnation keeps the older's count of losses.
bug newerKeepsCount - $mesh 's/\t\tif w := s\.waits\[node\]; w != nil && pr\.incarnation != 0 \{\n\t\t\tw\.failures = 0\n\t\t\}\n//'
# The first incarnation found starts the count over.
bug firstFoundResets - $mesh 's/w != nil && pr\.incarnation != 0 \{/w != nil {/'
# A node asked during its wait starts its count over.
bug askResets - $mesh 's/\t\tif w != nil && s\.over\(w\) \{/\t\tif w != nil {/'
# A node asked again long after its wait keeps its count.
bug oldWaitKept - $mesh 's/\t\tif w != nil && s\.over\(w\) \{\n\t\t\tw\.failures = 0 \/\/ not asked for long\n\t\t\}\n//'
# A courier that another follows at once keeps the count of losses,
# however long it lasted.
bug replaceKeepsCount - $mesh 's/(func \(s \*mesh\) connect\(node string, pr \*peer\) \{\n)\ts\.outlasted\(node, pr\)\n/$1/'
# A courier whose node is forgotten keeps the count of losses, however long
# it lasted.
bug forgetKeepsCount - $mesh 's/\t\t_ = s\.p\.Exit\(pr\.courier, proc\.ReasonShutdown\)\n\t\ts\.outlasted\(node, pr\)\n/\t\t_ = s.p.Exit(pr.courier, proc.ReasonShutdown)\n/'

# I04
# The store takes a track of another relay's address.
bug foreignAddr - $store 's/\tif info\.RelayAddr != s\.here \{\n\t\treturn fmt\.Errorf\("%w: track %v of %q", errForeign, info\.FullName, info\.RelayAddr\)\n\t\}\n//'
# A Sync's advertisements take their address from the process it names,
# not from the link.
bug addrFromMessage - $mesh 's/addr := relayAddr\(proc\.NodeID\{Name: node, Incarnation: from\.Incarnation\}\)/addr := relayAddr(proc.NodeID{Name: node, Incarnation: proc.PIDFromProto(b.GetProcess()).Incarnation})/'

# I05
# An event published as a watch starts is lost: the watch follows the copy
# a moment after its snapshot.
bug watchGap Watched "$memory" 's/\tw\.ch <- TrackEvent\{Op: OpSnapshotDone\}\n\ts\.trackWatch = append\(s\.trackWatch, w\)\n\ts\.mu\.Unlock\(\)\n/\tw.ch <- TrackEvent{Op: OpSnapshotDone}\n\ts.mu.Unlock()\n\ttime.AfterFunc(time.Millisecond, func() {\n\t\ts.mu.Lock()\n\t\ts.trackWatch = append(s.trackWatch, w)\n\t\ts.mu.Unlock()\n\t})\n/'
# A watcher that falls behind loses an event and stays open.
bug slowWatcherDrops - "$memory" 's/\t\tdefault:\n\t\t\tw\.end\(\)\n\t\t\tended\+\+\n\t\t\treturn true/\t\tdefault:\n\t\t\treturn false/'
# A relay that stops leaves its store's watches open.
bug watchesOutliveRelay WatchEnd $mesh 's/\t<-ended\n\t_ = s\.st\.Close\(\)\n/\t<-ended\n/'

# I06
# Withdraw neither ends this relay's advertisements nor refuses new ones.
bug publishAfterWithdraw - $store 's/\tif err := s\.copy\.Withdraw\(ctx, relayAddr\); err != nil \{\n\t\treturn err\n\t\}\n//'
# A relay that stops leaves its withdrawal to the peers' loss of its
# process.
bug withdrawUnsent - $mesh 's/\t_ = s\.st\.Withdraw\(context\.Background\(\), s\.st\.here\)\n\ts\.flush\(\)\n/\t_ = s.st.Withdraw(context.Background(), s.st.here)\n/'
# A relay that stops sends GOAWAY before its withdrawal.
bug withdrawLate - $mesh 's/\t_ = s\.st\.Withdraw\(context\.Background\(\), s\.st\.here\)\n\ts\.flush\(\)\n\t_ = s\.relay\.Stop\(context\.Background\(\)\)\n/\t_ = s.relay.Stop(context.Background())\n\t_ = s.st.Withdraw(context.Background(), s.st.here)\n\ts.flush()\n/'

# I07
# A node Membership reports gone keeps its advertisements.
bug keptAfterGone Copy $mesh 's/\ts\.dropPeer\(pr\)\n\tif w := s\.release\(node, pr\); asked \{/\tif w := s.release(node, pr); asked {/'
# A node Peers names is forgotten when Membership says it is gone.
bug pinnedForgotten - $mesh 's/\tcase !b\.GetUp\(\) && !pr\.pinned:/\tcase !b.GetUp():/'
# A new membership watch's list adds to the last.
bug listsAdd - $mesh 's/\tfor node, pr := range s\.peers \{\n\t\ts\.unlist\(node, pr\)\n\t\}\n//'
# Membership reporting the incarnation a node is known to have ends its
# wait.
bug sameIncNow - $mesh 's/s\.declare\(node, false, inc > known\)/s.declare(node, false, inc >= known)/'
# The first report of a node records no incarnation.
bug firstReportUnrecorded - $mesh 's/s\.declare\(node, false, inc > known\); pr != nil \{/s.declare(node, false, inc > known); pr != nil \&\& known != 0 {/'
# The incarnation a courier finds is not taken as the node's.
bug foundUnseen - $mesh 's/\ts\.saw\(node, pr, process\.Incarnation\)\n\tif newer\(pr\.hailed, process\) \{/\tif newer(pr.hailed, process) {/'
# Membership's news of a newer incarnation leaves a courier to an older
# one running.
bug newsKeepsCourier - $mesh 's/\t\tif pr != nil && !pr\.courier\.IsZero\(\) && known != 0 && inc > known \{\n(\t\t\t[^\n]*\n)+\t\t\}\n//'
# Any report of a node Select takes replaces a courier that runs to it.
bug anyNewsReplaces - $mesh 's/if pr != nil && !pr\.courier\.IsZero\(\) && known != 0 && inc > known \{/if pr != nil \&\& !pr.courier.IsZero() {/'
# A node that waits is asked at once when Membership reports it up, or it
# writes.
bug writeEndsWait - $mesh 's/\tcase !now && w != nil && w\.timer != nil:/\tcase false:/'
# A hello records no incarnation.
bug helloUnrecorded - $mesh 's/\t\}\n\ts\.saw\(node, pr, from\.Incarnation\)\n\}/\t}\n}/'
# A report Select does not take records its incarnation.
bug unselectedRecorded - $mesh 's/(\t\t\/\/ Not taken by Select any more, or gone though Peers names it\.\n)(\t\ts\.unlist\(node, pr\))/$1\t\ts.saw(node, pr, inc)\n$2/'
# Membership's news of a member with no name has it asked.
bug namelessAsked - $mesh 's/\tcase node == "":\n\t\t[^\n]*\n//'
# A relay starts with an empty name in Peers.
bug emptyPeerStarts - $moq 's/\tcase slices\.Contains\(cfg\.Peers, ""\):/\tcase false \&\& slices.Contains(cfg.Peers, ""):/'

# I08
# A peer whose relay restarted is dialed at its old endpoint.
bug staleEndpoint Delivered $mesh 's/pr\.endpoint = now, nil, proc\.PIDFromProto\(b\.GetProcess\(\)\), pr\.incomingEnd/pr.endpoint = now, nil, proc.PIDFromProto(b.GetProcess()), cmp.Or(pr.endpoint, pr.incomingEnd)/'
# A relay of any incarnation of a node is dialed at the endpoint its newest
# gave.
bug dialAnyIncarnation - $mesh 's/ && relayAddr\(pr\.relay\) == addr / /'
# A relay's address leaves its incarnation out: moq-go keeps a crashed
# incarnation's session for the next. Not one the fuzzer finds: the
# hang-up closes that session anyway.
bug addrNoIncarnation - $mesh 's/func relayAddr\(id proc\.NodeID\) string \{ return id\.String\(\) \}/func relayAddr(id proc.NodeID) string { return id.Name }/'
# The connections to a node's older incarnation stay open once a newer one
# is seen: a crashed host's, silent, keep their subscriptions until QUIC's
# idle timeout, and take new subscribers to them. Not one the fuzzer has found.
bug oldConnsKept - $mesh 's/\t+s\.hangUp\(node, inc\)\n//'
# The connections to the incarnation a node forgotten comes back as are
# closed with those to older ones.
bug sameIncHungUp - $mesh 's/if id\.Name == node && id\.Incarnation < inc \{/if id.Name == node {/'
# A connection dialed to an older incarnation than one seen since it began
# is kept.
bug lateDialKept - $mesh 's/if _, current = s\.conns\[&id\]; current \{/if current = true; current {/'
# A dial overtaken while its node was forgotten is kept: the peer, which
# went with it, held the newer incarnation.
bug forgottenDialKept - $mesh 's/if _, current = s\.conns\[&id\]; current \{/if _, current = s.conns[\&id]; s.peers[node] == nil || current {\n\t\t\tcurrent = true/'
# A Sync with no endpoint has its advertisements taken.
bug undialedAdsTaken - $mesh 's/\tif pr\.incomingEnd != "" \{/\tif true {/'
# An Update of a relay with no endpoint counts.
bug updateOfUndialed - $mesh 's/if pr\.ads == nil \|\| from != pr\.via \|\| pr\.endpoint == "" \{/if pr.ads == nil || from != pr.via {/'

# I09
# A moq process that ends leaves its waits running.
bug waitsOutlive - $mesh 's/\tfor _, w := range s\.waits \{\n\t\tw\.stop\(\)\n\t\}\n//'
# A moq process that ends leaves the wait to watch again running.
bug rewatchOutlives - $mesh 's/\tif s\.rewatch != nil \{\n\t\ts\.rewatch\.Stop\(\)\n\t\}\n//'

# I10
# A Retry with another sequence than its wait's ends the wait.
bug anySeq - $mesh 's/w != nil && w\.timer != nil && w\.seq == seq \{/w != nil \&\& w.timer != nil {/'
# A Retry with no node starts the membership watch, whether it waits to or
# not.
bug anyRewatch - $mesh 's/\t\tif s\.rewatch != nil \{\n\t\t\ts\.rewatch\.Stop\(\)\n\t\t\ts\.rewatch = nil\n/\t\t{\n/'
# A wait's sequence is counted per wait: one made again repeats it.
bug perWaitSeq - $mesh 's/\ts\.seq\+\+ [^\n]*\n\tw\.seq, w\.until = s\.seq,/\tw.seq, w.until = w.seq+1,/'
# Every wait has the same sequence.
bug oneSeq - $mesh 's/\ts\.seq\+\+ [^\n]*\n//'

# I11
# The inspect map names no peer.
bug inspectNoPeers - $mesh 's/\t\tinfo\["peer "\+node\] = pr\.state\.String\(\)\n/\t\t_ = node\n/'
# The relay's sessions and subscriptions are not counted.
bug uncounted - $moq 's/\trc\.Metrics = m\.counts\.wrap\(rc\.Metrics\)\n//'

# I18
bug directoryShared - directory.go 's/return proto\.CloneOf\(out\)/return out/'
bug directoryPastCursor - directory.go 's/p\.compare\(cursor, key\) >= 0/p.compare(cursor, key) > 0/'

# I19
bug flowWrongNamespace - flow.go 's/track\.NewKey\(key\.Namespace, key\.Name\)/track.NewKey(nil, key.Name)/'
bug flowUnbounded - flow.go 's/proto\.Size\(out\) > \(pageBytes-128\)\/2/proto.Size(out) > pageBytes*8/'
bug flowLostBytes - flow.go 's/PayloadBytes: t\.PayloadBytes/PayloadBytes: t.Received/'
bug flowSlowLost - flow.go 's/SlowResets: t\.SlowResets/SlowResets: 0/'

# I20
bug sessionLost - flow.go 's/SessionId: leg\.SessionID/SessionId: 0/'
bug sessionCursor - $mesh 's/GetSession\(b\.GetId\(\), b\.GetAfter\(\)\)/GetSession(b.GetId(), 0)/'
bug sessionUnbounded - sessions.go 's/for proto\.Size\(out\) > pageBytes(?= \{\n\t\tout\.More = true\n\t\tout\.Registrations)/for false/'

# I12
# The sessions a relay dials to another node's are not marked: two relays
# that both advertise a namespace ask each other for its tracks without end.
bug peersUnmarked Refused $moq 's/return append\(slices\.Clip\(all\), session\.WithSetupToken\(peerToken\), session\.WithSetupToken\(name\)\)/return append(slices.Clip(all), session.WithSetupToken(name))/'
# A session marked as a peer relay's is not taken for one.
bug peersUnrecognized Refused $moq 's/return slices\.ContainsFunc\(sess\.SetupTokens\(\)/return false \&\& slices.ContainsFunc(sess.SetupTokens()/'
# An inbound peer's name is missing, accepted twice or presented as a dialled peer.
bug peerUnnamed - flow.go 's/ReportedRelay: leg\.ReportedRelay/ReportedRelay: ""/'
bug peerDuplicate - $moq 's/reported != "" \|\| i <= 0/i <= 0/'
bug peerTrusted - sessions.go 's/RelayAddr: s\.RelayAddr/RelayAddr: s.ReportedRelay/'
# The UpstreamSessionOptions of Config.Relay go unsent.
bug appOptionsDropped - $moq 's/\t\tif opts != nil \{\n\t\t\tall = opts\(relayAddr\)\n\t\t\}\n//'
# The PeerRelay of Config.Relay goes unasked.
bug appPeerIgnored - $moq 's/\}\) \|\| peer != nil && peer\(sess\)/})/'

# I13
# A publication outlives its process.
bug pubOutlivesProcess - $tracks 's/\t\t_ = pub\.Done\(moqt\.PublishDoneTrackEnded, "moq: its process ended"\)\n//'
# A namespace is unpublished when any publication of it ends.
bug spaceReleasedEarly - $tracks 's/if s\.held--; s\.held == 0 \{/if s.held--; true {/'
# A namespace stays published after its last publication ends.
bug spaceKept - $tracks 's/\t\t\tdelete\(o\.spaces, key\)\n\t\t\t_ = s\.pub\.Close\(\)\n//'
# A Publish that fails keeps its namespace published.
bug failedPublishHolds - $tracks 's/\tif err != nil \{\n\t\trelease\(\)\n/\tif err != nil {\n/'
# A publication's Broker is not served: the relay's REQUEST_UPDATEs go
# unanswered.
bug brokerUnserved - $tracks 's/\t\t_ = b\.Serve\(serving, nil\)\n/\t\t_ = b\n\t\t<-serving.Done()\n/'
# The node's session that Publish and Subscribe share is not started anew
# once it ended.
bug ownOnce - $tracks 's/\t\tcase <-r\.o\.sess\.Done\(\):/\t\tcase <-make(chan struct{}):/'

# I14
# A subscriber is sent no object of a stream.
bug objectsUnsent Delivered $tracks 's/\t\t\tf\.send\(&moqv1\.Object\{Group: obj\.GroupID/\t\t\t_ = (\&moqv1.Object{Group: obj.GroupID/'
# A datagram goes to no subscriber.
bug datagramsUnrouted - $tracks 's/if h := o\.grams\[d\.TrackAlias\]; h != nil \{/if h := o.grams[d.TrackAlias]; false \&\& h != nil {/'
# A PUBLISH_DONE ends a subscription before the streams it counts.
bug drainSkipped - $tracks 's/\tf\.drain\(ctx, f\.done\.StreamCount, closed\)\n//'
# A stream the relay counts but never sends holds the Down back for good.
bug drainUnbounded - $tracks 's/\tctx, cancel := context\.WithTimeout\(ctx, drainWait\)\n/\tctx, cancel := context.WithCancel(ctx)\n/'
# A stream still read does not hold the Down back.
bug openStreamsIgnored - $tracks 's/return f\.seen < count \|\| len\(f\.streams\) > 0/return f.seen < count/'
# The Down of a PUBLISH_DONE other than TRACK_ENDED is normal.
bug doneReasonLost - $tracks 's/\tif f\.done\.StatusCode != moqt\.PublishDoneTrackEnded \{/\tif false {/'
# A subscription its session's end ends is taken for one the relay's stop
# ended.
bug sessionEndTakenForStop - $tracks 's/\t\treturn &proc\.ExitError\{Reason: fmt\.Sprintf\("moq: %s ended: %v", what, err\)\}/\t\treturn \&proc.ExitError{Reason: ReasonRelayStopped}/'
# A subscription the relay's stop ends is taken for one its publisher
# ended.
bug stopReasonLost - $tracks 's/\tcase f\.o\.stopped\(\) \|\| f\.done == nil:/\tcase f.done == nil:/'
# The Down can come before objects still being sent.
bug sendsUnawaited - $tracks 's/\tf\.sends\.Wait\(\)\n//'
# A malformed datagram ends the routing of every datagram.
bug malformedDatagramEnds - $tracks 's/\t\tcase errors\.Is\(err, session\.ErrMalformedTrack\):\n\t\t\tcontinue\n//'

# I15
# Cancel leaves the Down to come.
bug cancelKeepsDown - $tracks 's/\tp\.Demonitor\(s\.Ref\)\n\ts\.stop\(\)/\ts.stop()/'
# Cancel leaves the subscription running.
bug cancelKeepsFeed - $tracks 's/\tp\.Demonitor\(s\.Ref\)\n\ts\.stop\(\)/\tp.Demonitor(s.Ref)/'
# A subscription or a watch outlives its process.
bug feedOutlivesSubscriber - $tracks 's/ctx, stop = context\.WithCancel\(p\.Context\(\)\)/ctx, stop = context.WithCancel(context.Background())/'
# A stream handed over as the subscription ends is read.
bug lateStreamRead - $tracks 's/\tif f\.over \{\n\t\ts\.Cancel\(moqt\.StreamResetCancelled\)\n\t\treturn\n\t\}\n//'
# A subscription that ends leaves its streams open.
bug openStreamsKept - $tracks 's/\tfor s := range f\.streams \{\n\t\ts\.Cancel\(moqt\.StreamResetCancelled\)\n\t\}\n//'
# A subscription that ends leaves its SUBSCRIBE open.
bug subscriptionKept - $tracks 's/\t_ = f\.sub\.Close\(\)\n\treturn err/\treturn err/'
# A Subscribe whose process fails to spawn leaves its SUBSCRIBE open.
bug subscribeLeaks - $tracks 's/\t_ = sub\.Close\(\)\n\treturn Subscription\{\}/\treturn Subscription{}/'
# A Subscribe whose process fails to spawn leaves the streams sent for it
# held at the node.
bug spawnFailKeepsAlias - $tracks 's/\to\.demux\.HandleTrack\(sub\.TrackAlias\(\), nil\)\n//'
# A subscription that ends leaves its context on its subscriber's.
bug spawnForKeepsContext - $tracks 's/\t\t<-gate\n\t\tdefer stop\(\)\n/\t\t<-gate\n/'
# A subscription its process ends while it drains waits out the streams.
bug drainOutlivesSubscriber - $tracks 's/\t\tcase <-ctx\.Done\(\):\n\t\t\treturn\n\t\tcase <-closed:/\t\tcase <-closed:/'
# A stream with a malformed object is left open.
bug malformedStreamKept - $tracks 's/\t\t\tif errors\.Is\(err, session\.ErrMalformedTrack\) \{\n\t\t\t\ts\.Cancel\(moqt\.StreamResetMalformedTrack\)\n\t\t\t\}\n//'
# A relay that stops waits the GOAWAY timeout for the sessions of its
# node's processes.
bug stopWaitsOwnSessions - $mesh 's/\t\tcase <-s\.stopping:\n\t\t\t_ = sess\.Close/\t\tcase <-make(chan struct{}):\n\t\t\t_ = sess.Close/'

# I16
# A watch is told the suffix of a namespace for the namespace.
bug watchPrefixLost - $tracks 's/Namespace: watchNamespace\(prefix, m\.TrackNamespaceSuffix\)\}\)/Namespace: m.TrackNamespaceSuffix})/'
# A watch is told of no namespace's end.
bug watchDoneLost - $tracks 's/\t\tcase \*message\.NamespaceDone:\n[^\n]*\n//'
# A watch the relay's stop ends is taken for one its process ended.
bug watchEndsQuiet - $tracks 's/\t\t\t\treturn downReason\(r\.m\.stopping, "watch", cmp\.Or\(sess\.Err\(\), err\)\)\n/\t\t\t\treturn nil\n/'
# A watch that ends leaves its session open.
bug watchSessionLeaks - $tracks 's/\t\tended := context\.AfterFunc\(ctx, end\)\n\t\tdefer ended\(\)\n\t\tdefer end\(\)\n//'
# A Watch that fails to spawn leaves its session open.
bug watchSpawnLeaks - $tracks 's/\tif err != nil \{\n\t\tend\(\)\n\t\treturn Watch\{\}, fmt\.Errorf\("moq: watch %v: %w", prefix, err\)\n\t\}\n\treturn Watch\{From/\treturn Watch{From/'
# Watches share the node's own session.
bug watchesShareSession - $tracks 's/\tsess, err := r\.m\.relay\.Connect\(context\.Background\(\)\)\n\tif err != nil \{\n\t\treturn Watch\{\}/\to, err := r.self()\n\tif err != nil {\n\t\treturn Watch{}/; s/\tr\.m\.local\(sess\)\n\tend := func\(\) \{ _ = sess\.Close/\tsess := o.sess\n\tend := func() { _ = sess.Close/'

# I17
# A namespace of too many fields goes to the relay.
bug fieldsUnchecked - $tracks 's/\tcase len\(ns\) > wire\.MaxTrackNamespaceFields:\n\t\treturn[^\n]*\n//'
# A namespace with an empty field goes to the relay.
bug emptyFieldsUnchecked - $tracks 's/\tcase slices\.ContainsFunc\(ns, func\(f \[\]byte\) bool \{ return len\(f\) == 0 \}\):/\tcase false:/'
# A name too long goes to the relay.
bug lengthUnchecked - $tracks 's/\tcase ns\.ByteLen\(\)\+nameLen > wire\.MaxFullTrackNameBytes:\n\t\treturn[^\n]*\n//'
# A process of another node is served.
bug otherNodeServed - $tracks 's/\tif n != r\.m\.n \{/\tif false {/'
# A process whose mailbox refuses objects subscribes.
bug typeUnchecked - $tracks 's/\tif !reflect\.TypeFor\[\*moqv1\.Object\]\(\)/\tif false \&\& !reflect.TypeFor[*moqv1.Object]()/'
# A process whose mailbox refuses what a watch sends watches.
bug watchTypeUnchecked - $tracks 's/\tif !reflect\.TypeFor\[\*moqv1\.Announced\]\(\)/\tif false \&\& !reflect.TypeFor[*moqv1.Announced]()/'

[ "$mode" != list ] || exit 0
bugs=${BUGS:-}
for name in ${bugs//,/ }; do
  [[ $ran == *,$name,* ]] || fail "$name: no such bug"
done
[ "$failures" -eq 0 ] && echo "ok: every bug caught" || echo "$failures failed"
[ "$failures" -eq 0 ]
