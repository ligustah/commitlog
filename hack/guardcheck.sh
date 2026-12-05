#!/usr/bin/env bash
#
# guardcheck — does each guard actually have a test that fails without it?
#
# Fuzzing explores INPUTS. It cannot tell you whether an assertion bites, so it
# cannot catch a test that reads as coverage and checks the wrong property. This
# repo produced three of those in a single day:
#
#   - a concurrency test that passed with the reclamation pin check DELETED,
#     because it was measuring a read-ahead buffer rather than the pin;
#   - a strip test that proved stripFrame preserves the values it is GIVEN, and
#     so said nothing about one arriving already corrupt — the exact defect that
#     shipped;
#   - five hand-picked fuzz seeds that all passed with the digest's sidecar CRC
#     check deleted.
#
# Each was caught the same way: break the guard, run the test, watch. That is
# mechanical, so it belongs in a script rather than in someone's discipline.
#
# For every guard below: delete it, run the test that claims to cover it, and
# require that the test FAILS. A guard whose removal leaves its test green has no
# coverage, whatever the test is named.
#
# Usage:  hack/guardcheck.sh          (every guard this platform can check)
#         hack/guardcheck.sh crc      (only guards whose name matches)
#
#         GUARDCHECK_ANCHORS=1 hack/guardcheck.sh
#                                     (seconds, no tests: do all the anchors
#                                      still resolve? run this after ANY
#                                      refactor — see the note by anchors_only)
#
#         GUARDCHECK_SET=platform hack/guardcheck.sh
#                                     (only the guards that REQUIRE this OS)
#
# It edits tracked files in place and restores them on any exit path, including
# Ctrl-C. It refuses to start on a dirty tree so a failed restore can never be
# confused with your own work.

set -uo pipefail
# `|| exit` matters more here than in the sibling scripts, which only READ. This
# one edits .go files in place and restores them with `git checkout --`, so a cd
# that failed and was ignored would aim both halves of that at whatever
# directory the caller happened to be in. There is no `set -e` to catch it.
cd "$(dirname "$0")/.." || exit 1

# GitHub's ubuntu runners ship python3 but not always a bare `python`.
PY_BIN="${PYTHON:-}"
if [ -z "$PY_BIN" ]; then
  if command -v python3 >/dev/null 2>&1; then PY_BIN=python3; else PY_BIN=python; fi
fi

if [ -n "$(git status --porcelain -- '*.go')" ]; then
  echo "guardcheck: working tree has uncommitted .go changes; refusing to edit files in place." >&2
  echo "Commit or stash them first." >&2
  exit 2
fi

TOUCHED=()
restore() {
  if [ ${#TOUCHED[@]} -gt 0 ]; then
    git checkout -- "${TOUCHED[@]}" 2>/dev/null || true
  fi
}
trap restore EXIT INT TERM

filter="${1:-}"
failures=0
checked=0
deferred=0

# Which OS is running this, and which guards it was asked for. GUARDCHECK_SET is
# "platform" for the runner that exists ONLY to check the guards the primary
# runner cannot; anything else means "everything checkable here".
goos="$(go env GOOS)"
set_sel="${GUARDCHECK_SET:-all}"

# GUARDCHECK_ANCHORS=1 — resolve every guard's anchor and run NOTHING else.
#
# A SKIP is not a weaker pass, it is a guard that stopped being checked, and the
# way it happens is that a refactor moves the text an anchor names. That has now
# cost two red CI runs in two days -- closeIndex's signature change, and the
# working-copy disposal collapse, where I checked the four guards whose NAMES
# mentioned the disposal and missed a fifth anchored on the same lines for an
# unrelated reason. Both were visible before the push and neither was looked for,
# because looking meant a forty-minute run.
#
# Resolving the anchors is the entire check for that failure and costs seconds:
# no build, no tests. It answers "did I move something a guard is standing on",
# which is a question worth asking on every refactor and never worth an hour.
#
# It also ignores the platform deferral, deliberately. Whether a guard's text is
# present is not an OS question -- a //go:build windows file is in the tree on
# Linux too -- so this mode checks the Windows-only anchors that the ubuntu job
# cannot otherwise say anything about, and catches a moved one a full run here
# would still report as deferred.
anchors_only="${GUARDCHECK_ANCHORS:-}"

# name | file | old text | replacement text | test regex | [race]
#
# The removal is a literal replacement rather than a patch, so it breaks loudly
# if the guarded code moves — which is the point: a guard that has been rewritten
# needs its claim re-checked, not silently skipped.
#
# A sixth argument of "race" runs the test under the race detector. Some guards
# are not conditionals that reject bad input but disciplines about shared memory
# — the copy-on-write in TruncateBefore is one — and removing those produces a
# test that still PASSES without -race, because the detector is the assertion.
# Without this, such a guard could only be registered as a lie.

# apply_edit FILE OLD NEW — replace OLD with NEW once in FILE. Exit 3 if absent.
apply_edit() {
  local file="$1" old="$2" new="$3"
  TOUCHED+=("$file")
  OLD="$old" NEW="$new" "$PY_BIN" -c '
import os, sys
p = sys.argv[1]
old, new = os.environ["OLD"], os.environ["NEW"]
s = open(p, encoding="utf-8", newline="").read()
# The patterns below are written with LF, because .gitattributes stores Go with
# LF and that is what CI checks out. A Windows working tree can still hold CRLF
# (git only rewrites a file it actually touches), and then every MULTI-LINE
# pattern silently fails to match — the guard reports "did it move?" and the
# check is skipped on the one platform whose file handling this repo most needs
# verified. Normalize first: the file is restored from git on the way out
# regardless, so rewriting it with LF here costs nothing.
if old not in s and "\r\n" in s:
    s = s.replace("\r\n", "\n")
n = s.count(old)
if n == 0:
    sys.exit(3)
# More than one match is AMBIGUOUS, not a licence to take the first. Two guards
# in this file are byte-identical on their `if` line -- the high watermark clamp
# on reopen and the one in Truncate -- so a pattern matching both would have
# neutralized the wrong one and reported on a guard it never touched. Caught
# while falsifying that very clamp by hand, where it silently proved nothing.
if n > 1:
    sys.exit(4)
open(p, "w", encoding="utf-8", newline="").write(s.replace(old, new, 1))
' "$file"
}

# guard_platform GOOS NAME — decide whether this guard can be checked HERE.
# Returns 1 when it cannot, or when this run did not ask for it.
#
# A guard inside a `//go:build windows` file is unfalsifiable on Linux, and NOT
# in a way that shows up as a skip: the file is never compiled, the test named
# for it does not exist, and `go test -run` with nothing to run exits 0. This
# script reads that 0 as "the test passed with the guard removed" and reports NO
# COVERAGE — which is what the ubuntu job did the day the first Windows-only
# guard landed. The guard was fine; the runner was wrong.
#
# So such a guard is DEFERRED here and checked by a second job on the OS it
# belongs to. Deferral is only honest while that job exists, so the summary
# names the platform and says outright that this run did not cover it — the one
# thing a coverage tool must never do is stay quiet about what it skipped.
guard_platform() {
  local want="$1" name="$2"
  if [ -n "$filter" ] && [[ "$name" != *"$filter"* ]]; then
    return 1
  fi
  # Anchors are text, not behaviour: check every one of them here. See
  # GUARDCHECK_ANCHORS above.
  if [ -n "$anchors_only" ]; then
    return 0
  fi
  if [ "$set_sel" = "platform" ] && [ -z "$want" ]; then
    return 1
  fi
  if [ -n "$want" ] && [ "$want" != "$goos" ]; then
    printf '  %-34s deferred to %s\n' "$name" "$want"
    deferred=$((deferred + 1))
    return 1
  fi
  return 0
}

# The OS the guard being registered requires, empty for the portable majority.
# Set by run_guard_windows around its call and read by guard_start, so that the
# platform decision is made in ONE place no matter which entry point was used.
guard_want=""

# guard_start NAME — filter, count and print. Returns 1 if this guard is filtered out.
guard_start() {
  guard_platform "$guard_want" "$1" || return 1
  checked=$((checked + 1))
  printf '  %-34s ' "$1"
  return 0
}

# guard_finish TEST_RE MODE FILE... — build, run the test, report, restore.
guard_finish() {
  local test_re="$1" mode="$2"
  shift 2
  # The anchor resolved -- apply_edit would have failed otherwise -- and that is
  # all this mode claims. Say so in those words: a run that prints "ok" for a
  # guard it never falsified would be the exact lie this script exists to stop.
  if [ -n "$anchors_only" ]; then
    echo "anchor resolves"
    git checkout -- "$@"
    return 0
  fi
  local -a extra=()
  if [ "$mode" = "race" ]; then extra=(-race); fi
  # The guarded file's own module. ./... stops at a nested module even under
  # go.work, so a guard in compress/ or blockv3/ selects nothing from the root
  # and reads as a test that never ran.
  local pkgs="./..."
  case "$1" in */*) pkgs="./${1%/*}/..." ;; esac

  # A build failure must NOT count as coverage. The first version of this
  # script neutralized guards with `if false {`, which orphaned imports; the
  # package then failed to COMPILE, `go test` returned non-zero, and every
  # guard reported as covered — including one deliberately pointed at a test
  # that does not cover it. The replacements above keep each symbol used, and
  # this check makes the remaining case loud instead of green.
  if ! go build ./... >/dev/null 2>&1; then
    echo "HARNESS ERROR (package does not build with the guard neutralized)"
    failures=$((failures + 1))
    git checkout -- "$@"
    return 0
  fi
  # The module's packages rather than `.`, and -v so the run can be asked
  # whether it ran anything. Both are the same defect: `go test -run` with a
  # pattern that matches nothing exits 0, and this script reads 0 as "passed
  # without the guard". So a guard whose test lives in a subpackage — compress/
  # — reported NO COVERAGE for a test that was never selected, and a guard
  # whose test_re went stale after a rename would have reported it too, which
  # is the same answer for a working guard and a broken one.
  local out rc
  out=$(go test -run "$test_re" -count=1 -timeout 300s ${extra[@]+"${extra[@]}"} -v "$pkgs" 2>&1)
  rc=$?
  # Matched with bash's own pattern operator rather than `printf | grep -q`.
  # That pipeline is a trap under the `set -o pipefail` on line 39: grep -q
  # exits at the FIRST match, printf is still writing a verbose multi-package
  # test log into a pipe nothing is reading any more, and takes EPIPE. pipefail
  # then makes the pipeline non-zero BECAUSE THE MATCH SUCCEEDED, and the `!`
  # reports a guard that is properly covered as a HARNESS ERROR.
  #
  # It only fires once the output outgrows the pipe buffer, so it passed on
  # Windows and on every guard with a short neutralized run, and failed the
  # linux job on the one guard that printed enough — a false red that looks
  # exactly like the real thing this check was added to catch. No pipe, no
  # EPIPE. The leading newline lets the pattern anchor `=== RUN` to the start of
  # a line, the first one included.
  if [[ $'\n'"$out" != *$'\n=== RUN'* ]]; then
    echo "HARNESS ERROR (no test matched $test_re)"
    failures=$((failures + 1))
  elif [ "$rc" -eq 0 ]; then
    echo "NO COVERAGE — $test_re passed without it"
    # NO COVERAGE is a question — why did the test not bite — and the answer was
    # in the run this used to throw away. It cost two CI round trips to learn
    # that a Windows fixture's 120ms window had closed before New() reached the
    # file it was holding: the DURATION said so outright, and only the runner
    # had it, because the guard is covered on this box. Result lines only; a
    # verbose multi-package run is thousands of lines and the timings are all of
    # it that matters here.
    printf '%s\n' "$out" | grep -E '^(=== RUN|--- (PASS|FAIL|SKIP)|    [A-Za-z0-9_]+\.go:)' | sed 's/^/      /'
    failures=$((failures + 1))
  else
    echo "ok (test fails without it)"
  fi
  git checkout -- "$@"
}

# why_edit_failed EXITCODE — 3 is "gone", 4 is "matches more than one place".
why_edit_failed() {
  if [ "$1" = "4" ]; then
    echo "SKIP (guard text matches more than one place — narrow it)"
  else
    echo "SKIP (guard text not found — did it move?)"
  fi
}

run_guard() {
  local name="$1" file="$2" old="$3" new="$4" test_re="$5" mode="${6:-}"
  guard_start "$name" || return 0
  # Status captured on its own line: inside `if ! cmd; then`, $? is the NEGATED
  # status, so it reads 0 and every failure would report the same reason.
  apply_edit "$file" "$old" "$new"
  local rc=$?
  if [ "$rc" -ne 0 ]; then
    why_edit_failed "$rc"
    failures=$((failures + 1))
    git checkout -- "$file"
    return 0
  fi
  guard_finish "$test_re" "$mode" "$file"
}

# run_guard_windows — a guard only a Windows runner can falsify. Same arguments
# as run_guard. Elsewhere it is announced as deferred rather than checked; see
# guard_platform for why silence is not an option here.
#
# What decides this is the TEST, not the guarded file: a guard in portable code
# whose only failure mode is a Windows one is checked by a `//go:build windows`
# test, and that test does not exist on Linux either.
run_guard_windows() {
  guard_want=windows
  run_guard "$@"
  guard_want=""
}

# HOW MANY GUARDS ARE THERE: run the script and read the count it prints. Do not
# count `run_guard` lines. There are three registration spellings — run_guard,
# run_guard_windows and run_guard_pair — so `grep -c '^run_guard '` undercounts
# by every windows guard and every pair, which at the time of writing is 164
# against a real 176. That number has been published in the CHANGELOG before
# (v0.83.0 cited a count the release then grew past), and the failure mode now is
# the opposite and worse: the obvious grep makes a CORRECT published count look
# wrong, and invites "fixing" it to the undercount.
#
# Some guards are ONE defence implemented at two sites, where each site masks
# the other and neither is observable alone. Registering either half separately
# would report NO COVERAGE and be right to: the honest unit is the pair, so
# remove both and require the test to fail.
run_guard_pair() {
  local name="$1" f1="$2" o1="$3" n1="$4" f2="$5" o2="$6" n2="$7" test_re="$8" mode="${9:-}"
  guard_start "$name" || return 0
  apply_edit "$f1" "$o1" "$n1"
  local rc=$?
  if [ "$rc" -eq 0 ]; then
    apply_edit "$f2" "$o2" "$n2"
    rc=$?
  fi
  if [ "$rc" -ne 0 ]; then
    why_edit_failed "$rc"
    failures=$((failures + 1))
    git checkout -- "$f1" "$f2"
    return 0
  fi
  guard_finish "$test_re" "$mode" "$f1" "$f2"
}

if [ -n "$anchors_only" ]; then
  echo "guardcheck: resolving each guard's anchor only — no build, no tests"
else
  echo "guardcheck: removing each guard and requiring its test to fail"
fi

# Named tests rather than the ^TestKeyPrefixRefuses prefix it used to carry. The
# prefix now also matches the digest-LESS test, which is on the other route
# entirely and would keep passing -- a guard whose selection includes tests that
# cannot see it is one bad fixture away from reporting NO COVERAGE, which is
# exactly how this pair was found running on the scan path under collectRun's name.
run_guard "prefix-read CRC" prefix_read.go \
  'if want, got := cp.Crc(), crc32.Checksum(cp[4:], crc32cTable); want != got {' \
  'if want, got := cp.Crc(), crc32.Checksum(cp[4:], crc32cTable); want != got && false {' \
  '^TestKeyPrefixRefusesRecordsThatFailCRC$|^TestKeyPrefixRefusesTieredRecordsThatFailCRC$'

# The digest-LESS route's own check. Separate code with no shared helper, so the
# guard above says nothing about it -- and this is the route every log with
# Compact disabled is permanently on.
run_guard "digest-less prefix-read CRC" prefix_source.go \
  'if want, got := cp.Crc(), crc32.Checksum(cp[4:], crc32cTable); want != got {' \
  'if want, got := cp.Crc(), crc32.Checksum(cp[4:], crc32cTable); want != got && false {' \
  '^TestKeyPrefixRefusesRecordsThatFailCRCWithoutADigest$'

run_guard "stripFrame CRC (no laundering)" compact_cleaner.go \
  'if want, got := msg.Crc(), crc32.Checksum(msg[4:], crc32cTable); want != got {' \
  'if want, got := msg.Crc(), crc32.Checksum(msg[4:], crc32cTable); want != got && false {' \
  '^TestCompactionDoesNotResignCorruptRecords$'

# Stripping has a FLOOR, and only the other side of it was ever tested: the
# equivalence test asserted that records below StripBelow lose their headers and
# said nothing about records at or above it keeping them, so a strip that ignored
# the floor entirely passed. The anchor is the keyed-data arm; the unkeyed arm a
# few lines up is byte-identical in its condition, which is why the pattern
# carries the two lines after it.
run_guard "stripping stops at StripBelow" compact_cleaner.go \
  '	if offset < spec.StripBelow && len(spec.StripHeaders) > 0 {
		return dispStrip
	}
	return dispRetain' \
  '	if len(spec.StripHeaders) > 0 {
		return dispStrip
	}
	return dispRetain' \
  '^TestCleanDigestMergeEquivalence$'

# Dropping a method from the public interface COMPILES. New returns CommitLog
# and commitLog is unexported, so the interface is the whole reachable API — but
# the concrete type keeps the method, and every test helper in the repo (setup,
# setupWithOptions) hands out *commitLog, so the entire suite goes on calling it
# through the concrete type while no caller outside the package can. The mutation
# below is the real thing that could happen during a refactor, and until this
# guard's test existed the package built and the suite passed straight through it.
run_guard "the interface is the reachable API" interface.go \
  '	UnreferencedObjects() ([]StoreObject, error)
' \
  '' \
  '^TestCommitLogInterfaceNamesEveryExportedMethod$'

# A prefix read over a digest-less segment must make ONE pass over it. Deleting
# the servedThrough advance below is silent in every other sense: the records
# returned are identical, every correctness test stays green, and the only
# symptom is that each segment gets scanned twice — because pop walks p.next
# back to the last record it served, leaving a drained segment still looking
# unfinished to the search loop. That is precisely how the double visit survived
# in this path for as long as it did, back when a digest made the second visit
# nearly free. The guard exists because the cost is the whole point of the fix
# and cost is the thing a passing suite does not notice.
run_guard "a drained segment is not searched again" prefix_source.go \
  '	if p.servedThrough > p.next {
		p.next = p.servedThrough
	}
' \
  '' \
  '^TestPrefixReadWithoutDigestsScansEachSegmentOnce$'

# The digest-less prefix path must keep filtering by scan, not by building a
# digest it discards. Restoring the old fallback returns the same records, so
# nothing but a cost assertion can see it.
run_guard "a digest-less segment is scanned, not rebuilt" prefix_source.go \
  '		return p.scanSegmentFiltered(seg, bound)' \
  '		d, err := buildKeyDigest(seg, newBlockCache())
		if err != nil {
			return nil, err
		}
		hits, err := digestHits(d, p.spec, p.next, bound)
		if err != nil {
			return nil, err
		}
		if len(hits) == 0 {
			return nil, nil
		}
		return p.fetch(seg, hits)' \
  '^TestPrefixReadWithoutDigestsScansEachSegmentOnce$'

# A block segment's runs must be planned in physical bytes. Reverting to the
# logical measure returns exactly the same records -- the only thing that changes
# is that the same block is fetched and decompressed once per hit inside it, so
# nothing but a cost assertion can see it. Measured at the 4KB tier default: 120
# requests where 3 suffice.
#
# Neutralized with `&& false` rather than by deleting the branch: prevBlk, prevOK
# and blk are declared for this test alone, and removing their only reader makes
# the package fail to compile, which the harness reports as its own error rather
# than as a missing guard.
run_guard "a block segment's runs are planned in physical bytes" prefix_read.go \
  '			if blk, ok := seg.blockAt(e.Position); ok && prevOK {' \
  '			if blk, ok := seg.blockAt(e.Position); ok && prevOK && false {' \
  '^TestPrefixReadOverBlocksThatAllHoldHitsIsBudgetIndependent$'

# ...and the budget must still DO something where whole blocks can be skipped.
# The guard above is satisfiable by never splitting at all; this one is not.
run_guard "a physical gap wide enough still splits" prefix_read.go \
  '				split = blk.physStart-(prevBlk.physStart+prevBlk.physLen) > coalesce' \
  '				split = blk.physStart-(prevBlk.physStart+prevBlk.physLen) > coalesce && false' \
  '^TestPrefixReadOverBlocksWithGapsStillHonoursTheBudget$'

run_guard "readMessage CRC" reader.go \
  'if c := crc32.Checksum(m[4:], crc32cTable); crc != c {' \
  'if c := crc32.Checksum(m[4:], crc32cTable); crc != c && false {' \
  '^TestSequentialReadReturnsCorruptRecordRatherThanPanicking$'

run_guard "digest sidecar CRC" keydigest.go \
  'if crc32.ChecksumIEEE(body) != encoding.Uint32(crcBytes) {' \
  'if crc32.ChecksumIEEE(body) != encoding.Uint32(crcBytes) && false {' \
  '^FuzzCorruptDigestNeverChangesTheAnswer$'

# One download per key, which is a correctness rule and not a saving: the cache
# file is named from the object key alone, so a second concurrent download is a
# second os.Create of the SAME path, truncating a file the first acquire has
# already mmapped. Neutralized by not registering the leader, which is exactly
# the fetch-twice-and-discard shape this replaced — `done` stays live so the
# mutation still compiles.
run_guard "index cache singleflight" index_cache.go \
  '		c.inflight[objectKey] = done' \
  '		_ = done // BREAK: nothing to wait on, so both fetch' \
  '^TestRemoteIndexCache_ConcurrentAcquiresDownloadOnce$'

# The download reads a CALLER's store, so its io.EOF may be wrapped -- which is
# what the ReadAt contract on SegmentStore says, and what storeBacking's two sites
# already honour. Neutralized back to the `==` this had: a store that wraps its
# errors then fails every cold index fetch.
run_guard "a cached index fetch accepts a wrapped end of object" index_cache.go \
  '			if errors.Is(rerr, io.EOF) {' \
  '			if rerr == io.EOF {' \
  '^TestACachedIndexFetchAcceptsAWrappedEndOfObject$'

# An object shorter than the size the store ITSELF just reported is refused, not
# cached: newIndex maps whatever landed and reads it as a whole index, so a
# truncated download answers seeks for offsets the segment holds with "not found".
run_guard "a short remote index object is refused" index_cache.go \
  '	if off != size {' \
  '	if false {' \
  '^TestACachedIndexShorterThanItsReportedSizeIsRefused$'

# (0, nil) violates io.ReaderAt, and the loop's only other answer to it is to ask
# again at the same offset forever. The test bounds the store so the
# neutralization goes red instead of hanging.
run_guard "a store returning nothing is not retried forever" index_cache.go \
  '		if n == 0 {' \
  '		if false {' \
  '^TestAStoreReturningNothingIsRefusedRatherThanRetriedForever$'

run_guard "reclamation pin" tier_state.go \
  'if e.pin != nil && e.pin.referenced() {' \
  'if e.pin != nil && e.pin.referenced() && false {' \
  '^TestReclamationWaitsForTheReaderHoldingTheOldObject$'

# Anchored on the comment above it: `l.appendMu.Lock()` with its deferred unlock
# appears at four sites in this file, and the bare pair matched all of them. It
# happened to hit the intended one first, so this guard was accidentally valid
# rather than actually valid — and would have silently moved to another site the
# first time anyone added a lock earlier in the file.
run_guard "append tail-under-lock" commitlog.go   '	// Reading the tail and writing to it must be one step; see appendMu.
	l.appendMu.Lock()
	defer l.appendMu.Unlock()'   '	// BREAK: tail read and write no longer one step'   '^TestConcurrentAppends'

# The read path's frame-header CRC. Back to the bare condition, because there is
# only one of it again: this used to be anchored on the RETURN beneath it, since
# readMessage and readMessageMetadata each carried a verbatim copy and the bare
# condition matched both, which apply_edit refuses as ambiguous. Both now call
# readFrameHeader. The contorted anchor was evidence of the duplication, and it
# goes when the duplication does.
run_guard "frame-header CRC" reader.go \
  'if want, got := storedHeaderCrc(hdr), headerCrc(hdr); want != got {' \
  'if want, got := storedHeaderCrc(hdr), headerCrc(hdr); want != got && false {' \
  '^FuzzCorruptFrameHeaderIsNeverServedAsTruth$'

# scanForward must report a failed read rather than calling it "entry not found",
# because both timestamp lookups turn not-found into a plausible offset. The
# neutralization keeps errors.Is evaluated (`|| true`) so no import is orphaned.
run_guard "scanForward read failure" segment.go \
  'if errors.Is(err, io.EOF) {
				return nil, ErrEntryNotFound
			}' \
  'if errors.Is(err, io.EOF) || true {
				return nil, ErrEntryNotFound
			}' \
  '^TestTimestampLookupsRefuseAFailedReadInsteadOfGuessing$'

# The scan path's own frame-header CRC. The read path has checked this since the
# header CRC existed; the scan never did, which is why the paths that walk a
# segment to REWRITE it — compaction, Truncate, TruncateBefore — were the ones a
# caller's damaged data could crash, by sizing an allocation from a header nobody
# had validated.
run_guard "scan frame-header CRC" segment.go \
  'if want, got := storedHeaderCrc(header), headerCrc(header); want != got {' \
  'if want, got := storedHeaderCrc(header), headerCrc(header); want != got && false {' \
  '^TestDamageInOneSegmentDoesNotKillTheProcess$'

# A frame cannot be longer than what follows its own header. The second line of
# the same defence, and it needs its own test: the damage test above never
# reaches here, because random bytes break the header CRC and the check above
# catches them first. Only a header that PASSES its CRC while lying about length
# isolates this one, which is what the named test forges.
run_guard "scan frame length vs extent" segment.go \
  'if remaining := s.s.Position() - (s.pos + msgSetHeaderLen); int64(size) > remaining {' \
  'if remaining := s.s.Position() - (s.pos + msgSetHeaderLen); int64(size) > remaining && false {' \
  '^TestAFrameCannotDeclareMoreThanTheSegmentHolds$'

# The committed-reader watermark defect, fixed at both levels it can be caught:
# "nothing is committed" is its own reason to park rather than a special case of
# offset > hw, and an unset hwSeg means "this reader does not know where the
# watermark is" rather than "the watermark is elsewhere", which equality with
# r.seg cannot express.
#
# Registered as a pair because neither half is observable alone, and that is not
# a gap in the test. Remove the constructor clause and readLoop's nil check
# clamps the read to hwPos of -1, ending it correctly. Remove readLoop's check
# and the constructor never lets a nil hwSeg reach it — getHWPos cannot return a
# nil segment with a nil error, so hw == -1 is the only way to get one. Each is
# genuinely redundant while the other stands, which is what defence in depth
# means; the pair is the honest unit of coverage.
run_guard_pair "committed reader watermark" \
  reader.go \
  'if hw == -1 || offset > hw || l.OldestOffset() == -1 {' \
  'if offset > hw || l.OldestOffset() == -1 {' \
  reader.go \
  'if r.hwSeg == nil || r.seg == r.hwSeg {' \
  'if r.seg == r.hwSeg {' \
  '^TestACommittedReaderNeverServesWhatIsNotCommitted$'

# Never install a segment into a set that has already been walked by close. Both
# the maintenance paths and the roll path hold this invariant; a segment
# published past the walk is one nothing will ever close.
run_guard "truncate refuses a closed log" commitlog.go \
  '	if closed {
		return ErrCommitLogClosed
	}
	seg, idx := findSegment(snapshot, offset)' \
  '	if closed && false {
		return ErrCommitLogClosed
	}
	seg, idx := findSegment(snapshot, offset)' \
  '^TestMaintenanceOnAClosedLogBuildsNothing$'

run_guard "roll refuses a closed log" commitlog.go \
  '	if l.segmentsClosed {
		// The log closed underneath this append. Do not publish into a set that' \
  '	if l.segmentsClosed && false {
		// The log closed underneath this append. Do not publish into a set that' \
  '^TestARollAfterTheCloseWalkInstallsNothing$'

# Copy-on-write, not a conditional: Segments() hands out the slice HEADER, so
# writing an element in place races every lock-free reader holding a snapshot.
# The neutralization aliases the old backing array instead of building a fresh
# one, and the `survivors[0] = trimmed` two lines down then writes into it.
# Needs -race — without it the neutralized version passes, which is the whole
# reason this runner learned the flag.
run_guard "TruncateBefore copy-on-write" commitlog.go \
  '	survivors := make([]*segment, 0, len(newSegments)-firstKept)
	survivors = append(survivors, oldSegments[firstKept:]...)' \
  '	survivors := oldSegments[firstKept:]' \
  '^TestRetentionNeverWritesIntoASliceAReaderIsHolding$' race

# A truncation that cuts below the watermark must bring the watermark down with
# it. Note the two-line pattern: the `if` line alone is byte-identical to the
# reopen clamp above it in the same file, so a one-line pattern would neutralize
# whichever came first and report on a guard it never touched.
run_guard "truncate clamps the watermark" commitlog.go \
  '	if newest := activeSegment.NextOffset() - 1; l.hw > newest {
		slog.Warn("commitlog: truncation cut below the high watermark; clamping",' \
  '	if newest := activeSegment.NextOffset() - 1; l.hw > newest && false {
		slog.Warn("commitlog: truncation cut below the high watermark; clamping",' \
  '^TestTruncateBelowTheWatermarkClampsIt$'

# Every epoch with no entry is answered by its SUCCESSOR's anchor, whatever its
# position. v0.101.0 gave an interior gap its own arm answering from below, on
# the premise that a gap means this node took no part in that tenure -- which is
# false for a node that FOLLOWED, since only a leader records an epoch. That told
# ordinary followers to discard logs that had not diverged, and it was reverted in
# v0.103.0.
#
# The +1 is the whole rule, so this guard is the ceiling search itself: drop it
# and the probe answers about the epoch asked for rather than the one after it,
# which is off by an entire tenure.
#
# Anchored on the table rather than on the follower test, because the follower
# fixture cannot see this mutation: with {1@-1, 3@79} a probe for 2 reaches entry
# 3 either way. The table has a RECORDED epoch in it, which is the row that moves.
# What pins the revert itself is the follower test, and no guard can express it --
# guardcheck neutralizes code, and the revert is the absence of some.
run_guard "an absent epoch answers from its successor" leader_epoch_cache.go \
  '	e := l.findEpoch(epoch + 1)
	if e == nil {
		return -1, false
	}
	return e.assignedAtOffset, true
}' \
  '	e := l.findEpoch(epoch)
	if e == nil {
		return -1, false
	}
	return e.assignedAtOffset, true
}' \
  '^TestWhereAnEpochIsMissingDecidesHowItIsAnswered$'

# RepairTail amputates the whole above-watermark tail when it cannot build a
# recovery reader. That is right for a PHANTOM tail -- the index claiming offsets
# the log does not hold, which is what ErrSegmentNotFound says -- and wrong for
# every other error, which mean "I could not look": a log closing or deleted
# underneath recovery, or a compaction swap outlasting newSourceReader's retries.
# Without this arm a replicated partition loses its replicated-but-uncommitted
# tail to an error that was never about it.
#
# The anchor test asserts the WARNING, not the returned error and not the
# surviving records. Truncate on a closed log fails too, so the neutralized arm
# still returns ErrCommitLogClosed and still destroys nothing -- both obvious
# assertions pass either way, and the first draft of that test was vacuous. What
# separates the arms is whether the amputation is ATTEMPTED.
run_guard "a tail it could not read is not amputated" commitlog.go \
  '		if !errors.Is(err, ErrSegmentNotFound) {' \
  '		if !errors.Is(err, ErrSegmentNotFound) && false {' \
  '^TestRepairTailDoesNotAmputateWhenItCannotRead$'

# A floor of 0 trims no record, so it must trim no epoch entry. Without this the
# -1 anchor of an epoch opened on an empty log compares as sub-floor and is
# re-anchored to 0, which asserts that one record preceded that epoch -- and the
# PREDECESSOR's probe then answers 0, "keep offset 0", where the truthful answer
# is -1, "discard everything".
#
# Two lines in the pattern: `if l.earliestOffset() >= offset {` follows it and is
# the guard this one was added in front of, so a one-line pattern would leave the
# reader unable to see which of the two was neutralized.
run_guard "a floor of zero trims nothing" leader_epoch_cache.go \
  '	if offset <= 0 {
		return nil
	}
	if l.earliestOffset() >= offset {' \
  '	if offset <= 0 && false {
		return nil
	}
	if l.earliestOffset() >= offset {' \
  '^TestAnEpochOpenedOnAnEmptyLogSurvivesACleanThatTrimsNothing$'

# A clean raises the epoch cache's floor, and that is the whole of what it does
# to it. Note which test this is registered against: removing the call leaves
# the cache untouched, which still KEEPS every epoch, so the tests named for the
# epochs surviving a clean cannot see it go. What only this call does is
# re-anchor an entry that now sits below the surviving floor.
run_guard "clean raises the epoch floor" clean.go   '	err := l.leaderEpochCache.ClearEarliest(l.segments[0].BaseOffset)'   '	var err error'   '^TestCleanerKeepsLeaderEpochOffsetsThroughCompaction$'

# A boundary segment trimmed at a new base offset must point readers at the trim.
# Without the link a reader already resolved into it reads a segment that is gone
# with no replacement -- the retention case -- and skips to the NEXT segment, past
# the very records the trim preserved.
#
# Named for a deterministic test, not for the chaos test that first caught this.
# Truncation now publishes the new segment list BEFORE it unlinks, so a reader
# that re-resolves finds the trim already published and never reaches the
# boundary; only a snapshot older than the publish does, and chaos cannot
# manufacture one on demand. The hazard is unchanged, the window is narrower.
run_guard "trimmed boundary redirects" commitlog.go   '			boundary.SupersededBy(trimmed)'   '			_ = trimmed'   '^TestAStaleSegmentSnapshotFollowsATrimmedBoundary$'

# Two segments describing the same records is the state a crash inside
# TruncateBefore leaves -- the trim renamed into place, the source it was
# rewritten from not yet deleted. Without this, open() takes both and a read
# serves those offsets TWICE, in order, with no error anywhere.
run_guard "reopen resolves segment overlaps" commitlog.go   '	if err := l.resolveSegmentOverlaps(); err != nil {'   '	if err := error(nil); err != nil {'   '^TestAnInterruptedTrimDoesNotServeRecordsTwice$'

# TruncateBefore unlinks with l.mu released, and the unlinks are the bulk of a
# retention pass. Taking the lock for them is the regression this catches -- note
# that it does NOT restore the old behaviour wholesale (the rewrite still runs
# unlocked), which is the point: what is caught is partial starvation, not only
# total starvation.
#
# Putting the lock back at the TOP of the call, which is what the original bug
# literally was, cannot be expressed here: the publish step takes l.mu itself, so
# the neutralised build would deadlock rather than fail, and guardcheck would
# report a timeout instead of a red test. The unlinks run after that publish,
# which is why holding the lock to the end of the call is expressible.
#
# The test asks the unlink itself whether the lock is free, from inside the
# store's Delete. It used to assert a read RATE against a baseline, which made
# coverage depend on how loaded the machine was -- see the header comment in
# truncate_lock_determinism_test.go.
run_guard "TruncateBefore unlinks outside the lock" commitlog.go   '	for i := 0; i < boundaryIdx; i++ {
		if err := l.deleteSegment(oldSegments[i]); err != nil {'   '	l.mu.Lock()
	defer l.mu.Unlock()
	for i := 0; i < boundaryIdx; i++ {
		if err := l.deleteSegment(oldSegments[i]); err != nil {'   '^TestATruncateBeforeUnlinksWithTheSegmentLockAvailable$'

# An append can roll while the truncation has the lock down, and the surviving
# list it publishes has to carry what split() appended. Losing it drops records
# that were acknowledged, silently. The test enters that window from INSIDE the
# boundary rewrite rather than racing for it.
run_guard "TruncateBefore carries segments rolled under it" commitlog.go   '	if len(newSegments) > len(oldSegments) {'   '	if false {'   '^TestATruncateBeforeCarriesASegmentRolledDuringItsRewrite$'

# Truncate unlinks with l.mu released, and on a follower reconciling after an
# unclean election the unlinks are most of the call. The neutralization takes the
# lock around just the delete loop and gives it back -- a MATCHED pair rather
# than a defer, because Truncate publishes under l.mu further down and a deferred
# unlock would deadlock there. Same limitation as the TruncateBefore guard above:
# what this catches is the unlinks moving back under the lock, not the whole call
# doing so. Observed the same way -- the unlink asks whether the lock is free.
run_guard "truncate unlinks outside the lock" commitlog.go   '	deleted := 0
	for i := idx + 1; i < len(snapshot); i++ {
		if err := l.deleteSegment(snapshot[i]); err != nil {
			return err
		}
		deleted++
	}'   '	deleted := 0
	l.mu.Lock()
	for i := idx + 1; i < len(snapshot); i++ {
		if err := l.deleteSegment(snapshot[i]); err != nil {
			l.mu.Unlock()
			return err
		}
		deleted++
	}
	l.mu.Unlock()'   '^TestATruncateUnlinksWithTheSegmentLockAvailable$'

# A reader that consumed a segment must advance PAST it, by asking for the
# segment holding its next OFFSET. The neutralization restores the old query --
# the next BASE offset above its own -- which walks straight into the trim that
# replaced the segment it just read, because a trim has a higher base and covers
# a suffix of the same range. That served a record twice, downstream, inside one
# read batch.
#
# Written out rather than calling the helper it used to call: that helper was
# DELETED, precisely so nobody reaches for it again, so the neutralization has to
# carry the wrong query itself. Note what it omits as much as what it does --
# no current() resolution, which is the other half of what findSegment gives.
run_guard "reader advances past its segment" util.go   '	next, _ := findSegment(segments, seg.NextOffset())'   '	nextIdx := sort.Search(len(segments), func(i int) bool { return segments[i].BaseOffset >= seg.BaseOffset+1 })
	var next *segment
	if nextIdx < len(segments) {
		next = segments[nextIdx]
	}'   '^TestASegmentAdvanceSkipsTheTrimOfTheSegmentJustRead$'

# An empty cache has no previous epoch to be monotonic against, so any epoch may
# open the history — including 0, which is what ordinary Append stamps.
# Neutralized by the gate as it stood, where latestEpoch()'s empty-cache answer
# of 0 made `0 > 0` refuse the first assignment on every log, permanently and
# without logging anything.
run_guard "an empty epoch cache accepts any epoch" leader_epoch_cache.go   '	if len(l.epochOffsets) == 0 || (epoch > latestEpoch && offset >= latestOffset) {' '	if epoch > latestEpoch && offset >= latestOffset {'   '^TestLeaderEpochZeroIsRecorded$'

# EVERY refused epoch assignment logs. Neutralized by removing the arm no
# condition anticipated, which is where an assignment of the already-latest
# epoch used to land: warn's two cases are strict comparisons, so it wrote no
# entry, logged nothing and returned nil — indistinguishable from success, both
# at the call and afterwards. Requested by durable_streams after that silence
# cost them an investigation into epoch history their side never held.
run_guard "every refused epoch assignment logs" leader_epoch_cache.go   '	default:
		slog.Warn("Refused a log leader epoch assignment that would reassign an epoch "+' '	case false:
		slog.Warn("Refused a log leader epoch assignment that would reassign an epoch "+'   '^TestLeaderEpochZeroIsRecorded$'

# An IDENTICAL repeated assignment is reported as one, not as a dropped one.
# Neutralizing the arm sends a byte-identical repeat to the default, which says
# "this assignment was dropped" -- false, since the cache already holds exactly
# what the call asked for. A cluster soak logged 21 of these across three nodes in
# one run and a peer had to ask what the line meant before ruling it out.
#
# Kept SEPARATE from "every refused epoch assignment logs" above, which pins that
# the arm exists at all. This one pins what it SAYS, and the two fail for
# different reasons: delete the default and refusals go silent, merge this into
# the default and they lie instead.
run_guard "a repeated assignment is not called a dropped one" leader_epoch_cache.go \
  '	case epoch == latestEpoch && offset == latestOffset:' \
  '	case false:' \
  '^TestARepeatedEpochAssignmentIsNotReportedAsADroppedOne$'

# A leader epoch arriving from the checkpoint file must be parsed as UNSIGNED.
# The neutralization restores the old parse-then-convert, which is the whole bug:
# "-1" is a valid int64, becomes 2^64-1 as a uint64, and that is a well-formed
# epoch higher than any a leader will ever assign -- so a corrupt file opens
# cleanly and pins latestEpoch() at the ceiling for good. Written as two lines so
# the package still COMPILES without the guard; a build failure would be reported
# as a harness error, not as coverage.
run_guard "leader epoch parsed unsigned" leader_epoch_cache.go   '		leaderEpoch, err := strconv.ParseUint(scanner.Text(), 10, 64)'   '		signedEpoch, err := strconv.ParseInt(scanner.Text(), 10, 64)
		leaderEpoch := uint64(signedEpoch)'   '^TestALeaderEpochCheckpointWithANegativeEpochIsRefused$'

# The checkpoint's VERSION gate is exact equality, and the neutralization is the
# form it used to have. `> leaderEpochFileV0` reads as "reject anything newer",
# but Atoi is signed and v0 is the FIRST version, so the other half of that
# comparison is not the empty set: every negative version passed and the file was
# then read as v0. Same laundering as the guard above, one field over, and it
# matters for the same reason -- this file carries no checksum, so the parse is
# the only integrity check it gets.
run_guard "checkpoint version is exact" leader_epoch_cache.go   '	if version != leaderEpochFileV0 {'   '	if version > leaderEpochFileV0 {'   '^TestALeaderEpochCheckpointWithANegativeVersionIsRefused$'

# A probe that names no leader epoch has no safe answer, because the caller
# truncates to whatever it is told. The refusal is the whole reason the argument
# is a type and not a uint64: without it the log falls back to answering for
# epoch 0, which is a real epoch, and on a log whose first recorded epoch is 1
# that answer is offset 0 -- an instruction to delete everything. durable_streams
# lost a node and 450 committed records to exactly that.
#
# `&& false` rather than `if false`, because the neutralized branch still has to
# COMPILE: dropping the read of `known` leaves it declared and unused, which is
# a build failure and reads as a harness error rather than as a missing guard.
run_guard "an unknown epoch probe is refused" commitlog.go   '	if !known {'   '	if !known && false {'   '^TestAnUnknownLeaderEpochProbeIsRefused$'

# A store key names an object INSIDE the store. The manifest is the one place
# keys arrive from outside, and they become an action rather than a description:
# s.storeKey is handed to store.Delete. Neutralizing the boundary check lets a
# manifest name "../../x", which for FileSegmentStore is an os.Remove of a file
# the store never held -- filepath.Join CLEANS the traversal rather than refusing
# it, which is what made the escape silent.
run_guard "manifest refuses a foreign key" manifest.go   '		if err := validStoreKey(o.LogKey); err != nil {'   '		if err := error(nil); err != nil {'   '^TestATierManifestNamingAKeyOutsideTheStoreIsRefused$'

# The same rule one layer down, where the key becomes a path. This is the guard
# that makes the consequence concrete rather than the policy. It now lives in
# util.go: a log sidecar name needs the identical check on a different route, and
# one rule with two callers beats two rules that have to agree.
run_guard "a bare name stays inside its directory" util.go   '	if strings.ContainsAny(name, `/\`) {'   '	if false {'   '^TestAFileSegmentStoreKeyCannotReachOutsideItsDirectory$'

# ...which is the other caller. Same removal, different test: the store's keys
# arrive in a manifest, the log's sidecar names arrive from the log's CLIENT, and
# neither test would notice the check going missing for the other one.
run_guard "a sidecar name stays inside the log" util.go   '	if strings.ContainsAny(name, `/\`) {'   '	if false {'   '^TestASidecarNameCannotReachOutsideTheLog$'

# The plain-name rule is only half of it. A sidecar can be a perfectly ordinary
# file name and still be one the LOG owns -- "00000000000000000000.index" names a
# live index and RemoveSidecar deletes it, "replication-offset-checkpoint"
# overwrites the high watermark, "notes.log" makes the log refuse to open at all
# because openLog scans by suffix and fails on a stem that is not an integer.
# This contract existed for as long as the API did, as a sentence on the
# interface telling the caller not to do it.
run_guard "a sidecar must carry the reserved prefix" sidecar.go   '	if !isClientSidecar(name) || name == ClientSidecarPrefix {'   '	if false {'   '^TestASidecarCannotNameOneOfTheLogsOwnFiles$'

# Same removal against the test that derives its names from a real log directory
# instead of from a list. Registered separately because that test does not read
# the rule, it reads the DIRECTORY -- and a test which could not notice the rule
# being dropped would have been proving nothing about it.
run_guard "the derived sidecar name check is not vacuous" sidecar.go   '	if !isClientSidecar(name) || name == ClientSidecarPrefix {'   '	if false {'   '^TestEveryFileTheLogWritesIsRefusedAsASidecarName$'

# The other half, and the half a refusal cannot deliver: the log's own directory
# scans must SKIP the client's files. Both scans dispatch on suffix, so without
# these a sidecar named "client-notes.log" fails the open on its non-integer stem
# and "client-notes.index" is deleted as an orphaned index -- neither reachable
# through checkSidecarName, because by then the file is already on disk.
run_guard "openLog skips the client's sidecars" commitlog.go   '		if !isClientSidecar(file.Name()) {'   '		if true {'   '^TestAClientSidecarSurvivesAnOpenWhateverItIsCalled$'

# logIsNew scans for the same suffix and decides whether the descriptor RECORDS
# the caller's options or is checked against them. A client that writes its
# config sidecar before the first append is the natural order, and it would make
# a brand-new log believe it already existed.
run_guard "logIsNew skips the client's sidecars" descriptor.go   '		if isClientSidecar(name) {'   '		if false {'   '^TestASidecarWrittenBeforeTheFirstAppendLeavesTheLogNew$'

# Nothing REFERENCES the descriptor -- it is what the store says about itself,
# not part of what it holds -- so the reference-based garbage rule collects it
# unless told otherwise, and the log then refuses its own next open.
run_guard "the descriptor is never garbage" tier_state.go   '	referenced[descriptorKey] = true'   '	_ = descriptorKey'   '^TestTheDescriptorIsNeverGarbage$'

# A store-backed log's existence is a question for the store, not for whatever
# directory this process happens to be using. Neutralizing this falls back to the
# directory scan -- which is what shipped, and which calls a node adopting a tier
# a NEW log, so the one moment a process picks up someone else's log is the one
# moment its retention settings are never compared.
run_guard "newness comes from the store" descriptor.go   '	if len(opts.Tiers) > 0 {
		// Asked of every tier'   '	if false {
		// Asked of every tier'   '^TestAdoptingATierIsCheckedAgainstTheLogsOwnSettings$'

# Absence is an ANSWER here, so only the store may give it. Neutralizing this
# restores the inference that shipped -- any Size failure means "no descriptor"
# -- and a log with no descriptor is a NEW log, which records the settings it
# was handed without comparing them to anything. Same ending as the guard above,
# reached from a bad minute for the store rather than an empty directory.
run_guard "descriptor absence must be asserted" descriptor.go   '	if errors.Is(err, ErrObjectNotFound) {
		return descriptor{}, os.ErrNotExist
	}'   '	if err != nil {
		return descriptor{}, os.ErrNotExist
	}'   '^TestAStoreThatCannotAnswerIsNotANewLog$'

# The same inference in the manifest reader, with a worse ending. "No manifest"
# means an empty tier, an empty tier means this log holds nothing offloaded, and
# the next publish rebuilds the manifest without those entries -- after which
# every object they named is unreferenced, and the collect-then-delete cycle the
# API documents removes live data.
run_guard "tier absence must be asserted" manifest.go   '	if errors.Is(err, ErrObjectNotFound) {'   '	if err != nil {'   '^TestAStoreThatCannotAnswerIsNotAnEmptyTier$'

# The version field is the manifest's whole integrity check, and `>` let version
# 0 -- what an absent field decodes to -- through. Restoring `>` is restoring
# "any JSON object is a manifest".
run_guard "a manifest must be this version" manifest.go   '	if m.Version != manifestVersion {'   '	if m.Version > manifestVersion {'   '^TestAManifestThatIsNotThisVersionIsRefused$'

# Codec.Compress has no error to return, so its default arm stores the batch raw
# under whatever byte it was given -- and parseBlockHeader, the only other place
# Valid() is called, refuses that byte on the way back. Neutralizing this restores
# a write path that accepts exactly what the read path rejects: appends are taken,
# the descriptor records a codec name nothing can parse, and the log never opens
# again.
run_guard "an unknown codec is refused where it arrives" commitlog.go   '	if !opts.Compression.Valid() {'   '	if false {'   '^TestAnUnknownCompressionCodecIsRefusedAtOpen$'

# One line is the whole of Options.MaxLogAge's wiring, and until this guard it
# had no test: every age-retention test assigns deleteCleanerOptions.Retention.Age
# by hand. Neutralized to zero, noRetentionLimits still reports that retention is
# configured while the age gate never fires -- a log that grows forever with a
# limit set and no error anywhere.
run_guard "MaxLogAge reaches the cleaner" commitlog.go   '	cleanerOpts.Retention.Age = opts.MaxLogAge'   '	cleanerOpts.Retention.Age = 0'   '^TestOptionsMaxLogAgeReachesTheCleaner$'

# The None codec used to return src itself, so the "decompressed" bytes were the
# caller's compressed-payload buffer -- which in the block path is a recycled read
# buffer that the next block refills. decodeBlock carried a pointer-identity check
# against exactly that. Neutralizing the copy restores the alias, and with it a
# result that is correct when returned and wrong a block later.
run_guard "decompressing into dst does not alias src" compress/codec.go   '		return append(dst[:0], src...), nil'   '		return src, nil'   '^TestDecompressIntoNeverAliasesItsInput$'

# The codec set is written out five times in codec.go, and the older tests
# enumerate it from literals -- so a fifth codec is covered by none of them. The
# two guards below are the two halves of "added to some switches and not
# others", which the derived test reaches by taking its cases from Valid().
#
# Dropping the Zstd arm of Compress is the dangerous one: the default arm stores
# the block RAW while the header still records zstd, so the read decompresses
# raw bytes as compressed ones. Silent corruption of data the write path took.
run_guard "a valid codec actually compresses" compress/codec.go   '		return zstdEnc.EncodeAll(src, nil)'   '		return src'   '^TestEveryValidCodecRoundTripsItsDataAndItsName$'

# And the naming half: a codec whose String does not round-trip through Parse
# renders a descriptor the next open cannot read, so the log stops opening.
run_guard "a valid codec's name round-trips" compress/codec.go   '		return "zstd"'   '		return "zstd-unparseable"'   '^TestEveryValidCodecRoundTripsItsDataAndItsName$'

# The manifest is the commit point, so a COPY of a tier has to write it last for
# the same reason an offload does: until it lands, nothing in the destination is
# claimed by anything, and a copy that dies partway leaves collectable orphans
# rather than a tier claiming records whose bytes are not there. Reordering the
# three steps is exactly the hand-rolled copy that only worked because one store's
# List() happened to sort "manifest" after the segment keys.
run_guard "a copied manifest is published last" copy_tier.go   '	if err := copyTierObjects(src, dst, objs); err != nil {
		return err
	}
	if err := writeStoreDescriptor(dst, desc); err != nil {
		return err
	}
	return publishCopiedManifest(dst, objs)'   '	if err := publishCopiedManifest(dst, objs); err != nil {
		return err
	}
	if err := writeStoreDescriptor(dst, desc); err != nil {
		return err
	}
	return copyTierObjects(src, dst, objs)'   '^TestACopiedManifestIsWrittenLast$'

# A missing file must come back immediately, not be waited out. Neutralizing the
# fast path makes every legitimate absence -- a log with no checkpoint, an
# unwritten sidecar, a first open -- pay the full retry bound before reporting
# what it could have reported at once.
#
# This guards the ABSENT half. The half that waits is guarded separately, by
# "the read retry spends its whole budget" below -- a deny-all handle is Windows
# only and this check runs on Linux, so that guard uses a directory instead,
# which is unreadable everywhere.
#
# Anchored in retryWhileHeld, which is now the only place the rule is written.
# It used to be inside ReadFileWithRetry, one of three functions carrying a
# verbatim copy of the loop -- so this guard covered a third of the rule and
# read as covering all of it, and the two ends of a single Windows window (a
# reader's open and a publisher's rename) were among the copies it did not
# reach.
run_guard "a missing file is not retried" util.go   $'		v, err := op()
		if err == nil || os.IsNotExist(err) || time.Now().After(deadline) {'   $'		v, err := op()
		if err == nil || time.Now().After(deadline) {'   '^TestAReadOfAMissingFileDoesNotWaitOutTheRetryBound$'

# The three timestamp-lookup guards below all need a clock COARSER than the
# append rate, so that a run of records shares one instant. Every test that
# predates them gave each record a timestamp of its own, which is the state in
# which none of these three can be observed at all.

# The segment search is by BASE timestamp and strictly greater, so a roll landing
# inside a run of records sharing an instant puts that instant on the new
# segment's base -- and the answer becomes the later segment's first record, with
# every record of the same instant below it skipped. A resume point goes straight
# to a reader, so what that costs is those records, silently.
run_guard "resume walks back over a tie" commitlog.go   '	for at > 0 && l.segments[at-1].LastWriteTime() >= timestamp {'   '	for false && l.segments[at-1].LastWriteTime() >= timestamp {'   '^TestEarliestOffsetAfterTimestampWhenAnInstantSpansSegments$'

# The forward scan for "nothing in the chosen segment is at or after the target"
# has to be able to reach the LAST segment. Bounded at len-1 it cannot, and a
# target in the gap before it -- a roll coinciding with a pause -- answers with
# the next assignable offset, telling a consumer the whole final segment is in
# its past.
run_guard "the last segment is reachable" commitlog.go   '	for i := at; i < len(l.segments); i++ {'   '	for i := at; i < len(l.segments)-1; i++ {'   '^TestEarliestOffsetAfterTimestampInTheGapBeforeTheLastSegment$'

# LatestOffsetBeforeTimestamp is "one below the earliest record STRICTLY after
# T". Drop the +1 and "after" stops being strict: the run carrying T is excluded
# along with T, and the answer walks back to the record before the run instead of
# to its last member.
run_guard "as-of asks for strictly after" commitlog.go   '	after, err := l.earliestOffsetAfterTimestampLocked(timestamp + 1)'   '	after, err := l.earliestOffsetAfterTimestampLocked(timestamp)'   '^TestLatestOffsetBeforeTimestampLandsOnTheLastRecordOfATie$'

# Offsets are handed out under appendMu, so the clock read that stamps them has
# to happen under appendMu too, or a later offset can carry an earlier timestamp.
# The neutralization gives the lock back for exactly the clock read, which is
# what the code literally did -- and which the deferred Unlock still balances, so
# it compiles and runs rather than deadlocking.
run_guard "append stamps under the append lock" commitlog.go   '	now := timestamp()'   '	l.appendMu.Unlock()
	now := timestamp()
	l.appendMu.Lock()'   '^TestAnAppendStampsItsTimeUnderTheAppendLock$'

# The stamp is written back onto the CALLER'S Message, which is the surprising
# direction and the one nothing asserted until v0.70.0. The neutralization stamps
# a COPY instead: every on-disk assertion stays green -- the frames still carry
# the append clock -- and only the write-back goes. That is the point of doing it
# this way rather than deleting the stamp outright, which would take the disk
# tests down with it and prove nothing about who owns the struct.
run_guard "an append stamps the caller's message" commitlog.go   '	for _, m := range msgs {
		if m.Timestamp == 0 {
			m.Timestamp = now
		}
	}'   '	for i, m := range msgs {
		if m.Timestamp == 0 {
			stamped := *m
			stamped.Timestamp = now
			msgs[i] = &stamped
		}
	}'   '^TestAppendStampsTheCallersMessage$'

# Zero is a real ceiling -- "compact nothing" -- and the caller that passes it is
# a transactional one whose oldest open transaction begins at offset 0. The
# neutralization is the sentinel this field used to be, reintroduced inside
# Bound.Or itself: treat 0 as unset, and the narrowest bound a caller can ask for
# arrives as the widest one there is.
run_guard "a ceiling of zero is not unset" clean.go   '	if !b.set {
		return fallback
	}'   '	if !b.set || b.off == 0 {
		return fallback
	}'   '^TestACeilingOfZeroCompactsNothing$'

# The read retry waits out an amount of TIME, because what it waits for -- Windows
# reclaiming a dead process's handles -- takes time that depends on the machine,
# not on how many times it is asked. The neutralization shortens the budget
# without changing its shape, which is the bug it had: a 500ms ceiling nothing
# named, that lost 2 of 86 daemon restarts on a loaded box.
#
# Anchored on the budget the CALLER-waited entry point passes, not on the loop:
# the loop takes whichever budget it is handed, and the guarded claim is that
# this entry point hands it the generous one.
run_guard "the read retry spends its whole budget" util.go   $'func retryWhileHeld[T any](op func() (T, error)) (T, error) {
	return retryWhileHeldWithin(op, waitedOnRetryBudget)'   $'func retryWhileHeld[T any](op func() (T, error)) (T, error) {
	return retryWhileHeldWithin(op, waitedOnRetryBudget / 10)'   '^TestTheReadRetryBoundIsATimeBudgetNotAnAttemptCount$'

# The digest publish is the third end of the same Windows window: a handle on
# the DESTINATION fails the rename, and this one is the only publish on that
# path with a budget of its own, because a lost digest is rebuilt from the
# segment for free. Neutralized back to the bare rename it had, which is what
# made a scanner's handle cost the pass the walk it had just paid for.
run_guard_windows "the digest publish retries a held destination" keydigest.go   '	if err := renameWithin(tmp, path, tickWriteRetryBudget); err != nil {' '	if err := os.Rename(tmp, path); err != nil {'   '^TestPublishingADigestRidesOutAHeldDestination$'

# Delete takes the descriptor LAST. Neutralized back to the plain RemoveAll,
# which records one error and carries on -- so one held file never stopped it
# removing the descriptor, and a directory of segments with no descriptor is a
# state readDescriptor refuses forever. sqlcdc lost a view's name to it.
run_guard_windows "a failed delete keeps the descriptor" commitlog.go   '	return removeLogDir(l.Path)' '	return removeAllWithRetry(l.Path)'   '^TestAFailedDeleteLeavesALogThatStillOpens$'

# The two halves that make NotifyLEO's read-then-act safe. It parks a waiter on
# one load of vActiveSegment while deciding whether to park from another, so a
# roll in between parks it on a segment nothing will append to again. seal() is
# what rescues that, and it takes BOTH of these: waking whoever already
# registered, and telling whoever arrives afterwards not to bother. Each is
# neutralized on its own, because either one alone parks a waiter forever.
run_guard "sealing wakes the waiters already parked" segment.go   '	s.sealed = true
	// Notify any readers waiting for data.
	s.notifyWaiters()' '	s.sealed = true
	// Notify any readers waiting for data.'   '^TestANotifyLEOWaiterWakesOnTheRollThatSealsItsSegment$'

run_guard "a sealed segment parks nobody new" segment.go   '	if s.sealed || s.position > pos || s.position >= s.maxBytes {' '	if s.position > pos || s.position >= s.maxBytes {'   '^TestANotifyLEOWaiterWakesOnTheRollThatSealsItsSegment$'

# Close walks the WHOLE segment set even when one segment refuses. Neutralized
# by returning at the first error, which is the version that left every later
# segment holding its handle and its index mmap for the life of the process --
# and on Windows a mapped index cannot be unlinked, so the directory could not
# be removed either.
run_guard "a refusing segment does not close the rest" commitlog.go   '		if err := segment.Close(); err != nil {
			errs = append(errs, err)
		}' '		if err := segment.Close(); err != nil {
			return err
		}'   '^TestCloseWalksEverySegmentEvenWhenOneRefuses$'

# A durability BARRIER waits longer than a tick. Same checkpoint write, two
# callers with opposite failure economics: the tick has the next tick behind it,
# SyncAll has a caller waiting and nothing. The neutralization hands SyncAll the
# tick's budget, which is the single-budget version that failed a stream
# creation in durable_streams on a handle that cleared moments later.
run_guard_windows "a barrier waits longer than a tick" commitlog.go   '	return l.checkpointHW(waitedOnRetryBudget)' '	return l.checkpointHW(tickWriteRetryBudget)'   '^TestSyncAllRidesOutAHandleTheTickWouldGiveUpOn$'

# Opening an offloaded tier reads NOTHING the manifest names -- not the log
# objects, not the block tables. The manifest entry carries blockMode, position
# and physPosition; the block table is its own object, fetched by the segments
# somebody actually reads. The neutralization fetches every one of them on open,
# which is the shape initPositions had -- 22MB downloaded for a 22-segment tier
# before serving a single read.
run_guard "opening an offloaded segment builds no block table" segment.go   '	s.blocksPending = meta.BlockMode
' '	s.blocksPending = meta.BlockMode
	if err := s.ensureBlocksLoaded(); err != nil {
		return nil, errors.Wrap(err, "eager block table")
	}
'   '^TestOpeningAnOffloadedTierReadsNoLogObjects$'

# ensureBlocksLoaded runs BEFORE the read lock, at every entry that maps a logical
# offset onto the file -- and findEntry is one of them, because it reaches
# readAtLocked through scanForward under a lock it already holds and so never
# passes ReadAt. Missing this call was a real bug while the lazy table was
# written, and it surfaced as "entry not found", saying nothing about blocks.
run_guard "findEntry builds the block table it is about to scan" segment.go   '	// Before the read lock: a block-mode search runs scanForward, which reads
	// through readAtLocked and so cannot build the table itself.
	if err := s.ensureBlocksLoaded(); err != nil {
		return nil, err
	}
	s.RLock()'   '	s.RLock()'   '^TestOpeningAnOffloadedTierReadsNoLogObjects$'

# A walk at open keeps what it built. seal() covers the log that closed cleanly --
# closeSegment ends in seal(), so even the active segment gets a sidecar -- but the
# open AFTER a crash has no close behind it, and without this write the next open
# walks the same chain, and the one after that. The neutralization makes the write
# unreachable while still compiling, which is the state every open was in before.
run_guard "a walk at open keeps the table it built" segment.go   '	if s.blocksWalked > 0 {' '	if s.blocksWalked < 0 {'   '^TestAWalkAtOpenPersistsTheTableItBuilt$'

# dirtyIndex means "these bytes are on stable storage", and seal must only say so
# when the flush it just attempted RETURNED NIL -- the error is discarded by
# design, so an unconditional clear asserts a durability that did not happen. It
# was harmless only while closeSegment fsynced every index again on the way out;
# now that close honours the mark, a failed seal would skip the last chance to
# get those bytes down -- and while open() does now reconcile a short index on a
# sealed segment, paying that walk on every restart is not the plan.
# The neutralization is the exact line that shipped before the fix.
run_guard "seal keeps the dirty mark when the flush fails" segment.go   '	if s.Index.Sync() == nil {' '	if s.Index.Sync() != nil || true {'   '^TestSealKeepsTheDirtyMarkWhenTheFlushFails$'

# The other half: close must actually consult the mark, or the fsync it exists to
# skip is paid on every segment forever. Neutralizing to the unconditional Close
# is what the code did before, so the test that asserts a clean segment is closed
# WITHOUT a flush has to go red.
run_guard "close honours the index dirty mark" segment.go   '		case s.dirtyIndex:' '		case s.dirtyIndex || true:'   '^TestACleanIndexIsClosedWithoutAFlush$'

# Every SEALED segment's index tail is reconciled at open, not just the active
# one. setupIndex takes lastOffset straight from the index's last entry, so a
# segment whose index stopped short answers as if the records past it are not
# there -- and the only repair ran on the active segment. The neutralization
# restores that: the loop breaks before it reaches any segment.
run_guard "a sealed segment's index tail is reconciled" commitlog.go   '		if i == len(l.segments)-1 {' '		if i >= 0 {'   '^TestAShortIndexOnASealedSegmentHidesRecords$'

# And a reconcile that found nothing to do is what clears dirtyIndex, which is
# the whole reason a reopened log stops fsyncing indexes it never wrote. Inverted,
# the mark survives on every segment and the restart pays one device-cache flush
# per segment again -- the state before the fix, and invisible from file contents,
# which is what the flushes counter exists for.
run_guard "a clean reconcile clears the dirty mark" segment.go   '	if s.Index.numEntries() == before {' '	if s.Index.numEntries() != before {'   '^TestAReopenedLogFlushesNoIndexAtClose$'

# A block table is refused when damaged, never approximated and never rebuilt by
# walking the object -- that walk is the cost the table exists to remove, so a
# fallback would turn damage into a slow success. The neutralization drops the
# checksum, which is the check that catches a flipped byte the length fields
# still agree with.
run_guard "a damaged block table is refused" block_table.go   '	if got, exp := crc32.ChecksumIEEE(body), encoding.Uint32(buf[want-4:]); got != exp {' '	if got, exp := crc32.ChecksumIEEE(body), crc32.ChecksumIEEE(body); got != exp {'   '^TestADamagedBlockTableIsRefused$'

# BlockMode and BlocksKey are one fact stored twice, and past readTierManifest
# they are read by different code at different times -- so the pair is checked
# where it ARRIVES, like the unknown codec. A block-compressed entry naming no
# table is a segment nothing can read without rebuilding its table.
run_guard "a block entry names its block table" manifest.go   '		if o.BlockMode != (o.BlocksKey != "") {' '		if false {'   '^TestAManifestEntryPairsBlockModeWithABlockTable$'

# A cleaner tick cleans whether or not it rolled a segment. It used to return
# early on a roll, on the premise that the cleaner "already ran" -- it does not,
# and Clean has exactly one caller. The neutralization is that premise put back:
# a log with MaxSegmentAge at or below CleanerInterval then has a roll pending at
# every tick and never compacts at all, which is a 4.5GB log and 66 empty ticks.
run_guard "a rolling tick still cleans" clean.go   '	if _, err := l.checkAndPerformSplitLocked(); err != nil {' '	split, err := l.checkAndPerformSplitLocked()
	if split {
		return
	}
	if err != nil {'   '^TestATickThatRollsASegmentStillCleans$'

# A failed shrink leaves the index READABLE. shrink must unmap before it can
# truncate on Windows, so the truncate fails inside a window where the mapping is
# already gone; returning straight out left no mapping behind a non-zero
# position. Nothing re-opens a segment's index, so that is permanent -- every
# read of the segment answers "corrupt index file" for the life of the process,
# and seal discards this error by design. The neutralization is that early
# return put back.
run_guard_windows "a failed shrink leaves the index readable" index_mmap_windows.go   '		return errors.Wrap(stderrors.Join(err, idx.restoreMapping(remap)),
			"truncate failed during shrink")' '		return errors.Wrap(err, "truncate failed during shrink")'   '^TestAFailedShrinkLeavesTheIndexReadable$'

# The section handle is CLOSED as soon as the view exists. A view keeps its own
# reference to the section, so the mapping stays valid without it -- which is
# exactly why dropping the close is dangerous: everything works and the process
# gains one kernel handle per index mapping, for as long as it runs. It is
# caught loudly (an open section blocks SetEndOfFile, so every shrink fails),
# but only ever reported from inside a truncate as "a file with a user-mapped
# section open", which names the symptom. The named test holds no index and
# truncates nothing, so it reports the cause: with the neutralization it counts
# exactly one leaked handle per map/unmap cycle.
run_guard_windows "the section handle is released at map time" index_mmap_windows.go   '	closeErr := syscall.CloseHandle(h)' '	var closeErr error'   '^TestIndexMappingReleasesTheSectionHandle$'

# An expansion asks the MAPPING whether there is room, not the recorded size.
# The two agree only while every expansion completes -- the file grows, then the
# mapping is torn down and rebuilt, and both of those can fail. The
# neutralization is the old test put back: after a refused remap, size still
# claims the room, the next write skips the expansion it needs, and slicing the
# mapping panics inside a library, in the caller's goroutine.
run_guard "index expansion asks the mapping" index.go   '	if pSize := int64(len(p)); offset+pSize >= idx.size || offset+pSize > int64(len(idx.mmap)) {' '	if pSize := int64(len(p)); offset+pSize >= idx.size {'   '^TestAFailedRemapLeavesTheIndexCoherent$'

# Close reports a failure only AFTER releasing the mapping and the handle -- a
# mapped or open index file cannot be unlinked on Windows, so an early return
# makes the segment permanently undeletable. The rule is in closeIndex's own
# comment; it was applied to the flush and not to the shrink after it. The
# neutralization is that early return put back.
run_guard_windows "a failed close still frees the handle" index.go   '	if trim && idx.position < idx.size && stderrors.Join(errs...) == nil {
		errs = append(errs, idx.shrink())
	}' '	if trim && idx.position < idx.size && stderrors.Join(errs...) == nil {
		if err := idx.shrink(); err != nil {
			return err
		}
	}'   '^TestAFailedShrinkOnCloseStillReleasesTheHandle$'

# A failed Replace puts back what it tore down. The pass that calls it publishes
# nothing on the way out, so a segment left closed stays in the LIVE list, and
# current() hands it to readers as usable because the link that would redirect
# them is written only on success. The neutralization is the bare early return:
# the source segment then answers ErrSegmentClosed for the life of the process.
run_guard_windows "a failed replace reopens the source" segment.go   '	if err := renameWithRetry(s.logPath(), old.logPath()); err != nil {
		return stderrors.Join(err, old.reopenLocked())
	}' '	if err := renameWithRetry(s.logPath(), old.logPath()); err != nil {
		return err
	}'   '^TestAFailedReplaceLeavesTheSourceReadable$'

# Replace's two renames wait out a handle held on their destination. A scanner
# or any other process holding a segment file for a moment otherwise fails the
# compaction commit after the rewrite has been paid for.
run_guard_windows "replace waits out a held log" segment.go   '	if err := renameWithRetry(s.logPath(), old.logPath()); err != nil {' '	if err := os.Rename(s.logPath(), old.logPath()); err != nil {'   '^TestAReplaceWaitsOutAHandleThatIsReleased$'
run_guard_windows "replace waits out a held index" segment.go   '	if err := renameWithRetry(s.indexPath(), old.indexPath()); err != nil {' '	if err := os.Rename(s.indexPath(), old.indexPath()); err != nil {'   '^TestAReplaceWaitsOutAHandleThatIsReleased$'

# The offload attach swaps in the store backing whatever the local cleanup
# reports. The commit already happened IN THE STORE -- the caller published the
# manifest naming these objects before calling -- so nothing below can make
# staying local correct. The neutralization is an early return on the removal:
# the segment then holds a closed local backing and no store, against a manifest
# entry that already says its bytes are in the tier, and every read of it fails
# until the process restarts.
run_guard_windows "a failed local cleanup still offloads" segment.go   '		errs = append(errs, errors.Wrap(err, "remove local log"))' '		return errors.Wrap(err, "remove local log")'   '^TestAFailedLocalCleanupStillLeavesTheSegmentOffloaded$'

# A persisted block table is believed only if it accounts for exactly the bytes
# in the file beside it. That check is the WHOLE staleness story -- the sidecar
# carries no generation of its own -- and it is the kind whose absence is silent:
# a table describing different bytes still decodes, still passes its CRC, and
# maps logical offsets onto the wrong records, so the segment answers reads with
# plausible garbage rather than an error. The neutralization keeps the decode and
# drops the extent comparison.
run_guard "a block table must fit its file" block_table_local.go   '	logical, phys := blockTableExtent(blocks)
	if phys != physSize {
		return nil, 0, false
	}
	return blocks, logical, true' '	logical, _ = blockTableExtent(blocks)
	return blocks, logical, true'   '^TestABlockTableForDifferentBytesIsRefused$'

# The two places a block table is dropped because the bytes it describes stopped
# being there. Both are defence in depth over the extent check above -- and both
# exist because that check can be satisfied by accident: a rewrite that dropped
# nothing lands on the same size, and an offload deletes the file entirely. They
# are one-line calls with no return value, which is exactly the kind of thing a
# refactor removes without anything going red.
run_guard "installing a rewrite drops the old table" segment.go   '	removeLocalBlockTable(s)
	removeLocalBlockTable(old)
	s.suffix = ""' '	s.suffix = ""'   '^TestInstallingARewriteDropsTheReplacedBlockTable$'

run_guard "offloading drops the local table" segment.go   '	removeLocalBlockTable(s)

	s.backing = sb' '	s.backing = sb'   '^TestOffloadingASegmentRemovesItsLocalBlockTable$'

# An index with no .log beside it is the NORMAL resting state of an offloaded
# segment, not damage, so open()'s orphan sweep asks the manifest before it
# removes one. Without the consult the sweep looks entirely reasonable -- it
# still only deletes indexes with no log -- and it silently collects the local
# index of every tiered segment on every boot, costing a download of the index
# object on the next read of each. Nothing else notices: the log opens, serves,
# and is correct.
run_guard "an orphan sweep asks the manifest" commitlog.go   '			if !hasLog[stem] && !bound[file.Name()] {' '			if !hasLog[stem] {'   '^TestAnOffloadedSegmentsIndexSurvivesOpen$'

# Five options are defaulted by a test for ZERO, so a negative passes the arm
# meant to catch a missing value. Two then panic on a background ticker
# (NewTicker), one panics in make(chan), and MaxSegmentBytes hangs -- none of
# them at the call that set the option. Without this loop New returns a working
# log and the process dies later, somewhere else.
run_guard "a negative option is refused" commitlog.go   '		if c.bad {' '		if false {'   '^TestNegativeOptionsAreRefused$'

# Zero LocalRetentionAge means NEVER offload, and it is the value every log that
# has not opted in is carrying. Lose this arm and horizon becomes "now minus
# nothing", every sealed segment is older than it, and the first clean of every
# log with a SegmentStore pushes the whole thing to the store -- no error, no
# data loss, just every log in the process silently offloading itself.
run_guard "zero local retention never offloads" clean.go   '	if l.Options.LocalRetentionAge <= 0 || !l.hasTier() {' '	if !l.hasTier() {'   '^TestAZeroLocalRetentionAgeNeverOffloads$'

# The three byte budgets that bound or report a RESOURCE sum PhysicalSize, not
# Position. Neutralized to Position, which is what each of them said before -- the
# UNCOMPRESSED extent, which on a block-compressed log is not the size of
# anything. Guarded at all three sites because each is separately removable and
# each fails differently: local retention deletes records the disk had room for,
# tier retention reclaims objects the store was still being paid to hold, and
# LocalBytes reports a log as bigger than a copy of it would be.
#
# The whole byte-retention suite runs on UNCOMPRESSED fixtures, where the two
# measures are equal by construction, so none of it can falsify any of these.
# Each guard names a test whose fixture sets Compression and whose budget stands
# BETWEEN the two numbers.
run_guard "local byte retention counts the disk" delete_cleaner.go \
  '			(*segment).PhysicalSize, keepActiveSegment, deletablePrefix(segments, floor))' \
  '			(*segment).Position, keepActiveSegment, deletablePrefix(segments, floor))' \
  '^TestByteRetentionOnACompressedLogCountsTheBytesOnDisk$'

run_guard "a tier budget counts the store" delete_cleaner.go \
  '			(*segment).PhysicalSize, keepNoSegment, maxTierDrop)' \
  '			(*segment).Position, keepNoSegment, maxTierDrop)' \
  '^TestTierByteBudgetCountsTheBytesInTheStore$'

run_guard "LocalBytes counts the bytes on disk" commitlog.go \
  '		n += seg.PhysicalSize()' \
  '		n += seg.Position()' \
  '^TestACompressedLogsLocalBytesAreTheBytesOnDisk$'

# The block table's size comes from the STORE and steers an allocation. Two
# guards, because the two ends fail differently and each check is separately
# removable.
#
# The lower bound is neutralized to `< -1`, which lets -1 straight through to
# make([]byte, -1) -- so the test does not merely fail, it PANICS, which is
# precisely what the guard is worth: the absence is a library taking down the
# caller's process, not a wrong answer.
run_guard "a block table size shorter than a table is refused" segment.go \
  '	if size < blockTableHeaderLen+4 {' \
  '	if size < -1 {' \
  '^TestABlockTableShorterThanATableIsRefused$'

# The upper bound is neutralized by raising it out of reach rather than by
# deleting the branch, which would orphan `max` and break the build. Its test
# asserts ALLOCATION rather than the error, because an oversized object is
# refused either way -- decodeBlockTable requires an exact length -- and the only
# thing the bound changes is whether the bytes were taken first.
run_guard "a block table size past the segment is refused" segment.go \
  '	if max := maxBlockTableBytes(s.physPosition); size > max {' \
  '	if max := maxBlockTableBytes(s.physPosition); size > max+(1<<40) {' \
  '^TestABlockTablePastWhatTheSegmentCouldNeedIsNotAllocated$'

# ReadMessageSet sizes its buffer by the segment's extent, not by the caller's
# budget. Neutralized by handing make() the budget again, which is exactly the
# code this replaced; `hint` stays read by the clamps above it, so it still
# compiles. The test asserts cap() on the returned slice, which IS the allocation.
run_guard "a replication read is sized by the segment, not the budget" commitlog.go \
  '		out = make([]byte, 0, hint)' \
  '		out = make([]byte, 0, maxBytes)' \
  '^TestReadMessageSetSizesItsBufferToTheSegmentNotTheBudget$'

# And the other side of the same min(): the budget must still bind when it is the
# smaller bound. Neutralized by dropping the clamp, so the hint becomes the whole
# segment -- harmless for the allocation, but it is the half that a fix written
# only for the alloc test would lose.
run_guard "a budget below the segment still binds" commitlog.go \
  '	if hint > int64(maxBytes) {' \
  '	if false {' \
  '^TestReadMessageSetStillHonoursABudgetBelowTheSegment$'

# An index object the store reports as EMPTY is refused. Neutralized to `< 0`,
# which is the exact hole this closed: negative was already unreachable (the
# ended-early check below catches it), so the mutation restores the state where
# zero is the one length nothing here can see. The short-read check cannot,
# because it compares the download against the same number that is wrong.
#
# Without it the download succeeds with no bytes, newIndex takes its
# pre-allocate-if-empty arm — the one a genuinely FRESH index takes — and 10MB of
# zeroes is mapped and read as this segment's table, while the entry is recorded
# as 0 bytes and so never counts toward the cache budget.
run_guard "an empty remote index object is refused" index_cache.go \
  '	if size <= 0 {' \
  '	if size < 0 {' \
  '^TestAnEmptyRemoteIndexObjectIsRefused$'

# InspectIdentity's three answers, guarded separately because the caller acts
# oppositely on each and every collapse between them is silent. A reclaimer
# deletes on "stale", refuses on "unstamped", skips on "no log" and leaves alone
# on "cannot judge" -- so a missing distinction is not a worse answer, it is the
# wrong ACTION on real bytes.
#
# Absence must reach the caller as ErrNoLog. Neutralized to `false`, which sends a
# missing descriptor down the generic wrap and leaves the pass unable to tell
# "skip this, nothing here" from "an I/O error I cannot judge".
run_guard "no log is asserted, not wrapped" inspect.go \
  '	if os.IsNotExist(err) {' \
  '	if false {' \
  '^TestInspectIdentityRefusesAPathWithNoLog$'

# An unstamped log must not report a stamp. Neutralized to `true`, which is the
# collapse that matters most: Stored=true with empty Identity compares unequal to
# every live incarnation, so a reclaimer would delete every log created before its
# owner used identity.
run_guard "an unstamped log stores nothing" inspect.go \
  '	return LogIdentity{Identity: d.Identity, Stored: len(d.Identity) > 0}, nil' \
  '	return LogIdentity{Identity: d.Identity, Stored: true}, nil' \
  '^TestInspectIdentityReportsALogThatStoresNoStamp$'

# A damaged descriptor is "cannot judge". Neutralized by swallowing the parse
# failure, which returns the zero LogIdentity with a nil error -- indistinguishable
# from an unstamped log, so every torn byte becomes a permanent leak.
run_guard "an unreadable descriptor is not an unstamped one" inspect.go \
  '	if err != nil {
		return LogIdentity{}, errors.Wrap(err, "read log descriptor")
	}' \
  '	if false {
		return LogIdentity{}, errors.Wrap(err, "read log descriptor")
	}' \
  '^TestInspectIdentityReportsADamagedDescriptorAsAnError$'

# Removing this returns the walk to adding cLen to pos unchecked, which is what
# let a block overrunning the file be listed as healthy while Records refused the
# same bytes.
run_guard "a block payload must be in the file" inspect.go   '		if end := start + int64(cLen); end > int64(len(s.raw)) {' '		if false {'   '^TestBlocksAndRecordsAgreeOnATruncatedPayload$'

# Neutralized to the laundering answer the check exists to refuse — reporting a
# version the file does not contain — rather than to a no-op, so the guard fails
# for the reason it is about.
run_guard "a magic with no version is refused" inspect.go   '		if hdr[0] == blockMagic {' '		if false {'   '^TestClassifySegmentRefusesAMagicWithNoVersion$'

# Neutralized to a reference rather than a deletion so the method stays used and
# the package still builds: what must fail is the ASSERTION that a reopened log
# reclaims bytes, not the compile.
run_guard "a log cleans at open" commitlog.go   'l.cleanAtOpen, l.cleanerTick)' 'func() {}, l.cleanerTick)'   '^TestALogCleansAtOpenWithoutWaitingForATick$'
run_guard "a ceiling needs the auto cleaner off" clean.go   '	if _, ok := spec.Ceiling.Get(); ok && !l.DisableAutoClean {' '	if false {'   '^TestACeilingOnAnAutoCleaningLogIsRefused$'


# A named tier with a budget of 0 is refused. Neutralized to `d < 0`, which is
# unreachable and keeps `d` used so the package still builds -- a `false` here
# orphans it and the harness reports a build error instead of an uncovered
# guard. Without the refusal, budgetFor's fallback arm swallows the value: the
# branch a caller reaches by saying NOTHING is also the one reached by saying 0,
# so an explicitly-supplied budget becomes unreachable.
run_guard "a tier budget of zero is refused" clean.go   '		if d == 0 {' '		if d < 0 {'   '^TestATierBudgetOfZeroIsRefused$'

# And the refusal stays about the VALUE. Neutralized to `d >= 0`, which fires on
# every entry -- stricter-looking and wrong, because absence from TierBudgets is
# the documented way to ask for RewriteBudget, so a refusal this wide breaks the
# caller who spelled the default correctly.
run_guard "a tier budget refusal is about the value" clean.go   '		if d == 0 {' '		if d >= 0 {'   '^TestATierAbsentFromTierBudgetsStillRuns$'
# The store's read side and its commit point are ONE window seen from two ends:
# a publish renames over the object path, and on Windows that fails the reader's
# open and a reader fails the publisher's rename. Guarded separately because
# each retry is removable on its own, and removing either moves the error rather
# than removing it.
#
# ReadAt's anchor spans three lines because its `openWithRetry(path)` line is
# byte-identical to Stream's, and apply_edit refuses an ambiguous match rather
# than neutralizing whichever it finds first.
run_guard_windows "store read retries a held object" segment_store.go   $'\tf, err := openWithRetry(path)\n\tif os.IsNotExist(err) {\n\t\treturn 0, ErrObjectNotFound' $'\tf, err := os.Open(path)\n\tif os.IsNotExist(err) {\n\t\treturn 0, ErrObjectNotFound'   '^TestAStoreReadRetriesThroughAHeldObject$'
run_guard_windows "store publish retries a held dest" segment_store.go   '	if err := renameWithRetry(tmp, path); err != nil {' '	if err := os.Rename(tmp, path); err != nil {'   '^TestAStorePublishRetriesThroughAHeldDestination$'
# The same window on the file that can least afford it. A sharing violation on
# the DESCRIPTOR fails the whole of New() — not a degraded open, no log at all —
# and the window is a restart after a hard kill, which is when a supervisor
# restarts a process in the first place.
#
# Only the read is guarded, and that is not an oversight about the write. The
# open READS the descriptor before republishing it, so a handle held long enough
# to reach the write is one the read has already waited out; the write half is
# held instead by hack/atomicwrite.sh, which requires it to go through the
# wrapper, plus the wrapper's own retry test above.
run_guard_windows "descriptor read retries a held file" descriptor.go   '	f, err := openWithRetry(descriptorPath(path))' '	f, err := os.Open(descriptorPath(path))'   '^TestReopeningALogRidesOutAHeldDescriptor$'

# A version 3 manifest names the tier of every object. Neutralized to `if false`
# rather than deleting the loop: what must fail is the refusal, not the compile,
# and the loop variable is still referenced by the body it no longer reaches.
run_guard "a manifest entry names its tier" manifest.go   '		if o.Tier == "" {' '		if false {'   '^TestAManifestEntryWithNoTierIsRefused$'

# A tier chain New cannot honour is refused at New. Both arms neutralize
# to `if false` so the package still builds and what fails is the refusal.
run_guard "a tier name is unique" tier.go   '		if seen[t.Name] {' '		if false {'   '^TestAChainNewCannotHonourIsRefused$'
run_guard "a tier must be named" tier.go   '		if t.Name == "" {' '		if false {'   '^TestAChainNewCannotHonourIsRefused$'
# Neutralized by making the lookup answer for ANY name — which is precisely the
# fallback the refusal exists to prevent, rather than a deletion that would take
# the return value with it.
run_guard "an object's tier must be configured" tier.go   '		if t.Name == name {' '		if true {'   '^TestAnObjectNamingAnUnconfiguredTierIsRefused$'

# Two tiers claiming one segment. Neutralized by not RECORDING the owner rather
# than by removing the check: the check reads a map the loop fills, so an empty
# map disarms it exactly, and the loop variable stays used so the package still
# builds.
run_guard "one segment lives in one tier" manifest.go   '			claims[o.BaseOffset] = append(claims[o.BaseOffset], tierClaim{tier: tier, obj: o})' '			claims[o.BaseOffset] = []tierClaim{{tier: tier, obj: o}}'   '^TestTwoTiersClaimingOneSegmentIsRefused$'

# An interrupted move is the one double claim that resolves, and it must both
# resolve and stay narrow. Two guards, from opposite directions: refusing
# everything loses the recovery, and resolving everything loses the refusal.
run_guard "an interrupted move resolves" manifest.go   '	if len(claims) != 2 {' '	if true {'   '^TestAnInterruptedMoveResolvesToTheDestination$'
run_guard "only a move resolves a double claim" manifest.go   '	case a.obj.MovedFrom == b.tier && b.obj.MovedFrom != a.tier:' '	case true:'   '^TestOnlyAMoveResolvesADoubleClaim$'

# A block-compressed offloaded segment has THREE objects. The orphan sweep
# builds its live set twice over — from the manifest and from the log's own
# segments — and both halves named the log and the index only, so neither could
# cover for the other. Guarded separately for that reason: each half is
# removable on its own and the other does not notice.
#
# The two lists became objectKeys and objectKeysLocked when the superseded-object
# list was collapsed, and the neutralization moved with them: dropping the third
# argument still compiles, because nonEmpty is variadic. That is the same "which
# objects does this segment consist of" question the two halves each answer in
# their own representation, so they still have to be guarded one at a time.
run_guard "a manifest block table is live" tier_state.go   '	return nonEmpty(o.LogKey, o.IndexKey, o.BlocksKey)' '	return nonEmpty(o.LogKey, o.IndexKey)'   '^TestABlockTableIsNotGarbage$'
run_guard "a segment block table is live" segment.go   '	return nonEmpty(s.storeKey, s.indexKey, s.blocksKey)' '	return nonEmpty(s.storeKey, s.indexKey)'   '^TestABlockTableTheLogIsReadingIsNotGarbage$'

# Retention is per tier, and deletion is a PREFIX operation on the whole log. A
# newer tier deleting while an older one still holds something does not shorten
# the log, it punches a hole out of its middle. Two guards because the two ways
# a run survives — its own budget, and this log not owning it — set the same
# flag from different branches, so either can be removed without the other
# noticing.
run_guard "a surviving tier blocks the newer ones" delete_cleaner.go   $'\t\tif len(survivors) > 0 {\n\t\t\tblocked = true\n\t\t}' ''   '^TestANewerTierWaitsForTheOlderToDrain$'
# The skip branch's flag alone: the append stays so the segments are still
# handed back and what changes is only whether the runs above may delete.
run_guard "a read-only tier blocks the newer ones" delete_cleaner.go   $'\t\t\tkept = append(kept, r.segments...)\n\t\t\tblocked = true' $'\t\t\tkept = append(kept, r.segments...)'   '^TestAReadOnlyTierHoldsTheTiersAboveIt$'
# Neutralized by making the lookup answer for ANY name, the same way the
# storeForTier guard is: a deletion would take the return value with it, and
# answering for any name IS the silent-default fallback the refusal prevents.
run_guard "a segment's tier must be configured" delete_cleaner.go   '		if t.Name == name {' '		if true {'   '^TestASegmentNamingAnUnconfiguredTierIsRefused$'
# One floor allowance for the whole tiered half. Renewing it per run lets a
# two-tier chain delete twice what the caller protected. Neutralized to a
# discard rather than a deletion, which would take `before` with it and fail to
# build instead of failing the test.
run_guard "the floor is spent across tiers" delete_cleaner.go   '		maxDrop -= before - len(survivors)' '		_ = before'   '^TestTheFloorIsSpentAcrossTiersNotPerTier$'

# A move commits the destination before releasing the source, and the marker is
# what makes the window between them survivable. Without it a crash there
# leaves a log that will not open — so the guard's test is a REOPEN, not an
# inspection of the manifest.
run_guard "a move says where it came from" tier_move.go   '	entry.MovedFrom = src' '	entry.MovedFrom = ""'   '^TestAMoveInterruptedAfterItsCommitStillOpens$'
# Both ends of a move are checked before any bytes are copied. Neutralized one
# end at a time: the destination check covers for the source's otherwise, since
# a move a log may not make usually fails at whichever end is asked first.
run_guard "a move may not write the destination" tier_move.go   '	if !l.tierWritable(dst.Name) {' '	if false {'   '^TestAMoveIntoATierThisLogDoesNotOwnIsRefused$'
run_guard "a move may not release the source" tier_move.go   '	if !l.tierWritable(src) {' '	if false {'   '^TestAMoveOutOfATierThisLogDoesNotOwnIsRefused$'
# A placement naming a tier that is not configured stops the pass before
# anything moves. Neutralized by making the lookup answer for ANY name, the way
# the other two tier lookups are: deleting the refusal takes `found` out of use
# and fails to build instead of failing the test.
# The release half of a move publishes exactly ONE tier's manifest. Neutralizing
# the lookup makes a name this log has no tier for publish nothing and report
# success -- and the destination's manifest is already out, so both tiers go on
# claiming the segment permanently. "" is the case that bites: it is what an
# absent Tier field decodes to, and it used to be the publish path's word for
# "every tier".
run_guard "a one-tier publish names a real tier" manifest.go   '	t, err := l.tierByName(tier)' '	t, err := Tier{Name: tier}, error(nil)'   '^TestAOneTierPublishRefusesATierThisLogDoesNotHave$'

run_guard "a placement's tier must be configured" tier_move.go   '		t, err := l.tierByName(name)
		if err != nil {'   '		t, _ := l.tierByName(name)
		if false {'   '^TestAPlacementNamingAnUnconfiguredTierIsRefused$'

# A block segment opened from a manifest takes its last record from that
# manifest. Neutralized by deriving it instead, which reads the final block back
# out of the store — once per segment, during open, for a number the entry is
# already carrying. Caught by the cache-less open-cost test, which is the only
# configuration that reaches this branch: with a RemoteIndexCache the index is
# offloaded too and the boundaries never come from an index at all.
run_guard "an offloaded block segment takes its end from the manifest" segment.go   '		if end != nil {'   '		if false {'   '^TestReopeningACacheLessOffloadedTierReadsNoLogObjects$'
# DeleteStoreObjects checks every object's tier before deleting any of them.
# Neutralized by folding the check back into the delete loop, which is the
# order-dependent version this replaced: the batch runs until it REACHES an
# object it may not touch, so what survives depends on the caller's sort.
run_guard "a refused delete batch deletes nothing" tier_state.go   '	stores := make([]SegmentStore, len(objs))
	for i, o := range objs {
		if !l.tierWritable(o.Tier) {
			return nil, errors.Wrapf(errTierReadOnly, "tier %s", o.Tier)
		}
		store, err := l.storeForTier(o.Tier)
		if err != nil {
			return nil, err
		}
		stores[i] = store
	}
	deleted := make([]StoreObject, 0, len(objs))
	for i, o := range objs {'   '	stores := make([]SegmentStore, len(objs))
	deleted := make([]StoreObject, 0, len(objs))
	for i, o := range objs {
		if !l.tierWritable(o.Tier) {
			return deleted, errors.Wrapf(errTierReadOnly, "tier %s", o.Tier)
		}
		store, err := l.storeForTier(o.Tier)
		if err != nil {
			return deleted, err
		}
		stores[i] = store'   '^TestDeleteStoreObjectsRefusesTheWholeBatchWhateverItsOrder$'

# Each tier draws on its own rewrite budget. Neutralized by keying every tier's
# budget the same, which is exactly the single shared budget this replaced.
run_guard "each tier draws its own budget" compact_cleaner.go   '			b = budgetFor(segments[i].tier)' '			b = budgetFor("")'   '^TestOneTiersBudgetDoesNotShrinkAnothers$'

# AppendMessageSet checks the caller's offsets against the tail. Neutralized by
# accepting whatever arrives, which is what the path did before: a set starting
# at or below the tail written verbatim, and the log holding one offset twice.
run_guard "an appended set is checked against the tail" commitlog.go   '	if err := checkAppendedSet(segment.NextOffset()-1, entries, len(ms)); err != nil {
		return nil, err
	}' '	if false {
		return nil, nil
	}'   '^TestAppendMessageSetRefusesOffsetsThatDoNotFitTheTail$'

# The guard above covers the CALL SITE, not the three checks inside it — one
# guard over three ordered checks goes green if any single one of them has a
# test. So each check is neutralized on its own below. This is only meaningful
# because the fixture asserts each refusal's MESSAGE: with ErrorIs alone, a case
# whose own check was removed drifts onto a neighbour and stays green. See #308.
run_guard "a set with no whole frame is refused" commitlog.go   '	if len(entries) == 0 {
		// entriesForMessageSet yields nothing for any input shorter than one' '	if false {
		//' '^TestAppendMessageSetRefusesOffsetsThatDoNotFitTheTail$'

run_guard "an appended set starts above the tail" commitlog.go   '	if first := entries[0].Offset; first <= tail {' '	if first := entries[0].Offset; false && first <= tail {'   '^TestAppendMessageSetRefusesOffsetsThatDoNotFitTheTail$'

run_guard "an appended set ascends" commitlog.go   '		if entries[i].Offset <= entries[i-1].Offset {' '		if false && entries[i].Offset <= entries[i-1].Offset {'   '^TestAppendMessageSetRefusesOffsetsThatDoNotFitTheTail$'

# A corrupt block header reaches an OPENER as damage a caller can match.
# Neutralized by the bare error it was, which is what travelled to New until
# #312: a permanent on-disk fault with no sentinel, so a caller applying the
# rule on New's doc retried bytes that will never parse.
run_guard "block damage reaches the opener as damage" block.go   '		return 0, 0, 0, 0, fmt.Errorf("%w: unknown block codec %d",
			ErrSegmentUnreadable, hdr[2])' '		return 0, 0, 0, 0, fmt.Errorf("commitlog: unknown block codec %d", hdr[2])'   '^TestACorruptBlockHeaderIsNotATornTail$'

# And the boundary the other way: a version this build does not write is NOT
# damage. Neutralized by filing it as both, which is the tidy direction and the
# wrong one — a peer holds the identical bytes, so "restore from a replica" is
# the one remedy that cannot work.
run_guard "a version mismatch is not damage" block.go   '		return 0, 0, 0, 0, fmt.Errorf("%w: block format version %d, this build writes %d",
			ErrBlockFormat, v, BlockFormatVersion)' '		return 0, 0, 0, 0, fmt.Errorf("%w: %w: block format version %d, this build writes %d",
			ErrSegmentUnreadable, ErrBlockFormat, v, BlockFormatVersion)'   '^TestBlockHeaderErrors$'

# The same rule one door over: a caller's bad ARGUMENT is as permanent as a bad
# Option. Neutralized by the bare errors these were, which is what broke the
# retryability rule the interface doc states — found by taking that doc
# literally and looking for a refusal that contradicts it. Two did.
run_guard "a bad maxBytes is permanent" commitlog.go   '		return nil, errors.Wrap(ErrInvalidOptions, "maxBytes must be positive")' '		return nil, errors.New("commitlog: maxBytes must be positive")'   '^TestACallersBadArgumentIsAsPermanentAsABadOption$'

run_guard "a missing CopyTier store is permanent" copy_tier.go   '		return errors.Wrap(ErrInvalidOptions,
			"CopyTier needs both a source and a destination store")' '		return errors.New("commitlog: CopyTier needs both a source and a destination store")'   '^TestACallersBadArgumentIsAsPermanentAsABadOption$'

# A replication fetch re-resolves across a compaction swap. Neutralized by
# returning the first attempt's error unconditionally, which is exactly the
# shape this path had — resolve once, read, hand the swap back to a follower
# that has no segment list to re-resolve against.
#
# One guard per leak, and per TEST, because the two are reachable by different
# paths and no single test covers both. The end-to-end test cannot see the scan
# arm at all — the resolve loop absorbs the swap through the `%w: ...: %w` wrap
# and re-resolves before anything observes what the read decided — so the arm
# was unfalsifiable until readMessageSetFrom was split out of the resolve and a
# test could hand in an already-replaced segment.
run_guard "a fetch re-resolves across a swap" commitlog.go   '		if !segmentSwapped(err) {
			return err
		}' '		if true {
			return err
		}'   '^TestReadMessageSetWhileCompactionReplacesSegments$'

run_guard "a swap is not replica damage" commitlog.go   '			if segmentSwapped(err) && len(out) == 0 {' '			if false && len(out) == 0 {'   '^TestAReadOfAReplacedSegmentIsNotReportedAsDamage$'

# New's Options refusals are permanent, and say so. Neutralized by the bare
# error each of these was — which reads identically to a human and is
# indistinguishable from a busy disk to the retry loop New's callers open on.
run_guard "an Options refusal is permanent" commitlog.go   '		return nil, errors.Wrap(ErrInvalidOptions, "Options.Path is empty")' '		return nil, errors.New("commitlog: Options.Path is empty")'   '^TestEveryOptionsRefusalFromNewIsPermanent$'

run_guard "a tier refusal is permanent" tier.go   '			return errors.Wrap(ErrInvalidOptions, "a tier in Options.Tiers has no Name")' '			return errors.New("commitlog: a tier in Options.Tiers has no Name")'   '^TestEveryOptionsRefusalFromNewIsPermanent$'

# ErrLogLocked is the one refusal at open that is NOT permanent, so the lock
# failure must leave New carrying no Options sentinel. Neutralized by filing it
# with the rest, which is the tidy direction and the wrong one: a lock held by a
# process about to exit is precisely what a retry loop exists for.
run_guard "a locked directory stays retryable" commitlog.go   '	lock, err := lockLogDir(path)
	if err != nil {
		return nil, err
	}' '	lock, err := lockLogDir(path)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidOptions, err)
	}'   '^TestTheLockedDirectoryRefusalIsNotAnOptionsRefusal$'

# The segment's tail only ever moves forward. Neutralized by the assignment it
# used to be, which lowers the field NextOffset is derived from.
run_guard "a segment tail only moves forward" segment.go   '	if last.Offset > s.lastOffset {
		s.lastOffset = last.Offset
		s.lastWriteTime = last.Timestamp
	}' '	s.lastOffset = last.Offset
	s.lastWriteTime = last.Timestamp'   '^TestASegmentsTailNeverMovesBackwards$'

# An empty entry list is refused BEFORE the payload is written. Neutralized by
# dropping the check, which is a panic on a segment already appended to.
run_guard "a write with no entries is refused" segment.go   '	if len(entries) == 0 {
		return 0, errors.Wrap(ErrMessageSetRefused, "write with no entries")
	}' '	if false {
		return 0, nil
	}'   '^TestASegmentRefusesAWriteWithNoEntries$'

# A reconcile whose read of the tail failed must not report success. Neutralized
# by the silent break it used to have, which leaves torn false and falls through
# to `return nil` — a segment that opened having reconciled nothing, with
# lastOffset at the stale index tail for the next append to collide with.
run_guard "a failed tail read fails the reconcile" segment.go   '			return errors.Wrapf(err, "reconcile index tail: read frame header at %d", startPos)' '			break'   '^TestAReconcileThatCannotReadTheTailFails$'

# A torn tail is never discarded below the high watermark. Neutralized by
# dropping the floor, which is the unbounded discard: a first frame that does
# not resolve leaves startPos at 0, so the "tail" is the whole segment, the open
# succeeds, and the watermark is clamped down to the empty log it just made.
run_guard "a torn tail stops at the watermark" segment.go   '	if committedThrough >= s.BaseOffset && s.lastOffset < committedThrough {' '	if false {'   '^TestATornTailIsNotDiscardedBelowTheWatermark$'

# An unparseable block header refuses the open at ANY offset. Neutralized by the
# break it used to share with a torn tail, which discards from that point to the
# end of the file: at byte 0 that is every record in the segment, and mid-file it
# is every record past the flipped byte, acknowledged ones included. Either way
# the open succeeded and the watermark was clamped down to match.
run_guard "a corrupt block header refuses the open" segment.go   '			// watermark, applied where no offsets exist yet to compare against.
			return errors.Wrapf(err, "block header at byte %d of %d", phys, size)' '			break'   '^TestACorruptBlockHeaderIsNotATornTail$'

# Same line, opposite claim: the wrap is UNCONDITIONAL. scanBlocks used to run
# `if errors.Is(err, ErrBlockFormat) { return err }` first, and it protected
# nothing — errors.Is sees through errors.Wrapf, so a caller matched the
# sentinel either way. Its only effect was to delete the byte offset from
# exactly the refusals that had been given a sentinel, which meant the next one
# filed under one silently lost its position too. Neutralized by putting the arm
# back; the versionMidSegment case is the one that goes red, because it is the
# only case that reaches it.
run_guard "the block header offset is reported for every refusal" segment.go   '			// Every refusal is wrapped with its position, including the version'   '			if errors.Is(err, ErrBlockFormat) {
				return err
			}
			// Every refusal is wrapped with its position, including the version'   '^TestACorruptBlockHeaderIsNotATornTail$'

# A timestamp lookup searches the segment that currently HOLDS the records, not
# the one the published list names. Neutralized by taking the slice entry as-is,
# which is what the offset path stopped doing when the same symptom was fixed for
# readers: mid-pass the list hands out replaced segments, and searching one
# answers ErrSegmentReplaced, so the lookup fails on a healthy log.
run_guard "a timestamp lookup resolves the segment" commitlog.go   '	for range readerResolveAttempts {
		seg, ok := s.current()' '	for range readerResolveAttempts {
		seg, ok := s, true'   '^TestTimestampLookupsWhileCompactionReplacesSegments$'

# The RETRY in that same helper is deliberately NOT registered here. It covers
# the window between resolving the segment and searching it, which is a few
# instructions wide: with the retry removed the reproduction passed 8 runs out of
# 8, having failed once at 3s in an earlier five-run sample. A guard whose test
# goes red one time in tens is worse than no guard — guardcheck's whole value is
# that a red means something — so the retry stands on the observed failure and on
# newSourceReader's precedent, not on a claim of coverage. See the comment on
# findEntryByTimestampResolving.

# Clean() puts the configured budget into the spec it builds. Neutralized by
# building the empty spec again, which is the unbounded automatic pass this
# replaced — and which the test named for that fix went on passing against,
# because it asserted the OPTION rather than the pass.
run_guard "the automatic pass spends its budget" clean.go   '	if l.Options.CleanRewriteBudget > 0 {
		spec.RewriteBudget = l.Options.CleanRewriteBudget
	}' '	if false {
		spec.RewriteBudget = 0
	}'   '^TestTheAutomaticCleanSpendsTheConfiguredBudget$'

# A segment created while a codec is configured is block-framed. Neutralized by
# never blocking, which is a log that silently ignores its Compression setting
# and writes raw — every message still reads back, so the test that only read
# messages back passed under exactly this break. It now asks the FILES.
run_guard "a codec makes new segments blocked" segment.go   '		s.blockMode = s.codec != compress.None' '		s.blockMode = false'   '^TestTurningCompressionOnLeavesExistingSegmentsRaw$'

# CopyTier reads the source descriptor BEFORE copying a single object, so a
# handover it is going to refuse leaves the destination untouched. Neutralized
# by moving the read after the copy: still refused, but with 300 objects already
# in a destination nothing will ever claim.
run_guard "the descriptor is read before anything is copied" copy_tier.go   '	desc, err := readStoreDescriptor(src)
	if err != nil {
		return errors.Wrap(err, "read source log descriptor")
	}

	// These three lines are the contract, and their ORDER is the contract. The
	// manifest is published last because it is the commit: until it lands,
	// nothing in dst is claimed by anything, so a copy that stops anywhere above
	// leaves collectable orphans instead of a tier missing its records.
	if err := copyTierObjects(src, dst, objs); err != nil {
		return err
	}' '	if err := copyTierObjects(src, dst, objs); err != nil {
		return err
	}

	desc, err := readStoreDescriptor(src)
	if err != nil {
		return errors.Wrap(err, "read source log descriptor")
	}'   '^TestCopyTierRefusesASourceWithNoDescriptor$'

# The high watermark only ever moves forward. Neutralized by applying every
# value, which is what OverrideHighWatermark used to do on purpose — so this
# guard also pins the deletion: bring the exception back and the rule's test is
# what notices.
run_guard "the high watermark only moves forward" commitlog.go   '	if hw > l.hw {' '	if true {'   '^TestTheHighWatermarkNeverGoesBackwards$'

# Two processes on one directory each keep their own tail and index and write
# over each other's frames. The neutralization hands back an UNHELD dirLock --
# zero value, held=false -- so release() stays a no-op and every other line in
# New and Close is unchanged. What goes away is only the claim itself.
run_guard "a live log directory is claimed" commitlog.go   '	lock, err := lockLogDir(path)' '	lock, err := &dirLock{}, error(nil)'   '^TestASecondOpenOfALiveLogDirectoryIsRefused$'

# A lock that outlived its log would make every clean shutdown leave a directory
# nothing could reopen until the process exited. The neutralization keeps the
# Close and CloseDiscarding share the release in shutdown, so one anchor serves
# both; its sibling below checks it against the other close.
run_guard "closing gives the directory back" commitlog.go   $'\t\treleased <- l.dirLock.release()' $'\t\treleased <- nil'   '^TestClosingALogReleasesItsDirectory$'

# The same defence on CloseDiscarding, and it needs its own guard because it is
# the one close where losing the release is INVISIBLE to the obvious test: a
# reopen of a discarded directory refuses either way, once for the marker and
# once for the lock. Its test removes the marker first so only the lock can
# refuse.
run_guard "a discarding close gives the directory back" commitlog.go   $'\t\treleased <- l.dirLock.release()' $'\t\treleased <- nil'   '^TestCloseDiscardingReleasesTheDirectory$'

# The refusal itself. Without it New parses the marker, fails, and reports a
# damaged high watermark -- which is the SAME outcome for a caller who reads
# only the exit status, and the opposite one for the caller who asked for this:
# durable_streams reuses a t.TempDir() across subtests and needs to tell "you
# discarded this" from "this is broken".
run_guard "a discarded log refuses the reopen" commitlog.go   '			if string(b) == hwDiscardedMarker {' '			if false {'   '^TestCloseDiscardingRefusesTheReopen$'

# WHOLE, not a prefix. markDiscarded writes without a rename, so a crash
# mid-write leaves a prefix of the marker on disk; a prefix match would report
# that as a completed discard. The neutralization is the tidier-looking spelling
# somebody would reach for, not a strawman.
run_guard "the discard marker is matched whole" commitlog.go   '			if string(b) == hwDiscardedMarker {' '			if strings.HasPrefix(string(b), hwDiscardedMarker[:4]) {'   '^TestDiscardedIsDistinctFromDamage$/^torn_marker$'

# The half of CloseDiscarding that makes it fast rather than merely refusing.
# Every other assertion about this method is about the marker and passes with
# the segments closed durably, which is where all the fsyncs are.
run_guard "a discarding close discards the index" commitlog.go   '		err := segment.closeDiscarding()' '		err := segment.close()'   '^TestCloseDiscardingLeavesTheIndexUnshrunk$'

# Only the first shutdown writes, so a log already closed durably keeps the
# checkpoint Close wrote. Without the check a later CloseDiscarding poisons a
# directory whose contents were made durable on purpose.
run_guard "a discard after a durable close changes nothing" commitlog.go   $'\tif done := l.shutdownDone; done != nil {' $'\tif done := l.shutdownDone; false && done != nil {'   '^TestCloseDiscardingAfterCloseLeavesTheCheckpoint$'

# The same check against a concurrent Close: a second writer would let the first
# Close return while its write could still land in the directory.
run_guard "a concurrent close writes no checkpoint of its own" commitlog.go   $'\tif done := l.shutdownDone; done != nil {' $'\tif done := l.shutdownDone; false && done != nil {'   '^TestConcurrentClosesWriteTheCheckpointOnce$'

# Windows only, and the asymmetry is the whole reason it is a separate guard:
# the lock handle is opened with no sharing, so a Delete that has not released
# it cannot remove the lock file and leaves the directory standing. On unix
# flock does not stop an unlink, so the same removal succeeds either way and the
# test cannot see the difference -- it would pass with the guard removed, which
# is a guard that proves nothing.
run_guard_windows "delete releases before it removes" commitlog.go   '	if err := stderrors.Join(closeErr, l.dirLock.release()); err != nil {' '	if err := stderrors.Join(closeErr, error(nil)); err != nil {'   '^TestDeleteRemovesTheLockFileWithTheDirectory$'

# The same line, neutralized the same way, but checked against the OTHER thing
# it has to do: give the claim back when the close FAILED. A release that only
# ran on the success path would satisfy the guard above and still brick the
# directory for the life of the process, because the caller that just got an
# error drops the log and cannot retry. Not Windows-only: nothing here depends
# on unlink semantics, only on the second open being refused.
run_guard "a failed delete releases too" commitlog.go   '	if err := stderrors.Join(closeErr, l.dirLock.release()); err != nil {' '	if err := stderrors.Join(closeErr, error(nil)); err != nil {'   '^TestAFailedDeleteStillReleasesTheDirectory$'

# The neutralization is a best-effort checkpoint returning early and taking the
# mandatory segment close with it.
run_guard "a failed checkpoint does not abort the close" commitlog.go   $'\tcase err := <-written:\n\t\terrs = append(errs, err)' $'\tcase err := <-written:\n\t\tif err != nil {\n\t\t\treturn err\n\t\t}'   '^TestAFailedCheckpointStillClosesTheLogAndReleasesTheDirectory$'

# The neutralization writes the checkpoint Close writes, which is pointless in a
# directory being removed and able to fail the whole delete.
run_guard "delete does not checkpoint a directory it is removing" commitlog.go   '	closeErr := l.closeSegmentsOnly()' '	closeErr := stderrors.Join(l.writeCheckpoint(l.hw, waitedOnRetryBudget), l.closeSegmentsOnly())'   '^TestDeleteDoesNotCheckpointAndCannotBeStoppedByOne$'

# A high-watermark write is one syscall nothing can cancel, and the OS can stall
# it for tens of seconds under load. Each neutralization is a way Close (or the
# commit path) ends up waiting on it, or a way the write it gives up on lands
# somewhere it must not.
run_guard "close does not join a stalled checkpoint" commitlog.go   $'\tl.cleanerTicks.wait()\n}' $'\tl.cleanerTicks.wait()\n\tl.checkpointTicks.wait()\n}'   '^TestCloseDoesNotWaitOutAStalledCheckpoint$'
run_guard "close stops waiting on a stalled write" commitlog.go   $'\tcase <-ctx.Done():\n\t\tgo l.reportLateShutdown' $'\tcase <-make(chan struct{}):\n\t\tgo l.reportLateShutdown'   '^TestCloseDoesNotWaitOutAStalledCheckpoint$'
run_guard "a checkpoint does not hold the log lock across its write" commitlog.go   $'\terr := l.syncActiveSegment()\n\tl.mu.RUnlock()' $'\terr := l.syncActiveSegment()\n\tdefer l.mu.RUnlock()'   '^TestAStalledCheckpointDoesNotHoldTheWatermark$'
run_guard "the last checkpoint lands after a stalled one" commitlog.go   $'\t\tl.cpMu.Lock()\n\t\tif last != nil {\n\t\t\terr = last()\n\t\t}\n\t\tl.cpMu.Unlock()' $'\t\tif last != nil {\n\t\t\terr = last()\n\t\t}'   '^TestCloseDoesNotWaitOutAStalledCheckpoint$'
run_guard "the discard marker lands after a stalled checkpoint" commitlog.go   $'\t\tl.cpMu.Lock()\n\t\tif last != nil {\n\t\t\terr = last()\n\t\t}\n\t\tl.cpMu.Unlock()' $'\t\tif last != nil {\n\t\t\terr = last()\n\t\t}'   '^TestADiscardingCloseLandsItsMarkerAfterAStalledCheckpoint$'
run_guard "the directory stays claimed while a write can land in it" commitlog.go   $'\treturn l.shutdown(l.finalCheckpoint, l.closeSegmentsOnly)' $'\treturn stderrors.Join(l.shutdown(l.finalCheckpoint, l.closeSegmentsOnly), l.dirLock.release())'   '^TestCloseDoesNotWaitOutAStalledCheckpoint$'

# An idle log costs its tick nothing: no sync, no rewrite of a watermark the
# file already says. The generation, not the value, is what "already says"
# compares, so a watermark cut and raised back to the same number is written.
run_guard "an idle log is not synced" commitlog.go   $'\tif l.checkpointed.is(now) {' $'\tif false && l.checkpointed.is(now) {'   '^TestAReopenedLogDoesNoCheckpointIOUntilSomethingChanges$'
run_guard "open trusts the checkpoint it read" commitlog.go   $'\t\t\tl.hw = hw\n\t\t\thwFileRead = true\n' $'\t\t\tl.hw = hw\n'   '^TestAReopenedLogDoesNoCheckpointIOUntilSomethingChanges$'
run_guard "open does not trust a checkpoint it clamped" commitlog.go   $'\t\tl.hw = newest\n\t\treturn nil\n\t}\n\tif hwFileRead {' $'\t\tl.hw = newest\n\t}\n\tif hwFileRead {'   '^TestAReopenedLogRewritesACheckpointOpenClamped$'
run_guard "an idle tick takes no slot" commitlog.go   $'\tif l.checkpointIsCurrent() {' $'\tif false && l.checkpointIsCurrent() {'   '^TestAnIdleTickTakesNoSlot$'
run_guard "a tick waits for a slot before its I/O" commitlog.go   $'\tselect {\n\tcase tickCheckpointSlots <- struct{}{}:\n\tcase <-l.closed:\n\t\treturn\n\t}\n\tdefer func() { <-tickCheckpointSlots }()\n' ''   '^TestATickWaitsForAFreeSlotBeforeItsIO$'
run_guard "a tick waiting for a slot gives way to close" commitlog.go   $'\tcase tickCheckpointSlots <- struct{}{}:\n\tcase <-l.closed:\n\t\treturn\n\t}' $'\tcase tickCheckpointSlots <- struct{}{}:\n\t}'   '^TestCloseIsNotHeldByATickWaitingForASlot$'
run_guard "an unchanged watermark is not rewritten" commitlog.go   $'\tif !l.checkpointed.covers(now.gen) {' $'\tif true {'   '^TestAnIdleLogDoesNotRewriteItsCheckpoint$'
run_guard "a tick records what its sync covered" commitlog.go   $'\tl.checkpointed = &now\n\treturn nil' $'\treturn nil'   '^TestAnIdleLogDoesNotRewriteItsCheckpoint$'
run_guard "the watermark generation moves with the watermark" commitlog.go   $'\tl.hwGen++\n\tfor r, ch := range l.hwWaiters {' $'\tfor r, ch := range l.hwWaiters {'   '^TestAWatermarkBackAtTheSameValueIsCheckpointedAgain$'
run_guard "close does not rewrite an unchanged checkpoint" commitlog.go   $'\t\tif l.checkpointed.covers(gen) {' $'\t\tif false && l.checkpointed.covers(gen) {'   '^TestCloseDoesNotRewriteAnUnchangedCheckpoint$'
run_guard "close writes a watermark the tick has not caught up with" commitlog.go   $'\t\tif l.checkpointed.covers(gen) {' $'\t\tif l.checkpointed.covers(gen) || true {'   '^TestCloseWritesAWatermarkTheTickHasNotCaughtUpWith$'
run_guard "logs opened together do not tick together" commitlog.go   'startTickTimer(half+rand.N(l.HWCheckpointInterval-half),' 'startTickTimer(0*(half+rand.N(l.HWCheckpointInterval-half)),'   '^TestTheFirstCheckpointWaitsHalfAnInterval$'

# An idle log waits on timers, not goroutines, and the timer keeps the loop's
# promises: a run never overlaps the last, none starts after stop, and wait
# joins the one in flight.
run_guard "an idle log parks no goroutine" tick.go   $'\tt.timer.Reset(t.interval)\n}' $'\tgo func() { time.Sleep(t.interval); t.fire() }()\n}'   '^TestAnIdleLogParksNoGoroutine$'
run_guard "a stopped timer does not re-arm" tick.go   $'\tif t.stopped {\n\t\tclose(t.idle)\n\t\treturn\n\t}\n\tt.timer.Reset' $'\tif t.stopped {\n\t\tclose(t.idle)\n\t\tt.stopped = false\n\t}\n\tt.timer.Reset'   '^TestATickNeverOverlapsAndNoneStartsAfterStop$'
run_guard "a tick never overlaps the last" tick.go   $'\trun()\n' $'\tt.timer.Reset(t.interval)\n\trun()\n'   '^TestATickNeverOverlapsAndNoneStartsAfterStop$'
run_guard "wait joins a tick in flight" tick.go   $'\tif running {\n\t\t<-t.idle\n\t}' $'\t_ = running'   '^TestATickNeverOverlapsAndNoneStartsAfterStop$'

# A failed pass keeps the rewrites it already installed. The neutralization is
# the return that was there, and it is kept alongside the assignment so the
# variable below stays used and the mutation compiles. What it restores is a
# pass that abandons segments whose files are already renamed over their
# sources': named by nothing, so closed by nobody.
run_guard "a failed pass keeps the rewrites it installed" compact_cleaner.go   '			rewriteErr = err
			break' '			rewriteErr = err
			return nil, 0, -1, err'   '^TestAFailedCompactionPassPublishesTheRewritesItInstalled$'

# The other half, at the call site: the partial list has to be the one that gets
# swapped in. Neutralized by the line it replaced, which republished the delete
# stage's segments -- the CLOSED sources of every rewrite this pass installed.
run_guard "a partial compaction result is published" clean.go   '			return compacted, -1, err' '			return cleaned, -1, err'   '^TestAFailedCompactionPassPublishesTheRewritesItInstalled$'

# A rewrite that failed disposes of its working copy. Neutralized into an empty
# defer, which is the state every error path but the scan one was in: an open,
# mapped .cleaned segment nothing can reach.
#
# The rule itself lives in segment.dropIfUnpublished and these four call sites
# share it. Anchored per site anyway, on the defer rather than on the helper: one
# anchor in segment.go would prove the rule exists and stop proving that each
# path still invokes it, which is the half that keeps getting forgotten. The two
# in this file are told apart by the two lines below them.
run_guard "a failed rewrite drops its working copy" compact_cleaner.go   '	defer cleaned.dropIfUnpublished()
	bw.reset(cleaned)
	var (' '	defer func() {}()
	bw.reset(cleaned)
	var ('   '^TestAFailedCompactionPassPublishesTheRewritesItInstalled$'

# A rewrite walk must not end short of the table. Neutralized into a loop that
# ends on a read failure, and what follows the walk is the install: a truncated
# copy renamed over a segment whose original still held the records, with the
# pass returning nil. Reached on the DEFAULT config: consolidation is the
# else-branch of `if l.Compact`.
run_guard "a consolidation read failure stops the pass" compact_cleaner.go   '		if b.mergeable() {
			for ss.pos < end {
				ms, _, err := ss.Scan()
				if err != nil {
					return unreadable(err)
				}' '		if b.mergeable() {
			for ss.pos < end {
				ms, _, err := ss.Scan()
				if err != nil {
					break
				}'   '^TestConsolidationRefusesASegmentItCannotReadToTheEnd$'

# The same partial-result duty as the compaction branch, at the consolidation
# call site. Neutralized by the line that was there, which republished the delete
# stage's list and left every rewrite this pass installed named by nothing.
run_guard "a partial consolidation result is published" clean.go   '		return consolidated, -1, err' '		return cleaned, -1, err'   '^TestConsolidationRefusesASegmentItCannotReadToTheEnd$'

# The replication fetch says so when the bytes are damaged. Neutralized into the
# bare `break` it used to be, which answers a damaged segment with an EMPTY set
# and a nil error -- and the caller is a follower, which then retries the same
# offset forever, making no progress and never learning why. Only falsifiable on
# the empty case: a short set is progress and stays a success.
run_guard "a replication fetch reports damaged bytes" commitlog.go   '			if !errors.Is(err, io.EOF) && len(out) == 0 {
				return nil, fmt.Errorf("%w: message set at offset %d: %w",' '			if false {
				return nil, fmt.Errorf("%w: message set at offset %d: %w",'   '^TestReadMessageSetReportsDamageRatherThanAnEmptySet$'

# And the working-copy disposal on that path, which had none at all: every error
# return left an open, mapped .cleaned segment behind.
run_guard "a failed consolidation drops its working copy" compact_cleaner.go   '	defer cleaned.dropIfUnpublished()
	bw.reset(cleaned)
	ss := newSegmentScannerCache(seg, sc)' '	defer func() {}()
	bw.reset(cleaned)
	ss := newSegmentScannerCache(seg, sc)'   '^TestConsolidationRefusesASegmentItCannotReadToTheEnd$'

# The same duty on the truncation path, where the replacement is NOT yet
# installed and so has to be dropped rather than published. Neutralized by the
# bare return that was there, which left it open, mapped and named by nothing.
run_guard "a failed truncate drops its replacement" commitlog.go   '		defer newSegment.dropIfUnpublished()' '		defer func() {}()'   '^TestAFailedTruncateDropsTheReplacementItBuilt$'

# A committed reader reports a watermark it cannot locate. Neutralized into the
# shape the three inline copies had: the error is dropped and the caller carries
# on with the watermark it already held. Nothing looks wrong from inside -- the
# damage is that readMessage then re-parses the caller's buffer, which still
# holds the previous header, and parks on a payload already served. The test can
# only end by deadline in that state, which is why it carries one.
run_guard "a committed read reports a watermark it cannot find" reader.go   '	hwSeg, hwPos, err := getHWPos(segments, r.hw)
	if err != nil {
		return nil, err
	}' '	hwSeg, hwPos, err := getHWPos(segments, r.hw)
	if err != nil {
		return segments, nil
	}'   '^TestACommittedReadReportsALostWatermarkRatherThanCorruption$'

# A tailing reader crossing a segment boundary starts the new segment at its
# START. Neutralized by carrying the byte position from the segment just
# finished into the segment just entered, which is the transcription error this
# advance invited while it existed twice: uncommittedReader.Read had one arm for
# a roll it walked into and another for a roll that woke it, four lines apart,
# each correct on its own and neither tested.
#
# BOTH tests run against the one mutation, on purpose. Which of the two states
# a read passes through is decided by whether it was parked when the roll
# landed, so naming a single test here would leave the other one asserting
# nothing about this line. They are one guard now because the code is one site;
# they were registered as two while it was two.
# The anchor carries its `if` line because the advance under it is NOT unique:
# committedReader.readLoop crosses a boundary with the same statement at the
# same indentation. guardcheck said so — SKIP, "matches more than one place" —
# which is the check earning its keep twice over, since the ambiguity only
# appeared when the two uncommitted arms merged into one that happens to read
# like the committed one. Extracting seekTo made the two MORE alike, not less,
# so the `if` line is now the whole of what distinguishes them.
run_guard "a reader crossing a roll starts the new segment at 0" reader.go   '		if nextSeg := findSegmentAfter(r.cl.segmentsSnapshot(), r.seg); nextSeg != nil {
			r.seekTo(nextSeg, 0)' '		if nextSeg := findSegmentAfter(r.cl.segmentsSnapshot(), r.seg); nextSeg != nil {
			r.seekTo(nextSeg, r.br.pos)'   '^TestAnUncommittedReader(CrossesARollItNeverParkedFor|ParkedAtTheTailIsCarriedAcrossARoll)$'

# A committed read that outruns the buffer bypasses bufReader entirely and must
# hand the cursor back afterwards. Neutralized to a bare mention of the field, so
# the buffered reader keeps its pre-ReadAt position and the next small read
# re-serves bytes the direct read already consumed -- a stream off by the size of
# the large message, reported as a CRC failure on the healthy record after it.
#
# The mutation is `_ = r.br` and not an outright deletion because deleting the
# only use of a field in a branch still compiles here; the point is to keep the
# line's SHAPE and remove its effect. Both large-message tests are named because
# ReadMessage and ReadMessageMetadata reach this through different callers and
# either one alone would leave the other unattributed.
run_guard "a direct read hands the cursor back to the buffer" reader.go   '			r.br.advanceTo(r.pos)' '			_ = r.br'   '^TestReaderCommittedLargeMessage(|Metadata)$'

# A parked reader gives back its decoded block, once per reader kind: each parks
# in its own place, so each release is its own guard and its own subtest.
run_guard "a reader parked for appends holds no decoded block" reader.go   'func (r *uncommittedReader) waitForData(ctx context.Context, seg *segment) error {
	r.br.release()' 'func (r *uncommittedReader) waitForData(ctx context.Context, seg *segment) error {'   '^TestAParkedReaderHoldsNoDecodedBlock$/^uncommitted$'
run_guard "a reader parked for the watermark holds no decoded block" reader.go   '	for clampHW(segments, rawHW) == r.hw {
		r.br.release()' '	for clampHW(segments, rawHW) == r.hw {'   '^TestAParkedReaderHoldsNoDecodedBlock$/^committed$'

# A decoded block is keyed by the bytes it came from. Neutralized to the
# position alone, which is what a rewrite of an offloaded segment defeats: its
# first block starts where the old object's did.
run_guard "a cached block is keyed by its backing" segment.go   '	if c.src != s.backing || c.start != b.physStart {' '	if c.src == nil || c.start != b.physStart {'   '^TestReplaceOffloadedReadsTheRewrittenFirstBlock$'

# A header read takes the header, not the whole buffer it was handed. Neutralized
# back to reading headersBuf entire, which is what turns a buffer bigger than a
# header into a stream off by the difference -- and then reports the healthy
# record that follows as corrupt.
run_guard "a header read stops at the header" reader.go   '	hdr := headersBuf[:msgSetHeaderLen]
	if _, err := reader.Read(ctx, hdr); err != nil {' '	hdr := headersBuf[:msgSetHeaderLen]
	if _, err := reader.Read(ctx, headersBuf); err != nil {'   '^TestAnOversizedHeaderBufferReadsOnlyTheHeader$'

# The metadata path's header parse is bounds-checked. Neutralized by handing back
# the buffer's own length as the limit, which is what an unchecked walk amounts
# to: every take succeeds, and the slice expression underneath does the panicking
# instead. This is the one parse in the package running on bytes no checksum has
# vouched for.
run_guard "a metadata header parse is bounds-checked" message_set.go   '	if n < 0 || c.n+n < c.n || c.n+n > int64(len(c.buf)) {' '	if false {'   '^TestMetadataReadRefusesACorruptRecordRatherThanPanicking$'

# The one ErrCorruptRecord a caller must not skip past says which one it is.
# Neutralized to the bare sentinel it used to share, which is not a compile error
# and not a behaviour change to any arm asking "is this damage" -- it only removes
# the caller's ability to tell a frame that was fully consumed from one that was
# not. Skipping the latter lands mid-record and reports intact records as corrupt,
# so the failure this protects against is a tool over-counting damage, not a crash.
run_guard "a frame-header failure is distinguishable from a skippable one" reader.go   '		return frameHeader{}, pkgErrors.Wrapf(ErrCorruptFrameHeader,' '		return frameHeader{}, pkgErrors.Wrapf(ErrCorruptRecord,'   '^TestAFrameHeaderFailureIsDistinguishableAndMustNotBeSkipped$'

# The same fact on the scan path, which reaches a caller through
# ErrSegmentUnreadable. Named separately because it is a different walker with a
# different remedy -- a scan has no next frame to find -- and because the wrap is
# what could silently drop it: the three wrapping sites keep both sentinels only
# by using a double %w, and a single one would swallow this without failing to
# compile. All three of that test's subtests go red.
run_guard "a scan's frame-header failure survives its wrap" segment.go   '		return nil, nil, errors.Wrapf(ErrCorruptFrameHeader,' '		return nil, nil, errors.Wrapf(ErrCorruptRecord,'   '^TestDamageInOneSegmentDoesNotKillTheProcess$'

# ---- segment join ----

# A join reads each input to its end and then DELETES it, so a walk that mistook
# a read failure for end-of-data would write a prefix and unlink the file holding
# the rest. Loudest of all the scan sites for that reason: the rewrite paths at
# least leave the damaged bytes under the source's name, and this one collects
# them.
run_guard "a join read failure stops the pass" clean_join.go   '				if !errors.Is(err, io.EOF) {
					return nil, nil, fmt.Errorf("%w: join of segment %d: %w",' '				if false && !errors.Is(err, io.EOF) {
					return nil, nil, fmt.Errorf("%w: join of segment %d: %w",'   '^TestAJoinRefusesAnInputItCannotReadToTheEnd$'

# The working-copy disposal on the join path.
run_guard "a failed join drops its working copy" clean_join.go   '	defer joined.dropIfUnpublished()' '	defer func() {}()'   '^TestAJoinRefusesAnInputItCannotReadToTheEnd$'

# Finalize's rollback, which is what keeps the suffix honest for the disposal
# above to read. Neutralized into the bare wrapped error it was before the fix:
# the log stays at its FINAL name with the suffix still set, so the caller's
# defer deletes by the suffixed paths, takes the index and cannot see the log.
run_guard "a half-done finalize puts the log back" segment.go   '		return stderrors.Join(err,
			errors.Wrap(os.Rename(finalLog, s.logPath()),
				"restore trimmed log after failed index rename"))' '		return errors.Wrap(err, "rename trimmed index failed")'   '^TestAHalfDoneFinalizeLeavesNoOrphanLog$'

# And the fifth site, which had the duty and no test that it was doing it. This
# one publishes with Finalize rather than Replace -- the suffix is renamed off in
# place instead of over a source -- so it is the site that shows the
# discriminator is the SUFFIX and not the rename target.
run_guard "a failed truncate-before drops its trim" commitlog.go   '				defer t.dropIfUnpublished()' '				defer func() {}()'   '^TestAFailedTruncateBeforeDropsTheTrimItBuilt$'

# The size steering readStoreDescriptor's allocation is the STORE's answer and
# nothing verifies it, so a store reporting a huge descriptor allocates it in the
# caller's process during New, before a byte is parsed. Neutralized with a
# short-circuit rather than a deletion so it still compiles; the test then fails
# on the parse error instead of the refusal, which is exactly the difference
# between "never tried" and "tried and happened to survive".
run_guard "an oversized store descriptor is refused, not allocated" descriptor.go   '	if size > maxDescriptorBytes {' '	if false && size > maxDescriptorBytes {'   '^TestAnOversizedStoreDescriptorIsRefusedNotAllocated$'

# Nothing is written while the caller and the log disagree about what this log
# IS. Two ways in, and this one return closes both:
#
#   - the republish that keeps the non-gating fields current carries the record
#     built above, so without this a plain codec or segment-size change destroys
#     the disagreement the open just found -- adopt-on-open by the back door, on
#     only the subset of opens that also retune something else;
#   - an ADOPTING open writes the gating fields for a caller that is holding the
#     wrong log's identity, which is the caller whose settings this log has least
#     reason to trust. That door opened when AdoptOptions stopped implying the
#     identity, and it is why the second test below sits on this guard.
#
# Neutralized to a discard rather than a deletion: `conflict` has no other reader
# once the return goes, so dropping it outright fails to compile and would make
# this a guard that can never run.
run_guard "nothing is published over an identity conflict" descriptor.go   '	if conflict != nil {
		return conflict, nil
	}' '	_ = conflict'   '^Test(AConflictIsNotErasedByAnUnrelatedSettingChange|AdoptingSettingsStillReportsAnIdentityConflict)$'

# V0 was dropped in v0.82.0, and the version line is the ONLY thing that catches
# an older file: every remaining line in one parses fine, so without this check a
# V0 descriptor opens silently as though it were current. Neutralized with
# `false &&`, which compiles.
#
# The anchor named descriptorFileV1 until #301 renamed the constant, and the
# guard then reported SKIP for a release — a reminder that a guard anchored on a
# CONSTANT'S NAME is a guard that a rename disarms. Nothing here can prevent
# that; the defence is that guardcheck counts an unresolved anchor as a failure
# rather than passing over it, which is what surfaced this one.
run_guard "a v0 descriptor is refused by its version line" descriptor.go   '	if version != descriptorFileV2 {' '	if false && version != descriptorFileV2 {'   '^TestAVersion0DescriptorIsRefusedByVersion$'

# The refusal above proves the version LINE is checked. This proves the CONSTANT
# moved when the layout did — a different claim, because a check that runs
# against the wrong number is still a check that runs.
#
# #301 added the `tiered` field AND bumped the constant, and the bump is what
# makes a v1 descriptor refused instead of read as `tiered=false` — a default
# that is wrong on precisely the logs the field protects. Without this, a future
# field lands with no bump and nothing goes red, which is exactly how #300
# happened to the manifest. Same guard as "the manifest version moved with the
# record count", one format over.
run_guard "the descriptor version moved with the tiered field" descriptor.go   '	descriptorFileV2 = 2'   '	descriptorFileV2 = 1'   '^TestADescriptorFromBeforeTheTieredFieldIsRefused$'

# The three below close that same pair over the remaining formats, and they are
# here as a SET because holding them one at a time is how three of six ended up
# with no guard at all. hack/formatversion.sh is the durable half: it enumerates
# the version constants that gate a refusal and requires each to be named here,
# so the next format cannot skip this by being forgotten.
#
# Each neutralization is the constant put back to its PREVIOUS value, not to an
# arbitrary wrong one, because that is the mutation the guard is about — a
# layout that changed while its version stood still. That also constrains the
# tests: a fixture written as `theVersion - 1` moves WITH the constant and stays
# green under this, so all three name the old version literally.
run_guard "the block format version moved with the record count" block.go   '	BlockFormatVersion byte = 2'   '	BlockFormatVersion byte = 1'   '^TestAV1BlockHeaderIsRefusedRatherThanMisread$'

# v2 grew the header from 11 bytes to 15, so this is the widest-blast-radius
# version in the repo: a v1 segment read as v2 puts every block boundary after
# the first four bytes off, and the reader does not find that out until a CRC
# somewhere downstream disagrees.
run_guard "the block table version moved with the record count" block_table.go   '	blockTableVersion = 4'   '	blockTableVersion = 1'   '^TestAV1BlockTableIsRefusedByItsVersion$'

# The digest is a CACHE, so its version mismatch is a soft failure by design —
# loadKeyDigest returns nil and the caller rebuilds. That is why it went longest
# without a test: nothing goes red when a soft path stops working. It gets
# slower, or it starts succeeding on bytes it should not have understood.
run_guard "the digest version moved with the record count" keydigest.go   '	digestVersion byte = 2'   '	digestVersion byte = 1'   '^TestADigestFromAnOlderVersionIsIgnored$'

# noRetentionLimits() decides whether the retention pass runs; the three gates in
# cleanLocal decide whether each limit applies. With `== 0` here they disagreed
# about a negative -- "configured" to the first, "skip" to the others -- so the
# pass walked the segments, logged the policy, and enforced nothing while the log
# grew. Neutralized back to `== 0`, which compiles and is what the code said.
run_guard "the cleaner agrees with itself about a negative limit" delete_cleaner.go   '	return c.Retention.Bytes <= 0 && c.Retention.Messages <= 0 && c.Retention.Age <= 0' '	return c.Retention.Bytes == 0 && c.Retention.Messages == 0 && c.Retention.Age == 0'   '^TestTheCleanerAgreesWithItselfAboutANegativeLimit$'

# CheckSplit disables rolling on `logRollTime == 0`, so a negative MaxSegmentAge
# reaches `timestamp()-firstWriteTime >= int64(logRollTime)`, true for anything a
# clock can produce -- every append rolls a new segment. Identical to the
# MaxSegmentBytes failure already in this table, one field away in Options.
# Neutralized by dropping the entry, which compiles.
run_guard "a negative segment age is refused, not rolled forever" commitlog.go   '		{"MaxSegmentAge", opts.MaxSegmentAge < 0, opts.MaxSegmentAge},' ''   '^TestNegativeOptionsAreRefused$'

# The table above is a hand-maintained enumeration of Options' numeric fields,
# and it was missing an entry twice in one day -- silently, because the option
# was accepted and the default arm swallowed it. The reflection test builds its
# cases from the STRUCT, so a missing entry is a failure at the point of adding
# the field. Neutralized by dropping the entry the reflection test has no
# special knowledge of, which is the exact shape of forgetting to add one.
run_guard "a missing negative-option entry is caught by reflection" commitlog.go   '		{"CompactMinAge", opts.CompactMinAge < 0, opts.CompactMinAge},' ''   '^TestEveryNumericOptionDecidesAboutNegatives$'

# concurrencyBudget defaults on `v <= 0`, so a negative reaches the arm that
# exists to catch a MISSING value and the caller silently gets 8 or 64. Needs a
# guard rather than a comment because it is reachable by following the docs: the
# sibling CoalesceBytes knobs sit in the same Options paragraph and that
# paragraph teaches that a negative is meaningful there. Neutralized by dropping
# the tier entry alone, which compiles and leaves the pair half-checked -- the
# state this was in before, and the one a reader skims past.
run_guard "a negative prefix-read concurrency is refused, not defaulted" commitlog.go   '		{"PrefixReadTierConcurrency", opts.PrefixReadTierConcurrency < 0, opts.PrefixReadTierConcurrency},' ''   '^TestNegativeOptionsAreRefused$'

# The other direction of the same republish. Building the published record from
# `want` lets a caller with NO identity publish an empty one, which renders as no
# identity line at all and erases the stamp -- manufacturing the unstamped copy
# the feature exists to prevent. Building it from `got` carries the stored
# identity by construction, so neither direction is reachable by forgetting to
# extend a condition. Neutralized to `want`, which compiles and is what the code
# said before.
run_guard "a stamp survives an open by a caller with no identity" descriptor.go   '	fresh := got' '	fresh := want'   '^TestAStampSurvivesAnOpenByACallerThatHasNoIdentity$'

# The same erase through the OTHER door. AdoptOptions takes the caller's whole
# record, so `fresh := got` above is not what runs -- one line has to put the
# stored identity back, and adopting is a statement about SETTINGS that must not
# reach this field at all. This started as a carry-over read on a branch that
# skipped the comparison; it is one assignment now because the branch starts from
# `got` like every other. Neutralized by dropping it, which compiles and is what
# the code did before the flags were split.
#
# Two tests, because there are two ways to be wrong here and one covers each: an
# absent identity ERASES the stamp, a present one OVERWRITES it while the open
# was being told the two disagree.
run_guard "adopting settings cannot touch the identity" descriptor.go   '		fresh = want
		fresh.Identity = got.Identity' '		fresh = want'   '^TestAdopting(WithNoIdentityKeepsTheStoredStamp|SettingsStillReportsAnIdentityConflict)$'


# The identity is the caller's opaque bytes and the descriptor is line-based, so
# hex is load-bearing rather than a formatting choice: raw bytes would let a
# caller's newline write a descriptor that does not parse back, turning a legal
# identity into an unopenable log. Neutralized to the raw string, which compiles
# and round-trips for every identity that happens to contain no separator.
run_guard "a client identity cannot break the descriptor format" descriptor.go   '		fmt.Fprintf(&b, "identity=%s\n", hex.EncodeToString(d.Identity))' '		fmt.Fprintf(&b, "identity=%s\n", string(d.Identity))'   '^TestAnIdentityWithFileFormatBytesRoundTrips$'

# renderDescriptor and set() enumerate the descriptor's fields by hand, in two
# places. Every other descriptor test goes through New and Options and so covers
# only the fields it happens to set; a field that persists NOWHERE is invisible
# to all of them. The three guards below are the three ways the pair rots, and
# they are registered separately because each produces a different failure:
# dropping a field from the writer loses it silently, dropping it from the
# reader makes the file unreadable by the build that wrote it, and the
# conditional identity line is a fourth mechanism again.
run_guard "every descriptor field is written" descriptor.go   '	fmt.Fprintf(&b, "max_segment_bytes=%d\n", d.MaxSegmentBytes)' '	_ = d.MaxSegmentBytes'   '^TestADescriptorRoundTripsEveryField$'

run_guard "every descriptor field is read back" descriptor.go   '	case "max_segment_bytes":' '	case "max_segment_bytes_unreachable":'   '^TestADescriptorRoundTripsEveryField$'

# describeDifference enumerates the same fields as enforced(), separately -- the
# third copy of the descriptor's field list in that file. A field in enforced()
# and not here is not a crash: the open is refused with ErrDescriptorMismatch and
# an EMPTY explanation, so the caller is told their options disagree with the log
# and not which knob. Neutralized by making one arm unreachable, which is exactly
# what forgetting to add one looks like.
run_guard "an enforced disagreement is named" descriptor.go   '	if d.CompactMinAge != other.CompactMinAge {' '	if false && d.CompactMinAge != other.CompactMinAge {'   '^TestEveryEnforcedDisagreementIsNamed$'

run_guard "a descriptor identity is written when it is set" descriptor.go   '	if len(d.Identity) > 0 {' '	if false {'   '^TestADescriptorRoundTripsEveryField$'

# An input a join did not rename over must leave WITH a link. Marked as left and
# carrying none is the retention case — reader, skip me, those records are gone —
# and taking that path here skips records sitting in the result. Neutralized by
# Delete alone, which sets `left` and no link, which is exactly the wrong half.
run_guard "a joined-away segment links to the result" clean_join.go   '		in.SupersededBy(joined)' '		in.left = true'   '^TestAJoinCarriesEveryRecordOfTheRun$'

# A run never crosses a tier boundary: a join is an optimisation, and one that
# copies bytes between stores is not one. The planner is where that is decided.
run_guard "a join run never crosses a tier boundary" clean_join.go   '		if open && cur.tiered == tiered && cur.tier == tier && cur.bytes+size <= cap {' '		if open && cur.bytes+size <= cap {'   '^TestPlanJoinsGroupsAdjacentSegmentsWithinTheCap$'

# A segment that cannot be joined ENDS the run before it rather than being
# skipped: a run is adjacent by definition, and jumping over one would produce a
# segment whose offset range CONTAINS records it does not hold — which
# findSegment, bounding only from above, would resolve into and find nothing.
run_guard "an unjoinable segment breaks the run" clean_join.go   '		if cap <= 0 || size >= cap {
			flush()
			continue
		}' '		if cap <= 0 || size >= cap {
			continue
		}'   '^TestPlanJoinsGroupsAdjacentSegmentsWithinTheCap$'

# Retiring a joined-away input takes it OUT of the tier, which is what stops
# tierState reporting it. Neutralized by leaving the fields set, which looks
# harmless -- the segment is marked left and linked, and the pass splices it away
# at the end. It is not: a segment stays in l.segments until that splice, so the
# NEXT run's commit rebuilds the manifest from a view that still contains this
# one and republishes an entry for objects already queued for reclamation.
run_guard "a retired join input leaves the tier" segment.go   '	s.store = nil
	s.storeKey, s.indexKey, s.blocksKey = "", "", ""' '	_ = s.storeKey'   '^TestATieredJoinCommitsInOneManifestWrite$'

# A joined-away tiered input's objects are QUEUED, not deleted. Neutralized into
# the call that reads as the obvious way to retire a segment and is the one thing
# this path must not do: Delete on an offloaded segment goes straight to
# store.Delete, and a join holds every input's backing open until after the
# install, so the objects it absorbs are precisely the ones something may still
# be reading.
run_guard "a joined-away tiered input is queued, not deleted" clean_join.go   '		superseded = append(superseded, in.retireIntoJoin(first)...)' '		in.SupersededBy(first)
		_ = in.Delete()'   '^TestATieredJoinQueuesItsInputsObjectsRatherThanDeletingThem$'

# A tiered run is refused in a store this log does not own. Neutralized by
# dropping the ownership half and keeping the wiring half, which is the reading
# that looks equivalent -- TierJoinBelow already has to name the tier for a run
# to be planned. It is not equivalent: absence refuses only the callers who did
# not ask, and this refuses the one who did.
run_guard "a join refuses a tier this log does not own" clean_join.go   '	return t.writable != nil && t.commit != nil && t.writable(tier)' '	return t.writable != nil && t.commit != nil'   '^TestATieredJoinRefusesATierThisLogDoesNotOwn$'

# The tiered commit names the JOINED extent. Neutralized to the first input's own
# span, which is what a manifest write that retired the run's other inputs before
# the result could cover them would publish: every entry present and consistent,
# and every record above the first input named by nothing.
run_guard "a tiered join commits the joined extent" clean_join.go   '	if err := tj.commit(retired, meta.tierObject(first.BaseOffset, tier)); err != nil {' '	mutantEntry := meta.tierObject(first.BaseOffset, tier)
	mutantEntry.LastOffset = mutantEntry.FirstOffset
	if err := tj.commit(retired, mutantEntry); err != nil {'   '^TestATieredJoinCommitsInOneManifestWrite$'

# A join that could not commit hands back NO reclaim entries. Neutralized to the
# reading that looks like careful bookkeeping -- the upload produced them, so
# pass them on -- and is the one that deletes live data. They name the first
# input's CURRENT objects, and they only stop being current when swapReplacement
# repoints the segment away from them. drainReclaim's safety rests on "for a
# superseded backing, refs can only fall", which holds only for entries a swap
# put there; nothing swapped here, so a refcount of zero is an ordinary lull and
# the delete lands on the object the log is reading.
run_guard "a join that cannot commit queues nothing" clean_join.go   '		return nil, nil, errors.Wrapf(err, "commit joined run at %d", first.BaseOffset)' '		return nil, superseded, errors.Wrapf(err, "commit joined run at %d", first.BaseOffset)'   '^TestATieredJoinThatCannotCommitQueuesNothing$'

# ---- tiered rewrite ----

# A rewrite publishes its pending entry under the segment's OWN tier. Neutralized
# back to the hard-coded defaultTierName that shipped, which is not a misfiling:
# the override is keyed by base offset, so it CONSUMES the correct tierState
# entry, and the tier's manifest goes out naming neither the old objects nor the
# new. The end-of-pass republish rebuilds from tierState and repairs it, so the
# test has to watch the manifests the pass publishes along the way rather than
# the one it settles on -- and every other tiered test misses it outright,
# because oneTier names its tier the very thing that was hard-coded.
# Anchored on the ASSIGNMENT, not the call: swapping the argument would leave
# segTier declared and unused, and the harness would report a build error instead
# of an uncovered guard.
run_guard "a rewrite publishes under its own tier" compact_cleaner.go   '		segTier := seg.tier' '		segTier := defaultTierName'   '^TestNoManifestAPassPublishesEverDropsALiveSegment$'

# The digest-planned read calls a damaged segment damaged. Both arms guarded,
# because they were ONE `errors.Wrapf(err, ...)` before and each is neutralized
# back to exactly that -- a guard on one alone would leave the other free to
# regress to the shape it just came from.
#
# Neutralized to a wrap that still compiles and still reports an error, which is
# the point: the read fails either way, so nothing goes red on the strength of
# failing. What is lost is only the SENTINEL, and with it the one thing a replica
# uses to tell "these bytes are damaged, copy from a peer" apart from a failure
# worth retrying.
#
# The EOF arm is the one that shipped wrong. Every other scan loop in the package
# runs to the end of a segment, so io.EOF is how it stops; this one stops when it
# has collected what the digest promised, so EOF means those records are not
# there. Damage arriving as the ordinary end-of-file value.
run_guard "a prefix read that runs out of segment says so" prefix_read.go   $'				return nil, fmt.Errorf(
					"%w: prefix read reached the end of segment %d before offset %d, which its digest names",
					ErrSegmentUnreadable, seg.BaseOffset, run.offs[i])'   $'				return nil, errors.Wrapf(err,
					"prefix read reached the end of segment %d before offset %d",
					seg.BaseOffset, run.offs[i])'   '^TestAPrefixReadReportsADamagedSegmentAsUnreadable$'
# A caller's store may wrap the io.EOF it returns. SegmentStore is implemented
# OUTSIDE commitlog, and its own doc tells implementers that ErrObjectNotFound
# may be wrapped -- so an implementation that wraps everything is following the
# interface, not abusing it. Neutralized to the `==` that shipped, which skips
# the short-read arm for exactly those stores: a buffer holding valid bytes is
# discarded and a hard error returned in its place.
#
# Anchored on refill's condition rather than the sibling in storeBacking.ReadAt.
# That one is changed for consistency and its comment says so, but the error it
# sees can only be commitlog's own bare io.EOF today, so no test asserts it and a
# guard there would be neutralizing a line nothing reaches.
run_guard "a store may wrap the io.EOF it returns" segment_store.go   '	if err != nil && !(errors.Is(err, io.EOF) && nread > 0) {'   '	if err != nil && !(err == io.EOF && nread > 0) {'   '^TestAStoreMayWrapTheIoEOFItReturns$'
run_guard "a prefix read that cannot parse a frame says so" prefix_read.go   $'			return nil, fmt.Errorf("%w: prefix read of segment %d at offset %d: %w",
				ErrSegmentUnreadable, seg.BaseOffset, run.offs[i], err)'   $'			return nil, errors.Wrapf(err, "prefix read of segment %d at offset %d",
				seg.BaseOffset, run.offs[i])'   '^TestAPrefixReadReportsAnUnparseableFrameAsUnreadable$'

# A segment's record count is READ from a stored field, never derived from the
# distance between its first and last offset. Neutralized back to that span,
# which is the code this replaced and which still compiles. MaxLogMessages is a
# ceiling on a running total, so the span's overstatement on a compacted segment
# makes the retention walk delete MORE than it was asked to.
run_guard "a record count is stored, not derived from the offset span" segment.go   $'	if s.blockMode && !s.blocksPending {
		return sumBlockRecords(s.blocks)
	}'   $'	if s.lastOffset >= 0 {
		return s.lastOffset - s.firstOffset + 1
	}'   '^TestACompactedLogCountsItsRecordsRatherThanItsOffsetSpan$'

# The block header CARRIES the count. Neutralized to a constant 1 rather than to
# 0, because a 0 is refused by parseBlockHeader (its own guard, below) and the
# segment would fail to open — every test would then go red for the wrong
# reason. A 1 is a header that parses and undercounts every multi-record block.
run_guard "a block header records how many messages it holds" block.go   '	encoding.PutUint32(hdr[11:], records)'   '	encoding.PutUint32(hdr[11:], 1)'   '^TestACompactedLogCountsItsRecordsRatherThanItsOffsetSpan$'

# And so does the block table, which is what a reopen and a tiered read consult
# instead of walking the object. Same constant, for the same reason.
run_guard "a block table entry carries its block's record count" block_table.go   '		encoding.PutUint32(buf[at+9:], uint32(b.records))'   '		encoding.PutUint32(buf[at+9:], 1)'   '^TestABlockTableRoundTripsItsDerivedStarts$'

# A count of zero is a field nobody wrote, in both formats, and is refused rather
# than read as "this block is empty". Worth a guard at each site because the
# direction is the opposite failure to the offset span's and just as silent: a
# count that reads LOW makes a segment nothing can trim.
run_guard "a block header claiming no records is refused" block.go   '	if r := encoding.Uint32(hdr[11:]); r == 0 {'   '	if r := encoding.Uint32(hdr[11:]); r == 1<<31 {'   '^TestABlockHeaderClaimingNoRecordsIsRefused$'

# The refusal above is one claim; which ERROR it is, is another, and it is the
# one a caller acts on. ErrBlockFormat means "another build wrote this store,
# stop" and is probed before anything is touched — so filing damage under it
# sends an operator hunting a build mismatch that was never involved. This
# refusal shipped wrapping it, and the message said so: "unsupported block
# format version: block header claims no records", which reaching the check had
# already disproved. Neutralizing puts that back.
run_guard "a zero record count is damage, not a format version" block.go   '		return 0, 0, 0, 0, fmt.Errorf("%w: block header claims no records",
			ErrSegmentUnreadable)'   '		return 0, 0, 0, 0, fmt.Errorf("%w: block header claims no records", ErrBlockFormat)'   '^TestABlockHeaderClaimingNoRecordsIsRefused$'

run_guard "a block table entry claiming no records is refused" block_table.go   '		if records == 0 {'   '		if records < 0 {'   '^TestADamagedBlockTableIsRefused$'

# The manifest entry and the block table must agree about the count. The fetch is
# the moment a tiered segment stops answering from one and starts answering from
# the other, so without the check a segment's record count would CHANGE the first
# time anybody read it.
run_guard "a block table must agree with the manifest about the record count" segment.go   '	if got := sumBlockRecords(blocks); got != s.records {'   '	if got := sumBlockRecords(blocks); false {'   '^TestABlockTableThatDisagreesWithTheManifestCountIsRefused$'

# The manifest CARRIES the count, which is what lets retention measure a cold
# tier without fetching a block table. The anchor takes in the two lines above it
# because offloadMetaLocked has a byte-identical Records line, and apply_edit
# refuses an ambiguous match rather than neutralizing whichever it finds first.
run_guard "an offloaded segment publishes its record count" segment.go   $'		PhysPosition:   size,
		BlockMode:      s.blockMode,
		Records:        s.messageCountLocked(),'   $'		PhysPosition:   size,
		BlockMode:      s.blockMode,
		Records:        0,'   '^TestAnHonestlySizedBlockTableStillLoads$'

# The THIRD arm of the same rule, and the one the other guard cannot reach: a
# segment with no index and no resident table answers from the manifest entry.
# That is the state a cold tier is in, so this is the arm tier retention runs
# through. Neutralized to the span for that arm alone, which leaves the two
# resident authorities intact -- a guard on the whole function would have been
# satisfied by either.
run_guard "a cold tiered segment counts from its manifest entry" segment.go   $'	return s.records
}'   $'	return s.lastOffset - s.firstOffset + 1
}'   '^TestATieredCompactedLogReportsItsRecordCountFromTheManifest$'

# A tiered log stamps its OWN DIRECTORY as well as its tiers. Neutralized to the
# either/or that shipped: local only when there is no store to publish to.
#
# That form still compiles and reads as reasonable -- the descriptor lives where
# the data lives -- and it leaves a broker's local copy of a tiered partition
# unable to say what it is. InspectIdentity answers ErrNoLog for such a
# directory, which is the answer that PERMITS deletion, so the identity mechanism
# was switched off for exactly the logs whose data outlives the directory.
run_guard "a tiered log stamps its own directory too" descriptor.go   $'	if err := writeDescriptor(opts.Path, d); err != nil {
		return err
	}'   $'	if len(opts.Tiers) == 0 {
		return writeDescriptor(opts.Path, d)
	}'   '^TestInspectIdentityReadsATieredLogsLocalCopy$'

# The manifest version moved when Records was added to it. Neutralized by
# putting it back to 3, which is what shipping the field without the bump
# looked like: everything compiles, every round trip through a manifest this
# build wrote is fine, and a manifest from the release before answers zero
# records for every segment it names.
#
# Anchored on the constant rather than on the reader's comparison, because the
# comparison is already correct -- it refuses anything that is not
# manifestVersion. The defect was never in the check, it was that the number
# the check defends did not move when the layout under it did.
run_guard "the manifest version moved with the record count" manifest.go   'const manifestVersion = 5'   'const manifestVersion = 3'   '^TestTheManifestLayoutBeforeRecordsIsRefused$'
run_guard "the manifest version moved with the end offset" manifest.go   'const manifestVersion = 5'   'const manifestVersion = 4'   '^TestTheManifestLayoutBeforeEndOffsetIsRefused$'

# A store-backed log will not open without its store. Neutralized by deleting
# the refusal outright, which is the state #295 left the package in: the rule
# had never been written down, so writing the local descriptor removed it and
# every test stayed green until a full suite ran.
run_guard "a store-backed log refuses to open with no store" descriptor.go   $'	if got.Tiered && len(opts.Tiers) == 0 {'   $'	if false {'   '^TestATieredLogRefusesToOpenWithoutItsStore$'

# ...and the refusal is NOT adoptable, which is a separate claim needing a
# separate guard: neutralizing the whole check above leaves both subtests red,
# so it cannot tell whether the AdoptOptions arm is covered on its own.
#
# The neutralized form is the plausible wrong version, not a nonsense one --
# treating "where the bytes are" as an ordinary enforced setting a caller may
# overrule. That is the shape the old behaviour actually had, since the refusal
# it replaced came from the missing-descriptor branch AdoptOptions is allowed
# through. durable_streams adopts on every open, so that version would be no
# check at all for the caller most exposed to it.
run_guard "the store-backed refusal is not adoptable" descriptor.go   $'	if got.Tiered && len(opts.Tiers) == 0 {'   $'	if !opts.AdoptOptions && got.Tiered && len(opts.Tiers) == 0 {'   '^TestATieredLogRefusesToOpenWithoutItsStore$/^with_adoption$'

# Building a reader on a dead log names the LOG, not the segment. Reported by
# sqlcdc against v0.88.0 with the symptom that makes it legible: an operator died
# on "new reader: segment has been closed" and its four retries took 521us, 0s,
# 0s, 0s. A permanent state was wearing the transient spelling, so the caller's
# backoff had nothing to back off from.
#
# Two arms, one guard each, because they read different state -- IsDeleted is a
# mutex-guarded bool and IsClosed is a channel -- and one guard would be
# satisfied by whichever the runtime reached first while the other returned
# anything at all.
#
# Checked when these were written: with BOTH arms neutralized the remaining
# `if !segmentSwapped(err)` still compiles and TestBuildingAReaderOnALiveLogStill
# Works still passes, so these measure the translation rather than a constructor
# that has started refusing everything.
run_guard "a reader built on a deleted log names the log" reader.go   $'		if l.IsDeleted() {'   $'		if false {'   '^TestBuildingAReaderOnADeadLogNamesTheLogNotTheSegment$/^deleted$'

run_guard "a reader built on a closed log names the log" reader.go   $'		if l.IsClosed() {'   $'		if false {'   '^TestBuildingAReaderOnADeadLogNamesTheLogNotTheSegment$/^closed$'

# The four arms of classifyReadError, one guard each.
#
# These were unfalsifiable until the classifier was split out of readOne and
# ReadMessageMetadata. Fused, the only way to reach them was to race a compaction
# swap in, and the swap arm in particular could not be falsified at all: the
# retry it selects makes the failure it just classified go away before anything
# observes the classification. Deleting it left a seven-second three-goroutine
# soak green. Split, each arm is a subtest that answers in hundredths of a
# second, so these guards are deterministic rather than window-dependent.
#
# One guard per arm, and each names its own subtest, because the arms are ORDERED
# and a single guard would be satisfied by whichever fired first. The order is
# itself under test: Delete closes as part of deleting, so the deleted arm has to
# be reached before the closed one or a deleted log reports itself merely closed.
run_guard "a deleted log outranks the read error" reader.go   $'	if r.log.IsDeleted() {
		return readerLogDeleted
	}'   $'	if false {
		return readerLogDeleted
	}'   '^TestAFailedReadIsClassifiedByWhatItMeans$/^deleted$'

run_guard "a closed log outranks the read error" reader.go   $'	if r.log.IsClosed() {
		return readerLogClosed
	}'   $'	if false {
		return readerLogClosed
	}'   '^TestAFailedReadIsClassifiedByWhatItMeans$/^closed$'

# Both halves of the readonly arm matter: neutralizing the whole condition makes
# the readonly subtest red, and the subtest also asserts the sentinel ALONE on a
# writable log is not a readonly log -- so the `&& r.log.IsReadonly()` half is
# covered by the same test rather than left to the guard.
run_guard "a readonly log is named only when it is readonly" reader.go   $'	if errors.Is(err, ErrCommitLogReadonly) && r.log.IsReadonly() {
		return readerLogReadonly
	}'   $'	if false {
		return readerLogReadonly
	}'   '^TestAFailedReadIsClassifiedByWhatItMeans$/^readonly$'

# The one the soak could not see. Neutralized, a compaction swap becomes a hard
# read failure for a record sitting on disk in the replacement.
run_guard "a swap sends the reader back to resolve" reader.go   $'	if errors.Is(err, ErrSegmentReplaced) {
		return readerReresolve
	}'   $'	if false {
		return readerReresolve
	}'   '^TestAFailedReadIsClassifiedByWhatItMeans$/^reresolve$'

# The replication fetch answers it the same way. ReadMessageSet's resolve loop
# grew the identical pair on newSourceReader's reasoning, and reasoning is not
# coverage: its end-to-end test asserted only that no error appeared, so both
# arms sat behind a recovery that never let them be observed. Same split, for
# the same reason the reader's pair is split.
#
# Checked when these were written: neutralized ONE at a time each turns red only
# its own subtest, so neither hides behind the other in the ordered check -- the
# deleted arm's mutation reports "commit log was closed", which is why the order
# is load-bearing and not stylistic. Neutralized BOTH, the loop still compiles
# and TestReadMessageSetRoundTripsIntoAnotherLog,
# TestReadMessageSetIncludesRecordsAboveTheHighWatermark and both compaction-swap
# tests still pass, so these measure the translation and not a fetch that has
# started refusing everything.
run_guard "a replication fetch on a deleted log names the log" commitlog.go   $'		if l.IsDeleted() {'   $'		if false {'   '^TestAReplicationFetchOnADeadLogNamesTheLogNotTheSegment$/^deleted$'

# The `if` line alone is NOT unique any more: the timestamp guard below is the
# same text one tab deeper, and this pattern is a SUBSTRING of that one. Matching
# is by substring, not by whole line, so two tabs sit inside three and apply_edit
# refused with "matches more than one place" the moment the timestamp arm landed.
# It refused rather than neutralizing the wrong arm, which is the only reason this
# was a SKIP and not a guard quietly reporting on code it never touched.
#
# Narrowed with the return line, which differs where the `if` does not -- `nil`
# here, `0` in the timestamp arm, because one returns a byte slice and the other
# an offset. Indentation is NOT a discriminator; do not reach for it next time.
run_guard "a replication fetch on a closed log names the log" commitlog.go   $'		if l.IsClosed() {\n			return ErrCommitLogClosed'   $'		if false {\n			return ErrCommitLogClosed'   '^TestAReplicationFetchOnADeadLogNamesTheLogNotTheSegment$/^closed$'

# And the timestamp door, which is the fifth path the same defect reached. Both
# public lookups route through earliestOffsetAfterTimestampLocked, so the pair is
# guarded once there rather than at each entry point -- the test drives both.
#
# NOTE the anchors are THREE tabs where the fetch's pair above is two: all four
# lines are otherwise identical, and it is the indentation alone that keeps each
# anchor resolving to exactly one line in this file. A reindent of either block
# makes two guards ambiguous at once; guardcheck fails loudly on that rather than
# silently guarding the wrong arm, but the fix is to re-anchor, not to reindent.
#
# Checked when these were written: neutralized ONE at a time each turns red only
# its own subtest, across BOTH entry points -- and the deleted arm's mutation
# makes a deleted log answer "commit log was closed", so the order is
# load-bearing here for the same reason it is in the fetch.
run_guard "a timestamp lookup on a deleted log names the log" commitlog.go   $'			if l.deleted {'   $'			if false {'   '^TestATimestampLookupOnADeadLogNamesTheLogNotTheSegment$/^EarliestOffsetAfterTimestamp$/^deleted$'

run_guard "a timestamp lookup on a closed log names the log" commitlog.go   $'			if l.IsClosed() {'   $'			if false {'   '^TestATimestampLookupOnADeadLogNamesTheLogNotTheSegment$/^EarliestOffsetAfterTimestamp$/^closed$'

# A Follow reader at exactly the next offset parks at the tail. Without the arm
# the lookup falls through to the refusal every other above-tail start gets.
run_guard "a follow reader at the next offset parks" reader.go   $'		case next == offset:
			seg = active'   $'		case false:
			seg = active'   '^TestAFollowReaderAtTheNextOffsetParksInsteadOfFailing$'

# The message-set parse and the check behind it. The parse stops at a frame the
# bytes cannot hold rather than slicing past the end; the check refuses a set
# the frames do not tile. Each is falsified on its own: without the parse guard
# the test panics, without the tiling check a prefix of the set is written.
run_guard "the frame parse stops at a frame the bytes cannot hold" message_set.go   $'		if size < 0 || int(size) > len(ms)-msgSetHeaderLen {'   $'		if false {'   '^TestAMessageSetCutInsideAFrameIsRefusedNotPanicked$'

run_guard "an appended set is tiled by whole frames" commitlog.go   $'framed != int64(setLen) {'   $'false && framed != int64(setLen) {'   '^TestAMessageSetCutInsideAFrameIsRefusedNotPanicked$'

# AppendBlock's own refusals, beyond the ones it shares with AppendMessageSet.
run_guard "an appended block's length matches its header" block_replication.go   $'len(b.Data) != want {'   $'false && len(b.Data) != want {'   '^TestAppendBlockRefusalsWriteNothing$'

run_guard "an appended block's record count matches its payload" block_replication.go   $'	if len(entries) != int(records) {'   $'	if false && len(entries) != int(records) {'   '^TestAppendBlockRefusalsWriteNothing$'

run_guard "an appended block's decoded length matches its header" block_replication.go   $'	if len(logical) != int(uLen) {'   $'	if false && len(logical) != int(uLen) {'   '^TestAppendBlockRefusalsWriteNothing$'

# A raw destination takes the block's framing. Without the arm WriteBlock enters
# a block into a segment that has no block layout.
run_guard "a raw segment takes a block's framing" block_replication.go   $'	if !segment.BlockMode() {'   $'	if false {'   '^TestBlocksAcrossALegacySegmentAtEitherEnd$'

# ReadBlocks hands the first unit back whole however small the budget.
run_guard "a block read returns its first unit whole" block_replication.go   $'		if (len(head) > 0 || len(blocks) > 0) && b.physLen > int64(budget) {'   $'		if b.physLen > int64(budget) {'   '^TestReadBlocksReturnsTheFirstUnitWholeAndNothingPartial$'

# ReadBlocks asks the index before findEntry, because findEntry decodes the
# block it lands in. Without the arm the tiered read decodes and the damaged
# payload stops it.
run_guard "a block read at an anchor does not decode" block_replication.go   $'		if a.Offset < offset {'   $'		if true {'   '^TestReadBlocksOverATieredSegmentIssuesNoDecode$'

# ReadBlocksThrough: nothing above the bound, in any unit. A block straddling
# it is withheld whole, the head and a codec-less log are cut by frame, and an
# offset above it answers before the segment lookup can refuse it.
run_guard "a capped block read withholds a straddling block" block_replication.go   $'		if last > through {'   $'		if false {'   '^TestReadBlocksThroughWithholdsABlockThatStraddlesTheBound$'
run_guard "a capped block read cuts the head by frame" block_replication.go   $'		head = framesThrough(whole, through)'   $'		head = whole'   '^TestReadBlocksThroughCutsTheHeadAtTheBound$'
run_guard "a capped read of a codec-less log cuts by frame" block_replication.go   $'		return framesThrough(head, through), nil, err'   $'		return head, nil, err'   '^TestReadBlocksThroughCutsALogWithNoCodec$'
run_guard "a frame cut stops at the first frame above the bound" block_replication.go   $'		if e.Offset > through {'   $'		if false {'   '^TestReadBlocksThroughCutsTheHeadAtTheBound$'
run_guard "a capped block read above its bound returns nothing" block_replication.go   $'	if offset > through {'   $'	if false {'   '^TestReadBlocksThroughAnswersAnOffsetAboveTheBoundWithNothing$'

# The restamping appends. Each frame is checked, restamped and resealed on a
# copy; a version-3 block has its header rewritten and the synthesized framing
# follows it, so a later epoch opens in this log's history.
run_guard "a restamp rewrites each frame's epoch" block_replication.go   $'		encoding.PutUint64(hdr[leaderEpochPos:], epoch)'   $'		_ = epoch'   '^TestARestampedMessageSetCarriesOnlyThisLogsEpoch$'
run_guard "a restamp reseals each frame's header" block_replication.go   $'		encoding.PutUint32(hdr[headerCrcPos:], headerCrc(hdr))'   $'		_ = hdr'   '^TestARestampedMessageSetCarriesOnlyThisLogsEpoch$'
run_guard "a restamp copies the caller's set" block_replication.go   $'	out := bytes.Clone(ms)'   $'	out := ms'   '^TestARestampedMessageSetCarriesOnlyThisLogsEpoch$'
run_guard "a restamp refuses a damaged header" block_replication.go   $'		if storedHeaderCrc(hdr) != headerCrc(hdr) {'   $'		if false {'   '^TestARestampRefusesAnOlderEpochAndADamagedHeader$'
run_guard "a restamp refuses an older epoch" block_replication.go   $'	if last := l.leaderEpochCache.LastLeaderEpoch(); epoch < last {'   $'	if last := l.leaderEpochCache.LastLeaderEpoch(); epoch < last && false {'   '^TestARestampRefusesAnOlderEpochAndADamagedHeader$'
run_guard "a restamped v3 block's header carries the epoch" block_replication.go   $'		if err := blockv3.Rewrite(data, h.BaseOffset, epoch, h.BaseTimestamp); err != nil {'   $'		if err := blockv3.Rewrite(data, h.BaseOffset, h.LeaderEpoch, h.BaseTimestamp); err != nil {'   '^TestARestampedBlockCarriesOnlyThisLogsEpoch$'
run_guard "a restamped v3 block's framing carries the epoch" block_replication.go   $'		h.LeaderEpoch = epoch'   $'		_ = epoch'   '^TestARestampedBlockCarriesOnlyThisLogsEpoch$'
run_guard "a restamp copies the caller's v3 block" block_replication.go   $'		data := bytes.Clone(b.Data)'   $'		data := b.Data'   '^TestARestampedBlockCarriesOnlyThisLogsEpoch$'

# Version-3 blocks at open. A payload the file does not hold in full is a torn
# tail and ends the walk; a payload that is all there and does not decode is
# damage and refuses the open. Each arm is falsified on its own subtest.
run_guard "a torn version-3 payload ends the walk" segment.go   $'	if phys+physLen > size {
		return blockRef{}, true, nil
	}
	raw := make([]byte, physLen)'   $'	raw := make([]byte, physLen)'   '^TestATornVersion3TailIsDiscardedAndADamagedOneRefused$/^cut_inside_the_payload$'

run_guard "a damaged version-3 block refuses the open" segment.go   $'	framing, err := decodeV3Block(raw, nil)
	if err != nil {
		return blockRef{}, false, err
	}'   $'	framing, err := decodeV3Block(raw, nil)
	if err != nil {
		return blockRef{}, true, nil
	}'   '^TestATornVersion3TailIsDiscardedAndADamagedOneRefused$/^payload_damaged$'

# The block table refuses a format byte this build does not read, zero included.
run_guard "a block table entry names a format this build reads" block_table.go   $'		if version != BlockFormatVersion && version != blockv3.Version {'   $'		if false && version != BlockFormatVersion && version != blockv3.Version {'   '^TestTheBlockTableCarriesEachBlocksFormat$'

# A record has identity only when all three identity headers are present and
# sized; without the check every record claims one.
run_guard "identity needs all three headers" blockv3_read.go   $'	if !hasPID || !hasEpoch || !hasSeq || len(p) != 8 || len(e) != 4 || len(s) != 4 {'   $'	if false && (!hasPID || !hasEpoch || !hasSeq || len(p) != 8 || len(e) != 4 || len(s) != 4) {'   '^TestAVersion3BlockReadsAsItsRecords$'

# AppendBatch's refusals. A batch under version 3 is one block, so it is one
# timestamp, one epoch and one kind; the identity header names are the log's
# under either format.
run_guard "a batch identity header is refused" append_batch.go   $'			if _, taken := m.Headers[k]; taken {'   $'			if _, taken := m.Headers[k]; false && taken {'   '^TestAppendBatchRefusalsWriteNothing$'

run_guard "a batch carries one timestamp" append_batch.go   $'		if m.Timestamp != 0 && stamp != 0 && m.Timestamp != stamp {'   $'		if false && m.Timestamp != stamp {'   '^TestAppendBatchRefusalsWriteNothing$'

run_guard "a batch carries one epoch" append_batch.go   $'		if m.LeaderEpoch != epoch {'   $'		if false && m.LeaderEpoch != epoch {'   '^TestAppendBatchRefusalsWriteNothing$'

run_guard "a batch is control or data, not both" append_batch.go   $'		if (m.Attributes&AttrControl != 0) != control {'   $'		if false && (m.Attributes&AttrControl != 0) != control {'   '^TestAppendBatchRefusalsWriteNothing$'

# A zero BatchMeta under version 3 is a STRIPPED block; without the flag its
# records read back as producer 0's.
run_guard "a zero BatchMeta writes a stripped block" append_batch.go   $'		h.Flags |= blockv3.FlagStripped'   $'		h.Flags |= 0'   '^TestAZeroBatchMetaIsAnIdentitylessBatch$'

# Under version 2 the identity goes on each record as headers; a sequence that
# is not by index reads back as a different batch.
run_guard "a version-2 batch stamps the sequence by index" append_batch.go   $'		headers[hdrSequence] = be32(uint32(meta.BaseSequence + int32(i)))'   $'		headers[hdrSequence] = be32(0)'   '^TestAppendBatchReadsTheSameUnderEitherFormat$'

# AppendPreframed's refusals, and the rewrite that makes the block the log's.
run_guard "an identity-bearing block is sequence-by-index" append_batch.go   $'			if r.OffsetDelta != uint32(i) {'   $'			if false && r.OffsetDelta != uint32(i) {'   '^TestAppendPreframedRefusalsWriteNothing$'

run_guard "a block's transactional flag agrees with its nonce" append_batch.go   $'	if (h.Flags&blockv3.FlagTransactional != 0) != (h.TxNonce != 0) {'   $'	if false && (h.Flags&blockv3.FlagTransactional != 0) != (h.TxNonce != 0) {'   '^TestAppendPreframedRefusalsWriteNothing$'

run_guard "a version-2 log takes no pre-framed block" append_batch.go   $'	if l.BlockFormat != blockv3.Version {
		return nil, errors.Wrapf(ErrMessageSetRefused,'   $'	if false {
		return nil, errors.Wrapf(ErrMessageSetRefused,'   '^TestAppendPreframedRefusalsWriteNothing$'

run_guard "a pre-framed block is rewritten to the tail" append_batch.go   $'	if err := blockv3.Rewrite(block, h.BaseOffset, h.LeaderEpoch, h.BaseTimestamp); err != nil {'   $'	if err := blockv3.Rewrite(block, 9_000, 77, 5); err != nil {'   '^TestAppendPreframedRewritesOnlyTheHeader$'

# The option: validated at open, and under version 3 a codec-less segment is
# still block-framed, or the batch has nowhere to be a block.
run_guard "the block format option is validated" commitlog.go   $'		return nil, errors.Wrapf(ErrInvalidOptions, "unknown block format %d", opts.BlockFormat)'   $'		opts.BlockFormat = BlockFormatVersion'   '^TestBlockFormatIsValidatedAtOpen$'

run_guard "a version-3 log with no codec is block-framed" segment.go   $'		s.blockMode = s.codec != compress.None || s.format == blockv3.Version'   $'		s.blockMode = s.codec != compress.None'   '^TestVersion3WithNoCodecIsBlockFramed$'

# The inspector decodes a version-3 block as its framing; without the arm it
# decompresses the payload as if it were version 2 and walks records.
run_guard "the inspector walks version-3 blocks" inspect.go   $'		if info.Version == blockv3.Version {
			// The framing a version-3 block decodes to'   $'		if false {
			// The framing a version-3 block decodes to'   '^TestVersion3WithNoCodecIsBlockFramed$'

# The block-aware rewrite. An identity-bearing or control version-3 block that
# the pass keeps whole is copied verbatim; one it does not keep whole has its
# survivors isolated between two flushes; consolidation schedules on the
# blocks it may merge, and what may merge is decided by the flags, which the
# block table and both open paths carry.
run_guard "a whole identity-bearing block passes a rewrite verbatim" compact_cleaner.go   $'		if whole(frames) && bw.seg.BlockMode() {'   $'		if false {'   '^TestACleanCarriesIdentityBearingBlocksWhole$'

run_guard "a control block's survivors are kept apart" compact_cleaner.go   $'		for _, ms := range frames {
			if err := keep(ms); err != nil {
				return err
			}
		}
		if control {'   $'		for _, ms := range frames {
			if err := keep(ms); err != nil {
				return err
			}
		}
		if control && false {'   '^TestACleanCarriesIdentityBearingBlocksWhole$'

run_guard "an identity-bearing or control block is not mergeable" block.go   $'	return b.version != blockv3.Version ||
		(b.flags&blockv3.FlagStripped != 0 && b.flags&blockv3.FlagControl == 0)'   $'	return true || b.version != blockv3.Version'   '^TestAConsolidationMergesStrippedBlocksOnly$'

run_guard "consolidation schedules on mergeable blocks" segment.go   $'		if b.mergeable() {
			mergeable++'   $'		if b.mergeable() || true {
			mergeable++'   '^TestAConsolidationMergesStrippedBlocksOnly$'

run_guard "a written block's flags reach its ref" segment.go   $'		flags = h.Flags'   $'		flags = h.Flags &^ 0xff'   '^TestAConsolidationMergesStrippedBlocksOnly$'

run_guard "a walked block's flags reach its ref" segment.go   $'		flags:        h.Flags,'   $'		flags:        0,'   '^TestBlockFlagsSurviveAReopen$/^walk=true$'

run_guard "the block table writes each block's flags" block_table.go   $'			buf[at+14] = b.flags'   $'			buf[at+14] = 0'   '^TestTheBlockTableCarriesEachBlocksFormat$'

run_guard "the block table reads each block's flags" block_table.go   $'			version, flags = body[at+13], body[at+14]'   $'			version, flags = body[at+13], 0'   '^TestTheBlockTableCarriesEachBlocksFormat$'

# AppendBlock's version-3 arm. Without it a version-3 block reaches the
# version-2 header parse and is refused as another build's.
run_guard "a replicated version-3 block is stored as it is" block_replication.go   $'	if len(b.Data) > 1 && b.Data[0] == blockMagic && b.Data[1] == blockv3.Version {'   $'	if false && b.Data[1] == blockv3.Version {'   '^TestAVersion3LogReplicatesByteForByte$'

# The strip-only pass. Without the arm a non-compacted log's strip spec falls
# through to plain consolidation and every identity survives; without the
# drop reset the pass compacts a log that asked for no compaction.
run_guard "a strip spec runs on a log without compaction" clean.go   $'	if l.Compact || stripOnly {'   $'	if l.Compact || (stripOnly && false) {'   '^TestAStripOnlyPassOnANonCompactedLog$'

run_guard "a strip on a log without compaction is opt-in" clean.go   $'	stripOnly := !l.Compact && spec.StripUncompacted && spec.StripBelow > 0'   $'	stripOnly := !l.Compact && (spec.StripUncompacted || true) && spec.StripBelow > 0'   '^TestAStripOnlyPassOnANonCompactedLog$'

# ---- shared tier: followers and takeovers ----
#
# A follower holds segments over the owner's objects. Every path that drops a
# segment must leave those objects alone, every swap must stay within what the
# follower has committed, and a new owner must neither drop nor re-upload what
# its predecessor published.
run_guard "a follower drops a segment without its objects" tier_state.go   $'\t\treturn s.deleteLocal()'   $'\t\treturn s.Delete()'   '^TestAFollowerNeverDeletesTheOwnersObjects$'
run_guard "a reopen seals what it opens" commitlog.go   $'\t\ts.sealed = true'   $'\t\t_ = s.sealed'   '^TestAReopenedLogStillOffloads$'
run_guard "a follower swaps nothing above its high watermark" commitlog.go   $'\tminOffset = min(minOffset, l.HighWatermark()+1)'   $'\t_ = min(minOffset, l.HighWatermark()+1)'   '^TestAFollowerSwapsNothingAboveItsHighWatermark$'
run_guard "a follower follows the owner's retention" tier_follow.go   $'\t\t\tswaps = append(swaps, tierSwap{old: []*segment{s}})'   $'\t\t\t_ = s'   '^TestAFollowerFollowsTheOwnersRetention$'
run_guard "a follower cuts the segment a run ends inside" tier_follow.go   $'\t\t\tif sw, ok := splitRun(segs, objs, i, k, minOffset); ok {'   $'\t\t\tif sw, ok := splitRun(segs, objs, i, k, minOffset); ok && false {'   '^TestAFollowerSwapsAcrossDifferentBoundaries$'
run_guard "a publish names the entries it has not adopted" manifest.go   $'\t\tentries := append(append([]TierObject{}, byTier[t.Name]...), keep...)'   $'\t\tentries := append([]TierObject{}, byTier[t.Name]...)'   '^TestANewOwnerAdoptsInsteadOfUploading$'
run_guard "a new owner adopts before it uploads" commitlog.go   $'\tif l.carryingForeignEntries(tier.Name) {'   $'\tif false && l.carryingForeignEntries(tier.Name) {'   '^TestANewOwnerAdoptsInsteadOfUploading$'
run_guard "a new owner uploads nothing over an entry it has not adopted" commitlog.go   $'\t\t\t!overlapsAny(TierObject{BaseOffset: s.BaseOffset, EndOffset: l.segments[i+1].BaseOffset}, unadopted) {'   $'\t\t\t(true || !overlapsAny(TierObject{BaseOffset: s.BaseOffset, EndOffset: l.segments[i+1].BaseOffset}, unadopted)) {'   '^TestATakeoverAcrossDifferentBoundariesLeavesNoOrphans$'
run_guard "the tier holds nothing above the high watermark" commitlog.go   $'\tminOffset = min(minOffset, l.HighWatermark()+1)'   $'\t_ = min(minOffset, l.HighWatermark()+1)'   '^TestTheTierHoldsNothingAboveTheHighWatermark$'
run_guard "the sweep spares the reclaim queue" tier_state.go   $'\t\treferenced[e.key] = true'   $'\t\t_ = e'   '^TestTheSweepSparesObjectsWaitingToBeReclaimed$'

run_guard "a strip-only pass removes nothing for its key" compact_cleaner.go   $'			merged.drops[i], merged.gcSegs[i] = nil, false'   $'			merged.gcSegs[i] = false'   '^TestAStripOnlyPassOnANonCompactedLog$'


echo
if [ "$failures" -ne 0 ]; then
  if [ -n "$anchors_only" ]; then
    echo "guardcheck: $failures of $checked guard anchor(s) no longer resolve."
  else
    echo "guardcheck: $failures of $checked guard(s) are NOT covered by the test named for them."
  fi
  exit 1
fi
# A run that checked nothing prints the same green as one that checked
# everything, and this is the mode where that is likely: GUARDCHECK_SET=platform
# exists to check the guards no other runner can, so if it finds none, either
# they moved off this OS or the job is on the wrong runner. Either way its green
# would be covering for guards nobody is checking at all.
if [ "$set_sel" = "platform" ] && [ "$checked" -eq 0 ]; then
  echo "guardcheck: GUARDCHECK_SET=platform ran NO guards on $goos — this run proves nothing."
  exit 1
fi
# The same hole, reached the other way. The filter is a plain substring match,
# so a caller who reaches for a regex — "the old table|the local table" — selects
# nothing, and an empty selection printed the header, no summary, and exit 0.
# Indistinguishable from a run that checked every guard it was asked for. Count
# the deferred ones as selected: a filter naming only a windows guard on linux
# picked something out, it just isn't checkable here, and the deferral line
# already says so.
if [ -n "$filter" ] && [ $((checked + deferred)) -eq 0 ]; then
  echo "guardcheck: no guard name contains '$filter' — the filter is a substring, not a regex."
  exit 1
fi
# The same hole a third time, and the one that actually bit: a guard appended to
# the END of this file, after the summary block, never runs. It is not skipped
# loudly — it is not reached at all, so it is absent from $checked, absent from
# $failures, and the run exits green having proved nothing about it. Five join
# guards were added that way, and one of them was BROKEN; both this script and
# the CI job that runs it reported success.
#
# So the script counts its own declarations and requires that every one of them
# was reached. Self-maintaining on purpose: a count written down by hand is one
# more thing to forget to bump, and forgetting would fail exactly the runs that
# were fine.
#
# Counted across every form that declares one — run_guard, run_guard_windows and
# run_guard_pair — because counting only the plain one gets a number SMALLER than
# the guards that ran, which fails every healthy run instead of the broken one.
# Skipped for a filtered run, which selects a subset by design, and for
# GUARDCHECK_SET=platform, which skips every guard with no platform requirement
# and is already covered by its own check above.
declared=$(grep -cE '^run_guard(_windows|_pair)? ' "$0")
if [ -z "$filter" ] && [ "$set_sel" != "platform" ] && [ $((checked + deferred)) -ne "$declared" ]; then
  echo "guardcheck: $declared guards are declared but $((checked + deferred)) ran."
  echo "A run_guard line below the summary block never executes — move it up."
  exit 1
fi
if [ "$checked" -gt 0 ]; then
  if [ -n "$anchors_only" ]; then
    echo "guardcheck: all $checked guard anchors resolve. NOTHING was falsified —"
    echo "this says the guards are still standing where the script thinks, and no more."
  else
    echo "guardcheck: all $checked guards covered."
  fi
fi
if [ "$deferred" -ne 0 ]; then
  echo "guardcheck: $deferred guard(s) NOT covered here — deferred to another platform's run."
fi
