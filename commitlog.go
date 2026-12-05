// Package commitlog provides an implementation for a file-backed write-ahead log.
package commitlog

import (
	"context"
	stderrors "errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/ligustah/commitlog/blockv3"
	"github.com/ligustah/commitlog/compress"
	"github.com/pkg/errors"
)

// ErrSegmentNotFound is returned if the segment could not be found.
var ErrSegmentNotFound = errors.New("segment not found")

// ErrTimestampBeforeLog reports that a timestamp lookup asked for a point
// EARLIER than anything the log still holds — so there is no offset at or
// before it, and none is coming: retention only moves that boundary forward.
//
// A sentinel because the distinction matters to an unattended caller. "The log
// does not go back that far" is a normal answer that such a caller should
// absorb — clamp to the oldest offset and carry on — while a genuine index or
// I/O failure is not. Without something to compare against, the two are one
// opaque error and the safe handling of each is the wrong handling of the
// other.
var ErrTimestampBeforeLog = errors.New("commitlog: timestamp is before the beginning of the log")

// ErrCorruptRecord reports a record whose stored CRC does not match its bytes.
// The record is NOT returned with it: a caller gets the error instead of the
// data, never both.
//
// This used to be a panic, on the reasoning that corruption on disk leaves "the
// server in an unrecoverable state". That was true of the server this package
// was extracted from and is wrong for a library embedded in someone else's
// process: one bad record took down a host that had a perfectly good answer
// available — skip the record, fail the read, resync the stream — and a read is
// exactly where a caller is positioned to choose between them.
//
// A sentinel rather than an opaque error because the choice depends on telling
// corruption apart from an ordinary read failure. The trade is real and worth
// stating: an error CAN be ignored where a panic cannot, so a caller that checks
// nothing now proceeds past a record it should not trust. Every caller of
// ReadMessage already handles an error return, and none can handle a panic.
var ErrCorruptRecord = errors.New("commitlog: record failed its CRC check")

// ErrCorruptFrameHeader reports the ErrCorruptRecord failure a sequential walk
// must NOT step over. It WRAPS ErrCorruptRecord, so every existing
// errors.Is(err, ErrCorruptRecord) arm keeps matching and no caller has to learn
// this name to stay as correct as it was.
//
// The distinction is where the read stopped, and it is not visible in the
// sentinel it used to share. A payload failure — a bad CRC, a frame too short to
// hold one, an offset outside its segment — is raised after the header AND the
// payload were consumed, so the next read begins at the next frame and "skip the
// record and carry on" does precisely that. A frame header failing its OWN CRC is
// raised with only the header consumed, and `size` is one of the fields that just
// failed verification, so the payload length is unknown and cannot be stepped
// over.
//
// Reading on from there begins MID-RECORD: the next msgSetHeaderLen bytes are
// payload bytes interpreted as a header, which fails its CRC on data that is
// perfectly intact. One damaged record is then reported as a RUN of corrupt
// records — see readFrameHeader, which describes the same cascade arriving from
// the too-large-buffer side.
//
// The fact is the same wherever it is raised; the remedy belongs to whoever is
// walking, so this deliberately does not name one:
//
//   - a Reader resyncs. Reposition by OFFSET with a new reader, which resolves
//     through the index rather than by walking frames and so steps over the
//     damaged frame without needing its length.
//
//     Not last-good PLUS ONE, which is the obvious thing to write and is the
//     spin it looks like a cure for: the damaged frame is the one after the last
//     record served, so plus one lands on it and fails identically. Measured —
//     with frame 5 damaged, From(5) reproduces the error and From(6) serves the
//     remaining fourteen records. Step BEYOND it.
//
//     How far beyond is not knowable from the failure, which is the honest part:
//     the damaged header is exactly where that frame's own offset and length
//     live. One record per frame makes it last-good + 2; a frame holding a batch
//     spans more. A caller that must not guess should advance and retry until a
//     read succeeds, rather than trust an arithmetic step.
//
//   - a whole-segment pass (compaction, Truncate, TruncateBefore, via
//     segmentScanner) has no next frame to find and nothing to resync to. It
//     reports the segment and leaves it untouched.
//
// Added because ErrCorruptRecord's remedy list offered "skip the record and carry
// on" for the sentinel as a whole while the frame-header producers cannot support
// it, and a caller holding the error had no way to tell which kind it had. Reported
// by sqlcdc, whose walstat wanted exactly that skip and stopped rather than spin.
//
// CHECK THIS ARM FIRST. The wrapping that makes this additive also makes arm ORDER
// load-bearing: errors.Is(err, ErrCorruptRecord) is TRUE for a frame-header failure,
// so a caller whose broad "is this damage, then skip" arm comes first will skip in
// exactly the case it must not, and never reach the narrow arm at all. The trap is
// that BOTH ORDERS PASS ON A CLEAN STREAM — the ordering is only wrong once there is
// damage to sort, which is the point at which nobody is watching. Reported by sqlcdc
// after implementing against this sentinel; it is the cost of wrapping rather than
// replacing, and worth paying, but only if it is written down.
//
// BOUND THE SKIP. Skip-and-carry-on is per record, and nothing here says how many
// records a caller should be willing to lose before it stops and calls the segment
// bad. A loop that skips without a ceiling turns a badly damaged segment into an
// unbounded walk that reports success. sqlcdc's walstat uses maxCorruptSkips=1000.
// This library deliberately does not pick that number — it depends on what the
// caller is doing with the records — but it should be a number, not absent.
//
// Three overlapping sets here, and they are worth keeping apart because collapsing
// them is the same mistake this sentinel exists to correct. The SKIP remedy belongs
// to the read path, where exactly one producer cannot honour it. The frame-header
// CRC FACT has two producers, one per walker, which is why this sentinel appears in
// two files. And the sites that leave a walk unable to continue are more than
// either: segmentScanner's length-versus-extent check refuses before reading any
// payload too. That one gets no sentinel — its length is KNOWN and impossible
// rather than unknown, and a scan's callers are never offered a skip to begin with.
var ErrCorruptFrameHeader = fmt.Errorf(
	"%w: frame header failed its CRC, so the payload length is unknown", ErrCorruptRecord)

// ErrSegmentUnreadable reports that a segment does not hold what the log says
// it holds. Truncate, TruncateBefore and Clean wrap it, and leave the segment
// exactly as they found it when they return it.
//
// Usually that is a scan which could not reach the end of the segment, so
// anything derived from it describes a prefix rather than the segment. The
// digest-planned prefix read reaches the same fact from the other side and is
// worth naming, because it does not look like a short scan: it stops when it
// has collected the offsets the digest promised, so the segment ENDING first —
// or its records stepping over one of those offsets — is the damage, and
// io.EOF is how it arrives. See collectRun.
//
// It is worth telling apart from any other failure of those calls: it says the
// bytes on this replica are damaged, which is a thing a caller with a peer to
// copy from can act on, and a thing retrying the same call cannot fix.
//
// ReadMessageSet wraps it too, and is the one caller that literally IS the
// replica with a peer to copy from. It reports it only when the damage leaves it
// with nothing to return: a short set is progress, and the next call starts at
// the damaged frame. Returning an empty set with a nil error instead — which is
// what it used to do — sends a follower back to the same offset forever, making
// no progress and never learning why.
//
// The alternative, and what every one of these loops used to do, is to treat it
// as the end of the segment. That is how damage becomes LOSS rather than an
// error: each loop writes what it collected into a fresh segment and deletes the
// original, so whatever the scan could not reach is not in the copy and the
// source is gone a moment later, with the call reporting success.
//
// A compaction pass reports it rather than skipping the segment and carrying on.
// The pass runs unattended on a timer, so the argument for skipping is real —
// but it would take the disposition machinery a nil digest cannot go through,
// and a warning logged every tick forever is a quieter answer than this
// deserves. Retention is unaffected either way: the delete stage runs first and
// its removals are kept when compaction fails, so a damaged segment costs
// deferred compaction, not a filling disk.
var ErrSegmentUnreadable = errors.New("commitlog: segment could not be read to its end")

// ErrBlockFormat reports a segment written in a block format this build
// does not understand. Callers probe for it at startup (before touching
// anything) so an incompatible store is refused rather than half-read:
// discovering the mismatch mid-replay means state has already been
// mutated under a layout we were guessing at.
//
// It means the VERSION BYTE ONLY, and the boundary is load-bearing rather
// than tidy. A caller acts on this differently from every other read failure:
// it is a whole-store fact ("this data was written by another build, stop"),
// and the answer is to run the right build, not to repair anything. The other
// four ways parseBlockHeader refuses — a header the file is too short to hold,
// a bad magic, a codec outside the set, a zero record count — are damage in
// one header of one segment, and they return plain errors carrying their byte
// offset. Filing any of those here would send an operator hunting a build
// mismatch that does not exist.
//
// That is the opposite of ErrBlockTableFormat, which every one of its sites
// wraps. The difference is in the sentinels' own words: "not a block table" is
// true of a bad magic and a bad CRC alike, where "unsupported block format
// version" is a claim about one byte. A sentinel whose text is specific cannot
// be applied generally without lying, and the zero-record refusal did exactly
// that — it read "unsupported block format version: block header claims no
// records", which reaching it had already disproved.
var ErrBlockFormat = errors.New("unsupported block format version")

// ErrInvalidOptions reports that New refused the Options it was handed. The
// value is wrong, not the environment: retrying with the same Options gets the
// same answer forever.
//
// It exists to make ONE rule about New true, rather than to name a new failure.
// New has a caller that opens on a retry loop, and that caller has to decide
// which failures are worth retrying. The rule it needs is:
//
//	a commitlog sentinel from New means the condition is PERMANENT — do not
//	retry — with ErrLogLocked as the sole exception, because another process
//	holding the directory is exactly the condition that clears on its own.
//	Anything else is an OS or store error and may be transient.
//
// Before this, that rule was false in the direction that costs the caller
// nothing to get wrong and everything to rely on. Seven refusals — an empty
// Path, an unknown codec, a negative option, and validateTiers' four — carried
// no sentinel at all, so they were indistinguishable from a disk that was
// briefly busy. A caller retrying "unrecognised means transient" would spin on
// an empty Path until its budget ran out; a caller retrying the inverse would
// give up on a full disk. Both readings were defensible, which is the actual
// defect: the boundary was a matter of opinion.
//
// hack/openerrors.sh is what keeps it true. An eighth config refusal added
// without this sentinel fails there, at the point of adding it.
//
// # Not only Options
//
// The class is "a value the caller supplied is wrong", and Options are only the
// largest instance of it. ReadMessageSet's maxBytes and CopyTier's two stores
// are the same thing arriving through a different door: the argument cannot be
// made right by waiting, and no environment change alters the answer.
//
// They were found by taking the interface doc's retryability rule literally and
// looking for a refusal that breaks it. Both did. A doc that promises a rule
// the code does not keep is worse than no doc at all, because a caller builds a
// classifier on it — which is precisely how the original defect reached three
// separate paths.
//
// Note what is NOT filed here: descriptor, manifest and index parse failures.
// Those refuse bytes read back from disk or a store, not a value the caller
// handed in, and no argument change fixes them. They are damage, and the
// sentinel for damage is ErrSegmentUnreadable.
var ErrInvalidOptions = errors.New("commitlog: invalid options")

// ErrLogDiscarded means this directory was closed with CloseDiscarding, which
// gave up the high watermark instead of checkpointing it. New refuses the
// directory rather than opening whatever is left in it.
//
// The remedy is a different directory. Nothing here is repairable and nothing
// is retryable: the segments were closed without their indexes being flushed or
// shrunk, and the checkpoint saying how far the log was committed was
// deliberately not written. Recovery could rebuild SOMETHING from those bytes,
// and that is the problem — it would be a log the caller has already declared
// disposable, resumed from a high watermark belonging to an earlier close.
// Handing that back silently is the failure CloseDiscarding exists to prevent,
// and it is not hypothetical: durable_streams reuses one t.TempDir() across
// subtests, so the reopen is their ordinary path rather than a mistake.
//
// Distinct from ErrSegmentUnreadable deliberately, and at the consumer's
// request. "You discarded this" and "this is damaged" ask different things of a
// caller, and answering the first with the second files a deliberate act in the
// bucket reserved for lost data.
var ErrLogDiscarded = errors.New("commitlog: log was closed with CloseDiscarding and cannot be reopened")

const (
	logFileSuffix   = ".log"
	indexFileSuffix = ".index"
	// tmpSuffix marks the in-progress half of a write that finishes with a
	// rename. Named here rather than spelled at each site because it is also
	// what a sidecar name must not end in: a file called "x.tmp" is one the
	// log may replace or sweep away as its own unfinished work.
	tmpSuffix  = ".tmp"
	hwFileName = "replication-offset-checkpoint"
	// hwDiscardedMarker replaces the offset in hwFileName when CloseDiscarding
	// runs, so the next New over this directory refuses instead of resuming
	// from whatever the last checkpoint happened to say. Deliberately not a
	// number, so the open path's ParseInt cannot mistake it for one; and
	// matched WHOLE, so a torn write leaves a prefix that is neither this
	// marker nor an integer and lands on the generic parse error — the honest
	// answer for a file that says nothing intelligible.
	hwDiscardedMarker = "discarded"
	// maxSyncWindow caps how long a flush leader waits for others to join it.
	// The window tracks the last flush's duration, so a single pathological
	// fsync would otherwise park every later commit behind its outlier.
	maxSyncWindow = 2 * time.Millisecond
	// minSyncWindow is the floor the window decays to when no one is joining.
	// It stays non-zero so a second committer can still be seen and re-arm the
	// batching, and it is small enough beside an fsync to cost a lone caller
	// nothing measurable.
	minSyncWindow               = 20 * time.Microsecond
	defaultMaxSegmentBytes      = 1073741824
	defaultHWCheckpointInterval = 5 * time.Second
	defaultCleanerInterval      = 5 * time.Minute
)

// commitLog implements the CommitLog interface, which is a durable write-ahead
// log.
type commitLog struct {
	readonly       int32 // Atomic flag
	deleteCleaner  *deleteCleaner
	compactCleaner *compactCleaner
	mu             sync.RWMutex
	// cleanMu serializes segment-list maintenance (Clean, Truncate,
	// TruncateBefore). Clean scans and rewrites segments outside mu so reads
	// and appends stay concurrent; without cleanMu a concurrent truncation (or
	// second Clean) can delete segment files mid-rewrite and the final swap
	// resurrects them. Lock order: cleanMu before mu, never the reverse.
	cleanMu sync.Mutex
	// appendMu makes an append atomic from "read the tail" to "write there".
	// An append reads the active segment's next offset and position, encodes a
	// message set stamped with them, and only then takes the segment's write
	// lock — so without this two concurrent appends read the SAME tail, are both
	// stamped with it, and both write over the same byte range. The loser's
	// records are gone and the offset sequence has duplicates, with no error to
	// either caller. Callers that happened to serialize their own writes never
	// saw it; one that stopped doing so lost 29 of 32 records.
	//
	// The encoding sits inside the critical section because the offsets are
	// baked into the encoded bytes, so it cannot be hoisted out without
	// reserving offset ranges and writing out of order. Appends therefore
	// serialize against each other — but not against fsyncs, which is what
	// actually matters for throughput and is why the sync path deliberately
	// runs outside the segment lock.
	//
	// Lock order: appendMu before mu, never the reverse.
	appendMu sync.Mutex
	// The group-commit barrier behind Sync. syncDurable is the highest offset
	// known to be on stable storage; syncFlushing says a flush is in flight and
	// syncDone is closed when it finishes. Concurrent callers whose offset is
	// already covered return without an fsync of their own, which is the whole
	// point: N commits cost one fsync rather than N. Guarded by syncMu, which is
	// held only around the bookkeeping, never across the fsync itself.
	// tierReadOnly withholds this log's right to write to a tier, by name.
	// Guarded by its own mutex because a pass reads it while the owner may be
	// flipping it. Seeded from Tier.ReadOnly and moved by SetTierReadOnly; a
	// name absent from the map is writable.
	tierMu       sync.RWMutex
	tierReadOnly map[string]bool
	// tierCarried holds, per tier, the manifest entries a previous owner wrote
	// that this log has neither adopted nor superseded; each publish names them
	// again. A tier in tierCarryStale has to have its store manifest read to
	// learn them, because this log came to own it since it last published there.
	// Under tierMu.
	tierCarried    map[string][]TierObject
	tierCarryStale map[string]bool
	// dirLock is this log's exclusive claim on its directory, held from New
	// until the last write of a shutdown lands. Released under l.mu.
	dirLock *dirLock
	// cpMu orders every write of the high-watermark file, so a write stalled in
	// the OS holds back the next one rather than being overtaken by it. Taken
	// before l.mu, never under it.
	cpMu sync.Mutex
	// hwGen counts changes to what the checkpoint vouches for: the watermark
	// and the records at or below it. Under mu.
	hwGen int64
	// checkpointed is what the HW file durably says, once a write has landed or
	// open has read it: hwGen then, and the newest offset the log held. Under
	// cpMu.
	checkpointed *checkpointState
	// writeHWFile is atomicWriteFileWithin; a test swaps it, under cpMu, to stall.
	writeHWFile func(path string, r io.Reader, budget time.Duration) error
	// syncBacking is segmentBacking.Sync; a test swaps it, under mu, to count.
	syncBacking func(segmentBacking) error
	// identityConflict is the disagreement New found between Options.Identity
	// and the identity stored beside the log, or nil. Written once in New
	// before the log is handed out and read-only thereafter, so it needs no
	// lock — same as dirLock above and for the same reason.
	identityConflict *IdentityConflict
	// reclaim holds store objects a rewrite superseded, waiting for the readers
	// still on them to finish. Drained at the start of a clean pass.
	reclaim []pendingReclaim
	// tierManifestStale records that the last manifest publish did not land, so
	// the manifest may still name a superseded object. Reclamation stops while
	// it is set rather than delete something the manifest points at.
	tierManifestStale bool
	syncMu            sync.Mutex
	syncDurable       int64
	syncFlushing      bool
	syncDone          chan struct{}
	// syncWindow is how long the next flush's leader holds the door open for
	// other committers to join it, set to the previous flush's duration.
	//
	// The window is what makes the barrier batch at all. Without it — flushing
	// the moment leadership is taken, and letting everyone else queue behind the
	// flush in flight — only callers arriving DURING an fsync are captured, and
	// on a fast disk that is a sliver of the cycle: measured at 64 concurrent
	// committers, 2323 flushes led against 1011 rides. With the window it is 51
	// against 3149.
	syncWindow time.Duration
	// Instrumentation for the batching tests: how many Sync calls led a flush
	// versus rode someone else's. Counted under syncMu.
	//
	// These two are read — by sync_batch_probe_test.go — which is why they are
	// here and syncJoined is not. That field counted joiners of the flush in
	// flight and nothing ever asked: incremented, reset per flush, never read.
	// The distinction is worth stating because "only a test reads it" is not a
	// reason to remove instrumentation, and mistaking the two costs more than
	// the field is worth.
	syncLeaders     int64
	syncFollowers   int64
	hw              int64
	closed          chan struct{}
	closeOnce       sync.Once // guards close(l.closed)
	cleanerTicks    *tickTimer
	checkpointTicks *tickTimer
	segmentsClosed  bool // under mu
	// shutdownDone is set, under mu, by the first Close, CloseDiscarding or
	// Delete, and closed when its work is done.
	shutdownDone     chan struct{}
	segments         []*segment
	vActiveSegment   *segment
	hwWaiters        map[contextReader]chan bool
	leaderEpochCache *leaderEpochCache
	deleted          bool
	Options
}

// Options contains settings for configuring a commitLog.
type Options struct {
	Name            string        // commitLog name
	Path            string        // Path to log directory
	MaxSegmentBytes int64         // Max UNCOMPRESSED bytes a Segment can contain before creating a new one
	MaxSegmentAge   time.Duration // Max time before a new log segment is rolled out.
	// MaxLogBytes, MaxLogMessages and MaxLogAge bound LOCAL disk alone and do
	// not count offloaded segments — counting them would delete records to
	// reclaim space that offloading already reclaimed. Each tier carries its
	// own budget; see Tier.MaxBytes.
	//
	// MaxSegmentBytes and MaxLogBytes count DIFFERENT bytes when Compression is
	// set, and the difference is deliberate rather than an oversight in one of
	// them. MaxSegmentBytes bounds the segment's logical extent, because what a
	// roll is really protecting is everything sized by that extent — the offset
	// span a segment covers, its index, the working set a compaction pass has to
	// hold — none of which shrink when the bytes compress. MaxLogBytes bounds a
	// RESOURCE, and a resource is consumed by the bytes that are actually there.
	// A compressed log therefore holds more records per segment-full than an
	// uncompressed one and the same number of BYTES per retention limit, which is
	// what both settings are for.
	MaxLogBytes    int64         // Retention by bytes ON DISK
	MaxLogMessages int64         // Retention by messages
	MaxLogAge      time.Duration // Retention by age

	// LocalRetentionAge is how long a record's bytes stay on local disk before
	// the log offloads them to the tier. Zero never offloads.
	//
	// This is the SCHEDULE for offloading, not a retention limit: nothing is
	// deleted, the segment keeps serving, and each tier's own Max* decide when
	// the records finally go. Only whole sealed segments move, so a segment lives
	// locally until its NEWEST record is past the horizon.
	//
	// It lives here because every input to the decision already did — the
	// horizon is this duration and a clock, the offset lookup is
	// EarliestOffsetAfterTimestamp, and whether this process may write to the
	// store at all is tierWritable, which OffloadBefore consults for itself. A
	// caller scheduling this from outside had to keep its own copy of that
	// ownership rule, and a copy that does not sit beside SetTierReadOnly is
	// the one that drifts. OffloadBefore stays public for a caller that wants
	// to force one.
	LocalRetentionAge time.Duration
	Compact           bool // Run compaction on log clean
	// CompactMinAge is a protected compaction horizon: a segment is not eligible
	// for compaction until its most recent write is at least this old, so recent
	// segments keep their full per-record history. Zero disables the lag (any
	// sealed segment may be compacted).
	//
	// It is not a performance knob. It is the bound on HOW FAR A CONSUMER MAY
	// LAG and still see every version of a key rather than only the latest.
	// Compaction is defined to preserve the latest value per key, not the
	// sequence of values, so a reader resuming from an offset older than this
	// horizon finds intermediate versions already gone — the log is intact and
	// its own contract is met, but a consumer maintaining anything derived from
	// the SEQUENCE of changes (an incremental view, a downstream replica, a
	// change feed) has silently missed updates it needed.
	//
	// So size it against the worst lag a dependent consumer may accumulate —
	// including downtime and rebuild time — not against compaction cost. The
	// failure it prevents is invisible at the point it happens: nothing errors,
	// the consumer simply holds a view that no longer matches the log.
	CompactMinAge time.Duration
	// CompactTombstoneRetention enables tombstone GC on plain (spec-less)
	// Clean calls: a latest-per-key record carrying AttrTombstone older than
	// this is removed entirely, so the key vanishes. Intended for
	// NON-transactional compacted logs (transactional layers pass their own
	// CleanSpec instead, with transaction-aware bounds). Zero disables.
	CompactTombstoneRetention time.Duration
	// PrefixReadCoalesceBytes and PrefixReadTierCoalesceBytes are how large a
	// gap between two wanted records ReadKeyPrefix reads THROUGH rather than
	// splitting into a second request — for LOCAL segments and for segments
	// offloaded to the tier. Zero takes the defaults; NEGATIVE means
	// never coalesce, i.e. one request per isolated record.
	//
	// They are separate settings because the right answer depends on the DEVICE,
	// and the tier is only where the setting can be attached. "Local" is not one
	// kind of storage: on a spinning disk a seek costs milliseconds, so reading
	// through megabytes to avoid one is a bargain and the window should be
	// large; on an NVMe random access is nearly free and the same window is
	// mostly wasted transfer. The local default assumes the unfavourable case
	// (megabytes); lower it, and raise PrefixReadConcurrency, on fast random-
	// access storage.
	//
	// A STORE charges per request and serves many at once, so splitting is what
	// gives the fan-out something to parallelize. The default is far smaller,
	// and where reads are priced per GB the right value is computable rather
	// than guessable: reading through a gap transfers bytes that are discarded,
	// splitting costs one more request, so coalescing pays exactly while
	//
	//	C_req > (gap / 1e9) * C_GB      i.e.      gap < 1e9 * C_req / C_GB
	//
	// At, say, $0.0004/1k GETs and $0.09/GB that breakeven is a few KB. Where
	// bytes are effectively free — a store read from inside the same region —
	// the right-hand side runs away and coalescing always wins on price.
	//
	// Per-request LATENCY is deliberately NOT part of the trade. A round trip is
	// worth a lot of skipped bytes only when requests go out one at a time; with
	// enough in flight it is hidden, and price is what remains.
	// PrefixReadTierConcurrency is what keeps them in flight, so the two work
	// together: a smaller gap means more requests, and the fan-out is what makes
	// that cheap in time.
	//
	// On a BLOCK-COMPRESSED segment (Compression set) the gap is measured in
	// PHYSICAL bytes between the blocks holding the two records, not in the
	// logical bytes between the records themselves — because nothing smaller
	// than a block is ever transferred, so those are the only bytes a split can
	// avoid. Two records in one block are therefore never split however far apart
	// they are, and a budget below the compressed size of a block decides
	// nothing. Set it against the block sizes a clean produces (~256KB
	// uncompressed), not against the record spacing.
	PrefixReadCoalesceBytes     int64
	PrefixReadTierCoalesceBytes int64
	// PrefixReadConcurrency and PrefixReadTierConcurrency are how many record
	// reads ReadKeyPrefix keeps in flight against LOCAL segments and against
	// segments offloaded to the tier. Zero takes the defaults.
	//
	// Unlike the CoalesceBytes pair above, a NEGATIVE value is refused by New
	// rather than meaning anything. The asymmetry is deliberate: "never
	// coalesce" is one specific behaviour a caller can want and cannot
	// otherwise express, whereas the analogous extreme here is unbounded on one
	// reading and serial on the other, and this package should not pick.
	//
	// The unit is a RUN — a span of wanted records read contiguously (see
	// PrefixReadCoalesceBytes) — not a segment, so a prefix whose keys are
	// concentrated in a few segments still fans out.
	//
	// They are enforced INDEPENDENTLY, so a log holding both tiers does not have
	// its store reads throttled behind its disk reads.
	//
	// How wide either should be is a property of the DEVICE. A store serves many
	// requests at once, so keeping them in flight is how its round trips become
	// throughput, and the tier default is high. Local is where it genuinely
	// depends: on a spinning disk concurrent random reads defeat each other,
	// since the queue serializes on one head and parallelism buys seeks rather
	// than bandwidth; on an NVMe a deep queue is exactly how the device is
	// saturated. The local default assumes the unfavourable case, so it is
	// modest — on fast random-access storage there is no reason it should not
	// match or exceed the tier value.
	//
	// Nor is either of them a bound on compaction. A pass is bounded by TIME
	// (CleanRewriteBudget, TierBudgets), not by a worker count, because a rewrite
	// is CPU- and write-bound rather than a scattered read that spends most of
	// its life waiting — and how many of those fit at once is not something a
	// caller can usefully say in advance.
	PrefixReadConcurrency     int
	PrefixReadTierConcurrency int
	// AdoptOptions records THESE options' GATING settings as the log's
	// descriptor instead of checking against the one the log already has. It
	// means one thing — "I know what this log is, record it" — and that one
	// thing answers both cases New otherwise refuses: retuning an existing log's
	// compaction settings, and opening a log that exists with no descriptor.
	// Neither can be settled from what is stored, which is why both need a human
	// to say so.
	//
	// It does NOT touch Identity. That is a second statement and it has its own
	// flag, AdoptIdentity. They were one, and the consequence was that a caller
	// whose settings come from a catalog — so it adopts on every single open —
	// could never be told about an identity disagreement, because adopting
	// answered every one of them with "no conflict" before anything looked.
	//
	// Requiring an explicit opt-in is the point: an accidentally empty config
	// must not be able to redefine what a log keeps. Ignored for a log being
	// created, which simply records what it was created with.
	//
	// It is NOT how a second process picks up a log someone else created. That
	// process passes the settings it believes the log has and is checked against
	// what the log says; AdoptOptions would skip exactly that check.
	AdoptOptions bool
	// AdoptIdentity re-stamps the log with Options.Identity, and is the only way
	// to resolve an IdentityConflict. The caller's bytes win and the
	// disagreement is gone, which is why it cannot be a side effect of anything
	// else: consuming that signal is only correct when someone has decided this
	// data is theirs.
	//
	// Nothing else writes Identity on an existing log. Every other path
	// republishes the STORED bytes by construction, so a caller with no opinion
	// about identity — the common case, since most callers never set it — can
	// neither erase someone else's stamp nor overwrite it by passing the wrong
	// one. Ignored for a log being created, which records what it was created
	// with.
	AdoptIdentity bool
	// Identity is opaque bytes the CALLER uses to say which of its own entities
	// this log's data belongs to. commitlog never interprets them; it stores
	// them with the descriptor and reports a disagreement through
	// IdentityConflict.
	//
	// It exists so that identity can be recorded ATOMICALLY WITH CREATION.
	// A caller that stamps a log after New returns has a window — log on disk,
	// not yet stamped — and a crash inside it leaves bytes that nothing
	// identifies. That state is unrecoverable rather than merely untidy: an
	// unstamped copy and a stale one look identical, so a caller cannot reclaim
	// either without risking the wrong one, and the copy leaks permanently.
	// commitlog creates the directory, so it is the only layer that can make
	// the stamp and the log appear together.
	//
	// A mismatch on reopen is REPORTED, not refused and not adopted. Refusing
	// would take a partition offline over bookkeeping; adopting would consume
	// the signal, and consuming it on open means a crash immediately after
	// loses it — which just moves the window rather than closing it. Leaving
	// the stored bytes alone makes the disagreement survive restarts, so the
	// caller can act on it whenever it is ready to.
	//
	// Resolve it deliberately with AdoptIdentity, which re-stamps the log with
	// these bytes and is the only thing that does. Empty means the caller does
	// not use this, and never conflicts with anything.
	Identity []byte
	// DisableAutoClean stops the internal cleaner loop from running Clean. For
	// logs whose owner drives cleaning explicitly (CleanWithSpec) — an automatic
	// clean has no transaction awareness and must not race the owner's policy.
	// Any caller setting CleanSpec.Ceiling must set this; see that field.
	//
	// It suppresses cleaning only. Segment splitting (MaxSegmentAge rolls) still
	// happens on every cleaner tick, because a roll is a size decision and owes
	// nothing to a transaction. The pass at open is the one exception, and by
	// construction: it cleans without rolling, so that opening a log cannot move
	// the active segment under a log that asked for no automatic cleaning.
	DisableAutoClean bool
	// CleanRewriteBudget bounds how long ONE automatic pass may spend rewriting
	// segments. It is what the cleaner loop puts into CleanSpec.RewriteBudget,
	// which callers driving CleanWithSpec themselves have always been able to
	// set and the spec-less path could not reach at all.
	//
	// Defaults to CleanerInterval, which is the number that makes the loop
	// self-pacing rather than a guess: a pass that would spend longer than the
	// gap between ticks rewriting is a pass whose every tick arrives into the
	// one before it. durable_streams measured 6m42s per pass against a 5m
	// interval on a 4.5GB log.
	//
	// Stopping early is not lost work. Segments the budget did not reach are
	// carried through untouched and the pass installs what it did do, so the
	// log converges over several ticks instead of holding cleanMu for as long
	// as one pass happens to take. At least one rewrite always proceeds, so
	// even a pathologically small budget drains debt.
	//
	// Set it negative to mean "no budget", which is the behaviour every
	// spec-less pass had before this existed.
	CleanRewriteBudget   time.Duration
	CleanerInterval      time.Duration // Frequency to enforce retention policy
	HWCheckpointInterval time.Duration // Frequency to checkpoint HW to disk
	// Compression selects the block-compression codec for newly created
	// segments. The zero value (compress.None) disables compression and is
	// byte-for-byte compatible with logs written before compression existed;
	// existing segments keep whatever format they were written in.
	Compression compress.Codec
	// BlockFormat is the block format version AppendBatch and AppendPreframed
	// write: 0 or BlockFormatVersion for this build's default, blockv3.Version
	// to opt in. Under version 3 every new segment is block-framed even with
	// Compression none. Append writes BlockFormatVersion blocks whatever this
	// says, and both versions are read back regardless of it.
	BlockFormat byte
	// Tiers is the chain of stores below local disk that OffloadBefore moves
	// sealed segments' log bytes into, nearest first. Reads of an offloaded
	// segment go through its tier transparently. Empty disables tiering (the
	// default).
	//
	// A chain of any length is accepted; what is refused is one it cannot
	// honour, which means two tiers sharing a name. Sealed segments descend
	// into the FIRST tier on LocalRetentionAge's clock; every hop below that
	// is the caller's word, through CleanSpec.TierPlacement. See Tier.
	Tiers []Tier
	// RemoteIndexCache, when set (with Tiers), enables tiered-storage
	// option 2: OffloadBefore also offloads each sealed segment's index object and
	// drops the local index, so no per-segment index file remains on local disk.
	// Reads fetch the index into this process-wide LRU cache on demand. Nil keeps
	// option 1 (index stays local). Share ONE cache across every log in the
	// process for a single on-disk budget.
	RemoteIndexCache *RemoteIndexCache
}

// New creates a new CommitLog that periodically checkpoints the high watermark
// to disk and runs its cleaner. An idle log holds timers, not goroutines.
// New opens the log at opts.Path, taking an EXCLUSIVE claim on that directory
// for the life of the returned log: a second open of a directory another live
// process holds fails with ErrLogLocked rather than succeeding into a log the
// two of them then corrupt. See lockLogDir for what the two writers do to each
// other and why nothing after open time can detect it.
//
// ABSENCE IS NOT AN ERROR. New creates the log when opts.Path holds none, so
// there is no "open only if it exists" mode and no error distinguishing the two
// cases. That is the right default for a log whose first open is its creation,
// and it means a caller who opens the WRONG path gets an empty log rather than
// a refusal — reads from it return io.EOF, which is the same answer a genuinely
// empty log gives. Nothing later in the log's life can recover the distinction.
//
// So a caller whose path is derived from anything that can be wrong — a
// partition it may not own, a name from a request, a routing table that may be
// stale — must decide whether the log should exist BEFORE calling New, and must
// treat "no records" as a possible symptom of that mistake rather than as data.
// commitlog cannot make that judgment: it does not know which of its callers is
// entitled to a given directory, and a path that is wrong is indistinguishable
// here from a path that is simply new. Observed downstream as reads served from
// a log the node had no claim to, which stayed silent because an empty log is a
// valid one.
//
// For a caller that opens on a retry loop, the rule about New's errors is: a
// commitlog sentinel means the condition is PERMANENT and retrying is wasted,
// with ErrLogLocked as the sole exception — another process holding the
// directory is exactly the condition that clears on its own. Anything else is
// an OS or store error and may be transient. See ErrInvalidOptions for what
// made that rule false until it existed, and hack/openerrors.sh for what keeps
// it true.
func New(opts Options) (_ CommitLog, err error) {
	if opts.Path == "" {
		return nil, errors.Wrap(ErrInvalidOptions, "Options.Path is empty")
	}
	// Refused HERE because every other place that meets an unknown codec meets it
	// too late. Compress has no error to return and falls through to storing the
	// bytes raw, so an unknown codec writes blocks headed with a byte no reader
	// accepts — parseBlockHeader calls Valid(), the only other call site, and that
	// runs on the way back. Worse, the descriptor records the codec by name, and
	// an unknown one renders as "codec(9)", which compress.Parse then refuses: the
	// log accepts the option, accepts the appends, and cannot open again.
	//
	// So the write path accepted exactly what the read path refuses, and said so
	// only after there were records to lose. A codec is a value the caller hands
	// in; checking it where it arrives is the whole fix.
	if !opts.Compression.Valid() {
		return nil, errors.Wrapf(ErrInvalidOptions, "unknown compression codec %d", byte(opts.Compression))
	}
	switch opts.BlockFormat {
	case 0:
		opts.BlockFormat = BlockFormatVersion
	case BlockFormatVersion, blockv3.Version:
	default:
		return nil, errors.Wrapf(ErrInvalidOptions, "unknown block format %d", opts.BlockFormat)
	}
	// Checked where it arrives, for the same reason as the codec above: every
	// place further in that meets a nameless or storeless tier meets it after
	// there are records depending on it.
	if err := validateTiers(opts.Tiers); err != nil {
		return nil, err
	}
	// Options where a negative is not a value any caller can mean.
	//
	// Three of them are here because of one defect wearing three hats: each is
	// defaulted by a test for ZERO, because zero is the unset value, and a test
	// for zero reads as "the caller supplied a number" for every value that is
	// not exactly the zero value. So a negative passed the arm that exists to
	// catch a missing one and arrived somewhere that could not cope:
	//
	//   HWCheckpointInterval  time.NewTicker(d)       panic: non-positive
	//   CleanerInterval       time.NewTicker(d)       interval for NewTicker
	//   MaxSegmentBytes       the split check         no panic — every append
	//                                                 rolls, forever. Measured:
	//                                                 the probe never returned.
	//
	// Not one of those failures happens at the call that set the option. Two are
	// panics on background tickers, with no caller left to hand an error to; the
	// third is a hang.
	//
	// LocalRetentionAge is here for the plainer reason: zero already means
	// "never offload", so a negative is not an unset value reaching a default —
	// it is a horizon in the FUTURE, which makes every sealed segment older than
	// it and offloads the whole log on the first pass. No crash, just a log
	// that emptied itself onto the store because a subtraction went the wrong
	// way.
	//
	// Refused rather than clamped, for the reason the codec above is refused:
	// clamping keeps the caller's mistake and hides it, and a log built on a
	// value nobody meant is not a log anyone can debug.
	for _, c := range []struct {
		name string
		bad  bool
		got  any
	}{
		{"MaxSegmentBytes", opts.MaxSegmentBytes < 0, opts.MaxSegmentBytes},
		{"HWCheckpointInterval", opts.HWCheckpointInterval < 0, opts.HWCheckpointInterval},
		{"CleanerInterval", opts.CleanerInterval < 0, opts.CleanerInterval},
		{"LocalRetentionAge", opts.LocalRetentionAge < 0, opts.LocalRetentionAge},
		// The two Concurrency knobs, because concurrencyBudget defaults on
		// `v <= 0` — a negative reaches the arm that exists to catch a missing
		// value, and the caller silently gets 8 or 64 instead of what it asked
		// for. That is the same defect as the three above wearing a fourth hat,
		// but it is reachable by FOLLOWING THE DOCUMENTATION rather than by
		// fumbling a subtraction: the sibling CoalesceBytes knobs are described
		// in the same Options paragraph, and that paragraph teaches that a
		// negative is meaningful and powerful here ("NEGATIVE means never
		// coalesce... the maximum-concurrency and maximum-request-count
		// setting"). A caller who reads that and writes PrefixReadConcurrency:
		// -1 expecting the analogous extreme gets the default, and nothing says
		// otherwise.
		//
		// Refused rather than given a meaning, because there is no defensible
		// one to give: the analogous "extreme" is unbounded on one reading and
		// serial on the other, and inventing either would be this package
		// deciding something the caller was trying to say.
		{"PrefixReadConcurrency", opts.PrefixReadConcurrency < 0, opts.PrefixReadConcurrency},
		{"PrefixReadTierConcurrency", opts.PrefixReadTierConcurrency < 0, opts.PrefixReadTierConcurrency},
		// MaxSegmentAge is the same failure as MaxSegmentBytes above, exactly:
		// CheckSplit disables rolling on `logRollTime == 0`, so a negative gets
		// past that and reaches `timestamp()-firstWriteTime >= int64(logRollTime)`,
		// which is true for every value a clock can produce. Every append rolls a
		// new segment, forever. The two fields sit one line apart in Options and
		// only one of them was checked.
		{"MaxSegmentAge", opts.MaxSegmentAge < 0, opts.MaxSegmentAge},
		// The three retention limits, which fail differently and worse: they make
		// two checks DISAGREE about one value. noRetentionLimits() asks `== 0` and
		// the three apply gates in cleanLocal ask `> 0`, so a negative is
		// "retention is configured" to the first and "do not apply it" to the
		// others. The cleaner takes the do-work path, walks the segments, logs the
		// policy it is enforcing, and enforces none of it.
		//
		// Silent and unbounded rather than loud: the log simply grows while the
		// caller believes a limit is in force, and the one place that would say
		// otherwise is the debug line reporting the policy it is about to ignore.
		{"MaxLogBytes", opts.MaxLogBytes < 0, opts.MaxLogBytes},
		{"MaxLogMessages", opts.MaxLogMessages < 0, opts.MaxLogMessages},
		{"MaxLogAge", opts.MaxLogAge < 0, opts.MaxLogAge},
		// The two compaction horizons, which are here for a reason unlike any of
		// the above: a negative is BEHAVIOURALLY harmless. Both consumers gate on
		// `> 0` — `if c.MinAge > 0` and `gcActive = spec.TombstoneRetention > 0` —
		// so a negative disables the feature exactly as zero does, and nothing
		// misbehaves.
		//
		// What is not harmless is that both are in descriptor.enforced(). The
		// negative is written into the descriptor and becomes part of what the
		// log IS, so a log created with -1h and reopened with 0 is REFUSED with
		// ErrDescriptorMismatch — two values that do the identical thing, one of
		// which permanently rejects the other. A second spelling of "off" that
		// only shows up on a reopen, months later, as a mismatch naming a knob
		// whose two values mean the same.
		//
		// Refused rather than normalised to zero on the way in. Normalising is a
		// converter, and it makes the descriptor disagree with the Options the
		// caller can see in their own config.
		{"CompactMinAge", opts.CompactMinAge < 0, opts.CompactMinAge},
		{"CompactTombstoneRetention", opts.CompactTombstoneRetention < 0, opts.CompactTombstoneRetention},
		// CleanRewriteBudget is NOT here, and the omission is deliberate: a
		// negative budget means "no budget at all", which is what every
		// spec-less pass had before one existed. It is the one field in this
		// group where a negative is a value the caller can mean, and
		// TestTheAutomaticCleanIsBounded asserts it survives the
		// zero-means-default rule. Adding it here turns that assertion red.
		//
		// PrefixReadCoalesceBytes and PrefixReadTierCoalesceBytes are NOT here
		// either, for the same reason and with the same hazard: coalesceBudget
		// maps a negative to a zero-byte budget, which is the documented way to
		// say "never coalesce, one request per isolated record". Named here
		// because they sit beside the two Concurrency fields just added, and
		// the next person to extend this list will be looking at all four.
	} {
		if c.bad {
			return nil, errors.Wrapf(ErrInvalidOptions, "%s is %v; it must not be negative",
				c.name, c.got)
		}
	}

	if opts.MaxSegmentBytes == 0 {
		opts.MaxSegmentBytes = defaultMaxSegmentBytes
	}
	if opts.HWCheckpointInterval == 0 {
		opts.HWCheckpointInterval = defaultHWCheckpointInterval
	}
	if opts.CleanerInterval == 0 {
		opts.CleanerInterval = defaultCleanerInterval
	}
	if opts.CleanRewriteBudget == 0 {
		opts.CleanRewriteBudget = opts.CleanerInterval
	}

	// One spelling of the directory, settled before anything stores it. This used
	// to resolve the absolute path further down and use it for the dir lock, the
	// epoch cache and the descriptor only, leaving l.Path and both cleaners on
	// whatever string the caller passed. Two names for one directory inside one
	// log's reach is a latent split: they agree exactly as long as the process
	// never chdirs, and if it does, the half on the relative path opens files
	// somewhere else while the half holding the lock does not notice.
	//
	// The error is returned rather than dropped. Abs fails only when Getwd does,
	// and the discarded version left path empty — which builds a log at the
	// filesystem root rather than saying the cwd is gone.
	path, err := filepath.Abs(opts.Path)
	if err != nil {
		return nil, errors.Wrap(err, "resolve log path failed")
	}
	opts.Path = path

	cleanerOpts := deleteCleanerOptions{
		Path: opts.Path,
	}
	cleanerOpts.Retention.Bytes = opts.MaxLogBytes
	cleanerOpts.Retention.Messages = opts.MaxLogMessages
	cleanerOpts.Retention.Age = opts.MaxLogAge
	cleanerOpts.Tiers = opts.Tiers
	cleaner := newDeleteCleaner(cleanerOpts)

	compactCleanerOpts := compactCleanerOptions{
		Path:               opts.Path,
		MinAge:             opts.CompactMinAge,
		TombstoneRetention: opts.CompactTombstoneRetention,
	}
	compactCleaner := newCompactCleaner(compactCleanerOpts)
	compactCleaner.cache = opts.RemoteIndexCache

	// The directory has to exist before it can be claimed, and it has to be
	// claimed before anything else in this function reads or writes a file in
	// it. newLeaderEpochCache on the next line is already one of those.
	if err := os.MkdirAll(path, 0755); err != nil {
		return nil, errors.Wrap(err, "mkdir failed")
	}
	lock, err := lockLogDir(path)
	if err != nil {
		return nil, err
	}
	// Every failure from here to the successful return has to give the lock
	// back, or a caller that retries after one meets its own dead process. The
	// deferred release is keyed on the named return so it fires on the error
	// paths and not on the one that succeeds -- which must keep the lock, since
	// holding it for the life of the log is the point.
	defer func() {
		if err != nil {
			_ = lock.release()
		}
	}()

	epochCache, err := newLeaderEpochCache(opts.Name, path)
	if err != nil {
		return nil, err
	}

	l := &commitLog{
		Options:          opts,
		deleteCleaner:    cleaner,
		compactCleaner:   compactCleaner,
		hw:               -1,
		closed:           make(chan struct{}),
		hwWaiters:        make(map[contextReader]chan bool),
		leaderEpochCache: epochCache,
		// -1, not 0: offset 0 is a real record, so a zero value would report the
		// log's very first append as already durable and skip its flush.
		syncDurable:  -1,
		tierReadOnly: readOnlyTiers(opts.Tiers),
		// Every tier starts stale: what the store holds that this log did not
		// write is only known by reading it.
		tierCarried:    map[string][]TierObject{},
		tierCarryStale: allTiers(opts.Tiers),
		dirLock:        lock,
		writeHWFile:    atomicWriteFileWithin,
		syncBacking:    segmentBacking.Sync,
	}
	// Set here rather than passed to newCompactCleaner because it closes over the
	// log the cleaner belongs to, which does not exist until this line.
	compactCleaner.commitTier = func(baseOffset int64, tier string, meta offloadMeta) error {
		return l.writeTierManifest(meta.tierObject(baseOffset, tier))
	}

	// Settle what this log IS before opening anything. It has to happen here:
	// once open() runs, the cleaner loop can start applying a retention policy,
	// and the whole point is that a policy the log was not created with never
	// gets applied at all.
	isNew, err := logIsNew(opts)
	if err != nil {
		return nil, err
	}
	identityConflict, err := reconcileDescriptor(opts, isNew)
	if err != nil {
		return nil, err
	}
	// Set before the log is handed out, and never again — a conflict describes
	// what THIS open found, so a later mutation would make it describe a moment
	// that never happened. That immutability is what makes it readable without
	// a lock.
	l.identityConflict = identityConflict

	// Everything from here on can fail with segments already open, and the log
	// they belong to is about to be dropped on the floor — so it has to give
	// their handles and index mmaps back itself. open() appends segments one at
	// a time and returns on the first that will not open, so a directory whose
	// thirtieth segment is damaged has twenty-nine of them held; a caller that
	// retries (a supervisor, a broker reopening a partition, a test) holds that
	// many more each attempt and never gets them back short of exiting.
	//
	// It shows differently on the two platforms and neither is benign: on Windows
	// a mapped index makes the directory undeletable, and on Linux the leak is
	// silent until the process runs out of descriptors.
	if err := l.openOrRelease(); err != nil {
		return nil, err
	}

	// The first checkpoint lands in the second half of its interval, so logs
	// opened together do not write together.
	half := l.HWCheckpointInterval / 2
	l.checkpointTicks = startTickTimer(half+rand.N(l.HWCheckpointInterval-half), l.HWCheckpointInterval, l.checkpointHWTick, l.checkpointHWTick)
	l.cleanerTicks = startTickTimer(0, l.CleanerInterval, l.cleanAtOpen, l.cleanerTick)

	return l, nil
}

// openOrRelease opens the log and reconciles the leader epoch checkpoint
// against it, releasing every segment it managed to open if any of that fails.
//
// The release is best-effort and its errors are dropped: the caller is already
// failing, and the reason it is failing is more useful than a second error from
// closing a segment that was only opened to be thrown away. Errors here are also
// nearly always the same handle trouble the release exists to avoid.
func (l *commitLog) openOrRelease() (err error) {
	defer func() {
		if err == nil {
			return
		}
		for _, segment := range l.segments {
			_ = segment.Close()
		}
		l.segments = nil
		l.segmentsClosed = true
	}()
	if err := l.open(); err != nil {
		return err
	}
	// After an unclean shutdown, the leader epoch checkpoint file could be
	// ahead of the log (as the log is flushed asynchronously by default). To
	// account for this, remove all entries from the leader epoch checkpoint
	// file where the offset is greater than the log end offset.
	if err := l.leaderEpochCache.ClearLatest(l.activeSegment().NextOffset()); err != nil {
		return err
	}
	// The earliest leader epoch may not be flushed during a hard failure.
	// Recover it here.
	return l.leaderEpochCache.ClearEarliest(l.OldestOffset())
}

func (l *commitLog) open() error {
	// The tier is read BEFORE the directory, because it is what makes sense of
	// the directory. An offloaded segment leaves no local .log — and, under
	// option 1, still has a local .index — so an index with no log beside it is
	// either an offloaded segment's index or a genuine orphan, and only the
	// manifest can tell those apart.
	tier, err := l.readMergedTierManifest()
	if err != nil {
		return err
	}
	bound := make(map[string]bool, len(tier))
	for _, o := range tier {
		if o.IndexKey == "" {
			bound[boundIndexName(o.LogKey)] = true
		}
	}

	hwFileRead := false
	all, err := os.ReadDir(l.Path)
	if err != nil {
		return errors.Wrap(err, "read dir failed")
	}
	// Sidecars belong to the client, and this scan dispatches on SUFFIX, so a
	// sidecar is dropped before either loop sees it — see isClientSidecar for
	// what the two loops below would otherwise do with one. Filtered ONCE into
	// the slice both loops range over, rather than tested in each: the two have
	// to agree about what is a segment, and a skip added to one of them is the
	// shape that disagreement takes.
	files := make([]os.DirEntry, 0, len(all))
	for _, file := range all {
		if !isClientSidecar(file.Name()) {
			files = append(files, file)
		}
	}
	// Which base offsets have local log bytes. The listing above already answers
	// that for every file in the directory, so the orphan check below reads it
	// instead of stat-ing the disk once per index file — the question is "is
	// there a .log for this stem", and the .log entries are right here. On the
	// 336-segment logs durable_streams reports, that was 336 syscalls asking
	// what one directory read had already returned.
	//
	// Same snapshot for both, which is also the more defensible answer: an index
	// and its log are judged against ONE view of the directory rather than
	// against a listing and a later stat that can disagree.
	hasLog := make(map[string]bool, len(files))
	for _, file := range files {
		if name := file.Name(); strings.HasSuffix(name, logFileSuffix) {
			hasLog[strings.TrimSuffix(name, logFileSuffix)] = true
		}
	}
	for _, file := range files {
		// An index is kept beside its .log, or when the manifest names the
		// object it is bound to (see boundIndexName). Anything else describes
		// bytes nothing will read again.
		if strings.HasSuffix(file.Name(), indexFileSuffix) {
			stem := strings.TrimSuffix(file.Name(), indexFileSuffix)
			if !hasLog[stem] && !bound[file.Name()] {
				if err := os.Remove(filepath.Join(l.Path, file.Name())); err != nil {
					return err
				}
			}
		} else if strings.HasSuffix(file.Name(), logFileSuffix) {
			offsetStr := strings.TrimSuffix(file.Name(), logFileSuffix)
			baseOffset, err := strconv.Atoi(offsetStr)
			if err != nil {
				return err
			}
			segment, err := openSegmentFormat(l.Path, int64(baseOffset), l.MaxSegmentBytes, l.Compression, l.BlockFormat)
			if err != nil {
				return err
			}
			l.segments = append(l.segments, segment)
		} else if file.Name() == hwFileName {
			// Recover high watermark. WithRetry because this runs immediately
			// after the previous process died, which on Windows is precisely when
			// its handle to this file may still be open; see ReadFileWithRetry.
			b, err := ReadFileWithRetry(filepath.Join(l.Path, file.Name()))
			if err != nil {
				return errors.Wrap(err, "read high watermark file failed")
			}
			// Checked before the parse, because this is a state the log
			// put there on purpose rather than a file that failed to say a
			// number. See ErrLogDiscarded.
			if string(b) == hwDiscardedMarker {
				return errors.Wrap(ErrLogDiscarded, l.Path)
			}
			hw, err := strconv.ParseInt(string(b), 10, 64)
			if err != nil {
				return errors.Wrap(err, "parse high watermark file failed")
			}
			l.hw = hw
			hwFileRead = true
		}
	}
	// Every offloaded segment comes from here — the manifest read at the top is
	// the only record that a segment lives in the store. Local .log files were
	// read above and win where both describe one base offset, which is the state
	// a crash between the commit and the local delete leaves: the bytes are the
	// same either way, and the store object is collected on the next publish.
	//
	// It is what makes the tier self-describing rather than an appendage of
	// this directory: a process holding the store and an empty or partial log
	// directory opens the log and reaches the offloaded records, without being
	// handed bookkeeping by anyone.
	if _, err := l.adoptTierManifestLocked(tier); err != nil {
		return err
	}
	// Every SEALED segment's index tail, before anything reads an offset off one.
	//
	// The active segment has been reconciled here since the beginning, on the
	// stated ground that the write path appends the log frame before its index
	// entry so a crash leaves a short index — and indexOvershootsLog's own
	// comment calls an index behind its log "ordinary ... and reconcileIndexTail
	// fills it in". That was true of the active segment and of nothing else.
	// setupIndex's rebuild fires on the OPPOSITE direction, an index reaching
	// PAST its log, so a sealed segment whose index stopped short was repaired by
	// no one.
	//
	// It is not a slow read either. setupIndex takes lastOffset straight from the
	// index's last entry, so the segment answers as if the records past it are
	// not there: one lost index entry in the first of a 60-record log cost 56 of
	// them, permanently. See TestAShortIndexOnASealedSegmentHidesRecords.
	//
	// This is O(1) per healthy segment and does NOT scan the log. The walk starts
	// at the last indexed frame's end and runs while that is below the file size,
	// so an index that covers its log executes the loop body zero times; the only
	// segments that read anything are the ones that are actually short, and only
	// over the part that is missing.
	//
	// Runs BEFORE resolveSegmentOverlaps because that decides containment from
	// NextOffset, which is derived from the very lastOffset a short index
	// understates — resolving first would judge overlaps on offsets this pass is
	// about to correct, and keeping the wrong segment there opens a hole.
	for i, s := range l.segments {
		if i == len(l.segments)-1 {
			// The last one is the active segment, reconciled below against l.hw.
			// Its torn tail is the ordinary unclean shutdown and may be dropped;
			// a sealed segment's may not, which is a different floor, so it is
			// left to the call that already knows the right one.
			break
		}
		// The floor is the NEXT segment's base, not the high watermark. Anything
		// this segment drops below that is not a discarded uncommitted tail, it
		// is a HOLE between two segments that both still exist — and a hole is
		// the one outcome the recovery paths here consistently refuse. The
		// watermark is the right floor only for the segment nothing follows.
		if err := s.reconcileIndexTail(l.segments[i+1].BaseOffset - 1); err != nil {
			return errors.Wrapf(err, "reconcile index tail of sealed segment %d",
				s.BaseOffset)
		}
		// Only a roll seals, and a reopen rolls nothing, so without this every
		// segment came back unsealed and OffloadBefore refused all of them. The
		// flag alone: seal()'s index flush is for a segment that was just being
		// written, and this one is already on disk.
		s.sealed = true
	}
	// After every source of segments has been read, and before anything reads
	// the list: two of them can describe the same records.
	if err := l.resolveSegmentOverlaps(); err != nil {
		return err
	}
	// A log whose newest segment is offloaded has nowhere to append: every
	// offloaded segment is sealed, and the active segment must be local and
	// writable. This is the normal state after adopting a tier into an empty
	// directory, so give it one starting where the tier ends.
	if n := len(l.segments); n > 0 && l.segments[n-1].isOffloaded() {
		next := l.segments[n-1].NextOffset()
		segment, err := newSegmentFormat(l.Path, next, l.MaxSegmentBytes, l.Compression, l.BlockFormat)
		if err != nil {
			return err
		}
		l.segments = append(l.segments, segment)
	}
	if len(l.segments) == 0 {
		segment, err := newSegmentFormat(l.Path, 0, l.MaxSegmentBytes, l.Compression, l.BlockFormat)
		if err != nil {
			return err
		}
		l.segments = append(l.segments, segment)
	}
	activeSegment := l.segments[len(l.segments)-1]
	// A crash can leave the active segment's log physically ahead of its index
	// (the write path appends the log frame before its index entry, and
	// checkpointHW fsyncs only the log). Rebuild the missing index tail so
	// NewestOffset / NextOffset reflect the true physical log — otherwise a seek
	// and a sequential scan disagree on offsets and the next append can collide
	// with an un-indexed record.
	// l.hw is the floor: the reconcile may drop a torn tail, but not records
	// this log has already acknowledged. It is read out of the checkpoint file
	// in the directory walk above, so it is available here, and the clamp below
	// is what used to paper over a discard that went too far.
	if err := activeSegment.reconcileIndexTail(l.hw); err != nil {
		return err
	}
	atomic.StorePointer((*unsafe.Pointer)(unsafe.Pointer(&l.vActiveSegment)),
		unsafe.Pointer(activeSegment))
	// The HW checkpoint can claim MORE than the log can serve. It is fsynced on
	// its own schedule, and a crash can take back log bytes it had already
	// counted — a torn tail dropped at open is exactly that. Nothing downstream
	// treats "committed but absent" as a state to recover from: a reader
	// resolving the HW's segment finds none and the log answers
	// ErrSegmentNotFound for an offset far below it, so a stale checkpoint on the
	// last segment made the whole log unreadable.
	//
	// Clamping is the only honest answer — the records are not there, and a log
	// does not get to keep asserting they are. It also loses nothing a caller
	// could have used, because everything above the real tail is unreadable by
	// construction. The opposite skew (a checkpoint BELOW the tail) is the
	// ordinary one and stays for RecoverTail, which walks that suffix and
	// recovers it.
	if newest := activeSegment.NextOffset() - 1; l.hw > newest {
		slog.Warn("commitlog: high watermark checkpoint overshoots the log; clamping",
			slog.String("path", l.Path),
			slog.Int64("checkpoint", l.hw),
			slog.Int64("newest", newest),
		)
		l.hw = newest
		return nil
	}
	if hwFileRead {
		now := l.checkpointNow()
		l.checkpointed = &now
	}
	return nil
}

// resolveSegmentOverlaps drops any segment whose records the segment before it
// already holds. Caller holds l.mu, or is open() before publication.
//
// It is the recovery for a crash in the middle of TruncateBefore. That call
// trims the boundary segment by writing the surviving records into a NEW file
// at a HIGHER base offset and then deleting the source, and those are two
// separate steps with a gap between them. Stopping in the gap — after Finalize
// has renamed the trim into place, before Delete removes the source — leaves
// two .log files whose ranges overlap: the source [B, L] and the trim [B+k, L].
// open() had no notion of overlap and took both, so a read walked the source to
// L and then began the trim again at B+k. Offsets came back TWICE, in order,
// with no error anywhere: confirmed as 0..7 then 6,7,8,9.
//
// The trim is a strict SUFFIX of the source, so the source on its own is a
// complete and correct log, and dropping the trim un-does an unfinished
// truncation the caller can simply run again. Dropping the source instead is
// wrong even though it is the newer file: the segments below the boundary are
// deleted one at a time BEFORE the trim is written, so a crash can leave some
// of them standing, and taking the source's low records away then opens a HOLE
// in the middle of the log. An un-done truncation is recoverable; a hole is not.
//
// An overlap that is not containment cannot be produced by any path in this
// package — every other rewrite renames over its source, keeping the base
// offset and so the name. It is reported rather than repaired, because serving
// an offset twice is the failure being fixed here and guessing at a partial
// overlap would only pick a different way to do it.
func (l *commitLog) resolveSegmentOverlaps() error {
	kept := make([]*segment, 0, len(l.segments))
	for _, s := range l.segments {
		prev := (*segment)(nil)
		if n := len(kept); n > 0 {
			prev = kept[n-1]
		}
		// NextOffset is the exclusive end, and an EMPTY segment reports its own
		// base for it — so an empty segment neither overlaps nor is overlapped,
		// which is what we want: it describes no records to duplicate.
		if prev == nil || s.BaseOffset >= prev.NextOffset() {
			kept = append(kept, s)
			continue
		}
		if s.NextOffset() > prev.NextOffset() {
			return errors.Errorf("commitlog: segments %d and %d overlap and "+
				"neither contains the other (%d..%d and %d..%d); refusing to "+
				"open a log that would serve an offset twice",
				prev.BaseOffset, s.BaseOffset, prev.BaseOffset,
				prev.NextOffset()-1, s.BaseOffset, s.NextOffset()-1)
		}
		// Two things produce this shape, and the rule serves both because it keeps
		// the SUPERSET either way: a truncation interrupted before it could remove
		// the segment it rewrote at a higher base, and a join interrupted between
		// the rename that installs its result and the unlink of the inputs that
		// result now contains. The join relies on it as its commit point — see
		// joinOne — so this is load-bearing rather than merely tidy.
		slog.Warn("commitlog: dropping a segment whose records the previous one "+
			"already holds; a truncation or a join was interrupted before it "+
			"could remove the segment it superseded",
			slog.String("path", l.Path),
			slog.Int64("dropped_base_offset", s.BaseOffset),
			slog.Int64("covered_by_base_offset", prev.BaseOffset),
			slog.Int64("covered_through", prev.NextOffset()-1),
		)
		if s.isOffloaded() {
			// Closed, not Deleted: Delete would remove the tier OBJECT, and a
			// process that opens a log has not established that it owns the
			// tier. The duplicate is out of the segment list either way, and the
			// next publish by whoever does own it stops naming the object.
			if err := s.Close(); err != nil {
				return errors.Wrap(err, "close overlapping offloaded segment")
			}
			continue
		}
		if err := l.deleteSegment(s); err != nil {
			return errors.Wrap(err, "remove overlapping segment")
		}
	}
	l.segments = kept
	return nil
}

// Append writes the given batch of messages to the log and returns their
// corresponding offsets in the log. This will return ErrCommitLogReadonly if
// the log is in readonly mode.
func (l *commitLog) Append(msgs []*Message) ([]int64, error) {
	if l.IsReadonly() {
		return nil, ErrCommitLogReadonly
	}
	// Reading the tail and writing to it must be one step; see appendMu.
	l.appendMu.Lock()
	defer l.appendMu.Unlock()
	// Stamp append time on messages that carry no timestamp (Kafka's
	// LogAppendTime as the fallback for an unset CreateTime). Every
	// time-based feature — age retention, MaxSegmentAge rolling, the
	// CompactMinAge horizon, the timestamp-search APIs — reads segment
	// write times derived from these; producers that never stamp
	// timestamps would otherwise leave segments looking infinitely old
	// (age retention deletes everything, the compaction horizon protects
	// nothing). AppendMessageSet takes pre-encoded bytes and cannot be
	// stamped; replicating callers are expected to carry source timestamps.
	//
	// Read UNDER appendMu, which is what makes the stamp agree with the offset
	// it is stored at. Offsets are assigned under this lock; reading the clock
	// outside it let two appenders interleave as "A reads T2, B reads T1 and
	// wins the lock, A writes T2 after it" — so a later offset carried an
	// EARLIER timestamp. Every timestamp lookup binary-searches on the
	// assumption that offset order is timestamp order, and a search over
	// non-monotonic data does not fail, it answers. The window was as wide as
	// the scheduler cared to make it, and the records it corrupts are stamped
	// wrong on disk for good.
	now := timestamp()
	for _, m := range msgs {
		if m.Timestamp == 0 {
			m.Timestamp = now
		}
	}
	if _, err := l.checkAndPerformSplit(); err != nil {
		return nil, err
	}
	var (
		segment          = l.activeSegment()
		basePosition     = segment.Position()
		baseOffset       = segment.NextOffset()
		ms, entries, err = newMessageSetFromProto(baseOffset, basePosition, msgs)
	)
	if err != nil {
		return nil, err
	}
	return l.append(segment, ms, entries)
}

// AppendMessageSet writes the given message set data to the log and returns
// the corresponding offsets in the log. This can be called even if the log is
// in readonly mode to allow for reconciliation, e.g. when replicating from
// another log.
func (l *commitLog) AppendMessageSet(ms []byte) ([]int64, error) {
	// Same atomicity requirement as Append: the entries are derived from the
	// segment's current position, so reading it and writing there cannot be
	// interleaved with another append.
	l.appendMu.Lock()
	defer l.appendMu.Unlock()
	return l.appendMessageSetLocked(ms)
}

func (l *commitLog) appendMessageSetLocked(ms []byte) ([]int64, error) {
	if _, err := l.checkAndPerformSplit(); err != nil {
		return nil, err
	}
	var (
		segment      = l.activeSegment()
		basePosition = segment.Position()
		entries      = entriesForMessageSet(basePosition, ms)
	)
	if err := checkAppendedSet(segment.NextOffset()-1, entries, len(ms)); err != nil {
		return nil, err
	}
	return l.append(segment, ms, entries)
}

// checkAppendedSet is the offset check Append does not need. Append derives
// every offset from the segment's own tail, so it cannot produce a bad one;
// AppendMessageSet takes the caller's framing verbatim, and until this existed
// nothing on that path compared those offsets to anything at all.
//
// tail is the log's newest offset, or -1 for a log with nothing in it. setLen
// is the length of the bytes entries were parsed from: the frames must tile
// them exactly, or the set ends inside a frame the parse stopped short of.
func checkAppendedSet(tail int64, entries []*entry, setLen int) error {
	if len(entries) == 0 {
		// entriesForMessageSet yields nothing for any input shorter than one
		// header, so this is also what stops a short or garbled frame reaching
		// segment.write — which indexes entries[len(entries)-1] AFTER writing
		// the bytes, so an empty set used to panic a log it had already
		// appended to.
		return errors.Wrap(ErrMessageSetRefused, "no whole frame in the set")
	}
	if first := entries[0].Offset; first <= tail {
		// Strictly above, not exactly tail+1: a compacted source has holes and
		// ReadMessageSet serves the survivors, so a follower resuming from one
		// appends across a gap legitimately. At or below the tail is the case
		// that cannot be legitimate — those offsets already name records.
		return errors.Wrapf(ErrMessageSetRefused,
			"set starts at offset %d, at or below the log's newest (%d)", first, tail)
	}
	for i := 1; i < len(entries); i++ {
		if entries[i].Offset <= entries[i-1].Offset {
			// The index is binary-searched, so a set that does not ascend
			// produces a segment where a seek and a scan disagree about which
			// record an offset names.
			return errors.Wrapf(ErrMessageSetRefused,
				"offset %d does not ascend from %d at frame %d",
				entries[i].Offset, entries[i-1].Offset, i)
		}
	}
	last := entries[len(entries)-1]
	if framed := last.Position + int64(last.Size) - entries[0].Position; framed != int64(setLen) {
		// The parse stopped at a frame the bytes could not hold. Writing what
		// it did parse would append a prefix of the set and report success for
		// all of it.
		return errors.Wrapf(ErrMessageSetRefused,
			"%d bytes hold %d bytes of whole frames; the set ends inside a frame",
			setLen, framed)
	}
	return nil
}

func (l *commitLog) append(segment *segment, ms []byte, entries []*entry) ([]int64, error) {
	return l.appendWith(segment, entries, func() error {
		return segment.WriteMessageSet(ms, entries)
	})
}

// appendWith is the bookkeeping every append shares — the epoch history, the
// committed readers' wake — around a write the caller supplies. entries is the
// framing write lands, already checked by checkAppendedSet.
func (l *commitLog) appendWith(segment *segment, entries []*entry, write func() error) ([]int64, error) {
	// The log's tail BEFORE these records land. An epoch that opens with this
	// batch anchors here, which is what NewLeaderEpoch would have stored, and
	// the write below moves it -- so it has to be read first. On a segment the
	// split just created this is still the log's tail, because an empty
	// segment's NextOffset is its base and the base is the previous tail plus
	// one.
	tailBeforeBatch := segment.NextOffset() - 1
	if err := write(); err != nil {
		return nil, err
	}
	var (
		lastLeaderEpoch = l.leaderEpochCache.LastLeaderEpoch()
		offsets         = make([]int64, len(entries))
	)
	for i, entry := range entries {
		// Check if message is in a new leader epoch.
		if entry.LeaderEpoch > lastLeaderEpoch {
			// The anchor is the last record already held, NOT entry.Offset. The
			// cache stores where the log STOOD when an epoch opened, and
			// LastOffsetForLeaderEpoch depends on exactly that: it answers a
			// probe for E by reading E+1's entry and returning it unchanged as
			// E's inclusive last offset. See epochOffset.
			//
			// This arm stored the new epoch's FIRST offset, one too high, so the
			// probe answered one PAST the last record of the epoch asked about.
			// interface.go tells the caller to keep up to and including the
			// answer, which made it an instruction to KEEP the first record of
			// the next epoch -- the divergent record the probe exists to discard.
			//
			// It split by role, which is why it survived. A leader calls
			// NewLeaderEpoch at election, so `entry.LeaderEpoch > lastLeaderEpoch`
			// is already false by the time it appends and this arm never fires;
			// only a follower ingesting already-stamped records reached it. The
			// same history therefore produced two different checkpoints, and a
			// follower's truncation point depended on which node answered.
			//
			// Not entry.Offset-1 either, which is only the same thing when the
			// offsets are contiguous. checkAppendedSet deliberately allows a set
			// to start above the tail and to skip offsets inside itself, because
			// a compacted source has holes and a follower resuming from one
			// appends across them -- and across a hole, entry.Offset-1 names a
			// record this log does not hold. Anchoring at the real preceding
			// record keeps the answer to "where did the previous epoch end here"
			// something this log can actually vouch for. A follower told a hole
			// keeps offsets the leader compacted away and nothing ever corrects
			// them.
			anchor := tailBeforeBatch
			if i > 0 {
				anchor = entries[i-1].Offset
			}
			if err := l.leaderEpochCache.Assign(entry.LeaderEpoch, anchor); err != nil {
				return nil, err
			}
			lastLeaderEpoch = entry.LeaderEpoch
		}
		offsets[i] = entry.Offset
	}
	// A committed reader's bound is min(watermark, tail), so this append raises
	// that bound whenever the watermark ALREADY sits above the tail it extended
	// — the ordinary state of a follower told what the leader committed before
	// the records arrived. Those records are committed by the caller's own claim
	// the moment they land, and nothing else will ever say so: SetHighWatermark
	// notifies only when the value INCREASES, so a leader restating the same
	// watermark is silent, and a reader parked at the old bound waits for a
	// change that has already happened in every way except the one it watches.
	//
	// Bounded deliberately by `l.hw >= first`. With the watermark at or below
	// the old tail nothing about the committed view changed, and waking every
	// reader on every append would make an ordinary tailing read spin.
	//
	// Lock order: appendMu is held here, and mu is taken under it, which is the
	// documented direction.
	if len(entries) > 0 {
		first := entries[0].Offset
		l.mu.Lock()
		if l.hw >= first {
			l.notifyHWChange()
		}
		l.mu.Unlock()
	}
	return offsets, nil
}

// ReadMessageSet returns the log's own framing verbatim, starting at offset.
// See the interface doc for the contract.
//
// The resolve loop is newSourceReader's, for the reason newSourceReader gives:
// "every caller would otherwise need to know that a storage-level swap is not a
// read failure". This path never learned it, and the caller it hands the error
// to is a follower replicating bytes — the one caller with no way to re-resolve
// anything, since the segment list it would have to consult is not exported.
//
// Both leaks were the same window and neither was survivable. findEntry on a
// segment a pass had already swapped returned ErrSegmentReplaced verbatim, which
// the interface doc then classified as permanent — so a follower applying the
// documented rule stops replicating a log that is merely compacting. Worse, a
// swap between the resolve and the scan surfaced as ErrSegmentClosed from
// Scan(), and the arm below files an unrecognised scan failure under
// ErrSegmentUnreadable: a routine compaction pass told the follower its replica
// was DAMAGED and to restore from a peer.
//
// Each attempt takes its own segmentsSnapshot(), so a retry resolves against the
// post-swap log rather than repeating the same lookup. See #313. The same defect
// as #309's Options and #312's corrupt block header, and the first instance where
// the wrong sentinel was not merely missing but actively misleading: a follower
// applying ErrSegmentReplaced's documented classification stops on a log that is
// only compacting. Deliberately not numbered — see the note in
// open_error_boundary_test.go on why the ordinals collided.
func (l *commitLog) ReadMessageSet(offset int64, maxBytes int) ([]byte, error) {
	if maxBytes <= 0 {
		return nil, errors.Wrap(ErrInvalidOptions, "maxBytes must be positive")
	}
	var out []byte
	err := l.readResolving(func() (err error) {
		out, err = l.readMessageSetOnce(offset, maxBytes)
		return err
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// readResolving runs attempt until it succeeds, the log is gone, or it fails
// for a reason other than a compaction swap. Each attempt is expected to take
// its own segmentsSnapshot(), so a retry resolves against the post-swap log.
func (l *commitLog) readResolving(attempt func() error) error {
	var err error
	for range readerResolveAttempts {
		if err = attempt(); err == nil {
			return nil
		}
		// The log's own state is tested BEFORE the swap sentinels, in
		// newSourceReader's order and for its reason: "the log is gone" explains
		// any error the resolve produced, and a caller that cannot tell it from a
		// compaction swap has to guess whether to retry.
		if l.IsDeleted() {
			return ErrCommitLogDeleted
		}
		if l.IsClosed() {
			return ErrCommitLogClosed
		}
		if !segmentSwapped(err) {
			return err
		}
	}
	return err
}

func (l *commitLog) readMessageSetOnce(offset int64, maxBytes int) ([]byte, error) {
	seg, contains := findSegmentContains(l.segmentsSnapshot(), offset)
	if seg == nil {
		return nil, ErrSegmentNotFound
	}
	return readMessageSetFrom(seg, contains, offset, maxBytes)
}

// readMessageSetFrom reads one segment, already resolved.
//
// Split from the resolve so the read can be tested against a segment a
// compaction pass has ALREADY replaced, which is the state the arms below
// exist for. Fused, the only way to get that state into the read was to race
// one in — three goroutines and a segment-departure gate for seven seconds, and
// even then the classification arm could not be falsified, because the resolve
// loop above re-resolves before anything observes it. With the seam a test
// hands in the replaced segment directly and asserts what the read says about
// it, in under a second and with no window to hit.
//
// contains is a parameter rather than re-derived here for the same reason: it
// is what decides whether the index lookup runs at all, and the clamped case
// (contains false, start at zero) reaches the scan without going through
// findEntry first. That is the only path on which the scan's own swap arm is
// reachable, so a test needs to be able to ask for it.
func readMessageSetFrom(seg *segment, contains bool, offset int64, maxBytes int) ([]byte, error) {
	// Below the oldest surviving record, clamp up to it rather than erroring:
	// a follower resuming from a position retention has since passed should
	// carry on from what is left, exactly as the readers do.
	start := int64(0)
	if contains {
		e, err := seg.findEntry(offset)
		if err != nil {
			return nil, err
		}
		start = e.Position
	}

	// Whole frames only. A partial message set is not something a follower can
	// append, so a maxBytes smaller than the first frame yields that frame
	// rather than a truncation the caller cannot use — starving a follower is
	// worse than overshooting its budget once.
	// Through newSegmentScannerCache, NOT assembled as a literal. The constructor
	// reads the segment's backing and registers this read's claim on it under ONE
	// lock; a hand-built scanner holds no claim at all, so drainReclaim judges a
	// superseded tiered object unreferenced and deletes it out from under this
	// read. It also skips the scanStream a store backing pays for, which turns a
	// replication fetch of a cold segment into one store request per frame.
	// prefix_read.go carries this warning in full; this was the one site in the
	// package that did not follow it.
	// Sized by what is THERE, not by what was asked for. maxBytes is a ceiling
	// the caller is willing to receive, and on the path this exists for — a
	// follower tailing near the head — the two are nowhere near each other: the
	// fetch size is megabytes and the answer is the one frame that just landed.
	// Pre-allocating the ceiling allocates the whole fetch size on every call,
	// including all the ones that return almost nothing.
	//
	// seg.Position(), not PhysicalSize: this bounds the RECORD STREAM this loop
	// appends — logical framing bytes, which is what the scanner yields — and not
	// a resource. On a block-compressed segment the physical figure is the
	// compressed object and would under-size the buffer by the compression ratio.
	//
	// A hint, so being wrong low is only a growth: the loop appends the first
	// frame whatever its size, so a frame past both bounds still fits by append.
	hint := seg.Position() - start
	if hint > int64(maxBytes) {
		hint = int64(maxBytes)
	}
	if hint < 0 {
		hint = 0 // make() panics on a negative capacity; a caller cannot reach this
	}
	var (
		out = make([]byte, 0, hint)
		ss  = newSegmentScannerCache(seg, newBlockCache())
	)
	defer ss.Close() // nolint: errcheck — read-only
	ss.pos = start
	for {
		ms, _, err := ss.Scan()
		if err != nil {
			// io.EOF is the ordinary end of this segment's frames. A read failure
			// is not — and the caller here is a follower replicating bytes, which
			// is exactly the caller ErrSegmentUnreadable exists for: one with a
			// peer to copy from, that a retry of the same call cannot help. An
			// empty set with a nil error sends it back to the same offset forever
			// with nothing to say the bytes are damaged.
			//
			// Reported only when nothing was read. A partial set is real progress,
			// and the next call starts AT the damaged frame and reports it then.
			//
			// A swap is exempt. Replace CLOSES the segment it rewrote, so a pass
			// landing between the resolve above and this scan makes Scan() answer
			// ErrSegmentClosed — a healthy condition, about bytes sitting intact
			// in the replacement. Filing it below tells a follower its replica is
			// damaged and to restore from a peer, which is the most expensive
			// wrong answer this package can give.
			//
			// Falsified by TestAReadOfAReplacedSegmentIsNotReportedAsDamage,
			// which is worth a note because it could not be at first. The
			// end-to-end test cannot reach this: `%w: …: %w` keeps BOTH
			// identities visible to errors.Is — measured, not assumed — so the
			// resolve loop absorbs the swap through the wrap and re-resolves
			// before anything observes what this line decided. Deleting the arm
			// left that test green.
			//
			// What made it testable was splitting readMessageSetFrom out of the
			// resolve, so a test can hand in an already-replaced segment and ask
			// the read directly. An arm nothing can falsify is a comment with an
			// if in front of it; the seam is the difference.
			//
			// It also holds the fragility readOne warns about in its own words:
			// one changed wrap on this path "turns an ordinary compaction swap
			// into a hard read failure".
			if segmentSwapped(err) && len(out) == 0 {
				return nil, err
			}
			if !errors.Is(err, io.EOF) && len(out) == 0 {
				return nil, fmt.Errorf("%w: message set at offset %d: %w",
					ErrSegmentUnreadable, offset, err)
			}
			break
		}
		if len(out) > 0 && len(out)+len(ms) > maxBytes {
			break
		}
		out = append(out, ms...)
		if len(out) >= maxBytes {
			break
		}
	}
	return out, nil
}

// NewestOffset returns the offset one below where the next append will land.
// See CommitLog.NewestOffset: on a log trimmed to a non-zero base this is
// base-1 rather than -1, so it is not an emptiness test.
func (l *commitLog) NewestOffset() int64 {
	return l.activeSegment().NextOffset() - 1
}

// RecoverTail reconciles the high watermark with the log's REAL tail after a
// crash. The HW checkpoint is periodic (≤ HWCheckpointInterval stale), so a
// reopened log can hold committed, previously-SERVED records above it;
// truncating to the checkpoint (the old recovery) retroactively unwrote them
// — re-emission after replay consolidates batches differently, so tailing
// consumers were left holding rows the new history never retracts, and
// offset markers persisted elsewhere (state WALs) overstated the truncated
// tail. Instead, walk the suffix above the checkpoint: every structurally
// valid record is recovered (visibility above the HW stays gated by
// transaction markers); only a torn suffix (power loss mid-write) is truncated.
//
// This does NOT decide transactions. It moves the watermark and truncates a
// torn suffix; the open-time LSO/seq/abort rebuild that decides a dangling one
// belongs to the caller, and nothing here manufactures an abort. The previous
// wording — "a dangling open tx is aborted by recovery exactly as before" —
// meant only that this method did not change that behaviour, and read as a
// promise to perform it. See the interface doc for what an undecided
// transaction costs.
func (l *commitLog) RecoverTail() error {
	hw := l.HighWatermark()
	tail, err := l.RepairTail()
	if err != nil {
		return err
	}
	// The publish half, and the whole of what RepairTail refuses to do. Only a
	// log that is its own authority may take this step; see RepairTail's
	// documentation for why a replica must not.
	if tail > hw {
		l.SetHighWatermark(tail)
	}
	return nil
}

func (l *commitLog) RepairTail() (int64, error) {
	hw := l.HighWatermark()
	newest := l.NewestOffset()
	if newest <= hw {
		return newest, nil
	}
	start := hw + 1
	if oldest := l.OldestOffset(); oldest >= 0 && start < oldest {
		start = oldest
	}
	// A non-blocking (no-wait) scan: it returns io.EOF the moment it drains the
	// readable bytes rather than parking for appends that will never arrive.
	// Recovery scans a static tail, so if the reconstructed LEO (newest) ever
	// overshoots the log actually on disk, this terminates instead of hanging.
	r, err := l.newRecoveryReader(start)
	if err != nil {
		// The amputation below is for a PHANTOM tail: the index claims offsets
		// above the checkpoint that the log does not contain, so there is
		// nothing to scan and nothing to keep. ErrSegmentNotFound is the log
		// saying exactly that, and it is the only error here that does.
		//
		// EVERY OTHER FAILURE MEANS "I COULD NOT LOOK", NOT "THERE IS NOTHING
		// THERE", and the two must not share an arm. newSourceReader answers a
		// log closing or deleted underneath recovery with ErrCommitLogClosed or
		// ErrCommitLogDeleted, and a compaction swap that outlasted its eight
		// retries with ErrSegmentClosed or ErrSegmentReplaced. None of those is
		// a statement about the tail.
		//
		// Amputating on them is not a conservative default, it is data loss. On
		// a replicated partition the above-watermark tail is not spare capacity
		// -- a follower fetches before records commit, so everything between the
		// commit boundary and the log end is ordinary replicated content on
		// every open. Truncate(hw+1) discards all of it to resolve an error that
		// was never about it. Report instead and let the caller retry; a tail
		// this could not read is still on disk.
		//
		// Same shape as the leader-epoch defect reverted in v0.103.0: an ABSENCE
		// (no successful read) was being read as a FACT about the world (no
		// record). It is a fact about the reader.
		if !errors.Is(err, ErrSegmentNotFound) {
			return l.NewestOffset(), err
		}
		// The phantom case is destructive and used to be silent, which left an
		// operator with a shorter log and nothing naming the step that shortened
		// it. durable_streams chose RepairTail over RecoverTail specifically on
		// its "truncates a torn or phantom suffix" contract; when this fires it
		// is that contract being exercised, and it should say so.
		slog.Warn("commitlog: no readable record above the checkpoint; amputating the tail",
			slog.String("path", l.Path),
			slog.Int64("from", start),
			slog.Int64("high_watermark", hw),
			slog.Int64("newest", newest),
			slog.Any("err", err),
		)
		if terr := l.Truncate(hw + 1); terr != nil {
			return l.NewestOffset(), terr
		}
		return l.NewestOffset(), nil
	}
	lastGood := hw
	headers := make([]byte, msgSetHeaderLen)
	ctx := context.Background()
	for {
		_, off, _, _, rerr := r.ReadMessage(ctx, headers)
		if rerr != nil {
			if errors.Is(rerr, ErrCommitLogReadonly) {
				break
			}
			if errors.Is(rerr, io.EOF) {
				// The readable log drained before the reconstructed LEO: the
				// segment metadata claims more records than the log holds on
				// disk (an index-ahead-of-log inconsistency). Truncate the
				// un-backed phantom suffix rather than trusting the index.
				slog.Warn(
					"commitlog: recovery LEO overshoots the log on disk; truncating un-backed tail",
					slog.String("path", l.Path),
					slog.Int64("lastGood", lastGood),
					slog.Int64("expectedNewest", newest),
				)
			}
			// Torn or phantom suffix: keep everything before it, drop the rest.
			if terr := l.Truncate(lastGood + 1); terr != nil {
				return l.NewestOffset(), terr
			}
			break
		}
		lastGood = off
		if off >= newest {
			break
		}
	}
	// The log's own tail rather than lastGood, and they agree: the loop leaves
	// by truncating everything above lastGood, or by reaching newest. Asking the
	// log keeps the answer true on the paths that never entered the loop.
	return l.NewestOffset(), nil
}

// ActiveSegmentBase returns the base offset of the active (unsealed) segment.
// Cleaning passes only rewrite segments sealed before they start, so offsets
// at or above this value are untouched by any concurrently running clean.
func (l *commitLog) ActiveSegmentBase() int64 {
	return l.activeSegment().BaseOffset
}

// OldestOffset returns the offset of the first message in the log or -1 if
// empty.
func (l *commitLog) OldestOffset() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	// The first SURVIVING segment, not the first entry. A retention pass deletes
	// as it walks and does not publish the survivors until it ends, so during
	// one the head of this list is a segment whose files are gone — and
	// answering with its base offset tells a caller the log starts somewhere a
	// read from that offset will not reach. A reader that trusted it saw records
	// "disappear" between the offset it was told and the first one it got back.
	for _, s := range l.segments {
		if seg, ok := s.current(); ok {
			return seg.FirstOffset()
		}
	}
	return l.segments[len(l.segments)-1].FirstOffset()
}

// LocalBytes reports how many bytes of log data this log occupies on LOCAL
// disk.
//
// It exists for the caller that has to decide what MOVING a log would cost, and
// its two exclusions follow from that question rather than from convenience:
//
//   - offloaded segments do not count. Their bytes are in a SegmentStore that
//     whoever takes the log over reads the same way this process does, so the
//     move does not copy them. A tiered log with a terabyte in object storage
//     and one live segment costs one live segment to move, and reporting the
//     terabyte would refuse every move of exactly the logs that are cheapest.
//   - indexes do not count. They are derived: a copy rebuilds its own, so
//     their bytes are never transferred.
//
// Computed from the positions the segments already hold, so this is arithmetic
// over a lock and not a walk of the filesystem — cheap enough to ask on a
// timer, which is the only way anything watching a whole broker can ask it.
//
// Segments mid-replacement are followed to their replacement and dropped if
// gone, the same rule OldestOffset uses: during a compaction or a retention
// pass the head of the list can be a segment whose files no longer exist, and
// counting it would report space that has already been given back.
func (l *commitLog) LocalBytes() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	var n int64
	for _, s := range l.segments {
		seg, ok := s.current()
		if !ok || seg.isOffloaded() {
			continue
		}
		n += seg.PhysicalSize()
	}
	return n
}

// EarliestOffsetAfterTimestamp returns the earliest offset whose timestamp is
// greater than or equal to the given timestamp.
func (l *commitLog) EarliestOffsetAfterTimestamp(timestamp int64) (int64, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.earliestOffsetAfterTimestampLocked(timestamp)
}

// earliestOffsetAfterTimestampLocked is EarliestOffsetAfterTimestamp with the
// read lock already held, so LatestOffsetBeforeTimestamp can be defined in terms
// of it rather than carrying a second copy of the segment search — which is how
// the copy it did carry came to have a different set of bugs.
func (l *commitLog) earliestOffsetAfterTimestampLocked(timestamp int64) (int64, error) {
	// Find the first segment whose base timestamp is greater than the given
	// timestamp.
	// findSegmentIndexByTimestamp cannot fail: it reads each segment's own base
	// timestamp rather than its index, and handles the empty segment itself (see
	// the comment there). It used to return an error, and this had an io.EOF arm
	// besides — each removed when the thing that could produce it went, because
	// the only thing an unreachable arm can still do is convert a future failure
	// into a fabricated offset the caller would trust.
	idx := findSegmentIndexByTimestamp(l.segments, timestamp)
	// Search the previous segment for the first entry whose timestamp is
	// greater than or equal to the given timestamp. If this is the first
	// segment, just search it.
	at := 0
	if idx > 0 {
		at = idx - 1
	}
	// And keep walking back while the segment BEFORE this one still ends at or
	// after the target, because then it holds the earlier answer.
	//
	// The search above is by BASE timestamp and strictly greater, so a target
	// equal to some segment's base lands on that segment — and a timestamp does
	// not stop at a segment boundary. Records are stamped from a clock coarser
	// than the rate they are appended at, so a run of them shares an instant;
	// when a roll falls inside such a run, the new segment's base is exactly the
	// timestamp the previous segment's tail is still carrying. Asking for it
	// then answered with the first record of the LATER segment, and every record
	// of that instant in the earlier one — the ones the caller asked for first —
	// was skipped. A resume point is handed straight to a reader, so what that
	// costs is those records, silently.
	//
	// Bounded by a segment that ends before the target, which is where the
	// answer provably is not. In practice it steps back once: a tie has to span
	// the boundary to be here at all, and one clock tick does not usually span
	// whole segments.
	//
	// Deliberately NOT resolved through current(), unlike the search below. This
	// only picks where to start, and a rewrite can only DROP records, so a stale
	// segment's LastWriteTime is at or after its replacement's — which makes the
	// condition true at least as often and steps back at least as far. Erring
	// backwards is free here: the forward loop simply searches one more segment
	// that holds no match. Reading a stale field cannot produce a wrong ANSWER
	// where it cannot produce a wrong STOPPING POINT.
	for at > 0 && l.segments[at-1].LastWriteTime() >= timestamp {
		at--
	}
	// Then forward from there, taking the first segment that holds an entry at
	// or after the target. A loop rather than "this segment, or else the next
	// one", which is what it used to be under idx < len(segments)-1, and which
	// was wrong three ways:
	//
	//   - The bound excluded the LAST segment, so a target landing in the gap
	//     between the previous segment's tail and the last segment's base — a
	//     roll that coincides with a pause, which is just a stream written to
	//     again after a quiet moment — was answered with the next assignable
	//     offset. Everything in that final segment was then in the caller's past
	//     by construction: it resumes from the end of the log and waits, having
	//     been told records sitting right there have already been handled.
	//   - "The next one" was segments[idx], which is not the segment after the
	//     one searched when idx is 0 — the state an empty log is in, since an
	//     empty segment sorts after every timestamp and the search lands on it
	//     rather than past it. That re-searched the segment that had just come up
	//     empty.
	//   - And one step was not always enough. The segment after the answer's may
	//     itself be empty — the active segment in the window just after a roll —
	//     and a single step landed on it and reported its not-found as a real
	//     error rather than reading past it.
	//
	// Bounded by the segment count and normally stopping at the first or second
	// iteration: everything skipped is a segment holding no record at or after
	// the target, which past the answer's segment means an empty one.
	for i := at; i < len(l.segments); i++ {
		entry, err := findEntryByTimestampResolving(l.segments[i], timestamp)
		if err == nil {
			return entry.Offset, nil
		}
		// ErrEntryNotFound only. io.EOF was accepted here too, which meant a
		// truncated index — position claiming more entries than are mapped — was
		// answered with an offset instead of an error. errors.Is, so a wrapped
		// not-found still reads as one.
		if !errors.Is(err, ErrEntryNotFound) {
			// The log's own state is tested BEFORE the error is reported, in
			// newSourceReader's order and for its reason: "the log is gone"
			// explains any failure the search produced, and a caller that cannot
			// tell it from a compaction swap has to guess whether to retry.
			//
			// Without this the pair below escaped as ErrSegmentClosed —
			// findEntryByTimestampResolving retries on segmentSwapped and then
			// returns the sentinel raw — whose documented remedy is re-resolve
			// and retry. So a closed log told a caller to fetch again, forever,
			// and a DELETED one said "segment has been closed": the wrong cause
			// wearing a retryable spelling. It is the same defect as #309/#313,
			// reached through the timestamp door, and it is fixed here rather
			// than in the two public methods because both route through this one
			// — a rule transcribed to two call sites grows a dissimilar copy.
			//
			// l.deleted is read DIRECTLY rather than through IsDeleted(): this
			// runs under l.mu.RLock() held by both public callers, and
			// IsDeleted() takes that same lock. sync.RWMutex documents recursive
			// read locking as not allowed for the reason that applies here —
			// eleven sites take l.mu.Lock(), and one arriving between the outer
			// RLock and the inner one blocks both. IsClosed() is a channel select
			// holding no lock, so it is safe as written. Whether an accessor is
			// callable is a property of the caller, not of the accessor.
			//
			// Stated as an invariant and not defended by a test on purpose:
			// swapping the field read back for IsDeleted() passed the tests below,
			// including the one that appends from a second goroutine, because
			// appends take appendMu rather than l.mu and this arm is only reached
			// on a log that is closed or deleted — where nothing else is writing.
			// The violation is invisible to every test that can reach it, which
			// makes it a lint rather than a guard; do not read the absence of a
			// red run as permission to use the accessor here.
			if l.deleted {
				return 0, ErrCommitLogDeleted
			}
			if l.IsClosed() {
				return 0, ErrCommitLogClosed
			}
			return 0, errors.Wrap(err, "failed to find log entry for timestamp")
		}
	}
	// Nothing in the log is at or after the target, so it is beyond the end:
	// answer with the next assignable offset.
	//
	// Not resolved through current(), unlike the loop above, because the LAST
	// segment is the active one and no pass touches it: compaction and
	// consolidation both walk segments[:len-1] and re-append the last unchanged,
	// and retention deletes from the oldest end. So there is no mid-pass state
	// for this one to be in, and an arm for it would be an arm nothing reaches.
	return l.segments[len(l.segments)-1].NextOffset(), nil
}

// findEntryByTimestampResolving searches the segment that CURRENTLY holds s's
// records for the first entry at or after timestamp, riding out a compaction
// pass replacing that segment underneath the search.
//
// A pass rewrites and removes segments as it walks them and swaps l.segments
// only at the very end, so mid-pass the published list hands out segments that
// are already replaced or gone. Searching one directly answers ErrSegmentReplaced
// — which the caller correctly refuses to read as "not in this segment" and
// returns as an error — so a lookup by timestamp failed at random on a healthy
// log, for records sitting in the replacement. The offset path has resolved
// through current() since that same symptom was fixed for readers; this path
// never learned, and both public timestamp lookups inherited it because
// LatestOffsetBeforeTimestamp is defined in terms of the loop above.
//
// Resolving is necessary but not sufficient: current() and the search are two
// steps, and a pass can replace the resolved segment between them. So it
// retries, the same answer newSourceReader gives for the same two-step problem
// on the offset side, under the same bound and the same segmentSwapped
// predicate — ErrSegmentClosed and ErrSegmentReplaced are one condition wearing
// two names, and which one surfaces depends only on where the caller happened to
// touch the segment.
//
// The honest limit, because the difference matters to anyone changing this: the
// RESOLVE is covered — remove it and the test fails in 0.13s. The RETRY is not.
// Its window is a few instructions wide, and with it removed that same test
// passed 8 runs out of 8, having failed once at 3s in an earlier five-run
// sample. So it is not registered in guardcheck, and it rests on that single
// observation plus the precedent, not on a test that bites. Do not read its
// absence from guardcheck as evidence it is unnecessary; read it as the window
// being too narrow to schedule.
//
// Re-resolution starts from s, not from the segment just resolved, so each
// attempt follows the replacement chain from the published entry rather than
// from a link that may itself now be stale.
//
// A gone segment reports ErrEntryNotFound rather than an error: it was rewritten
// to nothing or deleted outright, so there is no entry in it to find, and the
// caller's not-found arm already does the right thing with that — move to the
// next segment. A genuine read failure is untouched and still reaches the
// caller, which is the distinction that arm exists to draw.
func findEntryByTimestampResolving(s *segment, timestamp int64) (*entry, error) {
	var err error
	for range readerResolveAttempts {
		seg, ok := s.current()
		if !ok {
			return nil, ErrEntryNotFound
		}
		var e *entry
		if e, err = seg.findEntryByTimestamp(timestamp); err == nil || !segmentSwapped(err) {
			return e, err
		}
	}
	return nil, err
}

// LatestOffsetBeforeTimestamp returns the latest offset whose timestamp is less
// than or equal to the given timestamp.
func (l *commitLog) LatestOffsetBeforeTimestamp(timestamp int64) (int64, error) {
	l.mu.RLock()
	defer l.mu.RUnlock()

	// Nothing in the log is at or before a time the whole log starts after.
	//
	// FirstWriteTime() of the oldest surviving segment, which is where the log
	// begins now rather than where it began: retention has taken everything
	// under it, and answering with a record that is gone would be worse than
	// refusing.
	//
	// Segment 0 is the one a maintenance pass is most likely to have just
	// rewritten or removed, and this reads it unresolved on purpose. The error
	// direction is what makes that safe: a rewrite only DROPS records, so the
	// stale first write time is at or before its replacement's, and a stale entry
	// makes this condition LESS likely to hold. So the reading can only ever
	// refuse too rarely, never too often — and the case it then falls through to
	// is a search that answers with the earliest surviving record at or after the
	// target, which is a better answer than the refusal anyway. Resolving here
	// would buy a slightly earlier ErrTimestampBeforeLog and nothing else.
	if timestamp < l.segments[0].FirstWriteTime() {
		return 0, ErrTimestampBeforeLog
	}

	// The latest record at or before T is the one BELOW the earliest record
	// strictly after T, which is the other function's whole job. Defined that way
	// rather than searched for directly, because searching for it directly is
	// what this function used to do and it got the same class of thing wrong:
	// findEntryByTimestamp answers with the FIRST entry carrying a timestamp, so
	// an exact match returned the first record of a run sharing an instant where
	// the contract asks for the last — and the segment it searched was picked
	// without the walk-back, so a run spanning a boundary missed by however much
	// of it was on the other side. Neither showed in any test because every case
	// gave each record a timestamp of its own.
	//
	// timestamp+1 rather than timestamp: "after" here has to be strict, or the
	// run carrying T would be excluded along with it.
	if timestamp == math.MaxInt64 {
		// Saturated rather than wrapped. There is nothing after the largest
		// representable instant, so the answer is the newest record — and +1
		// would turn that into the one below the oldest.
		//
		// LastOffset(), not the bare field: this runs concurrently with appends,
		// which mutate lastOffset under the segment's write lock.
		return l.segments[len(l.segments)-1].LastOffset(), nil
	}
	after, err := l.earliestOffsetAfterTimestampLocked(timestamp + 1)
	if err != nil {
		return 0, err
	}
	return after - 1, nil
}

// SetHighWatermark sets the high watermark on the log. All messages up to and
// including the high watermark are considered committed.
func (l *commitLog) SetHighWatermark(hw int64) {
	l.mu.Lock()
	if hw > l.hw {
		l.hw = hw
		l.notifyHWChange()
	}
	l.mu.Unlock()
	// No flush here. The HW reaches disk on a tick (HWCheckpointInterval, 5s by
	// default) and again on Close, so a
	// checkpoint is at most that stale; recovery is written to expect exactly
	// that and clamps to what the log can prove it holds.
	//
	// Flushing here instead would put an fsync on the commit path, once per
	// watermark advance, to save at most one tick of staleness — and a checkpoint
	// AHEAD of the data it describes is the dangerous direction, not behind it.
}

// OverrideHighWatermark sets the high watermark using the given value, even when
// it is below the current one — the deliberate exception to SetHighWatermark's
// monotonicity. See the interface doc for the state it exists to construct, and
// for why deleting it was wrong.
func (l *commitLog) OverrideHighWatermark(hw int64) {
	l.mu.Lock()
	l.hw = hw
	l.notifyHWChange()
	l.mu.Unlock()
}

// notifyHWChange signals all HW waiters to wake up because the HW has changed.
// This must be called within the log mutex.
func (l *commitLog) notifyHWChange() {
	l.hwGen++
	for r, ch := range l.hwWaiters {
		ch <- false
		delete(l.hwWaiters, r)
	}
}

// notifyReadonly signals all HW waiters to wake up if the HW is caught up to
// the LEO because the log has become readonly. This must be called within the
// log mutex.
func (l *commitLog) notifyReadonly() {
	if l.hw < l.NewestOffset() {
		return
	}
	// HW is caught up to LEO so notify HW waiters.
	for r, ch := range l.hwWaiters {
		ch <- true
		delete(l.hwWaiters, r)
	}
}

// waitForHW registers an HW waiter and returns a channel which will receive a
// bool either when the HW changes (false) or the log has become readonly
// (true).
func (l *commitLog) waitForHW(r contextReader, hw int64) <-chan bool {
	wait := make(chan bool, 1)
	l.mu.Lock()
	if l.hw != hw {
		// HW has changed since reader last checked so they can unblock now.
		wait <- false
	} else if l.hw >= l.NewestOffset() && l.IsReadonly() {
		// Log is readonly and HW is caught up to LEO so return an error to reader.
		//
		// AT OR ABOVE, not exactly at. A watermark above the tail is a state a
		// caller reaches legitimately — a follower is told what the leader
		// committed before the records arrive — and since v0.96.0 the reader
		// survives it, serving what the log holds and waiting for the rest.
		// Equality alone therefore left the one wait that can never end: this
		// log is readonly, so no Append will move the watermark or the tail, and
		// nothing else wakes an HW waiter. The reader parked until its own
		// caller gave up, on a log that had already declared it was finished.
		//
		// Reachable only since v0.96.0, which is why the equality survived: an
		// over-set watermark used to fail reader CONSTRUCTION, so there was no
		// reader in this state to park.
		//
		// Ending it is what the readonly contract already says happens when a
		// reader is caught up with what the log holds, and it stays consistent
		// with the equality case in the one way that matters: both end a reader
		// that has been served everything present, on a log that is done.
		wait <- true
	} else {
		// Reader needs to wait for HW to advance.
		l.hwWaiters[r] = wait
	}
	l.mu.Unlock()
	return wait
}

func (l *commitLog) removeHWWaiter(r contextReader) {
	l.mu.Lock()
	delete(l.hwWaiters, r)
	l.mu.Unlock()
}

// HighWatermark returns the high watermark for the log.
func (l *commitLog) HighWatermark() int64 {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.hw
}

// NewLeaderEpoch indicates the log is entering a new leader epoch.
func (l *commitLog) NewLeaderEpoch(epoch uint64) error {
	return l.leaderEpochCache.Assign(epoch, l.NewestOffset())
}

// LastOffsetForLeaderEpoch returns the INCLUSIVE last offset belonging to the
// named epoch, or the log end offset when no larger epoch is recorded — the
// probing follower is level with this log or ahead of it, and has nothing to
// discard.
//
// Inclusive on BOTH branches, and deliberately so: the fallback is
// NextOffset()-1, not NextOffset(). The cache arm looks up epoch+1 because both
// write paths anchor each epoch at the offset the log had ALREADY reached when
// it opened, so the successor's recorded offset IS the named epoch's last
// record. Read either arm as an exclusive next-epoch start and the follower
// keeps one record too many.
//
// The log end is substituted only when the cache has NO entry to answer from,
// which is why the cache reports that separately rather than by returning -1.
// -1 is a real answer -- the epoch wrote nothing, discard everything from 0 --
// and it is the ordinary recording for the first epoch of any log. Conflating
// the two answered "you are level with me, keep everything" to a follower that
// should have been told to keep none of it.
//
// An Epoch that carries no epoch at all is refused with ErrUnknownLeaderEpoch.
// See Epoch for why that is a refusal and not a default: the caller truncates
// to the answer, so an offset returned to a question the log cannot actually
// answer is a deletion instruction it invented. An epoch the cache has no entry
// for is a different thing and IS answered, from the fallback above.
func (l *commitLog) LastOffsetForLeaderEpoch(epoch Epoch) (int64, error) {
	e, known := epoch.Get()
	if !known {
		return 0, ErrUnknownLeaderEpoch
	}
	offset, found := l.leaderEpochCache.LastOffsetForLeaderEpoch(e)
	if !found {
		offset = l.activeSegment().NextOffset() - 1
	}
	return offset, nil
}

// LastLeaderEpoch returns the latest leader epoch for the log.
func (l *commitLog) LastLeaderEpoch() uint64 {
	return l.leaderEpochCache.LastLeaderEpoch()
}

func (l *commitLog) activeSegment() *segment {
	return (*segment)(atomic.LoadPointer((*unsafe.Pointer)(unsafe.Pointer(&l.vActiveSegment))))
}

// stopBackgroundLoops stops both tick timers before l.closed is closed, so no
// tick starts on a log that reads as closed, and waits for a cleaner tick in
// flight, which works on segments outside l.mu. A checkpoint tick touches
// segments only under l.mu, so it is joined by shutdown instead, which must not
// wait on a file write nothing can cancel. Idempotent; MUST NOT be called
// holding l.mu.
func (l *commitLog) stopBackgroundLoops() {
	l.closeOnce.Do(func() {
		l.checkpointTicks.stop()
		l.cleanerTicks.stop()
		close(l.closed)
	})
	l.cleanerTicks.wait()
}

// closeWaitBudget bounds how long Close and CloseDiscarding wait on the
// high-watermark file. Longer than waitedOnRetryBudget, so a write riding out a
// held handle still reports to the caller.
var closeWaitBudget = 2 * waitedOnRetryBudget

// shutdown stops the loops; writes the high-watermark file a last time with
// the write prepare returns (nil writes nothing), after any checkpoint already
// in flight; closes the segments with closeSegments; then gives the directory
// back. No checkpoint starts after the last write, because l.closed is closed.
//
// Only the first shutdown of a log does that work; a later or concurrent one
// waits for it and returns nil, so no caller returns while a write of another
// caller's can still land.
//
// A write in flight is one syscall nothing can cancel, so shutdown waits for
// the write and the release at most closeWaitBudget. Past that it returns with
// the segments closed, and the directory stays claimed until the write lands:
// a second opener sees ErrLogLocked rather than a checkpoint of ours landing
// over its own.
func (l *commitLog) shutdown(prepare func() (func() error, error), closeSegments func() error) error {
	l.stopBackgroundLoops()

	l.mu.Lock()
	if done := l.shutdownDone; done != nil {
		l.mu.Unlock()
		select {
		case <-done:
		case <-time.After(closeWaitBudget):
		}
		return nil
	}
	shutdownDone := make(chan struct{})
	l.shutdownDone = shutdownDone
	last, prepareErr := prepare()
	l.mu.Unlock()

	written := make(chan error, 1)
	released := make(chan error, 1)
	segmentsDone := make(chan struct{})
	go func() {
		defer close(shutdownDone)
		var err error
		l.cpMu.Lock()
		if last != nil {
			err = last()
		}
		l.cpMu.Unlock()
		written <- err
		<-segmentsDone
		l.checkpointTicks.wait()
		l.mu.Lock()
		released <- l.dirLock.release()
		l.mu.Unlock()
	}()

	ctx, cancel := context.WithTimeout(context.Background(), closeWaitBudget)
	defer cancel()
	errs := []error{prepareErr}
	pendingWrite := true
	select {
	case err := <-written:
		errs = append(errs, err)
		pendingWrite = false
	case <-ctx.Done():
	}
	// Closing the segments is the part nothing else will do, so a failed or
	// stalled write never skips it.
	l.mu.Lock()
	errs = append(errs, closeSegments())
	l.mu.Unlock()
	close(segmentsDone)

	select {
	case err := <-released:
		if pendingWrite {
			errs = append(errs, <-written)
		}
		return stderrors.Join(append(errs, err)...)
	case <-ctx.Done():
		go l.reportLateShutdown(pendingWrite, written, released)
		return stderrors.Join(errs...)
	}
}

func (l *commitLog) reportLateShutdown(pendingWrite bool, written, released <-chan error) {
	var err error
	if pendingWrite {
		err = <-written
	}
	if err = stderrors.Join(err, <-released); err != nil {
		slog.Warn("log shutdown failed after Close returned",
			slog.String("path", l.Path), slog.String("err", err.Error()))
	}
}

// closeSegmentsOnly closes every segment WITHOUT checkpointing the high
// watermark; Close writes its checkpoint separately and Delete writes none. The
// caller must hold l.mu. Idempotent: a second call is a no-op.
func (l *commitLog) closeSegmentsOnly() error {
	if l.segmentsClosed {
		return nil
	}
	// Close EVERY segment before reporting any failure — the same rule
	// closeSegment holds over its two halves, one level up and for the same
	// reason. Returning at the first error left every LATER segment open, and
	// this is the last walk of the set: segmentsClosed is about to stop
	// anything installing into it, and no caller retries a Close it was already
	// told failed. So a single failing segment took the rest with it, holding
	// file handles and index mmaps for the life of the process — and on Windows
	// a mapped index cannot be unlinked, so the directory could not be removed
	// either.
	var errs []error
	for _, segment := range l.segments {
		if err := segment.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	// Set regardless: the set HAS been walked, which is the whole claim this
	// flag makes. Leaving it false to permit a retry would reopen the window a
	// concurrent rewrite installs into, trading a leak nobody retries for one
	// that happens on its own.
	l.segmentsClosed = true
	return stderrors.Join(errs...)
}

// Close stops the background loops, checkpoints the high watermark, closes each
// segment and gives the directory back. See shutdown for a checkpoint the OS
// stalls.
func (l *commitLog) Close() error {
	return l.shutdown(l.finalCheckpoint, l.closeSegmentsOnly)
}

// finalCheckpoint syncs the active segment and returns the write that records
// the high watermark, or nil when the sync failed: a checkpoint ahead of the
// data it describes is the dangerous direction. The caller must hold l.mu, and
// the write runs under cpMu: it writes nothing when the file already says hw.
func (l *commitLog) finalCheckpoint() (func() error, error) {
	hw, gen := l.hw, l.hwGen
	if err := l.syncActiveSegment(); err != nil {
		return nil, err
	}
	return func() error {
		if l.checkpointed.covers(gen) {
			return nil
		}
		return l.writeCheckpoint(hw, waitedOnRetryBudget)
	}, nil
}

// CloseDiscarding closes the log without making any of it durable, and poisons
// the directory so that opening it again fails with ErrLogDiscarded.
//
// It is for a caller who is about to throw the directory away — a test fixture,
// a scratch log — and whose cost is dominated by the fsyncs of an orderly
// close. It stops the background loops and closes every segment exactly as
// Close does, but skips the high-watermark checkpoint (which fsyncs the active
// segment before writing) and closes each segment's index discarding rather
// than flushing it. What survives on disk is whatever the OS had already
// written.
//
// A METHOD rather than an Option, and close-time rather than construction-time,
// for reasons the two consumers who asked for it supplied between them. A
// construction flag would make EVERY close of that log skip the checkpoint,
// including the intermediate ones — so a fixture that closes and reopens its
// log mid-test would silently resume from a stale high watermark, which is the
// v0.93.1 trap with a config knob attached. And a config struct cannot call a
// method, so "unreachable from production configuration" holds for free rather
// than by review.
//
// Delete remains the right call for a log whose directory is being removed
// outright: it skips the same checkpoint AND removes the files, and leaves no
// marker because there is nothing left to mark. CloseDiscarding is for the case
// where the directory outlives the log — most often because something else owns
// it, like a t.TempDir() that will be swept at the end of the run.
func (l *commitLog) CloseDiscarding() error {
	// The marker goes down before the segments close unless the OS stalls it:
	// it is the only thing between a discarded directory and a silent reopen,
	// so it is worth writing before the state it describes exists.
	return l.shutdown(func() (func() error, error) { return l.markDiscarded, nil }, l.discardSegments)
}

// discardSegments closes every segment non-durably. The caller must hold l.mu.
// Idempotent, like closeSegmentsOnly.
func (l *commitLog) discardSegments() error {
	if l.segmentsClosed {
		return nil
	}
	var errs []error
	for _, segment := range l.segments {
		// closeDiscarding wants the segment lock held, as close() does; Close()
		// is the variant that takes it for you and there is no discarding twin.
		segment.Lock()
		err := segment.closeDiscarding()
		segment.Unlock()
		if err != nil {
			errs = append(errs, err)
		}
	}
	l.segmentsClosed = true
	return stderrors.Join(errs...)
}

// markDiscarded writes hwDiscardedMarker over the high-watermark file.
//
// A plain os.WriteFile, where checkpointHW writes through a temp file, a rename
// and an fsync budget. That asymmetry is the point rather than an oversight:
// durability is precisely what this close is giving up, and spending an atomic
// write to record that fact would leave one fsync-bearing operation on a path
// whose reason to exist is having none. O_TRUNC makes the degradation safe — a
// torn write leaves a short prefix, which is neither the marker nor a number,
// so the reopen still refuses, just through the parse error rather than the
// sentinel.
func (l *commitLog) markDiscarded() error {
	file := filepath.Join(l.Path, hwFileName)
	if err := os.WriteFile(file, []byte(hwDiscardedMarker), 0o666); err != nil {
		return errors.Wrap(err, "failed to mark log discarded")
	}
	return nil
}

// Delete closes the log and removes all data associated with it from the
// filesystem.
func (l *commitLog) Delete() error {
	// Mark deleted before signaling close so a reader that unblocks on l.closed
	// reports ErrCommitLogDeleted rather than ErrCommitLogClosed, and so the
	// checkpoint loop skips writing to a directory about to be removed.
	l.mu.Lock()
	l.deleted = true
	if l.shutdownDone == nil {
		done := make(chan struct{})
		l.shutdownDone = done
		defer close(done)
	}
	l.mu.Unlock()

	l.stopBackgroundLoops()
	// Unlike Close, Delete waits out a checkpoint in flight, including one a
	// Close gave up on: the removal below cannot run under a rename into the
	// same directory.
	l.checkpointTicks.wait()
	l.cpMu.Lock()
	defer l.cpMu.Unlock()

	l.mu.Lock()
	defer l.mu.Unlock()
	// No final checkpoint: this log is being removed, so it is a note about
	// where to resume something that will not exist. Writing it is at best
	// wasted and at worst fatal to the delete — its error would return here,
	// before the release and the removal. See closeSegmentsOnly.
	//
	// The claim goes back on EVERY path out of here, including the one where a
	// segment refused to close. There is no retry that can recover it later:
	// Delete is terminal, and a caller whose Delete failed drops the log so the
	// name stays openable — durable_streams does exactly that. Once the last
	// reference is gone nothing can call Delete again, so a lock kept here is
	// kept until the process exits, and the directory is then neither
	// deletable nor openable. A transient sharing violation on one segment
	// would brick the name for the life of the process.
	//
	// Holding it buys nothing to weigh against that. The lock exists to stop a
	// SECOND WRITER, and this log is not one any more: l.deleted is set, the
	// background loops have been joined, and appends are refused. Whatever
	// handles leaked from the failed close have no writer behind them.
	//
	// Ordering is still release-then-remove, and on Windows that part is not
	// optional: the lock handle is opened with no sharing, so the lock file
	// cannot be unlinked while it is held and the removal would leave the
	// directory standing.
	closeErr := l.closeSegmentsOnly()
	if err := stderrors.Join(closeErr, l.dirLock.release()); err != nil {
		// No removeLogDir after a failed close, deliberately. Files are still
		// open, so the removal would half-succeed — and removeLogDir sequences
		// the descriptor last precisely so a partial failure leaves a log that
		// can still be opened. Deleting around held segments would strip that
		// protection and leave an openable log with pieces missing.
		return err
	}
	// Not removeAllWithRetry: the descriptor has to go last, or a delete that
	// fails on one held file leaves a log nothing can ever open again. See
	// removeLogDir.
	return removeLogDir(l.Path)
}

// IsDeleted returns true if Delete has run against this log.
func (l *commitLog) IsDeleted() bool {
	l.mu.RLock()
	defer l.mu.RUnlock()

	return l.deleted
}

// IsClosed reports whether this handle has been shut. See CommitLog.IsClosed
// for which methods make it true; restating that here is how a copy sheds it.
func (l *commitLog) IsClosed() bool {
	select {
	case <-l.closed:
		return true
	default:
		return false
	}
}

// Truncate removes all messages from the log starting at the given offset.
// Truncate takes appendMu because, like a segment roll, it redefines where an
// append lands — and unlike the write itself, the part that matters here is NOT
// ordered by the segment's own lock.
//
// It is tempting to argue that it is: Truncate calls Delete or Replace on the
// very segment an in-flight appender is holding, and both take that segment's
// write lock, so the two writes are ordered. That argument is wrong, and the
// test that goes with this found it. Before replacing the boundary segment,
// Truncate SCANS it to copy the records below the cut — and that scan runs
// outside the segment lock. An append extending the segment mid-scan leaves the
// copy holding a torn frame, and the rebuilt log then cannot be read end to
// end. Reproduced in roughly one run in eight.
//
// l.mu is a different matter, and this holds it only to publish. It is the lock
// every reader takes through segmentsSnapshot(), so holding it across the
// scan, the rewrite and the unlinks stopped the whole log for the length of
// the call — the same convoy TruncateBefore had. Holding appendMu makes this
// simpler than
// the fix there: nothing can roll a segment underneath the call, so the list at
// publish time is the list that was snapshotted, and there is no rebase to do.
func (l *commitLog) Truncate(offset int64) error {
	// Republish the tier after the segment set changes: dropping segments
	// can remove offloaded ones, and a manifest naming an object that is
	// gone sends a reader at something that will not open.
	defer func() { _ = l.writeTierManifest() }()
	l.cleanMu.Lock()
	defer l.cleanMu.Unlock()
	l.appendMu.Lock()
	defer l.appendMu.Unlock()

	l.mu.RLock()
	closed := l.segmentsClosed
	snapshot := l.segments
	l.mu.RUnlock()
	// A truncation builds a replacement segment, so running it on a log whose
	// segments have already been closed would leave that replacement open with
	// nothing left to close it. Same invariant the roll path holds: never
	// install a segment into a set that has already been walked.
	if closed {
		return ErrCommitLogClosed
	}
	seg, idx := findSegment(snapshot, offset)
	if seg == nil {
		// Nothing to truncate.
		return nil
	}

	// The segment holding the offset is rewritten without its tail, unless the
	// offset is exactly its base — then there is nothing of it to keep and it
	// goes whole, provided it is not the only one left.
	replace := seg.BaseOffset != offset || idx == 0

	// Build the replacement BEFORE deleting anything. The scan can fail, and
	// until the first Delete every failure can be returned with the log exactly
	// as it was found. Deleting first meant a failure here left l.segments
	// naming files that were already gone and vActiveSegment pointing at a
	// segment that was already closed — the call returned an error and the next
	// append died on it, which is a worse outcome than the truncation not
	// happening.
	var newSegment *segment
	if replace {
		var err error
		if newSegment, err = seg.Truncated(); err != nil {
			return err
		}
		// Every way out from here until Replace clears its suffix. The scan
		// below used to dispose of it on its own two failures and the deletes
		// further down on theirs, by hand and in two different shapes — and
		// between them they still missed the Replace call itself, which strands
		// the copy exactly the same way if the rename fails part-way. See
		// segment.dropIfUnpublished for why the suffix is the discriminator.
		defer newSegment.dropIfUnpublished()
		ss := newSegmentScanner(seg)
		defer ss.Close()
		for {
			ms, e, err := ss.Scan()
			if err != nil {
				// A scan ends for two very different reasons and this used to
				// treat them alike: it reached the end, or it hit something it
				// could not read. Both arrive as a non-nil error, and what
				// follows writes whatever was collected and DELETES the source —
				// so anything the scan could not reach was dropped, silently,
				// with the call reporting success. Rewriting a segment over an
				// unread suffix is the one thing that turns damage into loss.
				if !errors.Is(err, io.EOF) {
					return fmt.Errorf("%w: truncate of segment %d: %w",
						ErrSegmentUnreadable, seg.BaseOffset, err)
				}
				break
			}
			if ms.Offset() >= offset {
				break
			}
			if err := newSegment.WriteMessageSet(ms, []*entry{e}); err != nil {
				return err
			}
		}
	}

	// Delete all following segments, with l.mu released.
	//
	// Before the publish, and deliberately unlike TruncateBefore, which unlinks
	// after it. The records above the cut are the ones this call exists to make
	// unreachable — a follower reconciling after an unclean election is being
	// told they diverged — so the window where they can still be served has to
	// be the earliest one available, not the latest. Deleted-but-still-listed is
	// exactly the mid-pass state current() is written for: it answers ok=false
	// and findSegment moves on, which is what a reader does once a pass has
	// finished anyway.
	deleted := 0
	for i := idx + 1; i < len(snapshot); i++ {
		if err := l.deleteSegment(snapshot[i]); err != nil {
			return err
		}
		deleted++
	}
	if !replace {
		if err := l.deleteSegment(seg); err != nil {
			return err
		}
		deleted++
	}

	// Renaming the rewrite over its source and linking the two, also outside the
	// lock. It has to happen before the publish either way: it is what makes a
	// reader holding the old snapshot resolve into the replacement rather than
	// into a segment that is simply gone.
	if replace {
		if err := newSegment.Replace(seg); err != nil {
			return err
		}
	}

	// Retain all preceding segments.
	segments := make([]*segment, len(snapshot)-deleted)
	for i := 0; i < idx; i++ {
		segments[i] = snapshot[i]
	}
	if replace {
		segments[idx] = newSegment
	}
	activeSegment := segments[len(segments)-1]

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.segmentsClosed {
		// Closed underneath us. closeSegments has already walked the set, so
		// publishing into it would leave the replacement open with nothing left
		// to close it — the same invariant checked on the way in, re-checked
		// because the lock was down in between.
		//
		// Close it rather than delete it. Replace has already renamed it over
		// its source, so what is on disk is the truncated log and a reopen finds
		// exactly that; only the handle would leak. Deleting would throw away
		// the work AND leave the source gone.
		if newSegment != nil {
			_ = newSegment.Close()
		}
		return ErrCommitLogClosed
	}
	atomic.StorePointer((*unsafe.Pointer)(unsafe.Pointer(&l.vActiveSegment)),
		unsafe.Pointer(activeSegment))
	l.segments = segments

	// A truncation can cut below the watermark, and then the watermark names
	// records that are gone. Clamp it, for the same reason and with the same
	// warning as a checkpoint that overshoots the log on reopen: the records are
	// not there, and a log does not get to keep asserting they are.
	//
	// Reachable in production rather than in theory. A follower reconciling
	// against a leader promoted from OUTSIDE the ISR — an unclean election — is
	// told to truncate below what it had locally committed, which is the whole
	// point of an unclean election and not something this call should refuse.
	//
	// Leaving it unclamped was worse than un-committing the records, because
	// SetHighWatermark is monotonic and cannot bring the watermark back down.
	// The log served NO committed reads at all until it was reopened — the
	// watermark resolved to no segment, so every committed reader failed to
	// build — and nothing said why at the point that caused it.
	if newest := activeSegment.NextOffset() - 1; l.hw > newest {
		slog.Warn("commitlog: truncation cut below the high watermark; clamping",
			slog.String("path", l.Path),
			slog.Int64("hw", l.hw),
			slog.Int64("newest", newest),
			slog.Int64("truncated_at", offset),
		)
		l.hw = newest
		l.notifyHWChange()
	}
	return l.leaderEpochCache.ClearLatest(offset)
}

// OffloadBefore offloads the log bytes of every sealed segment entirely below
// minOffset to the log's primary tier. See the interface doc.
func (l *commitLog) OffloadBefore(minOffset int64) (int, error) {
	tier, ok := l.primaryTier()
	if !ok {
		return 0, nil
	}
	// An object in the tier is trusted by offset range: replicas adopt it in
	// place of their own copy. A record above the high watermark can still be
	// truncated and rewritten by a new leader, so it never enters the tier.
	minOffset = min(minOffset, l.HighWatermark()+1)
	if minOffset <= 0 {
		return 0, nil
	}
	l.cleanMu.Lock()
	defer l.cleanMu.Unlock()
	if !l.tierWritable(tier.Name) {
		// A log that does not own the tier frees what the owner has already put
		// there, on the same schedule and writing nothing.
		n, _, err := l.followTierLocked(minOffset)
		return n, err
	}
	// A new owner adopts what its predecessor uploaded before uploading its own
	// copy of the same offsets, and uploads nothing over an entry it could not
	// adopt yet: superseding it would delete objects a follower may be serving
	// with nothing to swap to.
	adopted := 0
	var unadopted []TierObject
	if l.carryingForeignEntries(tier.Name) {
		var err error
		if adopted, unadopted, err = l.followTierLocked(minOffset); err != nil {
			return adopted, err
		}
	}
	// Snapshot the sealed segments (everything but the active one) under the
	// read lock; offloadTo mutates a segment internally but does not touch the
	// segment LIST, so it runs without the write lock and stays concurrent with
	// reads/appends on other segments.
	l.mu.RLock()
	var targets []*segment
	for i := 0; i < len(l.segments)-1; i++ {
		s := l.segments[i]
		if !s.isOffloaded() && s.LastOffset() >= 0 && s.LastOffset() < minOffset &&
			!overlapsAny(TierObject{BaseOffset: s.BaseOffset, EndOffset: l.segments[i+1].BaseOffset}, unadopted) {
			targets = append(targets, s)
		}
	}
	l.mu.RUnlock()

	n := adopted
	for _, s := range targets {
		// Gate on convergence: never offload a segment that still owes a block
		// consolidation rewrite. Offload is a pure byte copy, so a fragmented
		// segment offloaded early would freeze its bloated many-block layout (and
		// fat sparse index) into the store, where it can no longer be cheaply
		// re-consolidated and wastes cache budget forever. A later Clean converges
		// it and a subsequent OffloadBefore takes it then.
		if s.needsBlockConsolidation() {
			continue
		}
		logKey, idxKey, blkKey := newStoreKeys(s.BaseOffset)
		meta, err := s.uploadTo(tier.Store, logKey, idxKey, blkKey, l.RemoteIndexCache)
		if err != nil {
			return n, err
		}
		if meta.LogKey == "" {
			continue // already offloaded; nothing to commit
		}
		// The commit, one segment at a time. After the objects and BEFORE the
		// local bytes are dropped, which is the only ordering that is safe in
		// both directions: an object no manifest names was never committed and
		// is a recognisable orphan, and a local file is never removed against an
		// entry that is not yet published.
		//
		// Per segment rather than once per pass, because a batch would put every
		// segment in the pass on the wrong side of that second rule.
		if err := l.writeTierManifest(meta.tierObject(s.BaseOffset, tier.Name)); err != nil {
			return n, err
		}
		if err := s.attachOffloaded(tier.Store, tier.Name, meta, l.RemoteIndexCache); err != nil {
			// An error there no longer means the segment stayed local: past the
			// point where the store backing is open the swap happens regardless,
			// and what is reported is a local cleanup that did not fully succeed.
			// The pass still stops, but the count has to agree with the manifest,
			// which already names this segment.
			if s.isOffloaded() {
				n++
			}
			return n, err
		}
		n++
	}
	return n, nil
}

// TruncateBefore removes all messages from the log with offset < minOffset.
// Sealed segments entirely before minOffset are deleted. A boundary sealed
// segment (one that straddles minOffset) is rewritten keeping only records at
// or after minOffset. The active segment is never rewritten.
// The lock discipline here is the same one CleanWithSpec uses, and for the same
// reason: decide under l.mu, do the FILE WORK with it released, then re-take it
// only to publish. Every reader and every appender takes l.mu —
// segmentsSnapshot() RLocks it, split() Locks it — so anything done while
// holding it is a hard stop for the whole log.
//
// This used to hold the write lock across all of it: N segment closes, N
// unlinks, and then a scan of the boundary segment end to end and a write of a
// whole new one. Reported downstream as a 10-minute test timeout whose stack was
// one truncator inside a Windows FlushFileBuffers with every reader and the
// writer queued on the mutex behind it. Not a deadlock — a convoy, and the log
// was unavailable for as long as the truncation took.
//
// Two things follow from letting go of the lock, and both have precedent above:
//
//   - An append can ROLL while it is down, so the surviving list cannot be
//     spliced from the snapshot alone; the segments split() appended have to be
//     carried over. Same rebase CleanWithSpec does.
//   - Close() does not take cleanMu, so the log can close underneath the
//     rewrite. Publishing into a set closeSegments has already walked would
//     leave the trim with nothing to close it, which is the leak split()'s CAS
//     comment describes. Hence the second segmentsClosed check.
//
// The deletes moving after publication also WIDEN the window in which the disk
// holds the trim and the source it was rewritten from at the same time. That is
// safe only because open() resolves overlapping segments; before it did, a crash
// in that window made a reopened log serve those records twice.
func (l *commitLog) TruncateBefore(minOffset int64) error {
	// Republish the tier after the segment set changes: dropping segments
	// can remove offloaded ones, and a manifest naming an object that is
	// gone sends a reader at something that will not open.
	defer func() { _ = l.writeTierManifest() }()
	l.cleanMu.Lock()
	defer l.cleanMu.Unlock()

	l.mu.RLock()
	// See Truncate: this one also builds a trimmed boundary segment.
	closed := l.segmentsClosed
	oldSegments := l.segments
	l.mu.RUnlock()
	if closed {
		return ErrCommitLogClosed
	}
	if len(oldSegments) == 0 || minOffset <= 0 {
		return nil
	}

	// Find the first sealed segment whose last offset >= minOffset (the boundary).
	// All sealed segments before it are entirely obsolete.
	// If no sealed segment qualifies, boundaryIdx = len-1 (the active segment),
	// and we just delete all sealed segments.
	boundaryIdx := len(oldSegments) - 1
	for i := 0; i < len(oldSegments)-1; i++ {
		if oldSegments[i].LastOffset() >= minOffset {
			boundaryIdx = i
			break
		}
	}

	// Rewrite the boundary segment if it's a sealed segment whose BaseOffset
	// falls before minOffset (meaning it straddles the cut point). This is the
	// expensive half — a whole segment read and a whole segment written — and it
	// runs with the lock down. It touches no shared state: the boundary is
	// sealed, so it is only read, and the trim is written under a .trimmed suffix
	// that open() does not pick up.
	var (
		boundary     *segment
		trimmed      *segment
		dropBoundary bool
	)
	if boundaryIdx < len(oldSegments)-1 && oldSegments[boundaryIdx].BaseOffset < minOffset {
		boundary = oldSegments[boundaryIdx]
		ss := newSegmentScanner(boundary)
		// The destination is created on the FIRST kept record rather than after
		// the scan, and every record is written as it is read. Trimmed() needs
		// the new base offset, which is the first kept offset — known at that
		// record, not at the last one. Collecting them all first meant holding
		// the entire kept region of the boundary in memory, up to a whole
		// segment's worth on a boundary that straddles the cut, to learn one
		// int64 the first iteration already had. Truncate, doing the mirror
		// image of this, has always streamed.
		var t *segment
		for {
			ms, _, err := ss.Scan()
			if err != nil {
				// See the same guard in Truncate. This one has the sharper
				// edge: if the FIRST scan fails, no trim was ever created, and
				// "no records at or above minOffset" is indistinguishable
				// from "could not read the first frame" — so the branch
				// below deleted the whole boundary segment, including every
				// record the caller asked to keep, and returned nil.
				if !errors.Is(err, io.EOF) {
					ss.Close()
					return fmt.Errorf("%w: truncate before, boundary "+
						"segment %d: %w", ErrSegmentUnreadable,
						boundary.BaseOffset, err)
				}
				break
			}
			if ms.Offset() < minOffset {
				continue
			}
			if t == nil {
				if t, err = boundary.Trimmed(ms.Offset()); err != nil {
					ss.Close()
					return errors.Wrap(err, "create trimmed segment failed")
				}
				// The fifth site of the same rule; see
				// segment.dropIfUnpublished. This path publishes by Finalize
				// rather than Replace, but Finalize clears the suffix the same
				// way, so the discriminator is the same one and the defer goes
				// quiet from there on. Registered inside the loop because that
				// is where the trim comes into existence — it runs at return
				// like any other defer, and only once, because this branch is
				// only ever taken once.
				defer t.dropIfUnpublished()
			}
			if err := t.WriteMessageSet(ms, entriesForMessageSet(t.Position(), ms)); err != nil {
				ss.Close()
				return errors.Wrap(err, "write trimmed segment failed")
			}
		}
		// Before Finalize and before the deletes below, not deferred: on
		// Windows a read handle still open on the boundary denies the removal
		// at the end of this call.
		ss.Close()

		if t != nil {
			if err := t.Finalize(); err != nil {
				return errors.Wrap(err, "finalize trimmed segment failed")
			}
			// Seal so that uncommitted readers hitting EOF on this
			// segment immediately move to the next one instead of
			// waiting for more data that will never come.
			t.Seal()
			trimmed = t
		} else {
			// Boundary segment had no records >= minOffset; it goes entirely.
			dropBoundary = true
		}
	}

	// Publish. Everything above this point is undoable by returning an error;
	// nothing below it is, which is why the file removals come after.
	firstKept := boundaryIdx
	if dropBoundary {
		firstKept++
	}
	l.mu.Lock()
	if l.segmentsClosed {
		// The log closed while this was rewriting, which it does outside l.mu.
		// Same reasoning as CleanWithSpec: do not install into a set that
		// closeSegments has already walked. The trim is removed rather than
		// closed — it was never published, so nothing can be reading it, and
		// leaving the file would leave the directory holding an overlap for
		// open() to resolve on the next boot.
		l.mu.Unlock()
		if trimmed != nil {
			_ = trimmed.Delete()
		}
		return ErrCommitLogClosed
	}
	// Copy on write, for the same reason Truncate does. segmentsSnapshot() hands
	// out the slice HEADER, so every lock-free reader holding one indexes this backing
	// array — writing an element in place is a data race against all of them, and
	// the race detector calls it: reported downstream, red under -race in a
	// deletion and a truncate chaos test. Publishing a new array instead leaves
	// whatever a reader is already holding immutable.
	newSegments := l.segments
	survivors := make([]*segment, 0, len(newSegments)-firstKept)
	survivors = append(survivors, oldSegments[firstKept:]...)
	if trimmed != nil {
		// firstKept IS the boundary in this branch; the trim stands in for it.
		survivors[0] = trimmed
	}
	if len(newSegments) > len(oldSegments) {
		// An append rolled while the lock was down. split() only ever appends, so
		// the extra segments are at the tail and everything below them is
		// unchanged — carry them over rather than publishing a list that has
		// forgotten them.
		survivors = append(survivors, newSegments[len(oldSegments):]...)
	}
	l.segments = survivors
	err := l.leaderEpochCache.ClearEarliest(minOffset)
	l.mu.Unlock()
	if err != nil {
		return err
	}

	// Now the file work, with the log open for business again. A failure here
	// leaves files behind rather than corrupting anything: the surviving list is
	// already correct and already published, and what is left on disk is a
	// retention pass that did not finish, which the next one repeats.
	for i := 0; i < boundaryIdx; i++ {
		if err := l.deleteSegment(oldSegments[i]); err != nil {
			return err
		}
	}
	if boundary != nil && (trimmed != nil || dropBoundary) {
		if trimmed != nil {
			// Before the delete, and this is load-bearing: a reader that
			// already resolved into the boundary is holding a segment about
			// to go. Without the link it reads one that is gone with no
			// replacement, which means "retention collected these" and sends
			// it to the NEXT segment — past the records this trim just
			// preserved. The caller asked to keep them and the log went on
			// reporting them present, so the read came back 1-3 records late
			// with no error anywhere.
			boundary.SupersededBy(trimmed)
		}
		if err := l.deleteSegment(boundary); err != nil {
			return err
		}
	}
	return nil
}

// segmentsSnapshot returns the log's segment slice. It returns the slice
// HEADER, not a copy — deliberately, because this is on the path of every read
// and copying here would allocate per call.
//
// Unexported: it returns []*segment, and segment is unexported, so no caller
// outside this package could do anything with the result. It was `Segments`,
// which meant layercheck had to carry a hand-written exception for the one
// exported commitLog method deliberately kept off the CommitLog interface — and
// the reason written there ("nothing outside this package can do anything with
// the result") was equally an argument for not exporting it at all.
//
// That choice puts an obligation on the other side, and it is the one thing to
// know before changing the segment set: callers index the returned slice WITHOUT
// holding l.mu, so whoever changes the set publishes a NEW array rather than
// writing into the one readers are already indexing. Assigning l.segments is
// fine. Writing l.segments[i] = x is a data race against every reader holding a
// snapshot, whatever lock is held while doing it — TruncateBefore did exactly
// that and shipped it (fixed in v0.44.2).
//
// Appending is safe, and worth spelling out since it looks like a write into
// the shared array: append can only touch indices at or past len(l.segments),
// and a snapshot's length is fixed when it is taken, so no reader ever indexes
// there.
//
// Because the obligation holds, a caller that copies the returned slice is
// defending against nothing — three of them did, under their own RLock,
// open-coding this function and then paying for an array no one can write to.
// The copy also reads as the safety, which is worse than costing an allocation:
// it makes the rule above look optional for whoever writes the fourth one.
func (l *commitLog) segmentsSnapshot() []*segment {
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.segments
}

// NotifyLEO registers and returns a channel which is closed when messages past
// the given log end offset are added to the log. If the given offset is no
// longer the log end offset, the channel is closed immediately. Waiter is an
// opaque value that uniquely identifies the entity waiting for data.
//
// This is a read-then-act across two INDEPENDENT loads of vActiveSegment — one
// here to pick the segment, one inside NewestOffset — with no lock spanning
// them, which is the shape behind this package's worst bugs. It is safe, and
// the argument is recorded here so the next concurrency sweep does not re-derive
// it.
//
// A roll landing between the two loads is not caught by the LEO comparison: a
// roll writes no records, so the new segment's NextOffset equals the old LEO
// and the check agrees. The waiter therefore parks on a segment nothing will
// ever append to again. What rescues it is that a roll SEALS the segment it
// rolled off (checkAndPerformSplit, right after the CAS), and seal() does two
// things under that segment's own lock: sets sealed, and closes every channel
// already registered. The lock makes those the only two orders available —
// register first and the seal wakes you, seal first and waitForData hands back
// an already-closed channel — so neither leaves a waiter stranded.
//
// Both halves are load-bearing and neither is obvious from its call site, so
// both are tested: see TestANotifyLEOWaiterWakesOnTheRollThatSealsItsSegment.
func (l *commitLog) NotifyLEO(waiter interface{}, expectedLEO int64) <-chan struct{} {
	return l.activeSegment().WaitForLEO(waiter, expectedLEO, l.NewestOffset())
}

// SetReadonly marks the log as readonly. When in readonly mode, new messages
// cannot be added to the log with Append and committed readers will read up to
// the log end offset (LEO), if the HW allows so, and then will receive an
// ErrCommitLogReadonly error. This will unblock committed readers waiting for
// data if they are at the LEO. Readers will continue to block if the HW is
// less than the LEO. This does not affect uncommitted readers. Messages can
// still be written to the log with AppendMessageSet for reconciliation
// purposes, e.g. when replicating from another log.
func (l *commitLog) SetReadonly(readonly bool) {
	value := int32(0)
	if readonly {
		value = 1
	}
	atomic.StoreInt32(&l.readonly, value)
	if readonly {
		l.mu.Lock()
		l.notifyReadonly()
		l.mu.Unlock()
	}
}

// IsReadonly indicates if the log is in readonly mode.
func (l *commitLog) IsReadonly() bool {
	return atomic.LoadInt32(&l.readonly) == 1
}

// checkAndPerformSplitLocked is checkAndPerformSplit for callers that do NOT
// already hold appendMu — currently the cleaner loop, which rolls on its own
// ticker with no append involved.
//
// A roll redefines where appends go, so it must not land between an append
// reading the tail and writing to it: split picks the new segment's base offset
// from the log's current end, which is exactly the offset the in-flight append
// is about to write at, so both segments end up claiming it.
func (l *commitLog) checkAndPerformSplitLocked() (bool, error) {
	l.appendMu.Lock()
	defer l.appendMu.Unlock()
	return l.checkAndPerformSplit()
}

// checkAndPerformSplit determines if a new log segment should be rolled out
// either because the active segment is full or MaxSegmentAge has passed since
// the first message was written to it. It then performs the split if eligible,
// returning any error resulting from the split. The returned bool indicates if
// a split was performed.
//
// It requires appendMu, since rolling a segment changes which segment the
// caller's append lands in.
func (l *commitLog) checkAndPerformSplit() (bool, error) {
	// Do this in a loop because segment splitting may fail due to a competing
	// thread performing the split at the same time. If this happens, we just
	// retry the check on the new active segment.
	for {
		activeSegment := l.activeSegment()
		if !activeSegment.CheckSplit(l.MaxSegmentAge) {
			return false, nil
		}
		if err := l.split(activeSegment); err != nil {
			// ErrSegmentExists indicates another thread has already performed
			// the segment split, so reload the new active segment and check
			// again.
			if errors.Is(err, ErrSegmentExists) {
				continue
			}
			return false, err
		}
		activeSegment.Seal()
		return true, nil
	}
}

func (l *commitLog) split(oldActiveSegment *segment) error {
	offset := l.NewestOffset() + 1
	segment, err := newSegmentFormat(l.Path, offset, l.MaxSegmentBytes, l.Compression, l.BlockFormat)
	if err != nil {
		return err
	}
	// Do a CAS on the active segment to ensure no other threads have replaced
	// it already. If this fails, it means another thread has already replaced
	// it, so delete the new segment and return ErrSegmentExists.
	//
	// UNREACHABLE as the code stands, and kept anyway. split has exactly one
	// caller — checkAndPerformSplit — and every path into it holds appendMu, so
	// two goroutines cannot both be here and the CAS cannot lose. It is the
	// residue of the era when a roll could also run on the cleaner's ticker
	// while an append was in flight, which is the bug appendMu now prevents
	// outright.
	//
	// Retained as a backstop, because it costs one atomic on a rare path and the
	// failure it catches (two rollers over the same files, the loser's cleanup
	// unlinking the winner's) was silent and expensive. But it has NO TEST and
	// cannot honestly have one: reaching it means calling split concurrently,
	// which means bypassing the lock the caller is required to hold, so a test
	// would be asserting against a caller that does not exist. Stated here
	// rather than left as an entry in hack/guardcheck.sh that would sit red
	// forever.
	//
	// If a second caller of split is ever added, this stops being vestigial and
	// the lock discipline above it needs re-deciding, not this line.
	//
	// Both steps of publishing the new segment — the CAS and the append to
	// l.segments — are held under l.mu, and that is what makes closing safe.
	// closeSegments walks l.segments and sets segmentsClosed under the same
	// lock, so a roll either finishes entirely before the walk and is closed by
	// it, or sees the flag below. Publishing outside the lock left a window in
	// between: an append still in flight when Close ran could roll a segment
	// AFTER the walk had passed it, so the log's own slice ended up naming a
	// segment nothing would ever close — a file handle and an index mmap held
	// until the process exited.
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.segmentsClosed {
		// The log closed underneath this append. Do not publish into a set that
		// has already been walked; refusing the append is the correct outcome
		// for a log that is closing, and it is the caller's own append that
		// fails rather than an unrelated one.
		segment.Delete() // nolint: errcheck
		return ErrCommitLogClosed
	}
	if !atomic.CompareAndSwapPointer(
		(*unsafe.Pointer)(unsafe.Pointer(&l.vActiveSegment)),
		unsafe.Pointer(oldActiveSegment), unsafe.Pointer(segment)) {
		segment.Delete() // nolint: errcheck
		return ErrSegmentExists
	}
	l.segments = append(l.segments, segment)
	return nil
}

// tickCheckpointSlots bounds the checkpoint ticks doing I/O at once across the
// process. Each holds an OS thread for its fsync and rename, and thousands of
// logs whose ticks land together exhaust the runtime's thread limit; a tick
// waiting for a slot parks on a channel and holds none.
var tickCheckpointSlots = make(chan struct{}, 64)

// checkpointHWTick is one periodic checkpoint of the high watermark.
func (l *commitLog) checkpointHWTick() {
	if l.checkpointIsCurrent() {
		return
	}
	select {
	case tickCheckpointSlots <- struct{}{}:
	case <-l.closed:
		return
	}
	defer func() { <-tickCheckpointSlots }()
	err := l.checkpointHW(tickWriteRetryBudget)
	if err != nil && !stderrors.Is(err, ErrCommitLogClosed) && !stderrors.Is(err, ErrCommitLogDeleted) {
		// Transient on Windows: the atomic rename can hit a sharing
		// violation while a scanner holds the file. The checkpoint is
		// only an optimization (RecoverTail rides out staleness), so a
		// failed tick is retried on the next one — never fatal.
		slog.Warn("high-watermark checkpoint failed; retrying next tick",
			slog.String("path", l.Path), slog.String("err", err.Error()))
	}
}

// Sync makes the log durable through offset. See the interface doc for the
// contract; this is the group-commit barrier behind it.
//
// A caller already covered by a completed flush returns without an fsync. One
// whose offset a flush in flight will cover waits for it instead of issuing a
// second. Otherwise the caller leads: it snapshots the tail, flushes, and
// publishes what that flush covered — which is generally far more than its own
// offset, so the callers waiting behind it are covered too.
func (l *commitLog) Sync(offset int64) error {
	waited := false
	for {
		l.syncMu.Lock()
		if offset <= l.syncDurable {
			if waited {
				l.syncFollowers++
			}
			l.syncMu.Unlock()
			return nil
		}
		if l.syncFlushing {
			// Someone else is already flushing. Wait for it rather than queueing
			// a redundant fsync behind it, then re-check: their flush usually
			// covers this offset too, since they snapshot the tail AFTER this
			// append landed.
			wait := l.syncDone
			l.syncMu.Unlock()
			waited = true
			<-wait
			continue
		}
		l.syncLeaders++
		l.syncFlushing = true
		done := make(chan struct{})
		l.syncDone = done
		window := l.syncWindow
		l.syncMu.Unlock()

		// Hold the door open before flushing. Without this the barrier coalesces
		// only by accident — it flushes the instant it takes leadership, so a
		// caller that arrives a microsecond later is not covered and has to lead
		// a flush of its own. Measured that way, 98% of concurrent committers
		// ended up leading, which is no batching at all.
		//
		// The window is the PREVIOUS flush's duration, which self-tunes: on a
		// fast disk it is short, so the latency added is proportional to what an
		// fsync already costs; on a slow one it grows and the batches grow with
		// it, which is exactly where batching pays. Capped so a pathological
		// outlier cannot park later commits behind it.
		if window > 0 {
			timer := time.NewTimer(window)
			select {
			case <-timer.C:
			case <-l.closed:
			}
			timer.Stop()
		}

		// Snapshot the tail BEFORE flushing: every record up to here has already
		// been written to the OS (the append path advances the tail only after
		// its write returns), so the flush makes exactly this much durable.
		// Records appended during the flush are not claimed — they ride the next
		// one, which is the group-commit contract.
		target := l.NewestOffset()
		started := time.Now()
		err := l.syncSegmentData()
		elapsed := time.Since(started)

		l.syncMu.Lock()
		if err == nil && target > l.syncDurable {
			l.syncDurable = target
		}
		// The window tracks the last flush's duration unconditionally. Two
		// cleverer variants were measured and both lost:
		//
		//   - zeroing the window when nobody joined is self-reinforcing (with no
		//     window nobody can arrive in time to join, so it never re-arms):
		//     64 concurrent committers went from 0.019 fsyncs/commit to 0.42;
		//   - decaying it by half instead was unstable at high concurrency,
		//     landing at 0.167 — worse than at 16 writers.
		//
		// Tracking the flush duration is stable and self-tuning. The cost is that
		// a strictly serial committer waits a window it will never share, roughly
		// doubling its per-commit latency; concurrent committers get an order of
		// magnitude fewer fsyncs. That trade is documented on the interface so a
		// serial caller can choose SyncAll instead.
		if elapsed > maxSyncWindow {
			elapsed = maxSyncWindow
		}
		l.syncWindow = elapsed
		l.syncFlushing = false
		close(done)
		l.syncMu.Unlock()

		if err != nil {
			return err
		}
		if target < offset {
			// The flush succeeded and still did not reach this offset, which
			// means the log does not GO that far: retention moved the tail below
			// it after the caller appended there. Looping cannot fix that — the
			// tail only advances on appends this call does not make — so waiting
			// to be covered would spin fsyncs forever. The records are gone, so
			// there is nothing left to make durable and the request is satisfied
			// by what remains.
			return nil
		}
		// Otherwise round again rather than assuming success covered this
		// caller: a flush that started before this append landed can complete
		// without reaching its offset, and that caller must lead the next one.
	}
}

// SyncAll makes everything appended so far durable against power loss: it
// fsyncs EVERY segment's log and index written since its last sync (the
// periodic HW checkpoint only syncs the active segment, so sealed segments
// written since the last checkpoint may still be in OS buffers), then
// checkpoints the high watermark. After SyncAll returns, a reopened log
// recovers every record appended before the call. Used before
// externally-visible filesystem operations on the log's directory (e.g. an
// atomic stream promote via rename) whose observers must never see the log roll
// back past this point.
func (l *commitLog) SyncAll() error {
	if err := l.syncSegments(); err != nil {
		return err
	}
	// A durability BARRIER: the caller invoked this to make the log durable now
	// and is waiting on the answer. Nothing retries it, so it waits the handle
	// out rather than handing back a failure the tick would have shrugged off.
	return l.checkpointHW(waitedOnRetryBudget)
}

// syncSegmentData fsyncs the LOG BYTES of every segment written since its last
// flush, leaving indexes alone — the durability hot path. An index behind its
// log is a state recovery already repairs, and seal flushes the index of any
// segment that rolls, so the unrepaired case never outlives the active segment.
func (l *commitLog) syncSegmentData() error {
	return l.forEachSegment((*segment).SyncData)
}

// syncSegments fsyncs every dirty segment, log and index both.
func (l *commitLog) syncSegments() error {
	return l.forEachSegment((*segment).Sync)
}

// forEachSegment fsyncs every segment with sync. It takes a snapshot rather
// than holding l.mu across the fsyncs: an append that rolls a new segment needs
// the write lock, so holding the read lock for the duration would stall the roll
// behind the very fsync a concurrent commit is waiting on. A segment appended
// after the snapshot is simply not covered by this call, which is the same
// boundary the per-segment sync already draws.
func (l *commitLog) forEachSegment(sync func(*segment) error) error {
	for _, seg := range l.segmentsSnapshot() {
		if err := sync(seg); err != nil {
			// A segment closed concurrently: Clean rewrites/closes segments
			// OUTSIDE l.mu (see the struct comment), so a sync racing a Clean
			// can grab a segment Clean just closed. Such a segment is already
			// durable (or being made durable by the rewrite that closed it), so
			// skip it and keep syncing the REST — crucially the active segment —
			// instead of aborting the whole sync. Aborting otherwise surfaced as a
			// spurious "sync ...: file already closed" under concurrent load (many
			// producers sharing one coordinator's txLog while maintenance runs).
			if errors.Is(err, os.ErrClosed) {
				continue
			}
			return errors.Wrap(err, "failed to sync segment")
		}
	}
	return nil
}

// checkpointHW writes the high watermark to disk. The budget is the CALLER's
// property, not the file's: the same write is free to fail on the tick, which
// has the next tick behind it, and must not fail for SyncAll or Close, which
// have a caller waiting and nothing behind them. See tickWriteRetryBudget.
//
// l.mu is held only to read the watermark and sync the data it describes, never
// across the file write: a write the OS stalls must not hold up appends, a
// watermark advance, or a Close. A log already shutting down refuses, so
// nothing is written after shutdown's last write.
//
// A log with nothing new since the last checkpoint costs nothing: no sync and
// no write.
func (l *commitLog) checkpointHW(budget time.Duration) error {
	l.cpMu.Lock()
	defer l.cpMu.Unlock()
	l.mu.RLock()
	switch {
	case l.deleted:
		l.mu.RUnlock()
		return ErrCommitLogDeleted
	case l.IsClosed():
		l.mu.RUnlock()
		return ErrCommitLogClosed
	}
	now := l.checkpointNow()
	if l.checkpointed.is(now) {
		l.mu.RUnlock()
		return nil
	}
	hw := l.hw
	err := l.syncActiveSegment()
	l.mu.RUnlock()
	if err != nil {
		return err
	}
	if !l.checkpointed.covers(now.gen) {
		if err := l.writeCheckpoint(hw, budget); err != nil {
			return err
		}
	}
	l.checkpointed = &now
	return nil
}

// checkpointState is what a landed checkpoint write vouches for.
type checkpointState struct {
	gen    int64
	newest int64
}

// checkpointNow is what a checkpoint taken now would vouch for. The caller must
// hold l.mu.
func (l *commitLog) checkpointNow() checkpointState {
	return checkpointState{gen: l.hwGen, newest: l.NewestOffset()}
}

// checkpointIsCurrent reports whether a checkpoint now would do no I/O.
func (l *commitLog) checkpointIsCurrent() bool {
	l.cpMu.Lock()
	defer l.cpMu.Unlock()
	l.mu.RLock()
	defer l.mu.RUnlock()
	return l.checkpointed.is(l.checkpointNow())
}

func (s *checkpointState) is(now checkpointState) bool {
	return s != nil && *s == now
}

// covers reports whether the HW file already durably records generation gen.
func (s *checkpointState) covers(gen int64) bool {
	return s != nil && s.gen == gen
}

// syncActiveSegment fsyncs the log bytes a checkpoint is about to vouch for.
// The caller must hold l.mu.
func (l *commitLog) syncActiveSegment() error {
	if err := l.syncBacking(l.activeSegment().backing); err != nil {
		return errors.Wrap(err, "failed to sync log file")
	}
	return nil
}

// writeCheckpoint writes hw to the high-watermark file. The caller must hold
// cpMu.
func (l *commitLog) writeCheckpoint(hw int64, budget time.Duration) error {
	return l.writeHWFile(filepath.Join(l.Path, hwFileName),
		strings.NewReader(strconv.FormatInt(hw, 10)), budget)
}

// SegmentBlockCounts reports each segment's in-memory block-index size
// (oldest first; raw segments report 0). Observability/test hook for the
// block-consolidation machinery.
func (l *commitLog) SegmentBlockCounts() []int {
	l.mu.RLock()
	defer l.mu.RUnlock()
	out := make([]int, 0, len(l.segments))
	for _, s := range l.segments {
		s.RLock()
		out = append(out, len(s.blocks))
		s.RUnlock()
	}
	return out
}
