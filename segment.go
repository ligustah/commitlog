package commitlog

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	stderrors "errors"
	"fmt"
	"github.com/ligustah/commitlog/blockv3"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ligustah/commitlog/compress"
	"github.com/pkg/errors"
)

const (
	fileFormat      = "%020d%s"
	logSuffix       = ".log"
	cleanedSuffix   = ".cleaned"
	truncatedSuffix = ".truncated"
	trimmedSuffix   = ".trimmed"
	joinedSuffix    = ".joined"
	indexSuffix     = ".index"
)

var (
	// ErrEntryNotFound is returned when a segment search cannot find a
	// specific entry.
	//
	// not caller-sorted: it means "not in THIS segment", and every path that can
	// produce it establishes first that the segment DOES hold the offset, so a
	// caller sees an offset or a different sentinel rather than this one.
	//
	// The reason is written out per path because the previous version of this
	// comment named only earliestOffsetAfterTimestampLocked — which reaches
	// findEntryByTimestamp and never findEntry, so it justified the claim with a
	// consumer that is not on most of the paths the claim covers. The six
	// findEntry call sites pass the error straight through, and what actually
	// holds the guarantee is three different things:
	//
	//   - findEntry is called only under `contains` from findSegmentContains:
	//     newReaderUncommitted, newReaderCommitted, and readMessageSetFrom (which
	//     takes contains as a parameter from the caller that computed it).
	//   - findSegment resolved a non-nil segment first, and refuses an offset past
	//     the last written record rather than returning the active segment for it:
	//     committedReader's resync and getHWPos. Verified rather than reasoned —
	//     SetHighWatermark takes an arbitrary int64 and only checks that it moves
	//     forward, so a watermark past the end looked like a way in. Since
	//     v0.96.0 it is not one even at findSegment: committedReader clamps the
	//     watermark to the last offset the log holds and getHWPos is handed the
	//     clamped value, so the out-of-range offset never reaches the lookup.
	//     Before that the lookup was the backstop — it answered nil at newest+1
	//     and failed the whole reader with ErrSegmentNotFound, which is the
	//     behaviour v0.96.0 replaced, so do not read this bullet as a live
	//     description of what an over-set watermark does.
	//   - the offsets came from the segment's OWN keydigest, and loadKeyDigest
	//     refuses a sidecar that is not this segment's current one: planRuns, via
	//     prefixSource.fetch.
	//
	// That third one was written up here first as the WEAK one — holding by
	// provenance rather than by any check — and that was wrong, which is worth
	// leaving in because it is the opposite of true. loadKeyDigest gates on a size
	// floor, a CRC32 over the whole sidecar, magic and version, and then base
	// against seg.BaseOffset AND logSize against seg.Position(); any failure
	// returns nil, the digest counts as absent, and the read falls back to a scan.
	// So it is the most defended of the three, not the least: damage is caught by
	// the CRC and a digest belonging to another segment or to an earlier size of
	// this one is caught by the identity pair.
	//
	// What remains is narrow enough to state exactly: a sidecar whose CRC, magic,
	// version, base and logSize all check out, but whose keyed entries name an
	// offset the segment does not hold. That is a crafted or mis-written file
	// rather than a corrupted one — recomputing the CRC is part of producing it —
	// and it would carry this sentinel out through the prefix-read surface,
	// wrapped but still matching errors.Is. Unmeasured, and recorded as the shape
	// to look for rather than defended against.
	ErrEntryNotFound = errors.New("entry not found")

	// ErrSegmentClosed is returned on reads/writes to a closed segment.
	//
	// Retryable, with ErrSegmentReplaced's remedy: re-resolve and retry. The two
	// are one condition wearing two names — which one surfaces depends only on
	// where the caller happened to touch the segment — so segmentSwapped matches
	// both and no caller should sort them apart. Neither says anything about the
	// LOG: an ordinary compaction pass on a healthy log serving reads throughout
	// is what produces them.
	ErrSegmentClosed = errors.New("segment has been closed")

	// ErrSegmentExists is returned when attempting to create a segment that
	// already exists.
	//
	// not caller-sorted: split is its only producer and has one caller, which
	// absorbs it — a roll losing the race to another roll at the same base
	// offset is a duplicate, not a failure, so the append carries on against the
	// segment that won.
	ErrSegmentExists = errors.New("segment already exists")

	// ErrSegmentReplaced is returned when attempting to read from a segment
	// that has been replaced due to log compaction. When this error is
	// encountered, operations should be retried in order to run against the
	// new segment.
	ErrSegmentReplaced = errors.New("segment was replaced")

	// ErrCommitLogDeleted and ErrCommitLogClosed are returned when the operation
	// was refused by the LOG rather than by one segment: the terminal counterparts
	// of the retryable pair above, so no retry against this handle will succeed.
	// Their remedies are in interface.go's list, which is the authority — and they
	// differ, which is the whole reason this comment exists rather than deferring
	// wholesale. A closed log can be opened again. A DELETED one cannot: there is
	// nothing there, and opening that path creates a new empty log, which is not
	// what the caller wanted.
	//
	// Neither means DAMAGED. Both are states somebody asked for, so neither is
	// evidence of corruption or of lost records, and neither belongs on an
	// internal-error or permanent-failure arm. ErrSegmentUnreadable and
	// ErrCorruptRecord are the sentinels for damage.
	//
	// Spelled out because two independent downstream consumers classified
	// ErrCommitLogDeleted wrongly in the same week, in two different directions:
	// one filed it as permanent in the damage sense, the other had no arm for it
	// and let a default turn a deliberate deletion into an internal error. What
	// they had in common is the thing to fix — the two shared ONE bullet with ONE
	// remedy, and "open the log again if you still want it" is only true of the
	// closed half. Sharing a bullet is right for ErrSegmentClosed and
	// ErrSegmentReplaced, which are one condition wearing two names; it is wrong
	// here, where the names are two conditions that happen to be adjacent. A
	// grouped bullet asserts the group, and nothing checked that.
	ErrCommitLogDeleted = errors.New("commit log was deleted")
	ErrCommitLogClosed  = errors.New("commit log was closed")

	// errSegmentNotOffloaded refuses the three operations that only mean
	// anything for a segment whose bytes live in a store: replacing its objects
	// with compacted ones, swapping in the replacement, and repointing it at a
	// different store. All three ask the same question of the same field —
	// s.store == nil — and each used to answer it with its own errors.New
	// carrying the same sentence, which is three chances for one of them to
	// start saying something slightly different about one condition.
	//
	// Unexported because nothing matches on it: every caller is inside the
	// package and reaches this only by asking a local segment to do something
	// its own state forbids, which is a bug in the caller, not a condition to
	// branch on.
	errSegmentNotOffloaded = errors.New("commitlog: segment is not offloaded")

	// ErrMessageSetRefused is returned by AppendMessageSet when the caller's
	// framing does not fit the log's tail. It is a sentinel because the caller
	// has to be able to tell it apart from an IO failure: an IO failure is
	// retried, but a refused set will be refused identically forever, and the
	// answer to it is to re-derive where the follower should be reading from.
	ErrMessageSetRefused = errors.New("message set refused")

	// timestamp returns the current time in Unix nanoseconds. This function
	// exists for mocking purposes.
	timestamp = func() int64 { return time.Now().UnixNano() }
)

type segment struct {
	backing        segmentBacking
	Index          *index
	BaseOffset     int64
	firstOffset    int64
	lastOffset     int64
	firstWriteTime int64
	lastWriteTime  int64
	position       int64
	maxBytes       int64
	path           string
	suffix         string
	waiters        map[interface{}]chan struct{}
	sealed         bool
	closed         bool
	// left marks a segment that has LEFT the log: superseded by a rewrite
	// (Replace) or by a differently named successor (SupersededBy), or removed
	// outright (Delete). Distinct from closed, which a segment can also be while
	// its files are intact and it is still the one the log publishes.
	//
	// One flag and not two, because nothing has ever asked which of those it was.
	// This was `replaced` and `gone`, and every read site tested them together as
	// `replaced || gone` — no site anywhere tested either alone. current() says
	// why outright: the cases are told apart by the LINK, not by the flags, so a
	// reader with a replacement follows it and a reader without one skips to the
	// next segment, and neither question is answered by which flag was set.
	// cleanupEmptySegment had already collapsed the distinction in practice,
	// setting `replaced` with no replacement link — which is what `gone` meant.
	// Guarded by the segment lock.
	left bool
	// blocksWalked is how many blocks the last scanBlocks resolved by walking the
	// header chain — one read each. Zero for a segment that loaded its block
	// table from the sidecar instead, which is the whole point of persisting it:
	// see BenchmarkReopenWalksEveryBlockHeader for what the walk costs. Guarded
	// by the segment lock.
	blocksWalked int
	// replacement is the segment that superseded this one, set by Replace. See
	// current(): it exists because a compaction pass closes each source segment
	// as it rewrites it but does not publish the rewritten list until the whole
	// pass ends, so for that whole window the log's segment list hands out
	// segments that are closed. Guarded by the segment lock.
	replacement *segment
	// dirtyData and dirtyIndex report whether the log file and the index have
	// been written since each was last fsynced, so a durability pass can skip
	// what is already on stable storage instead of paying an fsync per segment
	// per call. They are SEPARATE because the durability hot path flushes log
	// bytes only: a shared mark would be cleared by a data-only sync and the
	// index would then be silently skipped by the next full one.
	//
	// Both start true: a segment opened from disk was written by a process whose
	// flush state we cannot know. reconcileIndexTail clears dirtyIndex again for
	// a segment whose index it finds already describing its log — see there for
	// why that is the only thing that can establish it, and why an fsync at close
	// never could. Guarded by the segment lock.
	dirtyData  bool
	dirtyIndex bool

	// Block compression. When blockMode is set, each WriteMessageSet is stored
	// as a compressed block and the log's logical byte space (position, index
	// positions, message framing) is decoupled from the physical file layout.
	// position stays logical; physPosition tracks the actual file size. blocks
	// maps logical ranges to physical block locations for reads. codec is the
	// configured codec for new blocks (per-block codec is recorded in headers).
	codec compress.Codec
	// format is the block version the log writes into this segment; it decides
	// only whether an EMPTY segment is block-framed, since every block on disk
	// names its own version.
	format       byte
	blockMode    bool
	blocks       []blockRef
	physPosition int64
	// records is how many messages this segment holds, and it is read ONLY when
	// nothing resident can answer: an offloaded segment whose index is in the
	// store and whose block table has not been fetched. It comes from the
	// manifest entry the segment was opened from, which is why such a segment
	// can answer a retention walk without a single round trip. See
	// messageCountLocked for the three states and which authority serves each.
	records int64
	// blocksPending means blocks has not been FETCHED yet and must be before any
	// read maps a logical offset onto the file. Only an offloaded block segment
	// sets it, and only until its first read: the table is a few KB in the store
	// under blocksKey, and opening a log is not a reason to fetch the tables of
	// segments nobody reads. See ensureBlocksLoaded.
	blocksPending bool
	// Set when opening this segment dropped an unresolvable tail from the log
	// (a crash mid-append). The index still anchors into the bytes that went,
	// so it has to be rederived rather than trusted.
	droppedTornTail bool

	// Set when the segment's log bytes have been offloaded to a tier (backing is
	// a *storeBacking). storeKey is the object key; store is the store holding
	// it — retained so Delete can remove the object — and tier is that store's
	// name, which is what the manifest publishes and what a reclaim resolves
	// back through. The store is kept alongside the name rather than looked up
	// from it on every read: a segment serving reads must not depend on the
	// log's configuration still agreeing with the manifest it was opened from.
	store    SegmentStore
	tier     string
	storeKey string

	// Set additionally when the segment's INDEX has also been offloaded (tiered
	// storage, option 2): the index object lives under indexKey and is fetched on
	// demand into indexCache; Index is nil. For an option-1 offloaded segment
	// (log offloaded, index kept local) and for a local segment these are unset
	// and Index is the resident local index.
	indexKey   string
	indexCache *RemoteIndexCache

	// blocksKey is the object holding this segment's block table, set exactly
	// when an offloaded segment is block-compressed. A raw segment has no table
	// and a local one builds its own on open, cheaply, off local disk.
	blocksKey string

	// indexName overrides the index file's name. An offloaded segment that keeps
	// its index locally names the file after its log object (boundIndexName), so
	// an index can only ever be paired with the object it was built from.
	indexName string

	sync.RWMutex
}

// boundIndexName is the local index file of an offloaded segment whose log
// object is logKey.
//
// A local index describes positions in ONE object's bytes, and replicas that
// compact on their own write different bytes under the same base offset. Named
// by base offset alone, an index built over one object would be read against
// another after the manifest moved on — the wrong records, or none, with no
// error. Named by key, a reopen keeps an index only when the manifest still
// names the object it describes.
func boundIndexName(logKey string) string {
	return strings.TrimSuffix(logKey, logSuffix) + indexSuffix
}

// rebindLocalIndexLocked renames the local index to the name bound to logKey,
// closing and reopening it around the rename because Windows refuses to rename
// a mapped file. Caller holds the write lock.
func (s *segment) rebindLocalIndexLocked(logKey string) error {
	name := boundIndexName(logKey)
	if s.Index == nil || s.indexName == name {
		return nil
	}
	from := s.Index.Name()
	if err := s.Index.Close(); err != nil {
		return errors.Wrap(err, "close local index to rebind it")
	}
	to := filepath.Join(s.path, name)
	if err := renameWithRetry(from, to); err != nil {
		// Reopened where it was, so the segment keeps serving; the next open
		// rebuilds the index from the object, since the name binds it to nothing.
		return stderrors.Join(errors.Wrap(err, "rebind local index"), s.reopenIndexLocked(from))
	}
	s.indexName = name
	return s.reopenIndexLocked(to)
}

func (s *segment) reopenIndexLocked(path string) error {
	idx, err := newIndex(options{path: path, baseOffset: s.BaseOffset})
	if err != nil {
		s.Index = nil
		return errors.Wrap(err, "reopen local index")
	}
	if _, err := idx.InitializePosition(); err != nil {
		s.Index = nil
		return stderrors.Join(errors.Wrap(err, "reopen local index"), idx.Close())
	}
	s.Index = idx
	return nil
}

// isOffloaded reports whether the segment's log bytes live in a SegmentStore
// rather than a local file. Caller holds at least the read lock.
func (s *segment) isOffloaded() bool { return s.store != nil }

// withIndex runs fn against the segment's index: the resident local index for a
// normal or option-1 offloaded segment, or — for an option-2 offloaded segment
// whose index lives in the store — the index fetched into the shared cache on
// this seek and released after. Callers hold the segment read lock.
func (s *segment) withIndex(fn func(idx *index) error) error {
	if s.Index != nil {
		return fn(s.Index)
	}
	// indexKey is what the cache is keyed by, so an empty one is not a cache
	// miss to be papered over -- it would collide with every other segment in
	// the same state. A segment reaching here without one is an option-1
	// offloaded segment whose LOCAL index failed to open, which is corruption.
	if s.indexCache == nil || s.store == nil || s.indexKey == "" {
		return errIndexCorrupt
	}
	idx, release, err := s.indexCache.acquire(s.store, s.indexKey, s.BaseOffset)
	if err != nil {
		return err
	}
	defer release()
	return fn(idx)
}

// newStoreKeys returns the object keys for one UPLOAD of the segment at
// baseOffset: the zero-padded base offset, so keys sort and group the way the
// local log filenames do, followed by a value unique to this attempt.
//
// Every upload gets a fresh key, and that is the whole design. Two properties
// come out of it, and neither is available from a deterministic key:
//
//   - A rewrite cannot disturb a reader. SegmentStore.Put overwrites
//     unconditionally and has no compare-and-swap form, so rewriting in place
//     would change an object out from under whoever is reading it. Writing
//     somewhere new instead leaves that reader on a key that cannot change.
//   - A RETRY cannot destroy anything. An upload that failed ambiguously — a
//     timeout, a dropped connection — may still be in flight; retrying to the
//     same key races the original, and a deterministic key makes that race
//     invisible. A fresh key turns it into a spare object instead.
//
// It also means two processes writing one store cannot collide, though
// commitlog does not rely on that: it assumes it is the only writer (see the
// CommitLog interface for that contract). This is the same reasoning Kafka's
// tiered storage uses in requiring a unique id per copy attempt "even when it
// retries ... for the same log segment data" — uniqueness is cheaper than
// coordination, and unlike coordination it cannot be got subtly wrong.
//
// The cost is that a key cannot be recomputed, only remembered. That is already
// true: the tier manifest records keys VERBATIM and is the only thing that
// resolves them, so nothing anywhere derives a key for an existing object.
func newStoreKeys(baseOffset int64) (logKey, indexKey, blocksKey string) {
	u := newUploadID()
	return fmt.Sprintf("%020d.%s%s", baseOffset, u, logSuffix),
		fmt.Sprintf("%020d.%s%s", baseOffset, u, indexSuffix),
		fmt.Sprintf("%020d.%s%s", baseOffset, u, blocksSuffix)
}

// newUploadID returns a value no other upload will use. It is random rather
// than a counter because a counter has to be read from somewhere, and every
// place it could be read from is state that a crash, a restart or a second
// process can leave stale — which is exactly how a "unique" key stops being
// unique.
func newUploadID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		// UNREACHABLE, and left as a panic on purpose — the one place in this
		// package where that is still the right answer.
		//
		// crypto/rand.Read "never returns an error, and always fills b
		// entirely"; it crashes the program itself if the OS source fails. So
		// this branch cannot be taken, and threading an error out of it would
		// mean changing newUploadID, newStoreKeys and ten call sites to handle a
		// condition that cannot arise — while the crash it is meant to prevent
		// would already have happened inside rand.Read.
		panic("commitlog: cannot generate an upload id: " + err.Error())
	}
	return hex.EncodeToString(b[:])
}

// offloadMeta is what a segment knows about its own store objects: which keys
// hold them, and enough to place the segment without reading its (now remote)
// index — boundaries for offset/time routing, and the log object's size so the
// store backing opens without a size round-trip.
//
// It is an in-process value, never serialised. TierObject is the serialised
// form, and tierObject/meta convert between them.
//
// An empty IndexKey means "index kept local" (option 1).
type offloadMeta struct {
	LogKey   string
	IndexKey string // empty => index kept local (option 1)
	// BlocksKey holds the segment's block table, and is empty exactly when the
	// segment is not block-compressed — a raw segment has no table. Written at
	// offload so neither opening the tier nor reading from it has to rebuild the
	// table by walking the object. See block_table.go.
	BlocksKey      string
	FirstOffset    int64
	LastOffset     int64
	FirstWriteTime int64
	LastWriteTime  int64
	Position       int64
	PhysPosition   int64
	BlockMode      bool
	// Records is how many messages the object holds. It is carried rather than
	// derived from FirstOffset/LastOffset because that span counts the offsets
	// compaction removed as though they were still there — see
	// messageCountLocked. Carrying it is what lets retention measure a cold tier
	// without fetching one index or one block table.
	Records int64
}

// offloadMetaLocked is what this segment currently is, as an offloadMeta: the
// keys its bytes are under and the boundaries that place it without reading it.
//
// The caller must hold at least s.RLock. It is spelled out in the name because
// both callers already hold it for their own reasons and taking it here would
// deadlock them.
//
// This exists because there are two callers and they had written the same
// assignments out separately, field for field — tierState, publishing what the
// log believes, and moveSegment, carrying a segment to another tier. A field
// added to offloadMeta
// has to reach both, and one of them silently not carrying it is a manifest
// that describes the segment wrongly.
//
// The upload paths do NOT use it, and the difference is real rather than an
// omission: uploadTo and uploadReplacement name objects they have just written,
// with a size they have just measured, so their keys and PhysPosition are not
// this segment's current ones. They are describing what they made, not what is.
func (s *segment) offloadMetaLocked() offloadMeta {
	return offloadMeta{
		LogKey:         s.storeKey,
		IndexKey:       s.indexKey,
		BlocksKey:      s.blocksKey,
		FirstOffset:    s.firstOffset,
		LastOffset:     s.lastOffset,
		FirstWriteTime: s.firstWriteTime,
		LastWriteTime:  s.lastWriteTime,
		Position:       s.position,
		PhysPosition:   s.physPosition,
		BlockMode:      s.blockMode,
		Records:        s.messageCountLocked(),
	}
}

// uploadTo uploads the segment's log bytes to store under key and returns the
// metadata naming what it wrote. The segment must be sealed and not already
// offloaded. When cache is non-nil (tiered storage, option 2) it also uploads
// the index object, and attachOffloaded then drops the local index so no
// per-segment index file remains on local disk; reads fetch it into the shared
// cache on demand. Otherwise the index stays local (option 1).
//
// It only UPLOADS. Nothing local is dropped and no backing is swapped, because
// until the tier manifest names these objects the offload is not committed, and
// an uncommitted offload must leave the local bytes exactly where they are —
// they are still the only copy anyone can find. The caller publishes the
// manifest and then calls attachOffloaded.
//
// A segment already offloaded returns an empty meta and no error, which the
// caller reads as "nothing to commit".
//
// key and idxKey are the object keys the caller allocated for this upload (see
// newStoreKeys). They are passed rather than derived here because they cannot be
// derived: every upload gets its own, so only the caller that allocated them
// knows which objects are being written.
func (s *segment) uploadTo(store SegmentStore, key, idxKey, blkKey string, cache *RemoteIndexCache) (offloadMeta, error) {
	s.Lock()
	defer s.Unlock()
	if s.closed {
		return offloadMeta{}, ErrSegmentClosed
	}
	if s.store != nil {
		return offloadMeta{}, nil // already offloaded
	}
	if !s.sealed {
		return offloadMeta{}, errors.New("commitlog: cannot offload an unsealed segment")
	}
	size, err := s.backing.Size()
	if err != nil {
		return offloadMeta{}, err
	}
	if err := store.Put(key, io.NewSectionReader(s.backing, 0, size), size); err != nil {
		return offloadMeta{}, errors.Wrap(err, "offload put")
	}

	// The block table, before the manifest for the same reason as the index: a
	// published entry has to imply that every object it names exists. Only a
	// block-compressed segment has one.
	var blocksKey string
	if s.blockMode {
		blocksKey = blkKey
		body := encodeBlockTable(s.blocks)
		if err := store.Put(blocksKey, bytes.NewReader(body), int64(len(body))); err != nil {
			return offloadMeta{}, errors.Wrap(err, "offload block table put")
		}
	}

	// Option 2: upload the index object too, before the manifest, so a manifest
	// entry implies both objects exist.
	var indexKey string
	if cache != nil {
		indexKey = idxKey
		r, isize, err := s.Index.offloadReader()
		if err != nil {
			return offloadMeta{}, errors.Wrap(err, "read index for offload")
		}
		if err := store.Put(indexKey, r, isize); err != nil {
			return offloadMeta{}, errors.Wrap(err, "offload index put")
		}
	}

	return offloadMeta{
		LogKey:         key,
		IndexKey:       indexKey,
		BlocksKey:      blocksKey,
		FirstOffset:    s.firstOffset,
		LastOffset:     s.lastOffset,
		FirstWriteTime: s.firstWriteTime,
		LastWriteTime:  s.lastWriteTime,
		Position:       s.position,
		PhysPosition:   size,
		BlockMode:      s.blockMode,
		Records:        s.messageCountLocked(),
	}, nil
}

// attachOffloaded is the second half of an offload: the objects are uploaded
// AND the manifest that names them is published, so the local bytes are now
// redundant and can go.
func (s *segment) attachOffloaded(store SegmentStore, tier string, meta offloadMeta, cache *RemoteIndexCache) error {
	s.Lock()
	defer s.Unlock()
	if s.closed {
		return ErrSegmentClosed
	}
	if s.store != nil {
		return nil
	}
	return s.attachOffloadedLocked(store, tier, meta, cache)
}

// attachOffloadedLocked turns a LOCAL segment into an offloaded one pointing at
// objects that already exist in the store: it drops the local files and swaps in
// a backing over the object.
//
// It commits nothing. The manifest naming these objects is the commit, and the
// caller has already published it — which is why this may delete local bytes at
// all.
//
// It is shared by the two ways a segment can come to be offloaded — uploading
// its own bytes, and adopting objects another process uploaded — so the two
// cannot drift into disagreeing about what an offloaded segment looks like. The
// caller has already established that the objects exist; this does not upload.
//
// Caller holds the segment lock.
func (s *segment) attachOffloadedLocked(store SegmentStore, tier string,
	meta offloadMeta, cache *RemoteIndexCache) error {

	sb := newStoreBackingSize(store, meta.LogKey, meta.PhysPosition)
	// Past this point the swap happens whatever the teardown below reports. The
	// commit already happened, in the store: the caller published a manifest
	// naming these objects before calling this, and the replacement backing above
	// is already open. So there is no failure below that makes staying local the
	// right answer — the manifest already says these bytes are in the store, and
	// the local copies are redundant by that fact alone. Dropping them is cleanup,
	// and cleanup that fails is reported, not obeyed.
	//
	// Returning early instead left the segment published with a CLOSED local
	// backing and store still nil, so every read of it failed until a restart,
	// against a manifest entry that had already been published. The caller
	// (OffloadBefore) aborts its pass on that error, so nothing put it right.
	var errs []error
	localLog := s.backing.Name()
	errs = append(errs, errors.Wrap(s.backing.Close(), "close local backing"))
	var localIndex string
	if meta.IndexKey != "" && cache != nil {
		localIndex = s.Index.Name()
		// Discarding: the file is unlinked a few lines below, and the index it
		// describes now lives in the store under meta.IndexKey. Pushing these
		// bytes to stable storage microseconds before removing them is work with
		// no reader.
		errs = append(errs, errors.Wrap(s.Index.CloseDiscarding(), "close local index"))
	}
	if err := os.Remove(localLog); err != nil && !os.IsNotExist(err) {
		errs = append(errs, errors.Wrap(err, "remove local log"))
	}
	if localIndex != "" {
		if err := os.Remove(localIndex); err != nil && !os.IsNotExist(err) {
			errs = append(errs, errors.Wrap(err, "remove local index"))
		}
	}
	// The local block table goes with the local bytes it describes. This
	// segment's table now lives in the store under blocksKey, so the sidecar is
	// not merely redundant — it describes a file that no longer exists.
	removeLocalBlockTable(s)

	s.backing = sb
	s.store = store
	s.tier = tier
	s.storeKey = meta.LogKey
	// The table this segment already has stays; only the key it would be
	// re-fetched from is new. A rewrite (swapReplacement) or a reopen is what
	// reads the object. Set here with the rest of the swap rather than before it,
	// so no failure can leave a blocksKey on a segment that is still local.
	s.blocksKey = meta.BlocksKey
	// Set explicitly rather than left to the zero value. A first offload is
	s.firstOffset = meta.FirstOffset
	s.lastOffset = meta.LastOffset
	s.firstWriteTime = meta.FirstWriteTime
	s.lastWriteTime = meta.LastWriteTime
	s.position = meta.Position
	s.physPosition = meta.PhysPosition
	s.blockMode = meta.BlockMode
	// Set even though this segment keeps whatever resident authority it already
	// had: the branch below can drop the index, and a raw segment that loses its
	// index has nothing else to count. See messageCountLocked.
	s.records = meta.Records
	if meta.IndexKey != "" && cache != nil {
		s.Index = nil
		s.indexKey = meta.IndexKey
		s.indexCache = cache
	} else {
		errs = append(errs, s.rebindLocalIndexLocked(meta.LogKey))
	}
	return stderrors.Join(errs...)
}

// emptySegment is a segment with nothing in it yet: the fields every
// constructor sets the same way, and no bytes behind them.
//
// The two -1s are why this exists rather than being written out per
// constructor. Offset 0 is a real record, so a zero firstOffset says the log's
// very first append is already here — a segment that reports a record it does
// not hold, from a field a constructor merely forgot. Being defaults of the
// empty value's OPPOSITE is exactly the shape that survives being copied nine
// times and then not copied the tenth.
func emptySegment(path string, baseOffset, maxBytes int64, codec compress.Codec) *segment {
	return &segment{
		maxBytes:    maxBytes,
		BaseOffset:  baseOffset,
		firstOffset: -1,
		lastOffset:  -1,
		path:        path,
		codec:       codec,
		format:      BlockFormatVersion,
		waiters:     make(map[interface{}]chan struct{}),
	}
}

// newSegment creates a segment at baseOffset and refuses one that is already
// there. Every caller that means "this is a new segment" — a roll, an empty
// log, the local head after a tier adoption — wants that refusal: reaching an
// existing file means two segments believe they own one base offset, and the
// second would append into the first's records.
func newSegment(path string, baseOffset, maxBytes int64, codec compress.Codec) (*segment, error) {
	return newSegmentWith(path, baseOffset, maxBytes, true, "", codec, BlockFormatVersion)
}

// newSegmentFormat is newSegment for a log writing block format version.
func newSegmentFormat(path string, baseOffset, maxBytes int64, codec compress.Codec, format byte) (*segment, error) {
	return newSegmentWith(path, baseOffset, maxBytes, true, "", codec, format)
}

// openSegment adopts the segment already at baseOffset, and creates one if the
// file is absent. Its caller is open(), which found the .log in a directory
// listing — so absence here is a file that vanished between the listing and
// this call, and an empty segment is the same thing the directory would have
// produced a moment earlier.
func openSegment(path string, baseOffset, maxBytes int64, codec compress.Codec) (*segment, error) {
	return newSegmentWith(path, baseOffset, maxBytes, false, "", codec, BlockFormatVersion)
}

// openSegmentFormat is openSegment for a log writing block format version.
func openSegmentFormat(path string, baseOffset, maxBytes int64, codec compress.Codec, format byte) (*segment, error) {
	return newSegmentWith(path, baseOffset, maxBytes, false, "", codec, format)
}

// newSegmentWith is the shared body. The two booleans-worth of choice stay
// here rather than at the call sites, which used to spell out both: the one
// decision that matters — refuse an existing file, or adopt it — sat behind a
// bare `true` that read as noise at all 25 of them, next to an empty string
// that never varied except through newWorkingSegment.
func newSegmentWith(path string, baseOffset, maxBytes int64, isNew bool, suffix string, codec compress.Codec, format byte) (*segment, error) {
	s := emptySegment(path, baseOffset, maxBytes, codec)
	s.suffix = suffix
	s.format = format
	s.dirtyData = true
	s.dirtyIndex = true
	// If this is a new segment, ensure the file doesn't already exist.
	if isNew && exists(s.logPath()) {
		return nil, ErrSegmentExists
	}
	backing, err := openLocalBacking(s.logPath())
	if err != nil {
		return nil, errors.Wrap(err, "open segment log file")
	}
	s.backing = backing
	if err := s.initPositions(); err != nil {
		return nil, err
	}
	// The walk has already been paid for, so make it the last one these bytes
	// cost. seal() is the other writer and it covers the ordinary case — a clean
	// close seals every segment on its way out, the active one included, which is
	// why a log shut down cleanly walks nothing on the next open. What no close
	// can cover is the open that FOLLOWS a crash: the process that would have
	// sealed this segment died, and without a write here the next open walks the
	// same chain again, and the one after that, for as long as the crashes keep
	// arriving before a clean close does.
	//
	// Here rather than inside initPositions, which has three other callers. Two of
	// them — Replace and trimTo — reopen a segment whose files were just renamed,
	// and they delete the old sidecar first ON PURPOSE, because a rewrite that
	// dropped nothing lands on the same size and a table believed on that evidence
	// maps logical offsets onto the wrong records. Writing a fresh table under
	// them would heal the different-size case and so make that removal look
	// unnecessary, which is exactly how a guard stops being able to fail.
	//
	// blocksWalked, not len(blocks): it is the walk that this pays back, and it is
	// zero for the segment that answered from its sidecar and for the empty
	// segment a split just created. Best-effort, one degree more so than at seal —
	// this is the open path, and refusing to open a log because a file it can
	// regenerate could not be written would turn a slow open into no log at all.
	//
	// Writing a table for a file still being appended to is safe because of the
	// check that reads it back, not in spite of it: the next append leaves this
	// table describing fewer bytes than the file holds, and loadLocalBlockTable
	// refuses a table that does not account for exactly the file beside it. A
	// sidecar that goes stale costs the walk it would have cost anyway, never a
	// wrong answer.
	if s.blocksWalked > 0 {
		writeLocalBlockTable(s) // nolint: errcheck
	}
	err = s.setupIndex()
	return s, err
}

// openOffloadedSegment opens a sealed segment whose log bytes live in store (the
// local .log is gone). meta comes from the tier manifest, and its IndexKey says
// where the index is. Empty (option 1) means the local index is still present
// and is loaded normally, so the segment behaves like any other sealed one for
// reads. Set (option 2) means the index was offloaded too: boundaries come from
// the manifest, the index stays remote (fetched into cache on first seek), and
// Index is nil.
func openOffloadedSegment(path string, baseOffset, maxBytes int64, codec compress.Codec, store SegmentStore, tier string, meta offloadMeta, cache *RemoteIndexCache) (*segment, error) {
	s := emptySegment(path, baseOffset, maxBytes, codec)
	s.sealed = true
	s.store = store
	s.tier = tier
	// Taken from the manifest VERBATIM. Nothing recomputes a key from the base
	// offset — it could not, since each upload allocated its own — so objects
	// written by any earlier version stay resolvable.
	s.storeKey = meta.LogKey

	// Every manifest entry carries the object's size, its logical size and
	// whether it is block-compressed, for both options — so none of the three is
	// read back off the object here. This used to call initPositions, which
	// derives all three from the bytes: a stat, a one-byte read for the format
	// magic (a 1MiB prefetch, in the store backing, for one byte), and for a
	// block segment a walk of the entire header chain, which is the whole object.
	// Opening a log did that once per offloaded segment before serving a single
	// read — 22MB across a 22-segment snappy tier, measured.
	//
	// attachOffloadedLocked is the proof it was never needed: when a live segment
	// offloads in this process it takes exactly these fields from the same meta
	// and keeps the block table it already has. Only the segment that came back
	// from a manifest went and re-derived them.
	sb := newStoreBackingSize(store, meta.LogKey, meta.PhysPosition)
	s.backing = sb
	s.blockMode = meta.BlockMode
	s.position = meta.Position
	s.physPosition = meta.PhysPosition
	// A raw segment has no block table at all, so there is nothing to fetch:
	// reads go straight at the backing.
	s.blocksKey = meta.BlocksKey
	s.blocksPending = meta.BlockMode
	s.records = meta.Records

	if meta.IndexKey == "" {
		s.indexName = boundIndexName(meta.LogKey)
		// Option 1: index kept local, loaded as usual — which means setupIndex,
		// which means fetching the block table now rather than at the first read.
		// That is a few KB per segment, and it is not avoidable here: this index
		// is on LOCAL DISK, so a crash can leave it torn or ahead of the object,
		// and setupIndex validating it against the log is exactly the recovery
		// that catches it. Option 2's index is in the store, written once, and
		// has nothing to recover — which is why that path reads nothing at all.
		//
		// What IS avoidable is re-deriving the last record. A block segment's
		// index anchors blocks, not records, so setupIndex would read the final
		// block back out of the store to find where the segment ends — a remote
		// round trip per segment, during open, for a number the manifest entry is
		// already carrying.
		return s, s.setupIndexKnownEnd(&segmentEnd{
			Offset:    meta.LastOffset,
			WriteTime: meta.LastWriteTime,
		})
	}

	// Option 2: index offloaded. The boundaries setupIndex would recover come
	// from the manifest, so nothing is read on open — not the index, not the log.
	s.firstOffset = meta.FirstOffset
	s.lastOffset = meta.LastOffset
	s.firstWriteTime = meta.FirstWriteTime
	s.lastWriteTime = meta.LastWriteTime
	s.Index = nil
	s.indexKey = meta.IndexKey
	s.indexCache = cache
	return s, nil
}

// ensureBlocksLoaded builds the block table if opening the segment deferred it.
//
// Callers must hold NO segment lock: this takes the write lock to install the
// table. It is called from the top of the read paths rather than from findBlock,
// which runs under the read lock and could not upgrade.
//
// "No lock" is a real constraint and not a style note. It is safe at the four
// call sites it has — ReadAt, readAtCache, findEntry, findEntryByTimestamp —
// because each takes the segment lock itself immediately afterward, so a caller
// already holding it was never allowed to use them. The recovery path, which
// reaches its helpers under the write lock from swapReplacement, builds the
// table in setupIndex instead.
//
// The double check is the ordinary one — the common case is a plain read-locked
// bool, and only the first read of a cold segment pays for the walk.
func (s *segment) ensureBlocksLoaded() error {
	s.RLock()
	pending := s.blocksPending
	s.RUnlock()
	if !pending {
		return nil
	}
	s.Lock()
	defer s.Unlock()
	if !s.blocksPending {
		return nil
	}
	blocks, err := s.fetchBlockTable()
	if err != nil {
		return err
	}
	s.blocks = blocks
	s.blocksPending = false
	return nil
}

// fetchBlockTable reads the segment's block table object and checks it describes
// the same extent the manifest entry did.
//
// The cross-check is the reason the two sizes are worth comparing at all: they
// come from different objects written by the same offload, so a table that
// disagrees with them is either a torn write or the wrong key, and both mean
// every read through this segment lands on the wrong bytes. Refusing is the only
// safe answer — a block table cannot be partially believed.
//
// Caller holds the segment write lock.
func (s *segment) fetchBlockTable() ([]blockRef, error) {
	if s.blocksKey == "" {
		return nil, errors.Errorf(
			"commitlog: offloaded block segment at %d has no block table object",
			s.BaseOffset)
	}
	size, err := s.store.Size(s.blocksKey)
	if err != nil {
		return nil, errors.Wrapf(err, "size block table %q", s.blocksKey)
	}
	// The size steering the allocation below is the STORE's answer, and nothing
	// has verified it. Every length check in decodeBlockTable happens after the
	// bytes are already allocated, so the checks that matter here are the ones
	// that happen before.
	//
	// Both ends, because they fail differently. A NEGATIVE size is not a small
	// read, it is `makeslice: len out of range` — a panic, in the caller's
	// process, out of a library. And a large one is allocated in full before a
	// single byte is parsed, which is a remote store deciding how much of this
	// process's memory to take.
	//
	// This is the fourth reader of a caller-supplied store and was the last one
	// without the check: readStoreDescriptor refuses a non-positive size and
	// bounds the rest by maxDescriptorBytes, readTierManifest refuses a
	// non-positive size, and the remote index cache's fetch does too.
	if size < blockTableHeaderLen+4 {
		return nil, errors.Wrapf(ErrBlockTableFormat,
			"store reports block table %q as %d bytes, shorter than a table holding no blocks",
			s.blocksKey, size)
	}
	if max := maxBlockTableBytes(s.physPosition); size > max {
		return nil, errors.Wrapf(ErrBlockTableFormat,
			"store reports block table %q as %d bytes, past the %d a %d-byte segment can need",
			s.blocksKey, size, max, s.physPosition)
	}
	buf := make([]byte, size)
	if _, err := s.store.ReadAt(s.blocksKey, buf, 0); err != nil {
		return nil, errors.Wrapf(err, "read block table %q", s.blocksKey)
	}
	blocks, err := decodeBlockTable(buf)
	if err != nil {
		return nil, errors.Wrapf(err, "decode block table %q", s.blocksKey)
	}
	if logical, phys := blockTableExtent(blocks); logical != s.position || phys != s.physPosition {
		return nil, errors.Errorf(
			"commitlog: block table %q covers %d logical/%d physical bytes, "+
				"the manifest says %d/%d", s.blocksKey, logical, phys,
			s.position, s.physPosition)
	}
	// The record count is checked for the same reason the extents are, and it
	// comes free: the table and the manifest entry were written by the same
	// offload from the same segment, so a disagreement means one of them is
	// describing something else. It matters more than it looks — this is the
	// moment a segment stops answering MessageCount from the manifest and starts
	// answering it from the table, and if the two ever disagreed the count a
	// retention pass sees would change the first time anybody READ the segment.
	if got := sumBlockRecords(blocks); got != s.records {
		return nil, errors.Errorf(
			"commitlog: block table %q accounts for %d records, the manifest says %d",
			s.blocksKey, got, s.records)
	}
	return blocks, nil
}

// initPositions inspects the (already-open) log file, detects whether it uses
// block compression, and initializes position/physPosition/blocks. A fresh
// (empty) segment uses the block format when a codec is configured or the log
// writes version-3 blocks, so a None codec under version 2 writes raw
// message-set frames with no wrapper at all. An existing
// segment is classified by its first byte: blockMagic means a compressed
// segment (scan its block headers), anything else is a raw one, which stays raw
// even if a codec is now configured so the two formats never mix in one file.
func (s *segment) initPositions() error {
	size, err := s.backing.Size()
	if err != nil {
		return errors.Wrap(err, "size of segment backing file")
	}
	s.physPosition = size
	s.blocks = s.blocks[:0]
	if size == 0 {
		s.blockMode = s.codec != compress.None || s.format == blockv3.Version
		s.position = 0
		return nil
	}
	var magic [1]byte
	if _, err := s.backing.ReadAt(magic[:], 0); err != nil {
		return errors.Wrap(err, "read format magic failed")
	}
	if magic[0] == blockMagic {
		s.blockMode = true
		// The chain walk is one read per block over every segment in the log, so
		// a sealed segment persists the table it built rather than making every
		// future open rebuild it. Absent or unusable, the walk still answers.
		if blocks, logical, ok := loadLocalBlockTable(s, size); ok {
			s.blocks = append(s.blocks[:0], blocks...)
			s.position = logical
			return nil
		}
		return s.scanBlocks(size)
	}
	s.blockMode = false
	s.position = size
	return nil
}

// scanBlocks reconstructs the in-memory block index by walking the block headers
// in the file, and sets position (logical total) and physPosition.
//
// The walk is a chain: each block's header gives the length that locates the
// next one. A crash mid-append leaves the last link half-written, and there is
// no way to resume past it — but everything BEFORE it is intact, and a segment
// that refuses to open takes the whole log with it, every sealed segment
// included. So a tail that does not resolve ends the walk instead of failing
// it, which is what a raw segment already does: it accepts the bytes and lets
// the frame checksum reject the torn frame at read time.
//
// A version mismatch is the exception, and stays an error. The magic byte
// matched, so those bytes are a real header written by a build whose layout
// this one does not know — reading past it would be guessing, and dropping it
// would delete data another build can read.
func (s *segment) scanBlocks(size int64) error {
	var (
		phys    int64
		logical int64
		hdr     [blockHeaderLen]byte
	)
	for phys < size {
		if size-phys < int64(blockHeaderLen) {
			break // not enough left for a header: the write was cut inside one
		}
		if _, err := s.backing.ReadAt(hdr[:], phys); err != nil {
			return errors.Wrap(err, "read block header failed")
		}
		if hdr[0] == blockMagic && hdr[1] == blockv3.Version {
			// A version-3 block: the header does not carry the logical length,
			// which is the length of the framing its records decode to. This is
			// the one place a sealed segment's table spares us — an unsealed one
			// pays one decode per version-3 block at open.
			b, done, err := s.scanV3Block(phys, logical, size)
			if err != nil {
				return errors.Wrapf(err, "block header at byte %d of %d", phys, size)
			}
			if done {
				break
			}
			s.blocks = append(s.blocks, b)
			phys += b.physLen
			logical += b.logicalLen
			continue
		}
		codec, uLen, cLen, records, err := parseBlockHeader(hdr[:])
		if err != nil {
			// Every refusal is wrapped with its position, including the version
			// one. There used to be an `errors.Is(err, ErrBlockFormat)` arm
			// here returning the error bare, and it bought nothing: errors.Is
			// sees through errors.Wrapf, so a caller matching the sentinel
			// matches either way. Its only effect was to DELETE the byte offset
			// from exactly the errors that had been given a sentinel — so the
			// next refusal to be filed under one silently lost its position
			// too, which is how the zero-record check came to report damage
			// with no idea where.
			//
			// A header that is ENTIRELY PRESENT and does not parse is
			// corruption, not tearing, and the two need opposite answers.
			//
			// A partial write leaves a PREFIX: the bytes that landed are the
			// bytes that were written, in order. So a torn tail always runs out
			// of file — which the two length checks around this one catch, above
			// for a header the file is too short to hold and below for a payload
			// shorter than the header promises. Both of those are still
			// discarded, because that is what a crash mid-append leaves and
			// recovering it is what this walk is for.
			//
			// Reaching HERE means the bytes are all there and wrong, and
			// discarding from this point would drop everything after it too. At
			// phys 0 that was the whole segment; anywhere else it is still every
			// record beyond the flipped byte, INCLUDING acknowledged ones — a
			// corrupt header halfway through cost twenty committed records and
			// the open still returned nil, with the watermark clamped down to
			// match the log it had just shortened.
			//
			// So refuse, for the reason the version check just above already
			// gives: dropping bytes we merely failed to understand is not
			// recovery. It is the same rule the raw walk enforces with the high
			// watermark, applied where no offsets exist yet to compare against.
			return errors.Wrapf(err, "block header at byte %d of %d", phys, size)
		}
		physLen := int64(blockHeaderLen) + int64(cLen)
		if phys+physLen > size {
			break // header whole, the payload it promises is not
		}
		s.blocks = append(s.blocks, blockRef{
			logicalStart: logical,
			logicalLen:   int64(uLen),
			physStart:    phys,
			physLen:      physLen,
			codec:        codec,
			records:      int64(records),
			version:      BlockFormatVersion,
		})
		phys += physLen
		logical += int64(uLen)
	}
	if phys != size {
		// The torn bytes have to GO, not merely be ignored. The file is opened
		// O_APPEND, so the next block would be written after them and the walk
		// that reads this segment back would stop at the same place — the
		// segment would accept records it could never serve.
		if err := s.discardTornTail(phys, size); err != nil {
			return err
		}
		s.droppedTornTail = true
	}
	s.position = logical
	s.physPosition = phys
	// What this walk cost, so a test can assert it did not happen. One header
	// read resolved one block, so the count is exact for the case that matters:
	// a segment whose table came from its sidecar walks nothing and reports 0.
	s.blocksWalked = len(s.blocks)
	return nil
}

// scanV3Block resolves the version-3 block at phys during scanBlocks. done
// reports a torn tail: the header or the payload it promises is not all there,
// which ends the walk as a torn version-2 block does. A block that is all there
// and does not decode is damage and is refused, for the reason scanBlocks gives
// for a corrupt header.
func (s *segment) scanV3Block(phys, logical, size int64) (b blockRef, done bool, err error) {
	if size-phys < blockv3.HeaderLen {
		return blockRef{}, true, nil
	}
	var hdr [blockv3.HeaderLen]byte
	if _, err := s.backing.ReadAt(hdr[:], phys); err != nil {
		return blockRef{}, false, errors.Wrap(err, "read block header failed")
	}
	h, err := blockv3.DecodeHeader(hdr[:])
	if err != nil {
		return blockRef{}, false, err
	}
	physLen := int64(blockv3.HeaderLen) + int64(h.CompressedLen)
	if phys+physLen > size {
		return blockRef{}, true, nil
	}
	raw := make([]byte, physLen)
	if _, err := s.backing.ReadAt(raw, phys); err != nil {
		return blockRef{}, false, errors.Wrap(err, "read block failed")
	}
	framing, err := decodeV3Block(raw, nil)
	if err != nil {
		return blockRef{}, false, err
	}
	return blockRef{
		logicalStart: logical,
		logicalLen:   int64(len(framing)),
		physStart:    phys,
		physLen:      physLen,
		codec:        h.Codec,
		records:      int64(h.Records),
		version:      blockv3.Version,
		flags:        h.Flags,
	}, false, nil
}

// discardTornTail removes the unresolvable bytes at the end of a segment — a
// half-written block, or a half-written frame in a raw one.
//
// Only a local file can be cut, and only a local file needs it: a store object
// is written in one shot, so a torn one is not a crash artefact but damage, and
// rewriting the object to hide it would be the wrong answer. There, the scanned
// prefix is served and the tail is left alone.
func (s *segment) discardTornTail(keep, size int64) error {
	lb, ok := s.backing.(*localBacking)
	if !ok {
		return nil
	}
	// Through the path, not the open handle. The segment's handle is O_APPEND,
	// which on Windows is opened for FILE_APPEND_DATA alone and cannot resize
	// the file — Truncate on it fails with "Access is denied", and a recovery
	// that fails is the unopenable log all over again.
	if err := os.Truncate(lb.f.Name(), keep); err != nil {
		return errors.Wrapf(err, "truncate torn tail (%d of %d bytes)",
			size-keep, size)
	}
	return lb.f.Sync()
}

// segmentEnd is a segment's last record, for a caller that already knows it and
// can spare setupIndex the work of finding it again.
type segmentEnd struct {
	Offset    int64
	WriteTime int64
}

// setupIndex creates and initializes an index.
// Initialization is:
// - Initialize index position
// - Initialize firstOffset/lastOffset
// - Initialize firstWriteTime/lastWriteTime
func (s *segment) setupIndex() error { return s.setupIndexKnownEnd(nil) }

// setupIndexKnownEnd is setupIndex for a caller holding the segment's last
// record already. end is advisory and is used in exactly one place: the block
// branch below, where deriving the last offset means READING THE FINAL BLOCK —
// out of the store, for an offloaded segment, once per segment before the log
// serves anything. A tier manifest records LastOffset and LastWriteTime for
// every entry, so the adoption path knows them without asking the object.
//
// It is a separate entry point rather than a field on the segment because the
// other callers must keep deriving, and a boundary that is sometimes an input
// and sometimes an output is the shape that eventually gets read the wrong way
// round: swapReplacement assigns the rewrite's boundaries and THEN calls
// setupIndex precisely so the index gets the last word.
//
// It does not touch the raw branch, and that is deliberate rather than an
// oversight — a raw index carries one entry per record, so its last entry IS
// the answer and reading it costs nothing. Overriding there would only mean a
// disagreement between the index and the manifest could no longer surface.
func (s *segment) setupIndexKnownEnd(end *segmentEnd) (err error) {
	// Everything below maps a logical position onto the file — lastFrameInBlock
	// and indexDescribesLog both do — so a deferred block table has to be
	// fetched first.
	//
	// Built HERE, and without ensureBlocksLoaded, because setupIndex runs on both
	// sides of the segment lock: openOffloadedSegment calls it on a segment
	// nothing else can see yet, and swapReplacement calls it holding the WRITE
	// lock. ensureBlocksLoaded takes RLock to test the flag, and RLock under Lock
	// on one goroutine is a deadlock — which is precisely what it did, hanging the
	// suite for the full 30m timeout with the cleaner parked behind it.
	//
	// Locking nothing is correct rather than merely convenient: setupIndex already
	// assigns s.Index, s.firstOffset and s.lastOffset unsynchronized, so every
	// caller must already have the segment to itself.
	if s.blocksPending {
		blocks, err := s.fetchBlockTable()
		if err != nil {
			return err
		}
		s.blocks = blocks
		s.blocksPending = false
	}
	s.Index, err = newIndex(options{
		path:       s.indexPath(),
		baseOffset: s.BaseOffset,
	})
	if err != nil {
		return err
	}
	lastEntry, err := s.Index.InitializePosition()
	if err != nil {
		return err
	}
	if lastEntry != nil && s.indexOvershootsLog(lastEntry) && s.rebuildOverIndex() {
		// The rebuild sets firstOffset/lastOffset and their timestamps as it
		// walks, so there is nothing left for the code below to read back out.
		// Re-running InitializePosition here would not work anyway: it reads
		// through ReadAt, which is gated on the index's position, and newIndex
		// seeds that to the whole file where a rebuilt index holds only what the
		// log actually contains.
		return errors.Wrap(s.rebuildIndexFromLog(),
			"rebuild index over a log it does not describe failed")
	}
	// If lastEntry is nil, the index is empty.
	if lastEntry == nil {
		return nil
	}
	// The FIRST entry is the segment's first message under both layouts: a raw
	// index has one entry per record, and a sparse one anchors each block at its
	// first message, so entry 0 anchors the first block AT that message. Read
	// once, above the split, because only the LAST offset is layout-dependent —
	// each branch used to end with its own copy of these five lines.
	var firstEntry entry
	if err := s.Index.ReadEntryAtFileOffset(&firstEntry, 0); err != nil {
		return err
	}
	s.firstOffset = firstEntry.Offset
	s.firstWriteTime = firstEntry.Timestamp
	if s.blockMode {
		// The last anchor is a block's FIRST message, not the segment's last, so
		// lastOffset/lastWriteTime require scanning the final block's frames
		// through to its last message. The log (blocks, rebuilt by scanBlocks) is
		// the source of truth for the physical extent; the last anchor's position
		// marks the final block's logical start.
		//
		// Unless the caller already knows where the segment ends — see the doc.
		// The scan is a read of the object, which for an offloaded segment is a
		// remote round trip taken during open.
		if end != nil {
			s.lastOffset = end.Offset
			s.lastWriteTime = end.WriteTime
			return nil
		}
		last, err := s.lastFrameInBlock(lastEntry.Position)
		if err != nil {
			return errors.Wrap(err, "recover last offset failed")
		}
		s.lastOffset = last.Offset
		s.lastWriteTime = last.Timestamp
		return nil
	}
	s.lastOffset = lastEntry.Offset
	s.lastWriteTime = lastEntry.Timestamp
	return nil
}

// indexOvershootsLog reports an index that cannot describe the log beside it,
// because its last entry ends past where the log ends.
//
// This is the signature a crash mid-install leaves. Replacing a segment with its
// rewrite is TWO renames — the log file, then the index file — and stopping
// between them pairs the compacted log with the SOURCE's index, every position
// in which was computed against a strictly larger file (a rewrite only ever
// drops records). Nothing else on disk marks it: both files are individually
// well formed, and only their relationship is wrong.
//
// The direction is what makes this safe to act on. An index BEHIND its log is
// ordinary — the append path writes the frame before the entry, so a crash
// there leaves a short index, and reconcileIndexTail fills it in. An index AHEAD
// of its log describes a file that no longer exists.
func (s *segment) indexOvershootsLog(last *entry) bool {
	if s.blockMode {
		// Entries are block anchors, whose Size spans a frame inside the block
		// rather than the block itself; only the start position is comparable.
		return last.Position >= s.position
	}
	return last.Position+int64(last.Size) > s.position
}

// rebuildOverIndex decides what to do about an index that reaches past its log:
// derive a new one from the log that is actually there, or keep the one on disk.
//
// Three accidents produce the overshoot, and only one of them can be answered by
// keeping the index.
//
//   - A TORN WRITE cut the log's tail. Whether the entries above the cut can be
//     kept turns on whether the BYTES they describe can be: a raw segment's torn
//     frame is dropped from the file by reconcileIndexTailRaw, so the entries for
//     it must go too, and the rebuild does both in one walk. A block segment's
//     tail was already dropped by scanBlocks, which is what droppedTornTail
//     records. Either way there is a shortened log to derive from, and deriving
//     is the whole answer.
//   - A CRASH BETWEEN Replace's TWO RENAMES left the source's index over the
//     rewrite. Every entry is wrong, including the ones that happen to fit,
//     because the rewrite dropped records and shifted everything after them.
//   - Nothing at all, on a block segment: the sparse anchors are logical
//     positions and the last one legitimately sits at the final block's start.
//     indexDescribesLog is what recognises that and leaves it alone — the one
//     case where the index on disk is the truth and a rebuild would be work
//     spent to arrive back where it started.
//
// This USED to keep the index for any torn write, on the reasoning that later
// recovery would trim the log's tail and leave the surviving entries exactly
// right. Nothing trimmed it. RecoverTail returns early whenever the checkpoint
// sits at or above the recovered tail — which a torn last record is precisely
// the case for — and it truncates by OFFSET, which a half-written frame does not
// have. So the entries above the cut survived, the log grew past them on the
// next append, and readers walked into the remnant.
func (s *segment) rebuildOverIndex() bool {
	if s.droppedTornTail {
		// The bytes those entries anchor into are already gone. It is not worth
		// asking whether the index describes the log: it described the log as it
		// was a moment ago, and the part that no longer fits is exactly the part
		// that must go.
		return true
	}
	if !s.blockMode {
		return true
	}
	return !s.indexDescribesLog()
}

// indexDescribesLog asks whether the index belongs to the log beside it, by
// checking the deepest entry that still fits inside the log against the frame
// that entry points at.
//
// One frame read tells a stale index apart from an index that is merely sparse.
// The deepest fitting entry is used rather than the first, because drift
// accumulates: an early entry can still land on the right frame by coincidence
// when the first dropped record is further in.
func (s *segment) indexDescribesLog() bool {
	for i := s.Index.numEntries() - 1; i >= 0; i-- {
		var e entry
		if err := s.Index.ReadEntryAtFileOffset(&e, i*entryWidth); err != nil {
			return false
		}
		if e.Position+int64(e.Size) > s.position {
			continue // past the log's end: says nothing about which log this is
		}
		got, ok := s.frameOffsetAt(e.Position)
		return ok && got == e.Offset
	}
	// Not one entry fits inside the log. Whatever this index describes, it is
	// not this.
	return false
}

// frameOffsetAt reads the offset out of the message-set frame at a logical
// position, without going through the read path's locking or caches — this runs
// during open, before the segment is reachable.
func (s *segment) frameOffsetAt(pos int64) (int64, bool) {
	hdr := make([]byte, msgSetHeaderLen)
	if s.blockMode {
		// No deferred build here either: setupIndex, the only route in, has
		// already done it. See the note there.
		blk := s.findBlock(pos)
		if blk == nil {
			return 0, false
		}
		_, data, err := s.decodeBlock(nil, *blk, nil, nil)
		if err != nil {
			return 0, false
		}
		at := pos - blk.logicalStart
		if at < 0 || at+msgSetHeaderLen > int64(len(data)) {
			return 0, false
		}
		copy(hdr, data[at:])
	} else if _, err := s.backing.ReadAt(hdr, pos); err != nil {
		return 0, false
	}
	return messageSet(hdr).Offset(), true
}

// rebuildIndexFromLog throws the index away and reconstructs it by walking the
// log. Sound because the log is the record and the index is only a lookup table
// over it: everything an entry holds is recoverable from the frame it points at.
func (s *segment) rebuildIndexFromLog() error {
	if err := s.Index.reset(); err != nil {
		return err
	}
	s.firstOffset, s.lastOffset = -1, -1
	s.firstWriteTime, s.lastWriteTime = 0, 0
	// reconcileIndexTail resumes after the last indexed entry; over an emptied
	// index that means walking the whole log from the start.
	//
	// No floor: this runs when the index reaches PAST its log, so the records
	// it names are already gone from disk and there is no committed tail here
	// to protect. The caller that has a watermark passes it directly.
	return s.reconcileIndexTail(-1)
}

// lastFrameInBlock scans message frames starting at logical position start
// (a block's logical start) and returns the entry for the final frame within
// that block. Used during recovery to find a block-compressed segment's true
// last offset, since the sparse index only records each block's first message.
func (s *segment) lastFrameInBlock(start int64) (*entry, error) {
	// Does NOT build a deferred block table. It is reached only from setupIndex,
	// which builds it up front precisely so this can run under either lock state
	// — see the note there.
	blk := s.findBlock(start)
	if blk == nil {
		return nil, errIndexCorrupt
	}
	_, data, err := s.decodeBlock(nil, *blk, nil, nil)
	if err != nil {
		return nil, err
	}
	pos := start - blk.logicalStart
	var last *entry
	for pos+msgSetHeaderLen <= int64(len(data)) {
		m := messageSet(data[pos:])
		size := m.Size()
		last = &entry{
			Offset:      m.Offset(),
			Timestamp:   m.Timestamp(),
			LeaderEpoch: m.LeaderEpoch(),
			Position:    blk.logicalStart + pos,
			Size:        size + msgSetHeaderLen,
		}
		pos += int64(msgSetHeaderLen) + int64(size)
	}
	if last == nil {
		return nil, errIndexCorrupt
	}
	return last, nil
}

// reconcileIndexTail rebuilds index entries for any log records the index does
// not yet cover. The append path writes a log frame BEFORE its index entry
// (WriteMessageSet), and checkpointHW fsyncs only the log backing (not the
// index), so a crash can leave the log physically AHEAD of the index. Without
// this, the segment would take lastOffset/NextOffset from the stale index and
// under-report its tail: a seek (index) and a sequential scan (physical log)
// would disagree on which record an offset names, and the next append could
// land on an existing un-indexed record.
//
// Run on open for EVERY segment, not just the active one — that was the v0.79.0
// fix, and the doc said "the active segment" for as long as it was true. A
// sealed segment whose index stopped short was repaired by nothing and answered
// as if the records past it did not exist; one lost entry cost 56 of 60.
//
// A no-op when the index already covers the log, and that is what makes running
// it everywhere affordable: the walk starts at the last indexed frame's end and
// runs while that is below the file size, so a healthy segment executes the loop
// body zero times and reads no log bytes. See docs/startup-cost.md.
//
// committedThrough is a FLOOR on what may be discarded, and the right value
// differs by segment: l.hw for the active one, whose torn tail is an ordinary
// unclean shutdown, and the NEXT segment's base offset minus one for a sealed
// one, where dropping below that would open a hole between two segments that
// both still exist.
func (s *segment) reconcileIndexTail(committedThrough int64) error {
	if s.Index == nil {
		return nil // offloaded: index is remote and the segment is immutable
	}
	before := s.Index.numEntries()
	var err error
	if s.blockMode {
		err = s.reconcileIndexTailBlocks()
	} else {
		err = s.reconcileIndexTailRaw(committedThrough)
	}
	if err != nil {
		return err
	}
	// A reconcile that wrote NOTHING is the only proof this package has that the
	// index on disk describes the log beside it, and it is the reason a segment
	// opened from disk need not be fsynced on the way out.
	//
	// dirtyIndex starts true for anything opened from disk, on the ground that it
	// "was written by a process whose flush state we cannot know". That was the
	// right worry and the wrong remedy: fsyncing at CLOSE does not recover a
	// predecessor's lost tail, it only re-writes whatever survived. What recovers
	// it is this walk — and until it ran on sealed segments too, the worry was
	// answered by a flush that could not have fixed the thing it was worried
	// about.
	//
	// So the mark now says what it can actually establish: nothing here needs
	// writing back. The index is derived, every segment's is checked at open, and
	// a short one is filled in. Where this walk DID write, the mark is left alone
	// — those entries are genuinely unflushed, and close still flushes them.
	//
	// Not a claim that the bytes are on stable storage in every case: a
	// predecessor that crashed between writing index bytes and flushing them
	// leaves them in the page cache, complete, and they can still be lost to
	// power failure afterwards. What changed is that losing them is now
	// recoverable rather than silent — the next open walks the gap and rebuilds
	// it. See TestAShortIndexOnASealedSegmentHidesRecords for what that cost
	// while it was silent.
	if s.Index.numEntries() == before {
		s.dirtyIndex = false
	}
	return nil
}

// reconcileIndexTailRaw scans raw message-set frames past the last indexed one
// and appends their index entries, advancing lastOffset.
//
// A partial (torn) tail frame is DROPPED from the file, for the same reason
// scanBlocks drops a torn block: the handle is O_APPEND, so the next record
// would be written after the remnant rather than over it, and the reader —
// resuming at the recovered position — would walk straight into it and fail its
// checksum. That does not cost the torn record alone. It costs the whole
// segment from the recovered position on, because a reader cannot get past the
// bad frame to reach anything written after it, so a log that read back cleanly
// before the append reads back as nothing at all afterwards.
//
// Which makes leaving it to RecoverTail (the old plan) not merely late but
// unreachable: it returns early whenever the checkpoint is at or above the
// recovered tail, which a torn last record is exactly the case for, and its
// Truncate takes an OFFSET — and a half-written frame is not a record with one.
func (s *segment) reconcileIndexTailRaw(committedThrough int64) error {
	var startPos int64
	if n := s.Index.numEntries(); n > 0 {
		var last entry
		if err := s.Index.ReadEntryAtFileOffset(&last, (n-1)*entryWidth); err != nil {
			return err
		}
		startPos = last.Position + int64(last.Size)
	}
	var (
		hdr  = make([]byte, msgSetHeaderLen)
		torn bool
	)
	for startPos < s.position {
		if startPos+int64(msgSetHeaderLen) > s.position {
			torn = true // fewer bytes left than a header: cut inside one
			break
		}
		if _, err := s.backing.ReadAt(hdr, startPos); err != nil {
			// A read that FAILED says nothing about what is on disk, so the tail
			// stays: dropping bytes on a transient IO error would turn a
			// retryable open into permanent data loss.
			//
			// It must not report SUCCESS either, and that is what breaking here
			// did. torn is false on this path, so the loop fell through to
			// `return nil` and the segment opened having reconciled nothing:
			// lastOffset left at the stale index tail while position was the
			// file size. The next append then took its offset from NextOffset
			// and wrote a record the file already held at that offset — the
			// duplicate a replica reported holding. An open that cannot read
			// the tail it is reconciling has to fail, so the caller retries it.
			return errors.Wrapf(err, "reconcile index tail: read frame header at %d", startPos)
		}
		m := messageSet(hdr)
		frameLen := int64(msgSetHeaderLen) + int64(m.Size())
		if startPos+frameLen > s.position {
			torn = true // header whole, the payload it promises is not
			break
		}
		e := &entry{
			Offset:      m.Offset(),
			Timestamp:   m.Timestamp(),
			LeaderEpoch: m.LeaderEpoch(),
			Position:    startPos,
			Size:        int32(frameLen),
		}
		if err := s.Index.writeEntries([]*entry{e}); err != nil {
			return err
		}
		if s.firstOffset == -1 {
			s.firstOffset, s.firstWriteTime = e.Offset, e.Timestamp
		}
		s.lastOffset, s.lastWriteTime = e.Offset, e.Timestamp
		startPos += frameLen
	}
	if !torn {
		return nil
	}
	// A torn tail is dropped, but never down through records the log has already
	// COMMITTED. Above the high watermark the bytes are uncommitted by
	// definition and discarding them is the whole point of this path; at or
	// below it they were acknowledged, and a durable log does not get to delete
	// those because a later frame did not parse.
	//
	// Without this the walk had no floor at all, and the damage scaled with how
	// early the bad frame sat: a first frame whose size field overruns the file
	// resolves NOTHING, so startPos is 0 and the "tail" is the entire segment.
	// The open then SUCCEEDED, and the watermark was clamped down to match the
	// now-empty log — 2900 bytes and fifty acknowledged records to nothing, with
	// a WARN as the only trace. That is what a replica coming back claiming to
	// hold no records looks like from the inside.
	//
	// Gated on the segment's own base, not on the watermark alone: a fresh
	// active segment above the watermark holds nothing committed, so a crash
	// during its very first append still discards and still opens — which is the
	// ordinary unclean shutdown this path exists for, and the case that makes
	// refusing outright the wrong answer.
	if committedThrough >= s.BaseOffset && s.lastOffset < committedThrough {
		return errors.Errorf(
			"commitlog: refusing to discard a torn tail below the high "+
				"watermark: the walk resolved through offset %d of segment %d, "+
				"but %d was committed",
			s.lastOffset, s.BaseOffset, committedThrough)
	}
	if err := s.discardTornTail(startPos, s.position); err != nil {
		return err
	}
	s.position = startPos
	s.physPosition = startPos
	return nil
}

// reconcileIndexTailBlocks adds a sparse-index anchor for any block scanBlocks
// reconstructed past the last anchored one (a crash between the block write and
// its anchor write), then recomputes lastOffset from the true last block.
func (s *segment) reconcileIndexTailBlocks() error {
	anchored := int(s.Index.numEntries()) // one anchor per block
	if anchored >= len(s.blocks) {
		return nil
	}
	for i := anchored; i < len(s.blocks); i++ {
		blk := s.blocks[i]
		_, data, err := s.decodeBlock(nil, blk, nil, nil)
		if err != nil {
			return err
		}
		if len(data) < msgSetHeaderLen {
			break
		}
		m := messageSet(data)
		anchor := &entry{
			Offset:      m.Offset(),
			Timestamp:   m.Timestamp(),
			LeaderEpoch: m.LeaderEpoch(),
			Position:    blk.logicalStart,
			Size:        int32(msgSetHeaderLen) + m.Size(),
		}
		if err := s.Index.writeEntries([]*entry{anchor}); err != nil {
			return err
		}
		if s.firstOffset == -1 {
			s.firstOffset, s.firstWriteTime = anchor.Offset, anchor.Timestamp
		}
	}
	last, err := s.lastFrameInBlock(s.blocks[len(s.blocks)-1].logicalStart)
	if err != nil {
		return err
	}
	s.lastOffset, s.lastWriteTime = last.Offset, last.Timestamp
	return nil
}

// CheckSplit determines if a new log segment should be rolled out either
// because this segment is full or LogRollTime has passed since the first
// message was written to the segment.
// maxSegmentBlocks bounds a block-mode segment's block COUNT before it rolls,
// independent of its byte size. Each live block costs a blockRef (~40B) and a
// sparse-index anchor for as long as the segment exists, so a small-append
// workload filling a byte-sized segment (default 1GB) accumulates millions of
// tiny blocks — run 25 measured ~316MB of blockRefs across the ACTIVE
// segments alone. Rolling at 16k blocks caps that at ~650KB per active
// segment and hands the tiny blocks to the next clean's consolidation
// rewrite within a tick. Large-batch workloads never get near it (16k blocks
// of 256KB is 4GB — the byte cap rolls first).
const maxSegmentBlocks = 16 << 10

func (s *segment) CheckSplit(logRollTime time.Duration) bool {
	s.RLock()
	defer s.RUnlock()
	// position, not physPosition: MaxSegmentBytes is deliberately LOGICAL. It is
	// the one byte setting that is not about a resource — what a roll bounds is
	// everything sized by the segment's extent (its offset span, its index, a
	// compaction pass's working set), and none of that shrinks when the bytes
	// compress. The budgets that ARE about a resource (MaxLogBytes, Tier.MaxBytes,
	// LocalBytes) all ask PhysicalSize instead. Options documents the pair.
	if s.position >= s.maxBytes {
		return true
	}
	if s.blockMode && len(s.blocks) >= maxSegmentBlocks {
		return true
	}
	if logRollTime == 0 || s.firstWriteTime == 0 {
		// Don't roll a new segment if there have been no writes to the segment
		// or LogRollTime is disabled.
		return false
	}
	// Check if LogRollTime has passed since first write.
	return timestamp()-s.firstWriteTime >= int64(logRollTime)
}

// Seal a segment from being written to. This is called on the former active
// segment after a new segment is rolled or when the segment is closed. This is
// a no-op if the segment is already sealed.
func (s *segment) Seal() {
	s.Lock()
	defer s.Unlock()
	s.seal()
}

func (s *segment) seal() {
	if s.sealed {
		return
	}
	s.sealed = true
	// Notify any readers waiting for data.
	s.notifyWaiters()
	if s.Index != nil {
		s.Index.Shrink() // nolint: errcheck
		// Sealing is the index's flush point. The durability hot path flushes log
		// bytes only and leaves the index to be rebuilt from them, so without a
		// flush here a segment that rolls between syncs is left short.
		//
		// This used to say that nothing else would ever repair such a segment,
		// which was true and is no longer: as of v0.79.0 open() reconciles the
		// index tail of EVERY sealed segment, not just the active one, because
		// leaving that state unrepaired lost 56 of 60 records. Read the old
		// justification against today's code and it is simply false, and the
		// conclusion it supports — one fsync per roll — looks unnecessary.
		//
		// It is not. What changed is the reason, and the reason is now about
		// BOUNDING RECOVERY rather than being the only repair. A roll is rare
		// next to an append (one per MaxSegmentBytes), so this costs little; what
		// it buys is that a crash leaves at most ONE segment with a short index —
		// the active one — instead of every segment that rolled since the last
		// sync. The repair at open is O(1) for a segment whose index covers its
		// log and a tail walk for one that does not, so an unflushed index is not
		// a correctness problem any more, it is a pile of recovery work. This
		// keeps that pile at one segment.
		//
		// So: correctness comes from the reconcile, boundedness comes from here.
		// Deleting this is safe for the data and unbounds the recovery.
		//
		// Best-effort, like the shrink above: a failure here costs a rebuilt
		// index tail, not data, and seal runs on paths that cannot return one.
		//
		// But the MARK is not best-effort, and clearing it unconditionally is how
		// a discarded error stops being contained. dirtyIndex means "these bytes
		// are on stable storage"; a Sync that returned an error did not put them
		// there, and saying so anyway is a lie that only the close path's second,
		// unconditional fsync was covering. Take that cover away — which is the
		// whole point of honouring this mark at close — and a single failed seal
		// leaves a sealed segment with a permanently short index, the exact
		// outcome this fsync exists to prevent.
		//
		// sync(withIndex) one level down already gets this right: it restores the
		// mark when the flush it attempted fails. This is the same rule, arrived
		// at from the other side.
		if s.Index.Sync() == nil {
			s.dirtyIndex = false
		}
	}
	// Same reasoning one level out: this is the moment the segment's bytes stop
	// changing, so it is the moment its block table becomes worth keeping.
	// Rebuilding it costs the next open a read per block — see
	// BenchmarkReopenWalksEveryBlockHeader — and seal cannot return an error, so
	// this is best-effort like the two above. A failure costs that walk, which is
	// what every open paid before.
	if s.blockMode && len(s.blocks) > 0 {
		writeLocalBlockTable(s) // nolint: errcheck
	}
}

func (s *segment) NextOffset() int64 {
	s.RLock()
	defer s.RUnlock()
	// If the segment hasn't been written to, the next offset should be the
	// base offset.
	if s.lastOffset == -1 {
		return s.BaseOffset
	}
	return s.lastOffset + 1
}

func (s *segment) FirstOffset() int64 {
	s.RLock()
	defer s.RUnlock()
	return s.firstOffset
}

func (s *segment) FirstWriteTime() int64 {
	s.RLock()
	defer s.RUnlock()
	return s.firstWriteTime
}

func (s *segment) LastWriteTime() int64 {
	s.RLock()
	defer s.RUnlock()
	return s.lastWriteTime
}

func (s *segment) LastOffset() int64 {
	s.RLock()
	defer s.RUnlock()
	return s.lastOffset
}

func (s *segment) Position() int64 {
	s.RLock()
	defer s.RUnlock()
	return s.position
}

// PhysicalSize is how many bytes this segment's log OCCUPIES — in its file, or
// in its store object once offloaded. Position is the logical extent, which is
// the same number only when the segment is not block-compressed.
//
// This is the one to use for anything that bounds or reports a RESOURCE: a
// retention budget, a disk figure, a transfer cost. Position is the one to use
// for anything about the record stream itself — where a record sits, how far a
// scan has to go, whether a join's result would still fit MaxSegmentBytes.
//
// It branches rather than reading physPosition unconditionally, because the raw
// append path does not maintain physPosition: it has no second number to track,
// since every byte written is a byte of logical extent, so the field sits at
// whatever the file measured when the segment was opened. Making the raw path
// keep the two in step would be storing one fact twice; asking the right field
// for the mode costs a branch and states the invariant where it can be read.
func (s *segment) PhysicalSize() int64 {
	s.RLock()
	defer s.RUnlock()
	if s.blockMode {
		return s.physPosition
	}
	return s.position
}

// tiered reports whether this segment's bytes live in a SegmentStore rather
// than a local file. The two are worth telling apart wherever the SHAPE of a
// read matters rather than its result: a store charges per request and is
// served best by many in flight, a local file is a syscall against a page cache
// that is already reading ahead.
func (s *segment) tiered() bool {
	s.RLock()
	defer s.RUnlock()
	_, ok := s.backing.(*storeBacking)
	return ok
}

func (s *segment) IsEmpty() bool {
	s.RLock()
	defer s.RUnlock()
	return s.firstOffset == -1
}

func (s *segment) MessageCount() int64 {
	s.RLock()
	defer s.RUnlock()
	return s.messageCountLocked()
}

// messageCountLocked is how many messages this segment holds. Every state a
// segment can be in has exactly ONE resident authority, and the count is READ
// from it rather than reconstructed:
//
//   - a raw segment with its index open — every local one, and an offloaded one
//     that kept its index local (option 1). The dense index has one entry per
//     message, so the entry count is the message count.
//   - a block segment with its table resident — every local one. Each block
//     header records how many messages it holds, so the table's counts sum to
//     the segment's.
//   - an offloaded segment with neither: option 2 puts the index in the store,
//     and a block table is fetched at the first READ rather than at open. The
//     count comes from the manifest entry the segment was opened from, so a
//     retention walk over a cold tier costs no round trips at all.
//
// What it must never do is subtract the first offset from the last. That span
// is the record count only while offsets are contiguous, which they are until a
// compaction pass drops records — after which the span counts the holes too. A
// compacted snappy segment measured 381 by span against 138 records actually
// present, 2.76x over.
//
// The DIRECTION is what makes that a data-loss bug rather than an inaccuracy.
// This feeds a retention budget, and a budget is a ceiling on a running total:
// overstating each segment makes the walk reach the ceiling SOONER, so it
// deletes MORE. A caller setting MaxLogMessages to exactly what its log held
// would have had two thirds of it deleted for being over a limit it was under.
//
// The caller must hold at least s.RLock. offloadMetaLocked is the reason it is
// split out — it publishes this count into the manifest and already holds the
// lock for its own reasons.
func (s *segment) messageCountLocked() int64 {
	if !s.blockMode && s.Index != nil {
		return s.Index.CountEntries()
	}
	if s.blockMode && !s.blocksPending {
		return sumBlockRecords(s.blocks)
	}
	return s.records
}

func (s *segment) WriteMessageSet(ms []byte, entries []*entry) error {
	s.Lock()
	defer s.Unlock()
	if _, err := s.write(ms, entries); err != nil {
		return err
	}
	// A block-compressed segment uses a sparse index: one entry per block,
	// anchored at the block's first message (its base offset, logical start
	// position, and first timestamp). Seeks binary-search these anchors and
	// then scan forward within the block to the exact target offset. Raw
	// segments keep the dense one-entry-per-message index.
	if s.blockMode {
		return s.Index.writeEntries(entries[:1])
	}
	return s.Index.writeEntries(entries)
}

// write a byte slice to the log at the current position. This increments the
// offset as well as sets the position to the new tail.
func (s *segment) write(p []byte, entries []*entry) (n int, err error) {
	if s.closed {
		return 0, ErrSegmentClosed
	}
	// Before a byte is written, because everything below assumes there is a
	// last entry: the bookkeeping indexes entries[len(entries)-1] and the block
	// path takes entries[:1], both AFTER the payload has gone to the backing.
	// An empty set therefore panicked a segment it had already appended to.
	if len(entries) == 0 {
		return 0, errors.Wrap(ErrMessageSetRefused, "write with no entries")
	}
	s.dirtyData = true
	s.dirtyIndex = true
	if s.blockMode {
		if err = s.appendBlock(p, len(entries)); err != nil {
			return 0, err
		}
		n = len(p)
	} else {
		n, err = s.backing.Write(p)
		if err != nil {
			return n, errors.Wrap(err, "log write failed")
		}
		s.position += int64(n)
	}
	s.noteWrittenLocked(entries)
	return n, nil
}

// WriteBlock appends one physical block VERBATIM — header and payload as another
// log stored them — and indexes it as one block. entries is the framing the
// payload decodes to, which the caller has already parsed and checked; only its
// first entry reaches the sparse index, exactly as WriteMessageSet does.
//
// The block's own codec is kept, whatever this segment's is: reads take the
// codec from each blockRef, so a segment can hold blocks from more than one
// writer. The caller must have checked that this segment is in block mode; a
// raw segment has no block layout to append to.
func (s *segment) WriteBlock(data []byte, codec compress.Codec, logicalLen int64, entries []*entry) error {
	s.Lock()
	defer s.Unlock()
	if s.closed {
		return ErrSegmentClosed
	}
	if len(entries) == 0 {
		return errors.Wrap(ErrMessageSetRefused, "write with no entries")
	}
	s.dirtyData = true
	s.dirtyIndex = true
	var flags byte
	if data[1] == blockv3.Version {
		h, err := blockv3.DecodeHeader(data)
		if err != nil {
			return errors.Wrap(ErrMessageSetRefused, err.Error())
		}
		flags = h.Flags
	}
	if err := s.appendBlockBytes(data, codec, logicalLen, len(entries), data[1], flags); err != nil {
		return err
	}
	s.noteWrittenLocked(entries)
	return s.Index.writeEntries(entries[:1])
}

// BlockMode reports whether appends to this segment are stored as blocks.
func (s *segment) BlockMode() bool {
	s.RLock()
	defer s.RUnlock()
	return s.blockMode
}

// noteWrittenLocked records the offsets and times a write just landed and wakes
// anything parked for it. The caller holds s.Lock and has written the bytes.
func (s *segment) noteWrittenLocked(entries []*entry) {
	// Guard on firstOffset, not firstWriteTime: messages appended without
	// timestamps leave firstWriteTime 0 forever, so every batch would
	// overwrite firstOffset with its own first offset — a live handle then
	// reports the LAST batch's offset as the segment's first (correct again
	// only after a reopen recovers it from the index).
	if s.firstOffset == -1 {
		first := entries[0]
		s.firstOffset = first.Offset
		s.firstWriteTime = first.Timestamp
	}
	// A max, not an assignment. checkAppendedSet refuses a set that starts at
	// or below the tail, so on the append path this cannot move backwards — but
	// this is the field NextOffset is derived from, and a segment that lowers
	// it starts handing out offsets that already name records on disk. The
	// refusal is one caller's; the invariant belongs here.
	last := entries[len(entries)-1]
	if last.Offset > s.lastOffset {
		s.lastOffset = last.Offset
		s.lastWriteTime = last.Timestamp
	}
	s.notifyWaiters()
}

// compressMinBlock is the smallest payload worth running the codec on.
// Sub-4KB blocks compress marginally at best (run 22's per-append blocks
// averaged 140 bytes), and the block count — not the byte count — is what
// costs memory and boot time; storing small appends raw skips the encoder
// on the hot commit path, and the clean's ~256KB consolidation rewrite
// (cleanBlockTarget) compresses the same bytes properly later.
const compressMinBlock = 4 << 10

// appendBlock compresses p into a self-describing block and appends it.
// Small payloads (below compressMinBlock) and payloads the codec cannot
// shrink are stored raw (codec None) so we never inflate incompressible
// data nor burn encoder CPU where the ratio cannot matter. position
// advances by the logical (uncompressed) length; physPosition by the
// physical length.
//
// records is how many messages p frames, and it is a PARAMETER rather than
// something counted from p because the caller already knows: write() has the
// entry slice, and re-deriving the number by walking the frames would be a
// second parse of bytes that were just built from the entries. It reaches the
// block header so that the segment can report a count nobody has to reconstruct
// from offsets — see messageCountLocked.
func (s *segment) appendBlock(p []byte, records int) error {
	codec := s.codec
	var payload []byte
	if len(p) < compressMinBlock {
		codec = compress.None
		payload = p
	} else if payload = codec.Compress(p); len(payload) >= len(p) {
		codec = compress.None
		payload = p
	}
	hdr := encodeBlockHeader(codec, uint32(len(p)), uint32(len(payload)), uint32(records))
	buf := make([]byte, 0, len(hdr)+len(payload))
	buf = append(buf, hdr...)
	buf = append(buf, payload...)
	return s.appendBlockBytes(buf, codec, int64(len(p)), records, BlockFormatVersion, 0)
}

// appendBlockBytes writes an already-framed block (header and payload) to the
// backing and enters it in the block table. The caller holds s.Lock.
func (s *segment) appendBlockBytes(buf []byte, codec compress.Codec, logicalLen int64, records int, version, flags byte) error {
	n, err := s.backing.Write(buf)
	if err != nil {
		return errors.Wrap(err, "block write failed")
	}
	s.blocks = append(s.blocks, blockRef{
		logicalStart: s.position,
		logicalLen:   logicalLen,
		physStart:    s.physPosition,
		physLen:      int64(n),
		codec:        codec,
		records:      int64(records),
		version:      version,
		flags:        flags,
	})
	s.position += logicalLen
	s.physPosition += int64(n)
	return nil
}

// needsBlockConsolidation reports whether the segment's block index is
// pathologically fine-grained: enough blocks to matter and MANY more of
// them than the rewrite target layout would produce. The append path writes
// one block per message set, so per-commit appends make one block each —
// blockRef memory, the sparse index, the open-time header walk and zstd's
// ratio all scale with block COUNT. Cleans force one consolidation rewrite
// on such segments (see cleanBlockTarget).
//
// The comparison is against the TARGET layout (position/cleanBlockTarget
// blocks), not an average-block-size floor: view-output streams write
// multi-KB logical batches whose per-block average cleared a size floor
// while segments still carried 16k blocks each (run 26 measured 7.6M live
// blockRefs ≈ 365MB across such segments — a size-floor veto never fired).
func (s *segment) needsBlockConsolidation() bool {
	s.RLock()
	defer s.RUnlock()
	if !s.blockMode || s.blocksPending || len(s.blocks) < 1024 {
		// A pending table answers false rather than building itself, and that is
		// the honest answer, not a dodge. What this exists to bound is the memory
		// a live block table costs — a blockRef and a sparse-index anchor per
		// block, for as long as the segment exists. An unbuilt table costs none
		// of it. The segment becomes eligible the moment a read builds one, and
		// consolidating it before then would download the whole object to fix a
		// cost nothing is paying.
		return false
	}
	// Only the blocks a rewrite may merge count. A segment of identity-bearing
	// version-3 blocks keeps its count through a rewrite, and a count that
	// cannot come down must not schedule one every tick.
	var mergeable int64
	for _, b := range s.blocks {
		if b.mergeable() {
			mergeable++
		}
	}
	targetBlocks := s.position/cleanBlockTarget + 1
	return mergeable >= 1024 && mergeable > 4*targetBlocks
}

// ReadAt reads len(p) bytes from the segment's logical byte space starting at
// off. For a raw segment this is a direct file read; for a block-compressed
// segment it maps the logical range onto the decompressed block(s).
func (s *segment) ReadAt(p []byte, off int64) (n int, err error) {
	if err := s.ensureBlocksLoaded(); err != nil {
		return 0, err
	}
	s.RLock()
	defer s.RUnlock()
	return s.readAtLocked(newBlockCache(), p, off)
}

// shutErrorLocked says why this segment cannot serve a read, or nil if it can.
// Caller holds at least the read lock.
//
// A segment that has left the log tells the caller to re-resolve against the
// current one, which is what the reader does with ErrSegmentReplaced — whether
// it left by being rewritten or by being deleted. Only ErrSegmentClosed says
// "this handle is shut" — a claim about the segment, not about the log — and a
// reader has nowhere to go with it.
//
// `left` is consulted only once `closed` is true, and the order is the
// behaviour rather than a detail of how it is written: a segment a pass has
// marked as left but not yet closed still HAS its bytes, and answering it with
// "go and re-resolve" would send a reader away from a segment that can still
// serve it. Which is not the same question findEntryBy asks — that one refuses
// a left segment while it is still open, because a SEARCH resolved against a
// segment on its way out returns entries the caller will then read from the
// replacement. See there; the two rules neighbour each other and are not the
// same rule.
func (s *segment) shutErrorLocked() error {
	if !s.closed {
		return nil
	}
	if s.left {
		return ErrSegmentReplaced
	}
	return ErrSegmentClosed
}

// readAtLocked is the body of ReadAt without acquiring the segment lock. It is
// used both by ReadAt and by index seeks (findEntry/findEntryByTimestamp) which
// already hold the read lock and must not re-acquire it (sync.RWMutex read locks
// are not reentrant in the presence of a waiting writer).
func (s *segment) readAtLocked(c *blockCache, p []byte, off int64) (n int, err error) {
	if err := s.shutErrorLocked(); err != nil {
		return 0, err
	}
	if !s.blockMode {
		return s.backing.ReadAt(p, off)
	}
	return s.readBlocksCache(c, nil, p, off)
}

// readBlocksCache serves a read from the logical byte space of a
// block-compressed segment, decompressing and copying across as many blocks as
// the request spans. It mirrors os.File.ReadAt semantics: a short read returns
// io.EOF.
func (s *segment) readBlocksCache(c *blockCache, st *scanStream, p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fmt.Errorf("commitlog: negative read offset %d", off)
	}
	if off >= s.position {
		return 0, io.EOF
	}
	n := 0
	for n < len(p) {
		cur := off + int64(n)
		if cur >= s.position {
			return n, io.EOF
		}
		blk := s.findBlock(cur)
		if blk == nil {
			return n, io.EOF
		}
		m, err := s.blockCopyIntoCache(c, st, p[n:], *blk, cur-blk.logicalStart)
		if err != nil {
			return n, err
		}
		n += m
	}
	return n, nil
}

// scanStream serves a sweep's reads from ONE open stream over the segment's
// bytes, instead of a ranged read per call.
//
// It is shaped as a ReadAt so it drops into the existing read paths unchanged,
// but it is only a stream underneath: a read that starts exactly where the last
// one ended is served by reading forward, and anything else falls back to a
// ranged read on the backing.
//
// Falling back rather than re-opening is deliberate. A jump is either a one-off
// (in which case a fresh stream would cost a request and be abandoned) or the
// caller is not really sweeping (in which case ranged reads are the right
// shape anyway). The stream keeps its position across a fallback, so a sweep
// that steps aside once carries on streaming afterwards.
//
// A nil *scanStream is valid and reads through to the backing, so callers that
// are not sweeping need no special case.
type scanStream struct {
	backing segmentBacking
	rc      io.ReadCloser
	pos     int64
	// broken records that the stream failed and must not be retried: a store
	// that cannot serve one should not be asked once per record.
	broken bool
}

func newScanStream(backing segmentBacking) *scanStream {
	return &scanStream{backing: backing}
}

func (ss *scanStream) ReadAt(p []byte, off int64) (int, error) {
	if ss == nil || ss.broken || len(p) == 0 {
		return ss.readRanged(p, off)
	}
	if ss.rc == nil {
		rc, err := ss.backing.Stream(off)
		if err != nil {
			// Not fatal: the bytes are still reachable the ranged way, and a
			// sweep that works slowly beats one that fails.
			ss.broken = true
			return ss.readRanged(p, off)
		}
		ss.rc, ss.pos = rc, off
	}
	if off != ss.pos {
		return ss.readRanged(p, off)
	}
	n, err := io.ReadFull(ss.rc, p)
	ss.pos += int64(n)
	if err == io.ErrUnexpectedEOF {
		err = io.EOF
	}
	return n, err
}

func (ss *scanStream) readRanged(p []byte, off int64) (int, error) {
	return ss.backing.ReadAt(p, off)
}

// Close releases the stream. Safe on a nil scanStream and on one that never
// opened, so a sweep can defer it unconditionally.
func (ss *scanStream) Close() error {
	if ss == nil || ss.rc == nil {
		return nil
	}
	err := ss.rc.Close()
	ss.rc, ss.broken = nil, true
	return err
}

// readAtCache is ReadAt with the caller's decode cache, for anything that reads
// a segment more than once: a reader, a scan, a pass. ReadAt itself decodes into
// a cache that dies with the call.
//
// st carries the sweep's open stream, or is nil for a caller that is not
// sweeping.
func (s *segment) readAtCache(c *blockCache, st *scanStream, p []byte, off int64) (n int, err error) {
	if err := s.ensureBlocksLoaded(); err != nil {
		return 0, err
	}
	s.RLock()
	defer s.RUnlock()
	if err := s.shutErrorLocked(); err != nil {
		return 0, err
	}
	if !s.blockMode {
		if st != nil {
			return st.ReadAt(p, off)
		}
		return s.backing.ReadAt(p, off)
	}
	return s.readBlocksCache(c, st, p, off)
}

// findBlock returns the block whose logical range contains the given logical
// offset, or nil if none does.
func (s *segment) findBlock(logical int64) *blockRef {
	i := sort.Search(len(s.blocks), func(i int) bool {
		return s.blocks[i].logicalStart+s.blocks[i].logicalLen > logical
	})
	if i >= len(s.blocks) || logical < s.blocks[i].logicalStart {
		return nil
	}
	return &s.blocks[i]
}

// blockAt returns the block containing a logical position, and whether the
// segment has a block layout to answer with at all.
//
// It exists for PLANNERS rather than readers. findBlock runs under the read lock
// and returns a pointer into s.blocks, which a caller outside the lock must not
// keep; this copies the ref out under the lock instead.
//
// A raw segment answers false, and so does a block segment whose table has not
// been fetched. Both send the caller to the logical measure, and for the block
// case that is safe rather than merely tolerable: every caller reaches this
// after findEntry, which calls ensureBlocksLoaded, so a table still pending here
// would mean the segment had no locatable record to plan from in the first
// place.
func (s *segment) blockAt(logical int64) (blockRef, bool) {
	s.RLock()
	defer s.RUnlock()
	if !s.blockMode || s.blocksPending {
		return blockRef{}, false
	}
	b := s.findBlock(logical)
	if b == nil {
		return blockRef{}, false
	}
	return *b, true
}

// blockCopyIntoCache copies the block's decompressed bytes from srcOff into
// dst, decoding at most once per block visit via a single-entry cache. The
// cache OWNS its buffers and recycles them on displacement — callers only ever
// receive copies, made under the cache lock, so a displaced buffer is never
// observed mid-overwrite. Before recycling, every displacement abandoned a
// fresh decode buffer to the GC; run 31's anomaly heap capture showed ~276MB of
// those pending collection during one clean pass over a ~1200-segment stream.
//
// The cache is always the caller's — a reader's, or one per pass shared across
// every segment the pass visits. See blockCache for why a segment never owns one.
func (s *segment) blockCopyIntoCache(c *blockCache, st *scanStream, dst []byte, b blockRef, srcOff int64) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.src != s.backing || c.start != b.physStart {
		raw, data, err := s.decodeBlock(st, b, c.raw, c.data)
		c.raw = raw
		if err != nil {
			// The decode may have scribbled over c.data; don't serve it.
			c.src = nil
			return 0, err
		}
		c.data = data
		c.src, c.start = s.backing, b.physStart
	}
	if srcOff >= int64(len(c.data)) {
		return 0, io.EOF
	}
	return copy(dst, c.data[srcOff:]), nil
}

// decodeBlock reads the block's payload into rawBuf and decompresses it into
// dataBuf, growing either as needed, and returns the (possibly regrown)
// buffers. data holds exactly the block's logical bytes and never aliases
// raw — raw (codec None) payloads are copied — so callers may recycle the two
// buffers independently.
func (s *segment) decodeBlock(st *scanStream, b blockRef, rawBuf, dataBuf []byte) (raw, data []byte, err error) {
	// Through the sweep's stream when there is one: a scan visits blocks in
	// ascending physical order, so these are exactly the reads that stream.
	readAt := s.backing.ReadAt
	if st != nil {
		readAt = st.ReadAt
	}
	if b.version == blockv3.Version {
		// The whole block, header included: the header is what the frames are
		// synthesized from, and the payload CRC is checked against it.
		need := int(b.physLen)
		if cap(rawBuf) < need {
			rawBuf = make([]byte, need)
		}
		raw = rawBuf[:need]
		if _, err := readAt(raw, b.physStart); err != nil {
			return raw, nil, errors.Wrap(err, "read block failed")
		}
		data, err = decodeV3Block(raw, dataBuf)
		if err != nil {
			return raw, nil, errors.Wrap(err, "decode block failed")
		}
		if int64(len(data)) != b.logicalLen {
			return raw, nil, fmt.Errorf("commitlog: block decoded to %d bytes, want %d", len(data), b.logicalLen)
		}
		return raw, data, nil
	}
	need := int(b.payloadLen())
	if cap(rawBuf) < need {
		rawBuf = make([]byte, need)
	}
	raw = rawBuf[:need]
	if _, err := readAt(raw, b.payloadStart()); err != nil {
		return raw, nil, errors.Wrap(err, "read block payload failed")
	}
	data, err = b.codec.DecompressInto(dataBuf, raw)
	if err != nil {
		return raw, nil, errors.Wrap(err, "decompress block failed")
	}
	if int64(len(data)) != b.logicalLen {
		return raw, nil, fmt.Errorf("commitlog: block decompressed to %d bytes, want %d", len(data), b.logicalLen)
	}
	return raw, data, nil
}

func (s *segment) notifyWaiters() {
	for r, ch := range s.waiters {
		close(ch)
		delete(s.waiters, r)
	}
}

func (s *segment) WaitForLEO(waiter interface{}, expectedLEO, actualLEO int64) <-chan struct{} {
	s.Lock()
	defer s.Unlock()
	// Check expected LEO against last known LEO and against the current
	// (active) segment's last offset in case the LEO changed since we last
	// checked it. If the current segment's last offset is -1, this means the
	// segment is empty and we should wait for data.
	if expectedLEO != actualLEO || (expectedLEO != s.lastOffset && s.lastOffset != -1) {
		// LEO has since changed so close channel immediately.
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return s.waitForData(waiter, s.position)
}
func (s *segment) WaitForData(waiter interface{}, pos int64) <-chan struct{} {
	s.Lock()
	ch := s.waitForData(waiter, pos)
	s.Unlock()
	return ch
}

func (s *segment) waitForData(waiter interface{}, pos int64) <-chan struct{} {
	// Check if we're already registered.
	wait, ok := s.waiters[waiter]
	if ok {
		return wait
	}
	wait = make(chan struct{})
	// Unblock immediately if the segment is sealed (no more data will be
	// written), if new data has been written past our position, or if the
	// segment has reached its maximum capacity.
	if s.sealed || s.position > pos || s.position >= s.maxBytes {
		close(wait)
	} else {
		s.waiters[waiter] = wait
	}
	return wait
}

func (s *segment) removeWaiter(waiter interface{}) {
	s.Lock()
	delete(s.waiters, waiter)
	s.Unlock()
}

// Sync flushes the segment's log file and index to stable storage. A no-op on
// a closed segment, and on one with nothing written since its last sync.
//
// The fsync deliberately runs OUTSIDE the segment lock. The append path needs
// that same lock, so holding it across an fsync stalls every append to this
// segment for the fsync's whole duration — which defeats a caller's group
// commit, since the appends that would form its next batch are exactly the ones
// landing while a sync is in flight. An append that lands mid-fsync is simply
// not covered by that fsync and waits for the next one, which is already the
// group-commit contract, so nothing is weakened: the segment stays marked dirty
// and the following sync flushes it.
func (s *segment) Sync() error {
	return s.sync(true)
}

// SyncData flushes ONLY the segment's log bytes, leaving the index alone. This
// is the durability hot path: an index behind its log is a state recovery
// already repairs, since the append path writes the log frame before the index
// entry and open rebuilds the missing tail. Skipping it halves the fsyncs a
// per-commit caller pays. The index is flushed when the segment seals, which is
// what keeps that repair confined to the active segment.
func (s *segment) SyncData() error {
	return s.sync(false)
}

// sync flushes the log bytes, and the index too when withIndex is set.
//
// Each half's dirty mark is taken BEFORE its fsync and restored if that fsync
// fails. Clearing first is what makes an append landing mid-flush safe — it
// re-marks the segment and rides the next sync rather than being erased by this
// one — and restoring on failure is what stops a reported error from leaving a
// segment that looks durable while its bytes are still in OS buffers.
func (s *segment) sync(withIndex bool) error {
	s.Lock()
	if s.closed {
		s.Unlock()
		return nil
	}
	var (
		backing = s.backing
		idx     *index // non-nil only if the index needs flushing
		data    = s.dirtyData
	)
	if withIndex && s.dirtyIndex {
		idx = s.Index // nil for an offloaded index: nothing local to flush
		s.dirtyIndex = false
	}
	s.dirtyData = false
	s.Unlock()
	if !data && idx == nil {
		return nil
	}

	// With the lock released a concurrent Clean can close the segment under us
	// (rewrites run outside the log mutex). Such a segment is already durable,
	// or is being made durable by the rewrite that closed it, so treat a closed
	// half as success — the same tolerance the whole-log sync path applies.
	var err error
	if data {
		if err = backing.Sync(); errors.Is(err, os.ErrClosed) {
			err = nil
		}
	}
	// The index carries its own mutex and takes it for both writes and flushes,
	// so flushing without the segment lock cannot race the remap-on-expand that
	// would otherwise flush a mapping being torn down.
	if err == nil && idx != nil {
		if ierr := idx.Sync(); ierr != nil &&
			!errors.Is(ierr, os.ErrClosed) && !errors.Is(ierr, ErrSegmentClosed) {
			err = ierr
		}
	}
	if err != nil {
		s.Lock()
		if data {
			s.dirtyData = true
		}
		if idx != nil {
			s.dirtyIndex = true
		}
		s.Unlock()
		return err
	}
	return nil
}

// Close a segment such that it can no longer be read from or written to. This
// operation is idempotent.
func (s *segment) Close() error {
	s.Lock()
	defer s.Unlock()
	return s.close()
}

func (s *segment) close() error {
	return s.closeSegment(true)
}

// closeDiscarding closes for a caller about to remove the segment's files, so
// the index is neither flushed nor shrunk on the way out. See
// index.CloseDiscarding. Callers hold the segment lock, as with close.
func (s *segment) closeDiscarding() error {
	return s.closeSegment(false)
}

func (s *segment) closeSegment(durable bool) error {
	if s.closed {
		return nil
	}
	// Close BOTH halves before reporting either failure. Bailing out after a
	// failed backing close skipped the index close, leaving the index MAPPED and
	// the segment still marked open — and a mapped file cannot be unlinked on
	// Windows, so every later attempt to remove that segment failed with a
	// sharing violation and the log grew without bound.
	//
	// An already-closed half is the state close() wants, not a failure: like the
	// sync path, a maintenance pass can reach a segment another pass just closed
	// (rewrites run outside the log mutex). Treat os.ErrClosed as success so the
	// segment still reaches the closed state instead of getting stuck open.
	berr := s.backing.Close()
	if errors.Is(berr, os.ErrClosed) {
		berr = nil
	}
	var ierr error
	if s.Index != nil {
		switch {
		case !durable:
			ierr = s.Index.CloseDiscarding()
		case s.dirtyIndex:
			ierr = s.Index.Close()
		default:
			// Already on stable storage, so the fsync here would push nothing.
			// It was not free for having nothing to do: FlushFileBuffers flushes
			// the device cache, and a log closing N sealed segments paid it N
			// times in a row. Measured at roughly 8ms per segment, ~60% of an
			// open-and-close, and it is the whole of that 60% — the no-op
			// truncate beside it is a few tenths of a millisecond
			// (BenchmarkIndexTeardownParts).
			//
			// Trusting the mark is only sound because seal stopped lying about
			// it: it used to clear dirtyIndex after an Index.Sync() whose error
			// is discarded, so a FAILED flush left the segment claiming
			// durability, and this branch would then skip the fsync that was the
			// last chance to get those bytes down. Nothing repairs a short index
			// on a SEALED segment — open() reconciles the active one and
			// manifest.go the adopted ones — so that would have been a lost
			// index tail, not a slow one. See TestSealKeepsTheDirtyMarkWhenTheFlushFails.
			ierr = s.Index.CloseFlushed()
		}
		if errors.Is(ierr, os.ErrClosed) {
			ierr = nil
		}
	}
	if berr != nil {
		return berr
	}
	if ierr != nil {
		return ierr
	}
	s.closed = true
	// seal() runs AFTER both halves are closed, so on this path only its last
	// step does anything: writeLocalBlockTable writes its own file and does not
	// touch the index. seal's two index calls both land on a closed index and
	// fail — Sync on the closed check, Shrink one layer deeper, where the mapping
	// is already nil and Truncate reaches a closed handle — and the nolint there
	// discards both errors along with every other reason those two can fail.
	//
	// That is correct rather than merely harmless, and for a different reason on
	// each side of durable. With durable, Index.Close already did the same sync
	// and shrink a moment ago, so seal would be repeating them. Without it,
	// CloseDiscarding skipped them ON PURPOSE — the caller is about to unlink the
	// file — and seal must not put them back.
	//
	// Written down because seal's own comment says sealing is the index's flush
	// point, and that is true of the ROLL, not of this. A reader following the
	// close path with that sentence in mind concludes the index is flushed here
	// by seal, and would then be surprised by durable=false, where nothing
	// flushes it at all and nothing should.
	s.seal()
	return nil
}

// newWorkingSegment opens the suffixed working copy a rewrite builds before
// renaming it over its source (Cleaned/Truncated/Trimmed).
//
// The working copy MUST start empty. A process killed mid-rewrite leaves its
// half-written copy on disk — reopening skips it (open() matches only ".log"),
// so it survives to the next maintenance pass, and the backing opens
// O_CREATE|O_APPEND. Without this the next pass would append its rewrite AFTER
// the dead pass's bytes and then rename that frankenstein over live data: the
// digest rebuild panics on the malformed leading frame, and the panic unwinds
// leaving the source segment's index still mapped, so every later attempt to
// remove it fails on Windows with a sharing violation. Discarding the leftover
// is always safe — a working copy holds no committed data until its rename.
func newWorkingSegment(path string, baseOffset, maxBytes int64, suffix string, codec compress.Codec, format byte) (*segment, error) {
	for _, stem := range []string{logSuffix, indexSuffix} {
		p := filepath.Join(path, fmt.Sprintf(fileFormat, baseOffset, stem+suffix))
		if err := os.Remove(p); err != nil && !os.IsNotExist(err) {
			return nil, errors.Wrap(err, "remove stale rewrite working copy")
		}
	}
	return newSegmentWith(path, baseOffset, maxBytes, false, suffix, codec, format)
}

// objectKeysLocked returns the store objects this segment currently consists
// of, skipping the ones it does not have. Caller holds at least the read lock.
//
// The *segment side of TierObject.objectKeys — see there for why the answer is
// given once per representation. These two are what garbage collection spares,
// and supersededObjectsLocked below is what it deletes.
func (s *segment) objectKeysLocked() []string {
	return nonEmpty(s.storeKey, s.indexKey, s.blocksKey)
}

// supersededObjectsLocked lists this segment's CURRENT store objects as reclaim
// entries, for a caller that is about to replace all of them. Caller holds the
// write lock.
//
// One list, because the consumer DELETES. drainReclaim removes an entry's object
// once its refcount reaches zero, and that is only sound because every entry it
// sees came from a swap that had just made the object unreachable — so a copy of
// this list that forgot the pin would delete an object a reader is still on, and
// a copy that forgot a key would leak it forever. It was written out three times
// (here, retireIntoJoin, swapTier), each with its own wording of the same two
// facts, which is three chances for the next object kind to reach two of them.
//
// The pin is on the log object alone, and only that one has a holder to count.
// An index object is fetched WHOLE into indexCache rather than streamed from, so
// only a fetch already in flight can still be reading it, and the queue's
// deferral covers that on its own; a block table is fetched whole and held by
// the segment, so nothing is ever mid-read of one. See pendingReclaim.
func (s *segment) supersededObjectsLocked(pin *storeBacking) []pendingReclaim {
	keys := s.objectKeysLocked()
	superseded := make([]pendingReclaim, 0, len(keys))
	for _, key := range keys {
		e := pendingReclaim{tier: s.tier, key: key}
		if key == s.storeKey {
			e.pin = pin
		}
		superseded = append(superseded, e)
	}
	return superseded
}

// uploadReplacement installs fresh — a fully-written LOCAL working segment — as
// the current objects of this offloaded segment, and returns the object keys the
// rewrite superseded. It is the FIRST of two halves; swapReplacement is the
// second, and step 2 below is what has to happen between them.
//
// The pair had a single name, ReplaceOffloaded, before the manifest publish was
// lifted out into the caller. That name survived in this doc and in two comments
// elsewhere long after it stopped existing, and it reached a consumer: the
// multi-store request from durable_streams on 2026-08-10 cited ReplaceOffloaded
// as the evidence a rewrite of an offloaded segment works. The behaviour it
// named is real; the symbol was not.
//
// This is what lets a tiered segment be compacted at all. A local rewrite gets
// its atomicity from Replace's rename over the same path; a store has no
// equivalent, because Put overwrites unconditionally and cannot be made
// conditional. A fresh key is the substitute: the new bytes go to a key nothing
// is reading, and the MANIFEST is the commit point that decides which object the
// segment reads, exactly as it does for a first offload.
//
// Ordering, and what a crash at each step leaves:
//
//  1. upload the new log object, and the index object for an offloaded index.
//     A crash here leaves objects nothing points at — orphans, reclaimable by
//     comparing the store's keys against the manifest.
//  2. publish a manifest naming the new objects. THIS IS THE COMMIT POINT, and
//     it happens between the two halves below, in the caller: the segment goes
//     on serving the OLD object across it, which is why the two halves cannot be
//     one call — tierState reads every segment under its read lock, so a commit
//     with this segment's write lock held would deadlock.
//  3. invalidate the caches that would otherwise keep serving the old bytes:
//     the backing's read-ahead window and, for an offloaded index, its cache
//     entry. Skipping this is how a rewrite would appear to succeed and still
//     serve pre-rewrite reads.
//  4. swap in a backing over the new key.
//
// A crash between 2 and 4 leaves the manifest naming the new object and the
// segment still reading the old one. Reopening takes the manifest, so it reads
// the new object — which is complete, since 1 finished — and the old object is
// unreferenced and collectable. There is no state in that window where a reader
// can see records that neither object holds.
//
// The superseded objects are QUEUED rather than deleted here. A reader that
// opened this segment before the swap holds a backing over the old key and is
// entitled to finish; deleting underneath it would turn a rewrite into a read
// error. Each returned entry carries the backing that was serving the object,
// so the log can tell when the last such reader is gone — see pendingReclaim.
// That is also why deletion must be explicit rather than implied by the
// overwrite it replaces: a rewrite that empties a segment leaves the old
// objects behind with nothing to overwrite them.
func (s *segment) uploadReplacement(fresh *segment) (offloadMeta, []pendingReclaim, error) {
	s.Lock()
	defer s.Unlock()
	if s.store == nil {
		return offloadMeta{}, nil, errSegmentNotOffloaded
	}

	// The backing this segment is serving reads from right now. It becomes the
	// superseded one below, and whoever holds it is why its object cannot be
	// deleted yet. Read here, under the same lock the swap happens under.
	oldBacking, _ := s.backing.(*storeBacking)

	var (
		newKey, freshIndexKey, freshBlocksKey = newStoreKeys(s.BaseOffset)
		newIndexKey, newBlocksKey             string
		// Taken BEFORE anything is uploaded: it names what this segment reads
		// from now, and the uploads below install the replacements.
		superseded = s.supersededObjectsLocked(oldBacking)
	)

	size, err := fresh.backing.Size()
	if err != nil {
		return offloadMeta{}, nil, err
	}
	if err := s.store.Put(newKey, io.NewSectionReader(fresh.backing, 0, size), size); err != nil {
		return offloadMeta{}, nil, errors.Wrap(err, "put rewritten segment")
	}
	if s.indexKey != "" {
		newIndexKey = freshIndexKey
		r, isize, err := fresh.Index.offloadReader()
		if err != nil {
			return offloadMeta{}, nil, errors.Wrap(err, "read rewritten index")
		}
		if err := s.store.Put(newIndexKey, r, isize); err != nil {
			return offloadMeta{}, nil, errors.Wrap(err, "put rewritten index")
		}
	}

	if fresh.blockMode {
		newBlocksKey = freshBlocksKey
		body := encodeBlockTable(fresh.blocks)
		if err := s.store.Put(newBlocksKey, bytes.NewReader(body), int64(len(body))); err != nil {
			return offloadMeta{}, nil, errors.Wrap(err, "put rewritten block table")
		}
	}
	meta := offloadMeta{
		LogKey:         newKey,
		IndexKey:       newIndexKey,
		BlocksKey:      newBlocksKey,
		FirstOffset:    fresh.firstOffset,
		LastOffset:     fresh.lastOffset,
		FirstWriteTime: fresh.firstWriteTime,
		LastWriteTime:  fresh.lastWriteTime,
		Position:       fresh.position,
		PhysPosition:   size,
		BlockMode:      fresh.blockMode,
		// fresh's count, not this segment's: the manifest entry about to be
		// published describes the REWRITTEN object, and a rewrite is exactly the
		// pass that changes how many records there are.
		Records: fresh.messageCountLocked(),
	}
	return meta, superseded, nil
}

// swapReplacement is the second half of the rewrite uploadReplacement starts:
// the caller has published a manifest naming meta's objects, so the segment
// stops serving the object it superseded and starts serving the new one.
//
// Everything here is post-commit. Nothing it does can be undone by failing, and
// nothing before it has changed what a reader sees.
func (s *segment) swapReplacement(fresh *segment, meta offloadMeta) error {
	s.Lock()
	defer s.Unlock()
	if s.store == nil {
		return errSegmentNotOffloaded
	}
	newKey := meta.LogKey
	newIndexKey := meta.IndexKey
	size := meta.PhysPosition

	// Committed. From here the segment IS the new object, so anything still
	// able to serve the old one has to be cleared before the swap.
	if sb, ok := s.backing.(*storeBacking); ok {
		sb.Invalidate()
	}
	if s.indexKey != "" && s.indexCache != nil {
		// s.indexKey is still the OLD object's key here -- the swap to
		// newIndexKey happens below, after the manifest naming it was published
		// -- so this names the entry that is about to describe an object nobody
		// should read again.
		s.indexCache.Invalidate(s.indexKey)
	}

	// An option-1 offloaded segment keeps its index on LOCAL disk, and that
	// index describes the bytes it was built from. Leaving it in place after a
	// rewrite points every seek at positions in the superseded object — the
	// records are still in the store, and the log reads back short. Install the
	// rewrite's index over it, the same way a local Replace does.
	localIndex := s.indexKey == "" && s.Index != nil && fresh.Index != nil

	sb := newStoreBackingSize(s.store, newKey, size)
	s.backing = sb
	s.storeKey = newKey
	s.indexKey = newIndexKey
	s.blocksKey = meta.BlocksKey
	s.firstOffset = fresh.firstOffset
	s.lastOffset = fresh.lastOffset
	s.firstWriteTime = fresh.firstWriteTime
	s.lastWriteTime = fresh.lastWriteTime
	s.position = fresh.position
	s.physPosition = size
	s.blocks = fresh.blocks
	s.blockMode = fresh.blockMode
	s.records = meta.Records

	// Installed LAST, because setupIndex re-derives the segment's boundaries
	// from the index and needs the new blockMode, blocks and position to read it
	// the way the rewrite wrote it.
	if localIndex {
		// Discarding: the rename below overwrites this file with the rewritten
		// index, so its bytes have no future. The rewritten index beside it keeps
		// the durable Close deliberately — THAT one is being published by the
		// rename, and nothing rebuilds a short index on a sealed segment.
		stale := s.Index.Name()
		if err := s.Index.CloseDiscarding(); err != nil {
			return errors.Wrap(err, "close stale local index")
		}
		if err := fresh.Index.Close(); err != nil {
			return errors.Wrap(err, "close rewritten index")
		}
		s.indexName = boundIndexName(newKey)
		if err := renameWithRetry(fresh.indexPath(), s.indexPath()); err != nil {
			return errors.Wrap(err, "install rewritten index")
		}
		if stale != s.indexPath() {
			if err := os.Remove(stale); err != nil && !os.IsNotExist(err) {
				return errors.Wrap(err, "remove superseded local index")
			}
		}
		if err := s.setupIndex(); err != nil {
			return errors.Wrap(err, "reopen rewritten index")
		}
	}
	return nil
}

// Cleaned creates a cleaned segment for this segment.
func (s *segment) Cleaned() (*segment, error) {
	return newWorkingSegment(s.path, s.BaseOffset, s.maxBytes, cleanedSuffix, s.codec, s.format)
}

// retireIntoJoin takes this OFFLOADED segment out of its tier because a join has
// absorbed its records into joined, and hands back the store objects that
// leaves behind.
//
// Delete is the obvious call here and the wrong one. On an offloaded segment it
// goes straight to store.Delete, and the objects a join supersedes are precisely
// the ones a scanner may still be mid-read of — the case pendingReclaim exists
// for. So this does what Delete does MINUS the deletion: the caller queues what
// comes back, and drainReclaim removes it on a later pass once nothing holds the
// pin. It is uploadReplacement's bookkeeping without the upload, and the three
// entries below carry pins on the same reasoning as the three there.
//
// Everything here is POST-COMMIT: the manifest that stopped naming these objects
// has already been published, so nothing here can fail in a way that is worth
// abandoning the pass for. The one operation that can fail — removing the local
// index of an option-1 offloaded input — warns and carries on, leaving a file
// that nothing reads and the next open ignores.
//
// The caller must have removed this segment from the published list, or be about
// to: `left` is what stops a reader resolving into it, and `replacement` is what
// sends one that already had to the joined segment instead.
func (s *segment) retireIntoJoin(joined *segment) []pendingReclaim {
	s.Lock()
	defer s.Unlock()
	if s.store == nil {
		return nil
	}
	// Read under the same lock the invalidation happens under, exactly as
	// uploadReplacement does: this is the backing readers are on right now, and
	// it is the reason its object cannot be deleted yet.
	oldBacking, _ := s.backing.(*storeBacking)
	superseded := s.supersededObjectsLocked(oldBacking)

	// Nothing should reach these objects again. A reader that took the backing
	// before this call keeps reading — that is what the pin is for — but no new
	// one may, which is also what makes drainReclaim's "refs can only fall"
	// argument hold for these entries.
	if oldBacking != nil {
		oldBacking.Invalidate()
	}
	if s.indexKey != "" && s.indexCache != nil {
		s.indexCache.Invalidate(s.indexKey)
	}

	// An option-1 offloaded segment keeps its index on LOCAL disk. It describes
	// records the joined segment now holds under its own index, so it is dead
	// weight rather than a hazard.
	if s.Index != nil {
		name := s.Index.Name()
		// Discarding for the reason just given: it is dead weight, and the next
		// line removes it.
		if err := s.Index.CloseDiscarding(); err != nil {
			slog.Warn("commitlog: a joined-away segment's local index would not close",
				slog.Int64("base_offset", s.BaseOffset), slog.String("err", err.Error()))
		} else if err := os.Remove(name); err != nil && !os.IsNotExist(err) {
			slog.Warn("commitlog: a joined-away segment's local index could not be removed",
				slog.Int64("base_offset", s.BaseOffset), slog.String("err", err.Error()))
		}
		s.Index = nil
	}

	// Out of the tier, which is what stops tierState reporting it. This matters
	// beyond tidiness and is easy to get wrong by leaving out: a segment stays in
	// l.segments until the pass splices it at the very end, so a LATER run's
	// commit — which rebuilds the manifest from tierState — would otherwise
	// publish this segment again, resurrecting an entry for objects already
	// queued for reclamation.
	//
	// Safe here for the reason the whole ordering exists: this is post-commit.
	// The manifest that stopped naming these objects is already published, and
	// clearing the fields cannot be undone by anything failing afterwards. A
	// reader that took the backing before this call is unaffected — it holds the
	// pin, and the backing itself is untouched.
	s.store = nil
	s.storeKey, s.indexKey, s.blocksKey = "", "", ""

	// The body of SupersededBy, inlined because that method takes the lock this
	// call already holds. Both halves matter: `left` stops a reader resolving
	// into a segment whose records have moved, and the link is what sends one
	// that already had to the joined segment rather than reporting it gone.
	s.left = true
	s.replacement = joined
	segmentDepartures.Add(1)
	return superseded
}

// Joined creates the working copy a join builds its result in.
//
// At THIS segment's base offset, which is what makes the result installable by
// the ordinary Replace path: the run's lowest base offset survives the join, so
// the result is — as far as every name on disk is concerned — a rewrite of the
// run's first segment that happens to be bigger than it was. The segments above
// it in the run are what actually cease to exist, and they are retired by
// SupersededBy rather than by a rename.
func (s *segment) Joined() (*segment, error) {
	return newWorkingSegment(s.path, s.BaseOffset, s.maxBytes, joinedSuffix, s.codec, s.format)
}

// Truncated creates a truncated segment for this segment.
func (s *segment) Truncated() (*segment, error) {
	return newWorkingSegment(s.path, s.BaseOffset, s.maxBytes, truncatedSuffix, s.codec, s.format)
}

// Trimmed creates a new segment at baseOffset with trimmedSuffix, used when
// rewriting a segment to drop records before a given offset during TruncateBefore.
// The new segment has a different BaseOffset than the receiver.
func (s *segment) Trimmed(baseOffset int64) (*segment, error) {
	return newWorkingSegment(s.path, baseOffset, s.maxBytes, trimmedSuffix, s.codec, s.format)
}

// Finalize promotes a trimmed segment (one with trimmedSuffix) to its final
// name by renaming the backing files to remove the suffix, then reopens it.
// Called after writing kept records into a Trimmed segment.
func (s *segment) Finalize() error {
	s.Lock()
	defer s.Unlock()
	if err := s.close(); err != nil {
		return err
	}
	finalLog := filepath.Join(s.path, fmt.Sprintf(fileFormat, s.BaseOffset, logSuffix))
	finalIdx := filepath.Join(s.path, fmt.Sprintf(fileFormat, s.BaseOffset, indexSuffix))
	if err := os.Rename(s.logPath(), finalLog); err != nil {
		return errors.Wrap(err, "rename trimmed log failed")
	}
	if err := os.Rename(s.indexPath(), finalIdx); err != nil {
		// Put the log back, for the same reason Replace does after the same two
		// renames — but the thing at stake here is different, so it is worth
		// saying which. Replace is protecting the SOURCE it is renaming over.
		// This has no source: it is protecting the DISCRIMINATOR.
		//
		// Publishing a working copy means clearing its suffix, and
		// segment.dropIfUnpublished reads that suffix to decide whether the copy
		// still needs dropping. Returning here with the log already at its final
		// name and s.suffix still set makes that answer wrong in the one
		// direction nothing checks: the caller's defer sees "not published",
		// deletes by the SUFFIXED paths, removes the index it can still see and
		// leaves the log it cannot — an orphan .log at the trim's base offset
		// with nothing beside it.
		//
		// The next open does survive that (the orphan overlaps the boundary
		// segment, which nothing deleted because this call failed, and
		// resolveSegmentOverlaps drops the contained one). Relying on it would
		// mean a failed operation whose cleanup depends on a recovery pass
		// noticing, which is precisely what the suffix rule exists to avoid.
		//
		// So: either both files are at their final names or neither is, and the
		// suffix is telling the truth in both cases.
		return stderrors.Join(err,
			errors.Wrap(os.Rename(finalLog, s.logPath()),
				"restore trimmed log after failed index rename"))
	}
	// The working copy's own table, and then the PRE-TRIM segment's, which is
	// now sitting beside bytes it does not describe. Dropped rather than left to
	// the size check below it: that check refuses a table accounting for a
	// different number of bytes, and a trim that happened to land on the same
	// size would slip past it and map logical offsets onto the wrong records.
	// The reopen a few lines down would read it.
	removeLocalBlockTable(s)
	s.suffix = ""
	removeLocalBlockTable(s)
	backing, err := openLocalBacking(s.logPath())
	if err != nil {
		return errors.Wrap(err, "reopen trimmed segment failed")
	}
	s.backing = backing
	s.closed = false
	if err := s.initPositions(); err != nil {
		return err
	}
	return s.setupIndex()
}

// Replace replaces the given segment with the callee.
// Every step here tears something down before the next builds it back up, and a
// failure in between used to return with old CLOSED and unlinked. That is worse
// than it sounds: the caller aborts the pass WITHOUT swapping l.segments, so the
// closed segment stays published, and current() reports it usable because the
// link that would redirect a reader is set at the very end. Every read of that
// segment then failed with ErrSegmentClosed until the process restarted — which
// is, verbatim, the symptom current() exists to eliminate.
//
// So each failure undoes what it got through. Up to and including the log
// rename that is exact: old's files are either untouched or moved back, and
// reopening it restores the state Replace was called in. Past that point it is
// not, and the comment there says why.
func (s *segment) Replace(old *segment) error {
	s.Lock()
	defer s.Unlock()
	old.Lock()
	defer old.Unlock()
	if err := old.close(); err != nil {
		return stderrors.Join(err, old.reopenLocked())
	}
	if err := s.close(); err != nil {
		return stderrors.Join(err, old.reopenLocked())
	}
	if err := renameWithRetry(s.logPath(), old.logPath()); err != nil {
		return stderrors.Join(err, old.reopenLocked())
	}
	if err := renameWithRetry(s.indexPath(), old.indexPath()); err != nil {
		// old's log is now s's, so put it back BEFORE reopening old. Reopening
		// it as-is would bring it up over the rewrite's records while carrying
		// old's own key digest, which trades a visible failure for a wrong
		// answer on the next pass.
		return stderrors.Join(err,
			os.Rename(old.logPath(), s.logPath()),
			old.reopenLocked())
	}
	// Past here both files are installed under old's names and there is nothing
	// left to put back — old's log no longer exists to reopen, and s's identity
	// has moved onto it. So this step is made to SUCCEED rather than recovered
	// from: what fails here is opening a log this process closed microseconds
	// ago, which is the Windows handle-release window, and waiting it out is
	// what the rest of the codebase already does for it.
	//
	// The rewrite's own block table goes with its working suffix, and old's goes
	// because the rewrite's bytes now sit under old's names — the reopen below
	// runs initPositions, which would read it. Not left to the size check that
	// backs it up: a rewrite that dropped nothing can land on the same size, and
	// a table believed on that evidence maps logical offsets onto the wrong
	// records, which is a wrong answer rather than a failure.
	removeLocalBlockTable(s)
	removeLocalBlockTable(old)
	s.suffix = ""
	if err := s.reopenLocked(); err != nil {
		// Terminal. The segment stays closed and published, so every read of it
		// reports ErrSegmentClosed until the process restarts — which is bad,
		// and still the best of the three states available.
		//
		// It is tempting to mark old `left` here anyway, WITHOUT the replacement
		// link below, so current() lets readers skip past it rather than
		// erroring. That is worse, not better: an unlinked departure means the
		// records legitimately no longer exist, and here they exist —
		// complete and rewritten — in the very files this failed to open. A
		// reader told to skip them silently loses records that are sitting on
		// disk, and silent loss beats loud failure only for the person reading
		// the alert. The remaining option, adopting those files under old's
		// identity, runs the same initPositions and setupIndex that just failed
		// on them.
		//
		// So it stays loud, and stays recoverable by a restart, which reopens
		// the segment from files that are intact.
		return errors.Wrap(err, "installing the rewrite")
	}
	// Linked only now. Set before the segment was fully up, this pointed readers
	// at a replacement whose positions and index had not been built — so a
	// failure below handed every reader a half-open segment instead of the loud
	// error above.
	old.left = true
	old.replacement = s
	segmentDepartures.Add(1)
	return nil
}

// segmentDepartures counts segments that have LEFT the log — superseded by a
// replacement (Replace, SupersededBy) or removed outright (Delete). That is the
// same union readAtLocked and current() test as `left`, and it is
// the right unit here for the same reason: what a mid-pass reader can trip over
// is a segment that is no longer the one the published list names, and how it
// stopped being that is not the hazard.
//
// Tests assert on it to prove a pass actually moved something underneath them,
// which is the precondition every "read while maintenance runs" test needs and
// cannot otherwise observe: a pass mutates segments in place and does not
// publish the surviving list until it ends, so a test walking l.segments sees
// neither the sources nor the results while the window is open.
//
// It exists because the alternative proxy is a throughput one. Gating such a
// test on "N appends happened" makes machine speed decide pass/fail — a slow
// runner falls short of N inside the deadline and reports a failure that says
// nothing about the property under test. This counts the event itself.
//
// Counted once per segment: the delete path skips a segment already marked
// `left`, so cleanupEmptySegment — which marks and then deletes the same
// segment — does not report two departures for one.
var segmentDepartures atomic.Int64

// openBackingWithRetry opens a segment's log, waiting out the window in which
// the handle that was just closed on it has not been released yet.
//
// This is the same Windows behaviour ReadFileWithRetry exists for — a handle is
// reclaimed asynchronously, and an open inside that window fails with
// ERROR_SHARING_VIOLATION rather than succeeding — reached from the other
// direction: Replace closes a segment and renames over it precisely so it can
// open the result immediately afterwards. It is the closest race in the
// codebase, because the handle it is waiting on is one this process closed
// microseconds earlier.
//
// The budget is the read side's, not the write side's, for the read side's
// reason: what is being waited out is a handle release, not a rename retry.
// On unix the first attempt always succeeds and nothing is added.
func openBackingWithRetry(path string) (*localBacking, error) {
	deadline := time.Now().Add(waitedOnRetryBudget)
	for {
		backing, err := openLocalBacking(path)
		if err == nil || os.IsNotExist(err) || time.Now().After(deadline) {
			return backing, err
		}
		time.Sleep(atomicWriteRetryDelay)
	}
}

// reopenLocked brings a segment that was closed for a rename back up from the
// files at its current paths. The caller holds the segment's lock, as Replace
// holds it for both segments.
//
// It is the same sequence Replace runs on the rewrite it installs, which is the
// point: a failed Replace has to be able to put back exactly what it tore down,
// because the pass it belongs to publishes nothing on the way out. A segment
// left closed therefore stays in the LIVE list, where current() hands it to
// readers as usable.
func (s *segment) reopenLocked() error {
	backing, err := openBackingWithRetry(s.logPath())
	if err != nil {
		return errors.Wrap(err, "reopening a segment after a failed replace: open backing")
	}
	s.backing = backing
	s.closed = false
	if err := s.initPositions(); err != nil {
		return errors.Wrap(err, "reopening a segment after a failed replace: positions")
	}
	return errors.Wrap(s.setupIndex(), "reopening a segment after a failed replace: index")
}

// SupersededBy records that next carries the records this segment still owes a
// reader, so current() redirects to it instead of reporting the segment gone.
//
// Replace does this as part of renaming a rewrite over its source. A boundary
// segment trimmed at a NEW base offset cannot take that path — its replacement
// is a differently NAMED file, so there is nothing to rename over — and
// TruncateBefore, which is the only caller in that position, deleted the source
// without ever recording the link. A reader already resolved into it then read
// a departed segment with no replacement, which is the retention case: skip to
// the NEXT segment. So it skipped the surviving records sitting in the trim,
// which were exactly the ones the caller had asked to keep.
//
// The distinction current() draws is by the LINK, not the flag — which is why
// there is only one flag. Anything that deletes a segment whose records did not
// all go with it owes this call.
func (s *segment) SupersededBy(next *segment) {
	s.Lock()
	defer s.Unlock()
	s.left = true
	s.replacement = next
	segmentDepartures.Add(1)
}

// replacementDepth bounds how far current() follows the chain. A stale pointer
// gains one link per compaction pass that touches it, so any real chain is one
// or two long; the bound only stops a corrupted cycle from hanging a reader.
const replacementDepth = 64

// current resolves s to the segment a reader should actually use: s itself, the
// segment that superseded it, or nothing at all when compaction removed it.
//
// It exists because a pass mutates segments long before the log publishes the
// result. Installing a rewrite renames the new files over the source's and
// CLOSES the source (Replace); a segment whose every record was superseded is
// deleted outright (cleanupEmptySegment); and retention deletes the segments
// over its limit as it walks them. None of that leaves l.segments — that list
// is swapped once, at the very end of the pass — so for the whole of it the log
// hands out segments that are closed or gone, and resolving an offset through
// one fails with ErrSegmentClosed for a record that is either sitting in the
// replacement or legitimately no longer anywhere. The symptom was an ordinary
// Read against a maintaining log failing at random with "segment has been
// closed".
//
// The cases are told apart by the link, not by the flag: a replacement is a
// redirect, and a segment that left with no link — deleted by retention, or
// rewritten to nothing — reports ok=false so findSegment moves on to the next
// segment, which is what a reader already does after retention has run to
// completion. That is why one flag is enough to serve both: `left` says the
// published list no longer names this segment, and `replacement` says where to
// go instead, if anywhere.
func (s *segment) current() (*segment, bool) {
	for range replacementDepth {
		s.RLock()
		next, left := s.replacement, s.left
		s.RUnlock()
		if next == nil {
			return s, !left
		}
		s = next
	}
	return s, true
}

// findEntry returns the first entry whose offset is greater than or equal to
// the given offset. For a raw segment this binary-searches the dense index and
// returns the exact per-message entry. For a block-compressed segment it
// binary-searches the sparse (per-block) index for the block that may contain
// the offset, then scans that block's frames forward to the first message with
// offset >= the target, yielding an exact per-message entry (position, size,
// timestamp) just as the dense path does.
func (s *segment) findEntry(offset int64) (*entry, error) {
	return s.findEntryBy(entrySearch{
		anchor:  func() (int64, error) { return s.anchorPositionForOffset(offset) },
		message: func(m messageSet) bool { return m.Offset() >= offset },
		entry:   func(e *entry) bool { return e.Offset >= offset },
	})
}

// findEntryByTimestamp returns the first entry whose timestamp is greater than
// or equal to the given timestamp. For a block-compressed segment the sparse
// index gives per-block granularity; findEntryByTimestamp locates the block
// that may contain the first qualifying message and scans forward to it,
// returning an exact per-message entry.
func (s *segment) findEntryByTimestamp(timestamp int64) (*entry, error) {
	return s.findEntryBy(entrySearch{
		anchor:  func() (int64, error) { return s.anchorPositionForTimestamp(timestamp) },
		message: func(m messageSet) bool { return m.Timestamp() >= timestamp },
		entry:   func(e *entry) bool { return e.Timestamp >= timestamp },
	})
}

// entrySearch is the coordinate a search runs on, and it is three predicates
// rather than one because the segment has two shapes to search.
//
// anchor and message serve BLOCK mode: the sparse index locates the block that
// may hold the answer, and the scan forward through that block's frames finds
// the first message that qualifies. entry serves the dense index, where the
// binary search lands on the answer itself and there is nothing to scan.
//
// Splitting message from entry is not an accident of types. A messageSet is a
// frame in the file and an *entry is a row in the index, and the two carry the
// same coordinate under different names — so a caller cannot supply one and have
// the other derived, and both have to be stated.
type entrySearch struct {
	anchor  func() (int64, error)
	message func(m messageSet) bool
	entry   func(e *entry) bool
}

// findEntryBy is the shared body of findEntry and findEntryByTimestamp: pick the
// index shape, search it, and return an exact per-message entry either way.
//
// The two were verbatim copies but for the predicates above, down to a
// five-line comment about ErrSegmentReplaced that appeared twice. That comment
// is the reason this is one function and not two similar ones: it records a
// rule about what a segment answers when it has left the log, and a rule stated
// in two places is a rule that can be corrected in one of them.
func (s *segment) findEntryBy(by entrySearch) (*entry, error) {
	// Before the read lock: a block-mode search runs scanForward, which reads
	// through readAtLocked and so cannot build the table itself.
	if err := s.ensureBlocksLoaded(); err != nil {
		return nil, err
	}
	s.RLock()
	defer s.RUnlock()
	// A segment that has left the log answers "re-resolve", not "closed". The
	// index only knows it is shut, so without this a lookup on a segment a pass
	// had already swapped or deleted came back as ErrSegmentClosed — which a
	// reader can do nothing with, where ErrSegmentReplaced sends it to the
	// segment list for the live one.
	if s.left {
		return nil, ErrSegmentReplaced
	}
	if s.blockMode {
		anchor, err := by.anchor()
		if err != nil {
			return nil, err
		}
		return s.scanForward(anchor, by.message)
	}
	var result *entry
	err := s.withIndex(func(index *index) error {
		ent := &entry{}
		i, n, err := index.searchEntries(ent, by.entry)
		if err != nil {
			return err
		}
		// Fatal, not a hint: this path returns the entry itself, so there is
		// nothing to scan forward from.
		if i == n {
			return ErrEntryNotFound
		}
		result = ent
		return nil
	})
	return result, err
}

// anchorPositionForOffset binary-searches the sparse index for the block that
// may contain the given offset (the greatest block base offset <= offset) and
// returns that block's logical start position, the point from which to scan
// frames forward. Callers hold the segment read lock.
func (s *segment) anchorPositionForOffset(offset int64) (int64, error) {
	// STRICTLY greater, where the dense path above uses >=. An anchor names the
	// block's FIRST offset, so an anchor equal to the target still begins the
	// block that holds it; stepping back from it would start a block too early.
	// The timestamp anchor differs for a reason of its own — see there.
	return s.anchorPosition(func(e *entry) bool { return e.Offset > offset })
}

// anchorPosition is the body both anchor lookups share: find the first anchor
// past the target, step back to the block that therefore contains it, and
// return that block's start position.
//
// A failure to read the index leaves the anchor at 0, and returns no error. The
// anchor is a starting point for scanForward, not an answer, so position 0 is
// always a correct one — the scan simply begins at the top of the segment and
// covers everything the block search would have skipped. Turning a transient
// index read failure into a failed lookup would be a worse trade for a caller
// than the scan it avoids, and it is the same direction searchEntries biases in
// for the same reason.
//
// Callers hold the segment read lock, as both wrappers' docs say; this takes no
// lock of its own beyond the one withIndex needs.
func (s *segment) anchorPosition(pred func(*entry) bool) (int64, error) {
	var pos int64
	err := s.withIndex(func(index *index) error {
		e := &entry{}
		idx, n, err := index.searchEntries(e, pred)
		if n == 0 || err != nil {
			return nil
		}
		// Stepping back needs a read; landing on the first anchor does not,
		// because searchEntries has already left that entry in e. The two are
		// not symmetric: when NO anchor is past the target it returns the count
		// without reading anything, so e is whatever the search last probed —
		// and that case steps back too, which is what reads over it.
		if idx > 0 {
			idx--
			if err := index.ReadEntryAtLogOffset(e, int64(idx)); err != nil {
				return nil
			}
		}
		pos = e.Position
		return nil
	})
	return pos, err
}

// anchorPositionForTimestamp binary-searches the sparse index for the block
// from which to begin scanning for the first message with timestamp >= the
// target. It starts one block before the first anchor whose timestamp is >=
// the target, since the qualifying message may be an interior message of the
// preceding block. Callers hold the segment read lock.
func (s *segment) anchorPositionForTimestamp(timestamp int64) (int64, error) {
	// >=, where the offset anchor uses >. An anchor carries its block's FIRST
	// timestamp, and timestamps are not unique or strictly increasing across a
	// block boundary, so an anchor equal to the target does not mean the first
	// qualifying message is that one — an earlier message of the preceding block
	// may carry the same timestamp. Stepping back from it is what the doc above
	// means by starting one block early.
	return s.anchorPosition(func(e *entry) bool { return e.Timestamp >= timestamp })
}

// scanForward walks message frames from the given logical start position and
// returns the entry for the first frame satisfying match, or ErrEntryNotFound
// at end of segment. It reads only frame headers via the segment's logical byte
// space (transparently spanning blocks), so it naturally continues past a block
// boundary when the target lies in a later block. Callers hold the read lock.
func (s *segment) scanForward(start int64, match func(m messageSet) bool) (*entry, error) {
	hdr := make([]byte, msgSetHeaderLen)
	c := newBlockCache()
	pos := start
	for {
		if _, err := s.readAtLocked(c, hdr, pos); err != nil {
			// ONLY the end of the segment means "nothing here matched". This scan
			// has no end bound — it relies on the read failing to terminate — so
			// io.EOF is its stop condition and ErrEntryNotFound is the right answer.
			//
			// Every OTHER error used to arrive here as ErrEntryNotFound too, and
			// that was a silent wrong answer rather than a lost one.
			// ErrSegmentClosed, ErrSegmentReplaced (which compaction produces
			// routinely, and which Reader.ReadMessage RETRIES rather than accepts),
			// a corrupt index, a failed store fetch for a tiered segment: each
			// became "no entry matches your timestamp", and both
			// LatestOffsetBeforeTimestamp and EarliestOffsetAfterTimestamp turn
			// that into a plausible offset with a NIL error — the newest offset in
			// the segment, or one past the end of the log. A consumer resuming
			// as-of a timestamp would be told it was already at the end and skip
			// every record it had not read.
			if errors.Is(err, io.EOF) {
				return nil, ErrEntryNotFound
			}
			return nil, errors.Wrapf(err, "scan for entry at position %d", pos)
		}
		m := messageSet(hdr)
		size := m.Size()
		if match(m) {
			return &entry{
				Offset:      m.Offset(),
				Timestamp:   m.Timestamp(),
				LeaderEpoch: m.LeaderEpoch(),
				Position:    pos,
				Size:        size + msgSetHeaderLen,
			}, nil
		}
		pos += int64(msgSetHeaderLen) + int64(size)
	}
}

// Delete closes the segment and then deletes its log and index files. For an
// offloaded segment it removes the store object instead of a local .log (the log
// file is already gone); the local index is still removed.
//
// The store object is NOT fenced against the log's current writer identity, and
// that is deliberate. The writer fence exists for keys a caller learned from a
// store LISTING, where nothing establishes that the object is theirs (see
// CommitLog.DeleteStoreObjects). A segment the log HOLDS is a different claim
// entirely: the manifest it opened over names the object, which is stronger
// evidence of ownership than the stamp and is what the log has always acted on.
//
// Fencing here instead breaks retention outright. After ownership moves, every
// segment already in the tier carries the PREVIOUS identity's stamp, so a fenced
// retention pass could never drop its oldest segment again and the tier would
// grow without bound — strictly worse than the orphaned object the fence was
// protecting against.
//
// The rule this rests on — that a log owns what its own manifest names — is the
// same one that lets a caller reclaim superseded keys, and it costs nothing
// even where several processes share a store: if two manifests named the SAME
// object, neither log could safely delete it whatever stamp it carried, so the
// fence would not have saved that topology either.
// dropIfUnpublished disposes of a rewrite's working copy unless it has already
// become the segment, or already left. Every path that builds one owes this on
// every way out — `defer wc.dropIfUnpublished()` immediately after minting it.
//
// A working copy is an open segment with its own files and its own index
// mapping, and until it is installed NOTHING else can reach it: the log does not
// name it and the source does not link to it. So a return that leaves it behind
// holds a handle and a mapping until the process exits and strands its suffixed
// artifacts on disk. On Windows the far end of that is a data directory that
// cannot be removed after a Close that returned nil.
//
// THE SUFFIX IS WHAT DECIDES, and nothing else. Past Replace's renames this same
// object owns the SOURCE's files under the source's names, and deleting it there
// would unlink the installed rewrite; Replace clears the suffix at exactly that
// moment, and a Replace that failed before it puts the files back under the
// working names. So a suffix still set means the copy is still only a copy.
//
// `left` is the second half and it is what lets callers stop tracking disposal
// by hand. A path that disposes of the copy itself — cleanupEmptySegment on an
// empty rewrite, the explicit Delete on a converged one — has already marked it,
// so this becomes a no-op rather than a second Delete against unlinked files.
//
// It lives here, on the segment, because the rule is a property of the working
// copy and not of whoever built it. It used to be written out in prose at four
// sites in three different shapes, and was forgotten twice in two days from
// opposite sides: a failed compaction pass abandoned rewrites it had already
// installed, and a failed truncate stranded a replacement it had not. What
// decides which is whether the rename has happened, and nothing else — so that
// question is asked once, here.
//
// nil is accepted: a caller that failed before it had a copy to drop can defer
// this against the variable it has not filled in yet.
func (s *segment) dropIfUnpublished() {
	if s == nil {
		return
	}
	s.RLock()
	working := s.suffix != "" && !s.left
	s.RUnlock()
	if working {
		s.Delete() // nolint: errcheck — best effort on a failure path
	}
}

// Delete removes the segment and everything it owns, store objects included.
func (s *segment) Delete() error { return s.delete(true) }

// deleteLocal removes the segment's local files and leaves its store objects
// alone, for a log that does not own the tier they are in.
func (s *segment) deleteLocal() error { return s.delete(false) }

func (s *segment) delete(objects bool) error {
	s.Lock()
	defer s.Unlock()
	// closeDiscarding, not close: everything this segment owns is unlinked
	// below, so flushing and shrinking its index first is work whose result
	// nothing can ever read.
	//
	// Its error is captured rather than returned, so that the flag below is set
	// whatever the close reported. Returning here left the segment published and
	// neither closed nor marked as having left — and its records are being
	// collected either way,
	// so a close that failed does not make them readable again. A reader
	// resolving into it then got a raw error for offsets retention had lawfully
	// collected, which is the exact case the flag exists to turn into a skip.
	closeErr := s.closeDiscarding()
	// Nothing may resolve an offset through this segment again. It matters
	// because a retention pass, exactly like a compaction one, deletes as it goes
	// and does not publish the surviving list until the pass ends — so a deleted
	// segment stays in l.segments, and findSegment would hand it to a reader that
	// then failed for offsets retention had lawfully collected. Marked here
	// rather than at the cleaner because every path that deletes a segment owes
	// this, including the ones that do it outside a pass.
	//
	// Closing and marking are ONE step, under one hold of the lock. Closing first
	// and marking at the end left a window where the segment was closed but not
	// yet marked, and a reader that resolved into it there got the raw
	// ErrSegmentClosed the flag exists to turn into a redirect. Marking before the
	// removal below can only mean a segment whose files survive a failed delete is
	// skipped rather than errored on — and it is closed either way, so skipping is
	// the better of the two answers.
	//
	// The count is taken only when it has not already left by the other route.
	// cleanupEmptySegment marks a segment and then deletes it, and one segment
	// leaving the log once should be one departure. Reading the same flag it is
	// about to set is what makes that hold under one field: with two flags this
	// had to name the OTHER one, which was correct only as long as nobody added a
	// third way to leave.
	if !s.left {
		segmentDepartures.Add(1)
	}
	s.left = true
	if closeErr != nil {
		return closeErr
	}
	if s.isOffloaded() {
		if objects {
			for _, key := range s.objectKeysLocked() {
				if err := s.store.Delete(key); err != nil {
					return errors.Wrapf(err, "delete offloaded object %s", key)
				}
			}
		}
	} else if exists(s.backing.Name()) {
		if err := os.Remove(s.backing.Name()); err != nil {
			return err
		}
	}
	// A local index file exists unless the index was offloaded (Index nil).
	if s.Index != nil && exists(s.Index.Name()) {
		if err := os.Remove(s.Index.Name()); err != nil {
			return err
		}
	}
	// A final segment (no working suffix) also owns a key-digest sidecar;
	// suffixed working copies (.cleaned/.truncated/.trimmed) share the base
	// offset with the real segment and must not remove its digest.
	// The block table is removed for a working copy too, unconditionally: its
	// path carries the suffix, so unlike the digest above it names this
	// segment's own sidecar and never the real segment's.
	removeLocalBlockTable(s)
	if s.suffix == "" {
		removeKeyDigest(s)
	}
	return nil
}

type segmentScanner struct {
	s   *segment
	pos int64
	// stream is the sweep's single open read over the segment. A scan walks
	// every frame front to back, so the reads it makes are precisely the ones
	// worth serving from one stream rather than one ranged request each —
	// against an object store that is the difference between a GET per window
	// and a GET per segment, and cost there is per request, not per byte.
	//
	// Opened lazily on the first read and closed by Close.
	stream *scanStream
	// cache holds the scan's block-decode buffers. Passing one cache to
	// every scanner of a multi-segment pass (clean, digest build,
	// consolidation) keeps the whole pass at one retained buffer pair;
	// letting scans hit the segments' own caches instead left each scanned
	// segment holding one for its lifetime (run 32: ~500MB-1GB transients).
	cache *blockCache
	// pin is the claim this scan holds on a tiered backing, released on Close.
	// Nil for a local segment, which has nothing to reclaim. It is what keeps a
	// superseded object alive while this scan is still reading it.
	pin *storeBacking
}

// segmentScans counts scanner constructions; tests assert on it to prove a
// converged clean touches no sealed segment's records.
var segmentScans atomic.Int64

func newSegmentScanner(segment *segment) *segmentScanner {
	return newSegmentScannerCache(segment, newBlockCache())
}

// newSegmentScannerCache scans with a caller-owned (typically pass-shared)
// decode cache.
func newSegmentScannerCache(segment *segment, c *blockCache) *segmentScanner {
	segmentScans.Add(1)
	// Under the lock: a rewrite swaps the backing while holding the write lock,
	// so reading the field bare races it. The scan then keeps the backing it
	// started on, which is the same guarantee a rewrite already gives a reader —
	// the object a reader opened is never the one a rewrite replaces.
	//
	// The claim is registered under that SAME lock, not after it. A rewrite
	// decides an object is unreferenced while holding the write lock; acquiring
	// outside it lets a scanner take a backing the rewrite has already judged
	// finished with, and the object is then deleted under a live reader.
	segment.RLock()
	backing := segment.backing
	pin := acquireBacking(backing)
	segment.RUnlock()
	// Only where it pays. A nil stream reads straight through to the backing,
	// so a local scan behaves exactly as it did before streaming existed.
	var stream *scanStream
	if backing.StreamPays() {
		stream = newScanStream(backing)
	}
	return &segmentScanner{
		s:      segment,
		cache:  c,
		stream: stream,
		pin:    pin,
	}
}

// Close releases the scan's stream. A scanner that is dropped without it leaks
// whatever the backing handed out — a file descriptor locally, an open HTTP
// response against an object store.
func (s *segmentScanner) Close() error {
	// The pin outlives the stream deliberately. Scan releases the stream as soon
	// as it hits the end (see there), but the scanner may still read through the
	// backing afterwards, and the object has to stay until the scan is done with
	// it — which is here. Cleared so a second Close does not double-release.
	if s.pin != nil {
		s.pin.release()
		s.pin = nil
	}
	return s.stream.Close()
}

// Scan should be called repeatedly to iterate over the messages in the
// segment, it will return io.EOF when there are no more messages.
//
// The scanner walks the segment's logical byte space directly (one message
// frame at a time) rather than the index, so it iterates every message
// regardless of index density. This is required for block-compressed segments,
// whose sparse index has only one entry per block, and is equivalent to the
// old index-driven scan for raw segments (positions and sizes match).
func (s *segmentScanner) Scan() (messageSet, *entry, error) {
	header := make(messageSet, msgSetHeaderLen)
	if _, err := s.s.readAtCache(s.cache, s.stream, header, s.pos); err != nil {
		// The scan is over, so release the stream HERE rather than leaving it to
		// the caller's defer. A caller typically rewrites the segment straight
		// after draining it, and the defer would not have run yet: on Windows an
		// open read handle blocks the rename that installs the rewrite, turning
		// a leaked handle into a hard failure rather than a slow leak.
		s.stream.Close()
		return nil, nil, err
	}
	// Nothing below may trust the header until the header says it can be
	// trusted. Its CRC covers the size field, and reading a length out of bytes
	// that failed it was how damage in ONE segment killed the whole process: the
	// size went straight into make(), and a size out of range is not an error
	// there, it is a panic. Unrecoverable in the caller, fatal to every unrelated
	// log in the same binary, and raised during routine maintenance rather than
	// at a moment anyone is watching.
	//
	// The read path has checked this since the frame header CRC existed. The scan
	// never did, which is why the paths that walk a segment to REWRITE it —
	// compaction, Truncate, TruncateBefore — were the ones that could be made to
	// crash by a caller's damaged data.
	// ErrCorruptFrameHeader: same fact as the read path's, different walker. A scan
	// cannot resync — it has no next frame to find, since the length that would
	// locate one is the field that failed — so its callers report the segment and
	// leave it as they found it. It wraps ErrCorruptRecord, so the arms that
	// already handle this are unchanged.
	if want, got := storedHeaderCrc(header), headerCrc(header); want != got {
		s.stream.Close()
		return nil, nil, errors.Wrapf(ErrCorruptFrameHeader,
			"at %d: expected 0x%08x, got 0x%08x", s.pos, want, got)
	}
	size := header.Size()
	// A frame cannot be longer than what follows its own header. A size that
	// says otherwise passed its CRC, so the damage is elsewhere — in the length
	// itself, or in the segment's extent — and either way there is nothing here
	// to read.
	if remaining := s.s.Position() - (s.pos + msgSetHeaderLen); int64(size) > remaining {
		s.stream.Close()
		return nil, nil, errors.Wrapf(ErrCorruptRecord,
			"frame at %d declares %d payload bytes with %d left in the segment",
			s.pos, size, remaining)
	}
	payload := make([]byte, size)
	if _, err := s.s.readAtCache(s.cache, s.stream, payload, s.pos+msgSetHeaderLen); err != nil {
		return nil, nil, err
	}
	msgSet := append(header, payload...)
	e := &entry{
		Offset:      header.Offset(),
		Timestamp:   header.Timestamp(),
		LeaderEpoch: header.LeaderEpoch(),
		Position:    s.pos,
		Size:        size + msgSetHeaderLen,
	}
	s.pos += int64(msgSetHeaderLen) + int64(size)
	return msgSet, e, nil
}

func (s *segment) logPath() string {
	return filepath.Join(s.path, fmt.Sprintf(fileFormat, s.BaseOffset, logSuffix+s.suffix))
}

func (s *segment) indexPath() string {
	if s.indexName != "" {
		return filepath.Join(s.path, s.indexName)
	}
	return filepath.Join(s.path, fmt.Sprintf(fileFormat, s.BaseOffset, indexSuffix+s.suffix))
}
