package commitlog

import (
	"fmt"
	"io"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"sort"

	"github.com/pkg/errors"
)

// tierSwap replaces a contiguous run of this log's segments with segments opened
// over the store objects that cover exactly the same offsets. An empty objs
// retires the run: the owner no longer holds those objects. A non-zero split
// cuts the last old segment there: the objects end at split, and that
// segment's records from split on stay local in a segment of their own.
type tierSwap struct {
	old   []*segment
	objs  []TierObject
	split int64
}

// followTierLocked makes this log serve the store's manifest wherever the
// manifest covers what it holds: local segments the tier covers are dropped in
// favour of the owner's objects, and offloaded segments follow the owner's
// rewrites, joins and retention. It writes nothing to the store. Returns how
// many local segments now read from the store. Caller holds cleanMu.
//
// Coverage is by offset range, never by base offset alone, because replicas cut
// and join segments on their own. A run of this log's segments is replaced only
// by a run of objects that starts and ends at the same offsets and has no gap,
// judged by EndOffset — LastOffset cannot tell a compacted tail from a segment
// the owner kept local.
//
// Where the objects end inside one of this log's local segments, that segment
// is cut there, so a run of objects is never unusable for want of a shared
// boundary. That matters most on a takeover: an owner that re-uploaded a range
// instead would supersede objects its followers are serving, with nothing
// those followers could swap to.
//
// Offloaded segments stay a prefix of the log, which retention relies on, so the
// walk stops at the first local segment it cannot replace.
//
// It also returns the manifest's entries this log still does not hold.
func (l *commitLog) followTierLocked(minOffset int64) (int, []TierObject, error) {
	objs, err := l.readMergedTierManifest()
	if err != nil {
		return 0, nil, err
	}
	l.mu.RLock()
	segs := l.segments
	closed := l.segmentsClosed
	l.mu.RUnlock()
	if closed {
		return 0, nil, ErrCommitLogClosed
	}
	// A follower takes nothing it has not committed. An owner's log is the one
	// the high watermark is computed FROM, and right after a takeover it can lag
	// the offsets its predecessor already uploaded.
	hw := int64(math.MaxInt64 - 1)
	if tier, ok := l.primaryTier(); ok && !l.tierWritable(tier.Name) {
		hw = l.HighWatermark()
	}
	swaps := planTierSwaps(segs, objs, minOffset, hw, l.tierWritable)
	freed := 0
	for _, sw := range swaps {
		n, err := l.applyTierSwap(sw)
		freed += n
		if err != nil {
			return freed, nil, err
		}
	}
	held := make(map[string]bool)
	l.mu.RLock()
	for _, s := range l.segments {
		s.RLock()
		held[s.storeKey] = true
		s.RUnlock()
	}
	l.mu.RUnlock()
	var unadopted []TierObject
	for _, o := range objs {
		if !held[o.LogKey] {
			unadopted = append(unadopted, o)
		}
	}
	return freed, unadopted, nil
}

// planTierSwaps decides which runs of segs to replace by which runs of objs.
func planTierSwaps(segs []*segment, objs []TierObject, minOffset, hw int64,
	writable func(string) bool) []tierSwap {

	byBase := make(map[int64]int, len(objs))
	for k, o := range objs {
		byBase[o.BaseOffset] = k
	}
	firstBase := int64(-1)
	if len(objs) > 0 {
		firstBase = objs[0].BaseOffset
	}

	var swaps []tierSwap
	last := len(segs) - 1
	for i := 0; i < last; {
		s := segs[i]
		s.RLock()
		offloaded, tier, key := s.isOffloaded(), s.tier, s.storeKey
		s.RUnlock()

		if k, ok := byBase[s.BaseOffset]; ok {
			if j, m, ok := coveredRun(segs, objs, i, k); ok {
				if sw, eligible := swapFor(segs[i:j], objs[k:m+1], minOffset, hw, segs[j].BaseOffset); eligible {
					if sw.old != nil {
						swaps = append(swaps, sw)
					}
					i = j
					continue
				}
			}
			if sw, ok := splitRun(segs, objs, i, k, min(minOffset, hw+1)); ok {
				// The cut leaves a local segment behind, which ends the prefix.
				return append(swaps, sw)
			}
		}
		if !offloaded {
			break
		}
		if !writable(tier) && (firstBase < 0 || s.BaseOffset < firstBase) && !namedBy(objs, key) {
			// Below everything the owner still holds: its retention took it.
			swaps = append(swaps, tierSwap{old: []*segment{s}})
		}
		i++
	}
	return swaps
}

// coveredRun finds the smallest span starting at segs[i] and objs[k] that ends
// on a boundary both share, with no gap between the objects. It returns the
// index of the first segment after the span and of the last object in it.
func coveredRun(segs []*segment, objs []TierObject, i, k int) (j, m int, ok bool) {
	j, m = i+1, k
	for j < len(segs) {
		segEnd, objEnd := segs[j].BaseOffset, objs[m].EndOffset
		switch {
		case segEnd == objEnd:
			return j, m, true
		case segEnd < objEnd:
			j++
		default:
			if m+1 >= len(objs) || objs[m+1].BaseOffset != objEnd {
				return 0, 0, false
			}
			m++
		}
	}
	return 0, 0, false
}

// splitRun finds the furthest end of a gapless run of objects from objs[k], at
// or below limit, that falls strictly inside a sealed local segment, and swaps
// everything from segs[i] up to it with that segment cut there.
func splitRun(segs []*segment, objs []TierObject, i, k int, limit int64) (tierSwap, bool) {
	var best tierSwap
	found := false
	j := i
	for m := k; m < len(objs) && (m == k || objs[m].BaseOffset == objs[m-1].EndOffset); m++ {
		end := objs[m].EndOffset
		if end > limit {
			break
		}
		for j+1 < len(segs) && segs[j+1].BaseOffset <= end {
			if !splittable(segs[j]) {
				return best, found
			}
			j++
		}
		if j+1 >= len(segs) || segs[j].BaseOffset == end {
			continue
		}
		if localSealed(segs[j]) {
			best = tierSwap{old: segs[i : j+1], objs: objs[k : m+1], split: end}
			found = true
		}
	}
	return best, found
}

// splittable is whether a segment may leave the log in a tier swap: offloaded
// already, or local and sealed.
func splittable(s *segment) bool {
	s.RLock()
	defer s.RUnlock()
	return s.isOffloaded() || s.sealed
}

func localSealed(s *segment) bool {
	s.RLock()
	defer s.RUnlock()
	return !s.isOffloaded() && s.sealed
}

// swapFor decides whether the segments old may be replaced by objs, which cover
// exactly their offsets up to end. A nil old in an eligible result means they
// already are those objects.
func swapFor(old []*segment, objs []TierObject, minOffset, hw, end int64) (tierSwap, bool) {
	if end > hw+1 {
		return tierSwap{}, false
	}
	same := len(old) == len(objs)
	for t, s := range old {
		s.RLock()
		offloaded, sealed, key := s.isOffloaded(), s.sealed, s.storeKey
		s.RUnlock()
		if !offloaded && (!sealed || s.LastOffset() >= minOffset) {
			return tierSwap{}, false
		}
		if !offloaded || !same || key != objs[t].LogKey {
			same = false
		}
	}
	if same {
		return tierSwap{}, true
	}
	return tierSwap{old: old, objs: objs}, true
}

func namedBy(objs []TierObject, key string) bool {
	for _, o := range objs {
		if o.LogKey == key {
			return true
		}
	}
	return false
}

// applyTierSwap opens sw's objects, publishes them in place of sw.old, and drops
// the old segments' local files. It returns how many local segments it freed.
func (l *commitLog) applyTierSwap(sw tierSwap) (int, error) {
	fresh := make([]*segment, 0, len(sw.objs))
	discard := func() {
		for _, s := range fresh {
			name := s.indexPath()
			_ = s.Close()
			if s.Index != nil || s.indexName != "" {
				_ = os.Remove(name)
			}
		}
	}
	for _, o := range sw.objs {
		s, err := l.openTierObject(o)
		if err != nil {
			discard()
			return 0, err
		}
		fresh = append(fresh, s)
	}
	var rest *segment
	if sw.split > 0 {
		var err error
		if rest, err = trimFrom(sw.old[len(sw.old)-1], sw.split); err != nil {
			discard()
			return 0, err
		}
	}
	dropRest := func() {
		if rest != nil {
			_ = rest.Delete()
		}
	}

	l.mu.Lock()
	if l.segmentsClosed {
		l.mu.Unlock()
		discard()
		dropRest()
		return 0, ErrCommitLogClosed
	}
	at := -1
	for i, s := range l.segments {
		if s == sw.old[0] {
			at = i
			break
		}
	}
	if at < 0 || at+len(sw.old) > len(l.segments)-1 {
		l.mu.Unlock()
		discard()
		dropRest()
		return 0, errors.New("commitlog: segments changed under a tier sync")
	}
	next := make([]*segment, 0, len(l.segments)-len(sw.old)+len(fresh)+1)
	next = append(next, l.segments[:at]...)
	next = append(next, fresh...)
	if rest != nil {
		next = append(next, rest)
	}
	next = append(next, l.segments[at+len(sw.old):]...)
	l.segments = next
	l.mu.Unlock()

	freed := 0
	for _, old := range sw.old {
		if r := covering(fresh, old.BaseOffset); r != nil {
			old.SupersededBy(r)
		}
		old.RLock()
		local, tier := !old.isOffloaded(), old.tier
		old.RUnlock()
		if local {
			freed++
		} else if l.tierWritable(tier) {
			// No manifest names these objects any more, but a reader elsewhere
			// may still be on them, so they wait a pass like a rewrite's do.
			l.queueReclaim(old.retireIntoJoin(covering(fresh, old.BaseOffset)))
			_ = old.Close()
			continue
		}
		if err := l.deleteSegment(old); err != nil {
			// Out of the list and marked as left, so nothing reads it. Its files
			// are covered by the objects now published, and the next open prefers
			// them only where the local copy is gone, so leaving them costs disk.
			slog.Warn("commitlog: a segment replaced by the tier could not be removed",
				slog.String("path", l.Path), slog.Int64("base_offset", old.BaseOffset),
				slog.String("err", err.Error()))
		}
	}
	return freed, nil
}

// trimFrom copies s's records at or above from into a new local segment based at
// from, or returns nil when s has none there. The copy is renamed into place but
// not published: a reopen before the caller publishes it finds it inside s, and
// resolveSegmentOverlaps drops it.
func trimFrom(s *segment, from int64) (*segment, error) {
	ss := newSegmentScanner(s)
	var t *segment
	fail := func(err error) (*segment, error) {
		ss.Close()
		t.dropIfUnpublished()
		return nil, err
	}
	for {
		ms, _, err := ss.Scan()
		if err != nil {
			if !errors.Is(err, io.EOF) {
				return fail(fmt.Errorf("%w: split segment %d: %w", ErrSegmentUnreadable, s.BaseOffset, err))
			}
			break
		}
		if ms.Offset() < from {
			continue
		}
		if t == nil {
			if t, err = s.Trimmed(from); err != nil {
				return fail(errors.Wrap(err, "create split segment"))
			}
		}
		if err := t.WriteMessageSet(ms, entriesForMessageSet(t.Position(), ms)); err != nil {
			return fail(errors.Wrap(err, "write split segment"))
		}
	}
	ss.Close()
	if t == nil {
		return nil, nil
	}
	if err := t.Finalize(); err != nil {
		t.dropIfUnpublished()
		return nil, errors.Wrap(err, "finalize split segment")
	}
	t.Seal()
	return t, nil
}

// openTierObject opens a segment over o's objects, building its local index from
// the object when the index is not in the store.
func (l *commitLog) openTierObject(o TierObject) (*segment, error) {
	if o.IndexKey != "" && l.RemoteIndexCache == nil {
		return nil, errors.Errorf(
			"commitlog: tier manifest segment %d has an offloaded index but no "+
				"RemoteIndexCache is configured", o.BaseOffset)
	}
	store, err := l.storeForTier(o.Tier)
	if err != nil {
		return nil, err
	}
	s, err := openOffloadedSegment(l.Path, o.BaseOffset, l.MaxSegmentBytes,
		l.Compression, store, o.Tier, o.meta(), l.RemoteIndexCache)
	if err != nil {
		return nil, errors.Wrapf(err, "open tier segment %d", o.BaseOffset)
	}
	if o.IndexKey == "" {
		if err := s.reconcileIndexTail(-1); err != nil {
			_ = s.Close()
			_ = os.Remove(filepath.Join(l.Path, boundIndexName(o.LogKey)))
			return nil, errors.Wrapf(err, "build index for tier segment %d", o.BaseOffset)
		}
	}
	return s, nil
}

// covering is the segment of run whose range holds offset, or the first one.
func covering(run []*segment, offset int64) *segment {
	if len(run) == 0 {
		return nil
	}
	i := sort.Search(len(run), func(i int) bool { return run[i].BaseOffset > offset })
	if i == 0 {
		return run[0]
	}
	return run[i-1]
}

// carryingForeignEntries reports whether tier may still name objects this log
// did not write, which only a takeover or a fresh open can leave behind.
func (l *commitLog) carryingForeignEntries(tier string) bool {
	l.tierMu.RLock()
	defer l.tierMu.RUnlock()
	return l.tierCarryStale[tier] || len(l.tierCarried[tier]) > 0
}
