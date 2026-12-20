package walfs

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

var (
	ErrSegmentNotFound    = errors.New("segment not found")
	ErrOffsetOutOfBounds  = errors.New("start offset is beyond segment size")
	ErrOffsetBeforeHeader = errors.New("start offset is within reserved segment header")
	ErrFsync              = errors.New("fsync error")
	ErrRecoveryRequired   = errors.New("WAL durable state unknown after an interrupted truncation or failed seal; close and reopen for recovery")
	ErrRecordTooLarge     = errors.New("record size exceeds maximum segment capacity")
	// ErrSegmentUnavailable means a segment the reader still had to read was
	// closed or removed first; its records are no longer readable here.
	ErrSegmentUnavailable = errors.New("segment closed or removed before the reader reached it")
	// ErrInvalidLogIndex rejects log indexes that cannot be located positionally
	// (firstLogIndex + record ordinal), which recovery has always assumed.
	ErrInvalidLogIndex = errors.New("non-contiguous or mixed WAL log index")
)

// LSNNotYetAvailableError indicates the requested LSN is beyond the current max.
type LSNNotYetAvailableError struct {
	RequestedLSN  uint64
	CurrentMaxLSN uint64
}

func (e *LSNNotYetAvailableError) Error() string {
	return fmt.Sprintf("LSN %d not yet available (current max: %d)", e.RequestedLSN, e.CurrentMaxLSN)
}

// LSNTruncatedError indicates the requested LSN has been garbage collected.
type LSNTruncatedError struct {
	RequestedLSN      uint64
	FirstAvailableLSN uint64
}

func (e *LSNTruncatedError) Error() string {
	return fmt.Sprintf("LSN %d truncated (first available: %d)", e.RequestedLSN, e.FirstAvailableLSN)
}

// DeletionPredicate is a function that determines if a segment ID is safe to delete.
type DeletionPredicate func(segID SegmentID) bool

type WALogOptions func(*WALog)

// DirectorySyncer syncs a directory path to stable storage.
type DirectorySyncer interface {
	SyncDir(dir string) error
}

// DirectorySyncFunc adapts a function to act as a DirectorySyncer.
type DirectorySyncFunc func(dir string) error

// SyncDir implements DirectorySyncer.
func (f DirectorySyncFunc) SyncDir(dir string) error {
	return f(dir)
}

// WithMaxSegmentSize sets the capacity of newly created segment files.
// Existing segments retain their on-disk size when reopened.
func WithMaxSegmentSize(size int64) WALogOptions {
	return func(sm *WALog) {
		sm.maxSegmentSize = size
	}
}

// WithBytesPerSync sets the threshold in bytes after which a msync is triggered.
// Useful for batching writes.
// 0 disable this feature.
func WithBytesPerSync(bytes int64) WALogOptions {
	return func(sm *WALog) {
		sm.bytesPerSync = bytes
	}
}

// WithMSyncEveryWrite enables msync() after every write operation.
func WithMSyncEveryWrite(enabled bool) WALogOptions {
	return func(sm *WALog) {
		if enabled {
			sm.forceSyncEveryWrite = MsyncOnWrite
		}
	}
}

// WithOnSegmentRotated registers a fn callback function that will be called immediately after a WAL segment is rotated.
func WithOnSegmentRotated(fn func()) WALogOptions {
	return func(sm *WALog) {
		if fn != nil {
			sm.rotationCallback = fn
		}
	}
}

// WithAutoCleanupPolicy configures the automatic segment cleanup policy for the WAL.
// maxAge: Segments older than this duration are eligible for deletion.
// minSegments: Minimum number of WAL segments to always retain, regardless of age.
// maxSegments: If the total number of segments exceeds this limit, older segments will be deleted irrespective of its age.
func WithAutoCleanupPolicy(maxAge time.Duration, minSegments, maxSegments int, enable bool) WALogOptions {
	return func(sm *WALog) {
		if minSegments > 0 {
			sm.minSegmentsToRetain = minSegments
		}
		if maxSegments > 0 {
			sm.maxSegmentsToRetain = maxSegments
		}
		if maxAge > 0 {
			sm.segmentMaxAge = maxAge
		}
		sm.segmentMaxAge = maxAge
		sm.minSegmentsToRetain = minSegments
		sm.maxSegmentsToRetain = maxSegments
		sm.enableAutoCleanup = enable
	}
}

// WithDirectorySyncer overrides directory syncing for segment, index and intent files.
func WithDirectorySyncer(syncer DirectorySyncer) WALogOptions {
	return func(sm *WALog) {
		if syncer != nil {
			sm.dirSyncer = syncer
		}
	}
}

// WithClearIndexOnFlush is retained for compatibility. Sealed segments always
// keep only a sparse index, so this option has no effect.
//
// Deprecated: the per-record index of a sealed segment is never retained.
func WithClearIndexOnFlush() WALogOptions {
	return func(*WALog) {}
}

// WithReaderCommitCheck enables commit offset checking for readers.
// When enabled, readers will check against the committed position before advancing.
// If the reader's current position is at or beyond the committed position,
// Next() returns ErrNoNewData without advancing.
// Use Commit() to advance the committed position.
// Use this when writes must not be visible to readers until they are committed.
func WithReaderCommitCheck() WALogOptions {
	return func(sm *WALog) {
		sm.readerCommitCheck = true
	}
}

// WithCustomMarker sets the 4-byte marker written to new segments.
func WithCustomMarker(marker uint32) WALogOptions {
	return func(sm *WALog) {
		sm.customMarker = marker
	}
}

// WithCustomMarkerValidator sets a validator for stored markers on open.
func WithCustomMarkerValidator(validator MarkerValidator) WALogOptions {
	return func(sm *WALog) {
		sm.markerValidator = validator
	}
}

// WALog manages the lifecycle of each individual segments, including creation, rotation,
// recovery, and read/write operations.
type WALog struct {
	dir            string
	ext            string
	maxSegmentSize int64

	// number of bytes to write before calling msync in write path
	bytesPerSync        int64
	unSynced            int64
	forceSyncEveryWrite MsyncOption
	bytesPerSyncCalled  atomic.Int64
	segmentRotated      atomic.Int64
	rotationCallback    func()

	// this mutex is used in the write path.
	// it protects the writer path.
	writeMu        sync.RWMutex
	currentSegment *Segment
	segments       map[SegmentID]*Segment

	// in the read-path we will update the snapshot segment that reader can
	// use exclusively.
	// optimizes the read path and prevent Read-Stall Lock in hot path.
	segmentSnapshot atomic.Pointer[[]*Segment]

	// committedPos is the logical boundary for readers when readerCommitCheck is enabled.
	// Readers cannot advance beyond this position.
	// The writer advances it via Commit() once an entry is durable/committed.
	committedPos atomic.Pointer[RecordPosition]
	// readerCommitCheck when true, readers check committed position before advancing.
	// Set to true when writes must not be visible to readers until committed.
	readerCommitCheck bool

	segmentMaxAge       time.Duration
	minSegmentsToRetain int
	maxSegmentsToRetain int
	enableAutoCleanup   bool
	deletionMu          sync.Mutex
	pendingDeletion     map[SegmentID]*Segment
	// unlinking is a segment already unpublished whose removal failed part
	// way; the next cleaner pass finishes it first. Guarded by deletionMu.
	unlinking *Segment
	dirSyncer DirectorySyncer
	// lsnSnapshot lists segments with a first log index, ordered by it, for
	// lock-free PositionForIndex. Rebuilt with segmentSnapshot.
	lsnSnapshot atomic.Pointer[[]*Segment]
	firstLSN    atomic.Uint64
	lastLSN     atomic.Uint64

	customMarker    uint32
	markerValidator MarkerValidator

	recoveryErr atomic.Pointer[error]

	// syncNotify is closed and replaced each time a segment's synced offset
	// advances, waking durable-only readers.
	syncNotifyMu sync.Mutex
	syncNotify   chan struct{}
}

// NewWALog returns an initialized WALog that manages the segments in the provided dir with the given ext.
func NewWALog(dir string, ext string, opts ...WALogOptions) (*WALog, error) {
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, fmt.Errorf("failed to create WAL directory: %w", err)
	}

	manager := &WALog{
		dir:                 dir,
		ext:                 ext,
		maxSegmentSize:      segmentSize,
		segments:            make(map[SegmentID]*Segment),
		forceSyncEveryWrite: MsyncNone,
		bytesPerSync:        0,
		segmentMaxAge:       0,
		minSegmentsToRetain: 0,
		maxSegmentsToRetain: 0,
		enableAutoCleanup:   false,
		pendingDeletion:     make(map[SegmentID]*Segment),
		rotationCallback:    func() {},
		dirSyncer:           DirectorySyncFunc(syncDir),
		syncNotify:          make(chan struct{}),
	}

	for _, opt := range opts {
		opt(manager)
	}

	// Finish any durable truncation before ordinary header/index recovery. The
	// target header may have been torn while the operation was in progress.
	if err := manager.recoverTruncation(); err != nil {
		return nil, fmt.Errorf("truncation recovery failed: %w", err)
	}
	// recover existing segments
	if err := manager.recoverSegments(); err != nil {
		_ = manager.Close()
		return nil, fmt.Errorf("segment recovery failed: %w", err)
	}

	return manager, nil
}

// openSegment opens segment with the provided ID.
func (wl *WALog) openSegment(id uint32, extra ...func(*Segment)) (*Segment, error) {
	segmentPath := SegmentFileName(wl.dir, wl.ext, id)

	isNew, err := isNewSegment(segmentPath)
	if err != nil {
		return nil, fmt.Errorf("checking segment %d state: %w", id, err)
	}

	opts := []func(*Segment){
		WithSegmentSize(wl.maxSegmentSize),
		WithSyncOption(wl.forceSyncEveryWrite),
		WithSegmentDirectorySyncer(wl.dirSyncer),
		WithSegmentSyncHook(wl.notifySynced),
	}
	if wl.customMarker != 0 {
		opts = append(opts, WithSegmentCustomMarker(wl.customMarker))
	}
	if wl.markerValidator != nil {
		opts = append(opts, WithSegmentCustomMarkerValidator(wl.markerValidator))
	}

	opts = append(opts, extra...)
	seg, err := OpenSegmentFile(wl.dir, wl.ext, id, opts...)
	if err != nil {
		return nil, err
	}

	if isNew {
		if err := wl.dirSyncer.SyncDir(wl.dir); err != nil {
			_ = seg.Close()
			return nil, fmt.Errorf("fsync wal directory: %w", err)
		}
	}

	return seg, nil
}

func (wl *WALog) recoverSegments() error {
	segmentIDs, err := wl.listSegmentIDs()
	if err != nil {
		return err
	}

	if len(segmentIDs) == 0 {
		seg, err := wl.openSegment(1)
		if err != nil {
			return fmt.Errorf("failed to create initial segment: %w", err)
		}

		wl.segments[1] = seg
		wl.currentSegment = seg
		wl.snapshotSegments()
		wl.recomputeBounds()
		return nil
	}

	var prev *Segment
	for i, id := range segmentIDs {
		var extra []func(*Segment)
		if prev != nil {
			// If this segment's header must be rebuilt, its first index must
			// continue the previous segment's.
			if first, count := prev.firstLSN.Load(), prev.indexedCount(); first > 0 && count > 0 {
				extra = append(extra, withExpectedFirstLogIndex(first+count))
			}
		}
		seg, err := wl.openSegment(id, extra...)
		if err != nil {
			return fmt.Errorf("failed to open segment %d: %w", id, err)
		}
		if i < len(segmentIDs)-1 && !IsSealed(seg.GetFlags()) {
			err := seg.SealSegment()
			if err != nil {
				return err
			}
		}
		wl.segments[id] = seg
		wl.currentSegment = seg
		prev = seg
	}

	// A crash after sealing the last segment but before its successor was
	// created leaves no writable segment; open the next one.
	if last := wl.currentSegment; last.IsSealed() {
		seg, err := wl.openSegment(last.ID() + 1)
		if err != nil {
			return fmt.Errorf("failed to open segment after sealed %d: %w", last.ID(), err)
		}
		wl.segments[seg.ID()] = seg
		wl.currentSegment = seg
	}

	wl.snapshotSegments()
	wl.recomputeBounds()
	return nil
}

// listSegmentIDs returns the IDs of the segment files in the WAL directory in
// ascending order.
func (wl *WALog) listSegmentIDs() ([]SegmentID, error) {
	files, err := os.ReadDir(wl.dir)
	if err != nil {
		return nil, fmt.Errorf("failed to read segment directory: %w", err)
	}

	var segmentIDs []SegmentID

	for _, file := range files {
		if file.IsDir() || !strings.HasSuffix(file.Name(), wl.ext) {
			continue
		}
		// e.g. "000000001.wal" -> 1
		base := strings.TrimSuffix(file.Name(), wl.ext)
		id, err := strconv.ParseUint(base, 10, 32)
		if err != nil {
			// skip non-numeric segment files
			continue
		}
		segmentIDs = append(segmentIDs, SegmentID(id))
	}

	// 000000001.wal
	// 000000002.wal
	// 000000003.wal
	sort.Slice(segmentIDs, func(i, j int) bool {
		return segmentIDs[i] < segmentIDs[j]
	})
	return segmentIDs, nil
}

func (wl *WALog) snapshotSegments() {
	segments := make([]*Segment, 0, len(wl.segments))
	for _, seg := range wl.segments {
		segments = append(segments, seg)
	}

	sort.Slice(segments, func(i, j int) bool {
		return segments[i].ID() < segments[j].ID()
	})

	wl.segmentSnapshot.Store(&segments)

	indexed := make([]*Segment, 0, len(segments))
	for _, seg := range segments {
		if seg.firstLSN.Load() > 0 {
			indexed = append(indexed, seg)
		}
	}
	sort.SliceStable(indexed, func(i, j int) bool { return indexed[i].firstLSN.Load() < indexed[j].firstLSN.Load() })
	wl.lsnSnapshot.Store(&indexed)
}

// lookupIndex maps a log index to its record position without locks: binary
// search over segment first indexes, then the segment's positional index.
func (wl *WALog) lookupIndex(idx uint64) (RecordPosition, bool) {
	p := wl.lsnSnapshot.Load()
	if p == nil || idx == 0 {
		return NilRecordPosition, false
	}
	segs := *p
	i := sort.Search(len(segs), func(i int) bool { return segs[i].firstLSN.Load() > idx }) - 1
	if i < 0 {
		return NilRecordPosition, false
	}
	return segs[i].positionForIndex(idx)
}

// Sync flushes the current active segment's data to disk.
//
// The flush runs outside writeMu, so appends are not held up by it: the active
// segment is pinned under the lock, which keeps it mapped until the flush ends.
func (wl *WALog) Sync() error {
	wl.writeMu.Lock()
	if err := wl.RecoveryError(); err != nil {
		wl.writeMu.Unlock()
		return err
	}
	activeSegment := wl.currentSegment
	if activeSegment == nil {
		wl.writeMu.Unlock()
		return errors.New("no active segment")
	}
	if activeSegment.closed.Load() {
		wl.writeMu.Unlock()
		return nil
	}
	activeSegment.incrRef()
	wl.writeMu.Unlock()
	defer activeSegment.releaseRef()

	if err := activeSegment.Sync(); err != nil {
		return fmt.Errorf("%w: %v", ErrFsync, err)
	}
	return nil
}

// SyncNotify returns a channel that is closed the next time any segment's
// synced offset advances. Take it before reading, so a sync that lands after
// the read still wakes the caller.
func (wl *WALog) SyncNotify() <-chan struct{} {
	wl.syncNotifyMu.Lock()
	defer wl.syncNotifyMu.Unlock()
	return wl.syncNotify
}

func (wl *WALog) notifySynced() {
	wl.syncNotifyMu.Lock()
	defer wl.syncNotifyMu.Unlock()
	close(wl.syncNotify)
	wl.syncNotify = make(chan struct{})
}

// HasUnsynced reports whether the active segment holds bytes not yet synced.
// Older segments were synced when they were sealed.
func (wl *WALog) HasUnsynced() bool {
	seg := wl.Current()
	if seg == nil {
		return false
	}
	return seg.SyncedOffset() < seg.WriteOffset()
}

// Commit advances the committed position to the given position.
// When readerCommitCheck is enabled, readers cannot advance beyond this position.
// Call this once the log entry is confirmed committed.
// This method is safe for concurrent use.
func (wl *WALog) Commit(pos RecordPosition) {
	wl.committedPos.Store(&pos)
}

// CommittedPosition returns the current committed position.
// Returns NilRecordPosition if no position has been committed yet.
func (wl *WALog) CommittedPosition() RecordPosition {
	pos := wl.committedPos.Load()
	if pos == nil {
		return NilRecordPosition
	}
	return *pos
}

// Close gracefully shuts down all segments managed by the WALog.
func (wl *WALog) Close() error {
	// Same order as the cleaner and Truncate: wait for a segment the cleaner
	// has unpublished but not yet closed and deleted.
	wl.deletionMu.Lock()
	defer wl.deletionMu.Unlock()
	wl.writeMu.Lock()
	defer wl.writeMu.Unlock()
	var cErr error
	for _, seg := range wl.segments {
		err := seg.Close()
		if err != nil {
			cErr = errors.Join(cErr, err)
		}
	}

	if wl.dirSyncer != nil {
		if err := wl.dirSyncer.SyncDir(wl.dir); err != nil {
			cErr = errors.Join(cErr, fmt.Errorf("fsync wal directory: %w", err))
		}
	}
	return cErr
}

// Write appends the given data as a new record to the active segment.
// It returns RecordPosition indicating where the data was written.
func (wl *WALog) Write(data []byte, logIndex uint64) (RecordPosition, error) {
	wl.writeMu.Lock()
	defer wl.writeMu.Unlock()
	if err := wl.RecoveryError(); err != nil {
		return RecordPosition{}, err
	}

	if wl.currentSegment == nil {
		return RecordPosition{}, errors.New("no active segment")
	}

	estimatedSize := recordOverhead(int64(len(data)))
	if wl.currentSegment.WillExceed(len(data)) && estimatedSize > recordLimitFor(wl.maxSegmentSize)-segmentHeaderSize {
		return RecordPosition{}, ErrRecordTooLarge
	}

	willRotate := wl.currentSegment.WillExceed(len(data))
	if err := wl.validateNextIndex(willRotate, logIndex); err != nil {
		return RecordPosition{}, err
	}

	// if current segment needs rotation rotate it.
	if willRotate {
		if err := wl.rotateSegment(); err != nil {
			return RecordPosition{}, fmt.Errorf("failed to rotate segment: %w", err)
		}
	}

	firstBefore := wl.currentSegment.firstLSN.Load()
	pos, err := wl.currentSegment.Write(data, logIndex)
	if err != nil {
		return RecordPosition{}, fmt.Errorf("write failed: %w", err)
	}

	if logIndex > 0 {
		if firstBefore == 0 {
			// First indexed record in this segment: publish it for lookups.
			wl.snapshotSegments()
		}
		wl.updateBoundsForIndex(logIndex)
	}

	wl.unSynced += estimatedSize

	if wl.bytesPerSync > 0 && wl.unSynced >= wl.bytesPerSync {
		if err := wl.currentSegment.MSync(); err != nil {
			// Bytes were already appended. Signal a durability failure so callers
			// cannot treat this as an unwritten record and reuse its LSN.
			return RecordPosition{}, fmt.Errorf("%w: %w", ErrFsync, err)
		}
		wl.unSynced = 0
		wl.bytesPerSyncCalled.Add(1)
	}

	return pos, nil
}

// WriteBatch appends multiple records to the active segment in a single batched operation.
// If the batch cannot fit entirely in the current segment, it handles automatic rotation:
// Returns a slice of RecordPositions for all successfully written records.
func (wl *WALog) WriteBatch(records [][]byte, logIndexes []uint64) ([]RecordPosition, error) {
	if len(records) == 0 {
		return nil, nil
	}

	wl.writeMu.Lock()
	defer wl.writeMu.Unlock()
	if err := wl.RecoveryError(); err != nil {
		return nil, err
	}

	if wl.currentSegment == nil {
		return nil, errors.New("no active segment")
	}

	// Pre-check each record to ensure it can fit in a segment
	remaining := wl.currentSegment.recordLimit() - wl.currentSegment.WriteOffset()
	for _, data := range records {
		estimatedSize := recordOverhead(int64(len(data)))
		if estimatedSize > remaining {
			remaining = recordLimitFor(wl.maxSegmentSize) - segmentHeaderSize
		}
		if estimatedSize > remaining {
			return nil, ErrRecordTooLarge
		}
		remaining -= estimatedSize
	}

	if logIndexes != nil {
		if len(logIndexes) != len(records) {
			return nil, fmt.Errorf("%w: %d indexes for %d records", ErrInvalidLogIndex, len(logIndexes), len(records))
		}
		for i := 1; i < len(logIndexes); i++ {
			if (logIndexes[0] == 0) != (logIndexes[i] == 0) || (logIndexes[0] != 0 && logIndexes[i] != logIndexes[i-1]+1) {
				return nil, fmt.Errorf("%w: batch index %d at position %d", ErrInvalidLogIndex, logIndexes[i], i)
			}
		}
		willRotate := recordOverhead(int64(len(records[0]))) > wl.currentSegment.recordLimit()-wl.currentSegment.WriteOffset()
		if err := wl.validateNextIndex(willRotate, logIndexes[0]); err != nil {
			return nil, err
		}
	} else if wl.currentSegment.firstLSN.Load() > 0 && recordOverhead(int64(len(records[0]))) <= wl.currentSegment.recordLimit()-wl.currentSegment.WriteOffset() {
		return nil, fmt.Errorf("%w: unindexed batch after indexed records", ErrInvalidLogIndex)
	}

	return wl.writeBatchLocked(records, logIndexes)
}

// validateNextIndex requires writeMu. Within a segment, log indexes must be
// firstLogIndex + ordinal (no gaps, no unindexed records mixed in), and a new
// segment must start after the WAL's last index. Wholly unindexed WALs are fine.
func (wl *WALog) validateNextIndex(rotating bool, logIndex uint64) error {
	seg := wl.currentSegment
	var first, count uint64
	if !rotating {
		first, count = seg.firstLSN.Load(), seg.indexedCount()
	}
	switch {
	case logIndex == 0:
		if first > 0 {
			return fmt.Errorf("%w: unindexed record after indexed records in segment %d", ErrInvalidLogIndex, seg.id)
		}
	case first > 0:
		if logIndex != first+count {
			return fmt.Errorf("%w: got %d, expected %d", ErrInvalidLogIndex, logIndex, first+count)
		}
	case count > 0:
		return fmt.Errorf("%w: indexed record after unindexed records in segment %d", ErrInvalidLogIndex, seg.id)
	default:
		if _, last := wl.GetBounds(); logIndex <= last {
			return fmt.Errorf("%w: got %d, not after %d", ErrInvalidLogIndex, logIndex, last)
		}
	}
	return nil
}

// nolint:gocognit
func (wl *WALog) writeBatchLocked(records [][]byte, logIndexes []uint64) ([]RecordPosition, error) {
	var allPositions []RecordPosition
	remaining := records
	remainingIndexes := logIndexes
	indexOffset := 0

	for len(remaining) > 0 {
		firstBefore := wl.currentSegment.firstLSN.Load()
		positions, written, batchErr := wl.currentSegment.WriteBatch(remaining, remainingIndexes)
		if firstBefore == 0 && wl.currentSegment.firstLSN.Load() != 0 {
			wl.snapshotSegments()
		}

		if batchErr != nil && !errors.Is(batchErr, ErrSegmentFull) {
			return allPositions, batchErr
		}

		// successfully written positions
		allPositions = append(allPositions, positions...)

		var writtenIndexes []uint64
		if logIndexes != nil {
			writtenIndexes = logIndexes[indexOffset : indexOffset+written]
		}
		if err := wl.noteBatchWritten(remaining[:written], writtenIndexes); err != nil {
			return allPositions, err
		}

		if written == len(remaining) {
			return allPositions, nil
		}

		// 1. Writes as many records as possible to the current segment
		// 2. Rotates to a new segment
		// 3. Writes remaining records to the new segment
		//
		// segment is full - rotate and continue with remaining records
		if errors.Is(batchErr, ErrSegmentFull) && written < len(remaining) {
			indexOffset += written
			remaining = remaining[written:]
			if remainingIndexes != nil {
				remainingIndexes = remainingIndexes[written:]
			}
			if rotateErr := wl.rotateSegment(); rotateErr != nil {
				return allPositions, fmt.Errorf("failed to rotate segment during batch write: %w", rotateErr)
			}
		} else {
			// don't know what to do, but handle it gracefully
			return allPositions, fmt.Errorf("unexpected state: written=%d, remaining=%d, err=%v", written, len(remaining), batchErr)
		}
	}

	return allPositions, nil
}

// noteBatchWritten records the part of a batch the current segment accepted:
// it widens the log index bounds, counts the unsynced bytes, and msyncs once
// bytesPerSync is reached.
func (wl *WALog) noteBatchWritten(records [][]byte, logIndexes []uint64) error {
	var minIdx, maxIdx uint64
	for _, idx := range logIndexes {
		if idx > 0 {
			if minIdx == 0 || idx < minIdx {
				minIdx = idx
			}
			if idx > maxIdx {
				maxIdx = idx
			}
		}
	}
	if minIdx > 0 {
		wl.updateBoundsRange(minIdx, maxIdx)
	}

	// unsynced bytes counter
	for _, record := range records {
		wl.unSynced += recordOverhead(int64(len(record)))
	}

	if wl.bytesPerSync > 0 && wl.unSynced >= wl.bytesPerSync {
		if syncErr := wl.currentSegment.MSync(); syncErr != nil {
			return fmt.Errorf("%w: %w", ErrFsync, syncErr)
		}
		wl.unSynced = 0
		wl.bytesPerSyncCalled.Add(1)
	}
	return nil
}

func recordOverhead(dataLen int64) int64 {
	return alignUp(dataLen) + recordHeaderSize + recordTrailerMarkerSize
}

// BytesPerSyncCallCount how many times this was called on current active segment.
func (wl *WALog) BytesPerSyncCallCount() int64 {
	return wl.bytesPerSyncCalled.Load()
}

func (wl *WALog) SegmentRotatedCount() int64 {
	return wl.segmentRotated.Load()
}

// Read returns the data from the provided record position if found.
// IMPORTANT: The returned `[]byte` is a slice of a memory-mapped file, so data must not be retained or modified.
// If the data needs to be used beyond the lifetime of the segment, the caller MUST copy it.
func (wl *WALog) Read(pos RecordPosition) ([]byte, error) {
	wl.writeMu.RLock()
	defer wl.writeMu.RUnlock()
	if err := wl.RecoveryError(); err != nil {
		return nil, err
	}
	seg, ok := wl.segments[pos.SegmentID]

	if !ok {
		return nil, ErrSegmentNotFound
	}

	if pos.Offset < segmentHeaderSize {
		return nil, ErrOffsetBeforeHeader
	}

	if pos.Offset > seg.GetSegmentSize() {
		return nil, ErrOffsetOutOfBounds
	}

	data, _, err := seg.Read(pos.Offset)
	if err != nil {
		return nil, fmt.Errorf("read failed at segment %d offset %d: %w", pos.SegmentID, pos.Offset, err)
	}

	return data, nil
}

// Segments returns a snapshot (shallow) copy of all active segments managed by the WAL.
func (wl *WALog) Segments() map[SegmentID]*Segment {
	wl.writeMu.RLock()
	defer wl.writeMu.RUnlock()

	segmentsCopy := make(map[SegmentID]*Segment, len(wl.pendingDeletion))
	for id, seg := range wl.segments {
		segmentsCopy[id] = seg
	}
	return segmentsCopy
}

// Current returns a pointer to the currently active WAL segment.
func (wl *WALog) Current() *Segment {
	wl.writeMu.RLock()
	defer wl.writeMu.RUnlock()
	return wl.currentSegment
}

// GetBounds returns the first and last available log indices.
// Returns (0, 0) when no indexed entries exist.
func (wl *WALog) GetBounds() (first, last uint64) {
	return wl.firstLSN.Load(), wl.lastLSN.Load()
}

func (wl *WALog) setBounds(first, last uint64) {
	wl.firstLSN.Store(first)
	wl.lastLSN.Store(last)
}

// recomputeBounds derives [first, last] from the indexed segments. Call after
// snapshotSegments whenever segments are added, removed or truncated.
func (wl *WALog) recomputeBounds() {
	var first, last uint64
	if p := wl.lsnSnapshot.Load(); p != nil {
		for _, seg := range *p {
			count := seg.indexedCount()
			if count == 0 {
				continue
			}
			if first == 0 {
				first = seg.firstLSN.Load()
			}
			last = seg.firstLSN.Load() + count - 1
		}
	}
	wl.setBounds(first, last)
}

func (wl *WALog) updateBoundsForIndex(idx uint64) {
	if idx == 0 {
		return
	}
	first := wl.firstLSN.Load()
	if first == 0 || idx < first {
		wl.firstLSN.Store(idx)
	}
	last := wl.lastLSN.Load()
	if idx > last {
		wl.lastLSN.Store(idx)
	}
}

func (wl *WALog) updateBoundsRange(minIdx, maxIdx uint64) {
	if minIdx == 0 || maxIdx == 0 {
		return
	}
	first := wl.firstLSN.Load()
	if first == 0 || minIdx < first {
		wl.firstLSN.Store(minIdx)
	}
	last := wl.lastLSN.Load()
	if maxIdx > last {
		wl.lastLSN.Store(maxIdx)
	}
}

// PositionForIndex returns the RecordPosition for the given log index.
func (wl *WALog) PositionForIndex(idx uint64) (RecordPosition, error) {
	if err := wl.RecoveryError(); err != nil {
		return NilRecordPosition, err
	}
	pos, ok := wl.lookupIndex(idx)
	if !ok {
		return NilRecordPosition, fmt.Errorf("log index %d not found", idx)
	}
	return pos, nil
}

// RotateSegment rotates the current segment and create a new active segment.
func (wl *WALog) RotateSegment() error {
	wl.writeMu.Lock()
	defer wl.writeMu.Unlock()
	if err := wl.RecoveryError(); err != nil {
		return err
	}

	return wl.rotateSegment()
}

func (wl *WALog) rotateSegment() error {
	if wl.currentSegment != nil && !IsSealed(wl.currentSegment.GetFlags()) {
		// SealSegment syncs the records, the footer and the sealed header.
		if err := wl.currentSegment.SealSegment(); err != nil {
			if errors.Is(err, ErrFsync) {
				// The segment's durable state is unknown until recovery reads it.
				return wl.requireRecovery(fmt.Errorf("seal segment %d: %w", wl.currentSegment.ID(), err))
			}
			return fmt.Errorf("failed to seal current segment: %w", err)
		}
		// Mark the sealed segment as in-memory sealed
		wl.currentSegment.MarkSealedInMemory()
	}

	var newID SegmentID = 1
	if wl.currentSegment != nil {
		newID = wl.currentSegment.ID() + 1
	}

	newSegment, err := wl.openSegment(newID)
	if err != nil {
		return fmt.Errorf("failed to create new segment: %w", err)
	}

	wl.segments[newID] = newSegment
	wl.currentSegment = newSegment
	wl.bytesPerSyncCalled.Store(0)
	wl.segmentRotated.Add(1)
	wl.snapshotSegments()
	wl.rotationCallback()
	return nil
}

// BackupLastRotatedSegment copies the most recently sealed WAL segment into backupDir and returns the backup path.
func (wl *WALog) BackupLastRotatedSegment(backupDir string) (string, error) {
	if backupDir == "" {
		return "", errors.New("backup directory cannot be empty")
	}
	if err := os.MkdirAll(backupDir, 0o755); err != nil {
		return "", fmt.Errorf("failed to create backup directory: %w", err)
	}

	wl.writeMu.RLock()
	if err := wl.RecoveryError(); err != nil {
		wl.writeMu.RUnlock()
		return "", err
	}
	if wl.currentSegment == nil {
		wl.writeMu.RUnlock()
		return "", errors.New("no active segment")
	}
	if wl.currentSegment.ID() <= 1 {
		wl.writeMu.RUnlock()
		return "", fmt.Errorf("%w: no rotated segment available", ErrSegmentNotFound)
	}

	lastID := wl.currentSegment.ID() - 1
	segment, ok := wl.segments[lastID]
	if !ok {
		wl.writeMu.RUnlock()
		return "", fmt.Errorf("%w: segment %d", ErrSegmentNotFound, lastID)
	}

	segment.incrRef()
	wl.writeMu.RUnlock()
	defer segment.releaseRef()

	if !segment.IsInMemorySealed() && !IsSealed(segment.GetFlags()) {
		return "", fmt.Errorf("segment %d has not been sealed yet", segment.ID())
	}

	srcPath := segment.path
	dstPath := filepath.Join(backupDir, filepath.Base(srcPath))
	if filepath.Clean(srcPath) == filepath.Clean(dstPath) {
		return "", errors.New("backup destination must differ from WAL directory")
	}

	if err := copySegmentFile(srcPath, dstPath, wl.dirSyncer); err != nil {
		return "", fmt.Errorf("backup segment %d: %w", segment.ID(), err)
	}

	return dstPath, nil
}

// BackupSegmentsAfter copies every sealed segment with ID > afterID into backupDir.
// Returns a map of SegmentID to the backup file path.
func (wl *WALog) BackupSegmentsAfter(afterID SegmentID, backupDir string) (map[SegmentID]string, error) {
	if backupDir == "" {
		return nil, errors.New("backup directory cannot be empty")
	}
	if err := os.MkdirAll(backupDir, 0o755); err != nil {
		return nil, fmt.Errorf("failed to create backup directory: %w", err)
	}

	wl.writeMu.RLock()
	if err := wl.RecoveryError(); err != nil {
		wl.writeMu.RUnlock()
		return nil, err
	}
	var (
		targets   []*Segment
		currentID SegmentID
	)
	if wl.currentSegment != nil {
		currentID = wl.currentSegment.ID()
	}
	for id, seg := range wl.segments {
		if id <= afterID {
			continue
		}
		if id == currentID && !seg.IsInMemorySealed() && !IsSealed(seg.GetFlags()) {
			continue
		}
		seg.incrRef()
		targets = append(targets, seg)
	}
	wl.writeMu.RUnlock()

	if len(targets) == 0 {
		return nil, fmt.Errorf("%w: no segments after %d", ErrSegmentNotFound, afterID)
	}

	sort.Slice(targets, func(i, j int) bool {
		return targets[i].ID() < targets[j].ID()
	})

	defer func() {
		for _, seg := range targets {
			seg.releaseRef()
		}
	}()

	backups := make(map[SegmentID]string, len(targets))

	for _, seg := range targets {
		if !seg.IsInMemorySealed() && !IsSealed(seg.GetFlags()) {
			return nil, fmt.Errorf("segment %d has not been sealed yet", seg.ID())
		}

		srcPath := seg.path
		dstPath := filepath.Join(backupDir, filepath.Base(srcPath))
		if filepath.Clean(srcPath) == filepath.Clean(dstPath) {
			return nil, errors.New("backup destination must differ from WAL directory")
		}

		if err := copySegmentFile(srcPath, dstPath, wl.dirSyncer); err != nil {
			return nil, fmt.Errorf("backup segment %d: %w", seg.ID(), err)
		}

		backups[seg.ID()] = dstPath
	}

	return backups, nil
}

func copySegmentFile(srcPath, dstPath string, syncer DirectorySyncer) error {
	src, err := os.Open(srcPath)
	if err != nil {
		return fmt.Errorf("open source segment: %w", err)
	}
	defer src.Close()

	tmpPath := dstPath + ".tmp"
	dst, err := os.OpenFile(tmpPath, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, fileModePerm)
	if err != nil {
		return fmt.Errorf("create temp backup: %w", err)
	}

	if _, err := io.Copy(dst, src); err != nil {
		dst.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("copy contents: %w", err)
	}

	if err := dst.Sync(); err != nil {
		dst.Close()
		_ = os.Remove(tmpPath)
		return fmt.Errorf("sync backup: %w", err)
	}

	if err := dst.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close backup: %w", err)
	}

	_ = os.Remove(dstPath)
	if err := os.Rename(tmpPath, dstPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("finalize backup: %w", err)
	}

	dir := filepath.Dir(dstPath)
	if syncer == nil {
		syncer = DirectorySyncFunc(syncDir)
	}
	if err := syncer.SyncDir(dir); err != nil {
		return fmt.Errorf("sync backup directory: %w", err)
	}

	return nil
}

// StartPendingSegmentCleaner starts a background goroutine that periodically
// inspects queued segments and removes them after the predicate allows deletion
// and all references have been released.
func (wl *WALog) StartPendingSegmentCleaner(ctx context.Context,
	interval time.Duration,
	canDeleteFn func(segID SegmentID) bool,
) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				wl.cleanPendingSegments(canDeleteFn)
				wl.CleanupStalePendingSegments()
			}
		}
	}()
}

// MarkSegmentsForDeletion identifies and queues WAL segments for deletion based on
// their age and segment count retention constraints.
func (wl *WALog) MarkSegmentsForDeletion() {
	if !wl.enableAutoCleanup {
		return
	}

	wl.deletionMu.Lock()
	defer wl.deletionMu.Unlock()
	wl.writeMu.RLock()
	defer wl.writeMu.RUnlock()
	if wl.RecoveryError() != nil {
		return
	}
	currentSegments := len(wl.segments)

	if wl.minSegmentsToRetain > 0 && currentSegments <= wl.minSegmentsToRetain {
		return
	}

	var candidates []*Segment
	for _, seg := range wl.segments {
		if seg.closed.Load() {
			// already closed
			continue
		}
		if seg.markedForDeletion.Load() {
			// already queued
			continue
		}
		if len(seg.mmapData) < segmentHeaderSize {
			continue
		}
		if IsSealed(seg.GetFlags()) {
			candidates = append(candidates, seg)
		}
	}
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].ID() < candidates[j].ID()
	})

	segmentsToDelete := 0

	segmentsAboveMin := currentSegments - wl.minSegmentsToRetain
	if segmentsAboveMin <= 0 {
		return
	}

	if wl.maxSegmentsToRetain > 0 && currentSegments > wl.maxSegmentsToRetain {
		segmentsToDelete = currentSegments - wl.maxSegmentsToRetain
	} else if wl.segmentMaxAge > 0 {
		now := time.Now().UnixNano()
		for _, seg := range candidates {
			if now-seg.GetLastModifiedAt() >= wl.segmentMaxAge.Nanoseconds() {
				segmentsToDelete++
			}
		}
	}

	if segmentsToDelete == 0 {
		return
	}
	if segmentsToDelete > segmentsAboveMin {
		segmentsToDelete = segmentsAboveMin
	}

	for _, seg := range candidates {
		if segmentsToDelete <= 0 {
			break
		}
		if _, alreadyQueued := wl.pendingDeletion[seg.ID()]; !alreadyQueued {
			wl.pendingDeletion[seg.ID()] = seg
		}
		segmentsToDelete--
	}
}

func (wl *WALog) QueuedSegmentsForDeletion() map[SegmentID]*Segment {
	wl.deletionMu.Lock()
	defer wl.deletionMu.Unlock()

	segmentsCopy := make(map[SegmentID]*Segment, len(wl.pendingDeletion))
	for id, seg := range wl.pendingDeletion {
		segmentsCopy[id] = seg
	}
	return segmentsCopy
}

// CleanupStalePendingSegments scans pendingDeletion and segments maps.
// If a segment's file no longer exists on disk, it removes those entries from both maps.
func (wl *WALog) CleanupStalePendingSegments() {
	wl.deletionMu.Lock()
	defer wl.deletionMu.Unlock()
	wl.writeMu.Lock()
	defer wl.writeMu.Unlock()
	if wl.RecoveryError() != nil {
		return
	}
	removedIDs := make(map[SegmentID]struct{})
	for id, seg := range wl.pendingDeletion {
		if _, err := os.Stat(seg.path); os.IsNotExist(err) {
			removedIDs[id] = struct{}{}
		}
	}
	for id := range removedIDs {
		delete(wl.segments, id)
		delete(wl.pendingDeletion, id)
	}
	wl.snapshotSegments()
	wl.recomputeBounds()
}

// Selection only queues candidates. Perform deletion under the WAL lock, after
// checking the predicate and references, so no deferred deletion can later remove
// a segment that has since been unsealed and reused as a truncation target.
//
// Retention only trims a prefix: segments go oldest first, and the first one
// that cannot go yet (predicate, pinned by a reader, not sealed) stops the
// pass. Deleting past it would leave a hole that readers cannot cross.
func (wl *WALog) cleanPendingSegments(canDeleteFn func(SegmentID) bool) {
	wl.deletionMu.Lock()
	defer wl.deletionMu.Unlock()
	// A removal that failed part way goes first: its file may still be on
	// disk, and deleting a younger file before it would leave a hole there.
	if wl.unlinking != nil && !wl.finishRemoval(wl.unlinking) {
		return
	}
	ids := make([]SegmentID, 0, len(wl.pendingDeletion))
	for id := range wl.pendingDeletion {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	for _, id := range ids {
		if canDeleteFn == nil || !canDeleteFn(id) {
			return
		}
		seg, ok := wl.unpublishOldestPending(id)
		if !ok {
			return
		}
		if seg == nil {
			continue
		}
		if segmentUnpublishedHook != nil {
			segmentUnpublishedHook(seg)
		}
		if !wl.finishRemoval(seg) {
			return
		}
	}
}

// segmentUnpublishedHook is set in tests to run after the cleaner has removed
// a segment from the WAL's view and before it closes the segment.
var segmentUnpublishedHook func(*Segment)

// unpublishOldestPending removes a queued segment from wl.segments and the
// snapshots if it is still the oldest one and unpinned. It returns the segment
// to finish removing (nil for a stale queue entry) and whether the pass may
// continue.
func (wl *WALog) unpublishOldestPending(id SegmentID) (*Segment, bool) {
	wl.writeMu.Lock()
	defer wl.writeMu.Unlock()
	seg := wl.pendingDeletion[id]
	if wl.segments[id] != seg {
		// Already gone, or the id now names another segment: drop the entry.
		delete(wl.pendingDeletion, id)
		return nil, true
	}
	oldest := *wl.segmentSnapshot.Load()
	if wl.RecoveryError() != nil || len(oldest) == 0 || oldest[0] != seg ||
		seg == wl.currentSegment || !seg.IsSealed() || seg.refCount.Load() != 0 {
		return nil, false
	}
	delete(wl.segments, id)
	delete(wl.pendingDeletion, id)
	wl.snapshotSegments()
	wl.recomputeBounds()
	return seg, true
}

// finishRemoval closes an unpublished segment, then deletes its file and syncs
// the directory. It runs without writeMu: a reader that pinned the segment
// before it was unpublished makes Close wait, and that must delay only the
// cleaner, never writers. It requires deletionMu until the file is gone:
// removals must reach disk oldest first, and Truncate(0) recreates segment 1
// at the same path. A crash before the unlink brings the segment back as the
// oldest one, which retention removes again.
func (wl *WALog) finishRemoval(seg *Segment) bool {
	wl.unlinking = seg
	if err := seg.Remove(); err != nil {
		slog.Error("[walfs]", "message", "failed to remove pending segment", "segment_id", seg.ID(), "error", err)
		return false
	}
	wl.unlinking = nil
	return true
}

// https://man7.org/linux/man-pages/man2/fsync.2.html
// Calling fsync() does not necessarily ensure that the entry in the
// directory containing the file has also reached disk.  For that an
// explicit fsync() on a file descriptor for the directory is also
// needed.
func syncDir(dir string) error {
	df, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer df.Close()
	return df.Sync()
}

// ReaderOption configures a Reader.
type ReaderOption func(*Reader)

// WithDecoder sets a custom decoder for the reader.
// When set, NextRecord() will use this decoder to convert raw bytes to decoded data.
func WithDecoder(decoder RecordDecoder) ReaderOption {
	return func(r *Reader) {
		r.decoder = decoder
	}
}

// WithDurableOnly makes the reader stop at each segment's synced offset, so it
// never returns a record a crash could still lose. At the synced offset of an
// unsealed segment Next returns ErrNoNewData; use SyncNotify to wait for more.
func WithDurableOnly() ReaderOption {
	return func(r *Reader) {
		r.durableOnly = true
	}
}

// Reader represents a high-level sequential reader over a WALog.
// It reads across all available WAL segments in order, automatically
// advancing from one segment to the next.
// Reader is not safe for concurrent use.
type Reader struct {
	wal      *WALog
	segments []*Segment
	// index in segments
	segmentIndex  int
	currentReader *SegmentReader
	startOffset   int64
	decoder       RecordDecoder
	durableOnly   bool
}

// NewReader returns a new Reader that sequentially reads all segments in the WALog,
// starting from the beginning (lowest SegmentID).
func (wl *WALog) NewReader(opts ...ReaderOption) *Reader {
	segments := *wl.segmentSnapshot.Load()

	r := &Reader{
		wal:           wl,
		segments:      segments,
		currentReader: nil,
		decoder:       NoopDecoder{},
	}

	for _, opt := range opts {
		opt(r)
	}

	return r
}

// Close closes all segment readers to release their references.
// IMPORTANT: This method MUST be called after the Reader is no longer needed.
func (r *Reader) Close() {
	if r.currentReader != nil {
		r.currentReader.Close()
	}
}

// Next returns the next available WAL record data and its current position.
// IMPORTANT: The returned `[]byte` is a slice of a memory-mapped file, so data must not be retained or modified.
// If the data needs to be used beyond the lifetime of the segment, the caller MUST copy it.
// When readerCommitCheck is enabled on the WALog, returns ErrNoNewData if the reader
// has reached the committed boundary.
func (r *Reader) Next() ([]byte, RecordPosition, error) {
	if r.wal != nil {
		if err := r.wal.RecoveryError(); err != nil {
			return nil, NilRecordPosition, err
		}
	}
	for {
		// no current segment reader, it advances to the next segment in r.segments until all are exhausted.
		if r.currentReader == nil {
			if r.segmentIndex >= len(r.segments) {
				return nil, NilRecordPosition, io.EOF
			}
			seg := r.segments[r.segmentIndex]
			reader := seg.NewReader()
			if reader == nil {
				// Skipping would silently drop every record in this segment.
				return nil, NilRecordPosition, fmt.Errorf("%w: segment %d", ErrSegmentUnavailable, seg.ID())
			}
			r.segmentIndex++
			reader.durableOnly = r.durableOnly
			// make sure to advance to correct offset
			if r.segmentIndex == 1 && r.startOffset > segmentHeaderSize {
				reader.readOffset = r.startOffset
			}
			r.currentReader = reader
		}

		// Check committed boundary before reading.
		// If readerCommitCheck is enabled and we're at or beyond the committed position,
		// return ErrNoNewData without advancing.
		if r.wal != nil && r.wal.readerCommitCheck {
			if r.isAtOrBeyondCommitted() {
				return nil, NilRecordPosition, ErrNoNewData
			}
		}

		reader := r.currentReader
		data, pos, err := reader.Next()
		if err == nil {
			decoded, decErr := r.decoder.Decode(data)
			if decErr != nil {
				return nil, pos, decErr
			}
			return decoded, pos, nil
		}
		// the current segment is exhausted, moves to the next segment.
		if errors.Is(err, io.EOF) {
			reader.Close()
			r.currentReader = nil
			continue
		}
		return nil, NilRecordPosition, err
	}
}

// isAtOrBeyondCommitted checks if the reader's current position is at or beyond
// the committed position. Returns true if reader should not advance further.
func (r *Reader) isAtOrBeyondCommitted() bool {
	committed := r.wal.committedPos.Load()
	if committed == nil {
		// No committed position yet - nothing to read
		return true
	}

	// Get the current read position
	// current segment (segmentIndex was already incremented)
	seg := r.segments[r.segmentIndex-1]
	nextPos := RecordPosition{
		SegmentID: seg.ID(),
		Offset:    r.currentReader.readOffset,
	}

	// Reader is beyond committed if:
	// - segment ID > committed segment ID, OR
	// - same segment but offset > committed offset
	if nextPos.SegmentID > committed.SegmentID {
		return true
	}
	if nextPos.SegmentID == committed.SegmentID && nextPos.Offset > committed.Offset {
		return true
	}
	return false
}

// SeekNext advances the reader by one record, discarding the data.
func (r *Reader) SeekNext() error {
	_, _, err := r.Next()
	return err
}

// LastRecordPosition returns the RecordPosition of the last successfully read entry.
func (r *Reader) LastRecordPosition() RecordPosition {
	return r.currentReader.LastRecordPosition()
}

// NewReaderAfter returns a reader that starts after the given RecordPosition.
// It first creates a reader from that position, then skips one record.
func (wl *WALog) NewReaderAfter(pos RecordPosition, opts ...ReaderOption) (*Reader, error) {
	reader, err := wl.NewReaderWithStart(pos, opts...)
	if err != nil {
		return nil, err
	}
	if err := reader.SeekNext(); err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return reader, nil
}

// NewReaderWithStart returns a new Reader that begins reading from the specified position.
// If SegmentID is 0, the reader will begin from the very start of the WAL.
func (wl *WALog) NewReaderWithStart(pos RecordPosition, opts ...ReaderOption) (*Reader, error) {
	if pos.SegmentID == 0 {
		return wl.NewReader(opts...), nil
	}

	segments := *wl.segmentSnapshot.Load()

	var (
		filtered     []*Segment
		segmentFound bool
		startOffset  int64 = segmentHeaderSize
	)

	for i := len(segments) - 1; i >= 0; i-- {
		seg := segments[i]
		if seg.ID() < pos.SegmentID {
			// we've gone past the matching segment; stop
			break
		}
		if seg.ID() == pos.SegmentID {
			segmentFound = true
			if pos.Offset > seg.GetSegmentSize() {
				return nil, ErrOffsetOutOfBounds
			}
			if pos.Offset > segmentHeaderSize {
				startOffset = pos.Offset
			}
		}
		// prepend to preserve ascending order
		filtered = append([]*Segment{seg}, filtered...)
	}

	if !segmentFound {
		return nil, ErrSegmentNotFound
	}

	r := &Reader{
		wal:           wl,
		segments:      filtered,
		startOffset:   startOffset,
		currentReader: nil,
		decoder:       NoopDecoder{},
	}

	for _, opt := range opts {
		opt(r)
	}

	return r, nil
}

// PositionForIndexWithBounds returns the RecordPosition for the given log index,
// returning typed errors for "not yet available" vs "truncated".
func (wl *WALog) PositionForIndexWithBounds(idx uint64) (RecordPosition, error) {
	if err := wl.RecoveryError(); err != nil {
		return NilRecordPosition, err
	}

	first, last := wl.GetBounds()
	if first == 0 && last == 0 {
		return NilRecordPosition, &LSNNotYetAvailableError{
			RequestedLSN:  idx,
			CurrentMaxLSN: 0,
		}
	}
	if idx > last {
		return NilRecordPosition, &LSNNotYetAvailableError{
			RequestedLSN:  idx,
			CurrentMaxLSN: last,
		}
	}
	if idx < first {
		return NilRecordPosition, &LSNTruncatedError{
			RequestedLSN:      idx,
			FirstAvailableLSN: first,
		}
	}

	pos, ok := wl.lookupIndex(idx)
	if !ok {
		return NilRecordPosition, fmt.Errorf(
			"log index %d not found (expected range [%d, %d])",
			idx, first, last,
		)
	}
	return pos, nil
}
