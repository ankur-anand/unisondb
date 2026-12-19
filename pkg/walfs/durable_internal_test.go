package walfs

import (
	"io"
	"testing"

	"github.com/stretchr/testify/require"
)

// A sync that started before a truncation must not advance the synced offset
// when it finishes: its end may cover bytes the truncation cleared and that
// later appends rewrote without a sync.
func TestSegment_SyncOverlappingTruncateDoesNotAdvance(t *testing.T) {
	seg, err := OpenSegmentFile(t.TempDir(), ".wal", 1)
	require.NoError(t, err)
	defer seg.Close()

	for i := uint64(1); i <= 3; i++ {
		_, err := seg.Write([]byte("record"), i)
		require.NoError(t, err)
	}

	// A sync takes its epoch and end, then is overtaken by a truncation.
	epoch := seg.syncEpoch()
	staleEnd := seg.WriteOffset()

	require.NoError(t, seg.TruncateTo(1))
	truncated := seg.SyncedOffset()
	require.Less(t, truncated, staleEnd)

	// New, unsynced appends reach past the stale end.
	for i := uint64(2); i <= 4; i++ {
		_, err := seg.Write([]byte("record"), i)
		require.NoError(t, err)
	}
	require.Greater(t, seg.WriteOffset(), staleEnd)

	// The overtaken sync finishes.
	seg.markSynced(staleEnd, epoch)
	require.Equal(t, truncated, seg.SyncedOffset(), "stale sync advanced synced offset over unsynced appends")

	// A sync taken after the truncation still advances it.
	require.NoError(t, seg.Sync())
	require.Equal(t, seg.WriteOffset(), seg.SyncedOffset())
}

// A durable-only reader that reaches the synced offset of a sealed segment
// below its write offset must wait, not return EOF: EOF moves the reader to the
// next segment and would skip the unsynced records for good.
func TestSegmentReader_DurableOnlySealedBelowWriteOffsetWaits(t *testing.T) {
	seg, err := OpenSegmentFile(t.TempDir(), ".wal", 1)
	require.NoError(t, err)
	defer seg.Close()

	var positions []RecordPosition
	for i := uint64(1); i <= 3; i++ {
		pos, err := seg.Write([]byte("record"), i)
		require.NoError(t, err)
		positions = append(positions, pos)
	}
	require.NoError(t, seg.SealSegment())
	seg.MarkSealedInMemory()
	// Break the rule that sealing syncs everything: synced ends after record 1.
	seg.syncedOffset.Store(positions[1].Offset)

	r := seg.NewReader()
	require.NotNil(t, r)
	defer r.Close()
	r.durableOnly = true

	_, _, err = r.Next()
	require.NoError(t, err)
	_, _, err = r.Next()
	require.ErrorIs(t, err, ErrNoNewData)

	// Once synced, it reads the rest and then reaches EOF.
	seg.syncedOffset.Store(seg.WriteOffset())
	for i := 0; i < 2; i++ {
		_, _, err = r.Next()
		require.NoError(t, err)
	}
	_, _, err = r.Next()
	require.ErrorIs(t, err, io.EOF)
}
