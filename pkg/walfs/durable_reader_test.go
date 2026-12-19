package walfs_test

import (
	"testing"
	"time"

	"github.com/ankur-anand/unisondb/pkg/walfs"
	"github.com/stretchr/testify/require"
)

func readAll(t *testing.T, r *walfs.Reader) ([][]byte, error) {
	t.Helper()
	var out [][]byte
	for {
		data, _, err := r.Next()
		if err != nil {
			return out, err
		}
		out = append(out, append([]byte(nil), data...))
	}
}

func TestSegment_SyncedOffsetAdvancesOnSync(t *testing.T) {
	seg, err := walfs.OpenSegmentFile(t.TempDir(), ".wal", 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = seg.Close() })

	start := seg.SyncedOffset()
	require.Equal(t, seg.WriteOffset(), start)

	_, err = seg.Write([]byte("a"), 1)
	require.NoError(t, err)
	require.Equal(t, start, seg.SyncedOffset(), "a write alone must not count as synced")

	require.NoError(t, seg.Sync())
	require.Equal(t, seg.WriteOffset(), seg.SyncedOffset())

	_, err = seg.Write([]byte("b"), 2)
	require.NoError(t, err)
	require.NoError(t, seg.MSync())
	require.Equal(t, seg.WriteOffset(), seg.SyncedOffset())
}

func TestSegment_SyncedOffsetAdvancesOnMsyncOnWrite(t *testing.T) {
	seg, err := walfs.OpenSegmentFile(t.TempDir(), ".wal", 1, walfs.WithSyncOption(walfs.MsyncOnWrite))
	require.NoError(t, err)
	t.Cleanup(func() { _ = seg.Close() })

	_, err = seg.Write([]byte("a"), 1)
	require.NoError(t, err)
	require.Equal(t, seg.WriteOffset(), seg.SyncedOffset())

	_, _, err = seg.WriteBatch([][]byte{[]byte("b"), []byte("c")}, []uint64{2, 3})
	require.NoError(t, err)
	require.Equal(t, seg.WriteOffset(), seg.SyncedOffset())
}

func TestSegment_TruncateLowersSyncedOffset(t *testing.T) {
	seg, err := walfs.OpenSegmentFile(t.TempDir(), ".wal", 1)
	require.NoError(t, err)
	t.Cleanup(func() { _ = seg.Close() })

	for i := uint64(1); i <= 3; i++ {
		_, err = seg.Write([]byte("rec"), i)
		require.NoError(t, err)
	}
	require.NoError(t, seg.Sync())
	before := seg.SyncedOffset()

	require.NoError(t, seg.TruncateTo(1))
	require.Less(t, seg.SyncedOffset(), before)
	require.Equal(t, seg.WriteOffset(), seg.SyncedOffset())
}

func TestWALog_DurableReaderStopsAtSyncedOffset(t *testing.T) {
	wl, err := walfs.NewWALog(t.TempDir(), ".wal")
	require.NoError(t, err)
	t.Cleanup(func() { _ = wl.Close() })

	for i := uint64(1); i <= 3; i++ {
		_, err = wl.Write([]byte{byte(i)}, i)
		require.NoError(t, err)
	}
	require.True(t, wl.HasUnsynced())

	plain := wl.NewReader()
	got, err := readAll(t, plain)
	plain.Close()
	require.ErrorIs(t, err, walfs.ErrNoNewData)
	require.Len(t, got, 3, "a plain reader sees unsynced records")

	durable := wl.NewReader(walfs.WithDurableOnly())
	t.Cleanup(durable.Close)
	got, err = readAll(t, durable)
	require.ErrorIs(t, err, walfs.ErrNoNewData)
	require.Empty(t, got, "a durable reader must not see unsynced records")

	notify := wl.SyncNotify()
	require.NoError(t, wl.Sync())
	select {
	case <-notify:
	default:
		t.Fatal("sync did not close the notification channel")
	}
	require.False(t, wl.HasUnsynced())

	got, err = readAll(t, durable)
	require.ErrorIs(t, err, walfs.ErrNoNewData)
	require.Equal(t, [][]byte{{1}, {2}, {3}}, got)

	_, err = wl.Write([]byte{4}, 4)
	require.NoError(t, err)
	got, err = readAll(t, durable)
	require.ErrorIs(t, err, walfs.ErrNoNewData)
	require.Empty(t, got)
}

func TestWALog_DurableReaderCrossesSealedSegments(t *testing.T) {
	wl, err := walfs.NewWALog(t.TempDir(), ".wal")
	require.NoError(t, err)
	t.Cleanup(func() { _ = wl.Close() })

	_, err = wl.Write([]byte{1}, 1)
	require.NoError(t, err)
	_, err = wl.Write([]byte{2}, 2)
	require.NoError(t, err)
	// Sealing syncs the segment, so its records are durable.
	require.NoError(t, wl.RotateSegment())
	_, err = wl.Write([]byte{3}, 3)
	require.NoError(t, err)

	durable := wl.NewReader(walfs.WithDurableOnly())
	t.Cleanup(durable.Close)
	got, err := readAll(t, durable)
	require.ErrorIs(t, err, walfs.ErrNoNewData)
	require.Equal(t, [][]byte{{1}, {2}}, got)

	require.NoError(t, wl.Sync())
	got, err = readAll(t, durable)
	require.ErrorIs(t, err, walfs.ErrNoNewData)
	require.Equal(t, [][]byte{{3}}, got)
}

func TestWALog_DurableReaderSeesRecoveredRecords(t *testing.T) {
	dir := t.TempDir()
	wl, err := walfs.NewWALog(dir, ".wal")
	require.NoError(t, err)
	for i := uint64(1); i <= 3; i++ {
		_, err = wl.Write([]byte{byte(i)}, i)
		require.NoError(t, err)
	}
	require.NoError(t, wl.Close())

	wl, err = walfs.NewWALog(dir, ".wal")
	require.NoError(t, err)
	t.Cleanup(func() { _ = wl.Close() })
	require.False(t, wl.HasUnsynced(), "recovery syncs the reopened segment")

	durable := wl.NewReader(walfs.WithDurableOnly())
	t.Cleanup(durable.Close)
	got, err := readAll(t, durable)
	require.ErrorIs(t, err, walfs.ErrNoNewData)
	require.Equal(t, [][]byte{{1}, {2}, {3}}, got)
}

func TestWALog_DurableReaderFromStartPosition(t *testing.T) {
	wl, err := walfs.NewWALog(t.TempDir(), ".wal")
	require.NoError(t, err)
	t.Cleanup(func() { _ = wl.Close() })

	var positions []walfs.RecordPosition
	for i := uint64(1); i <= 3; i++ {
		pos, err := wl.Write([]byte{byte(i)}, i)
		require.NoError(t, err)
		positions = append(positions, pos)
	}

	durable, err := wl.NewReaderWithStart(positions[1], walfs.WithDurableOnly())
	require.NoError(t, err)
	t.Cleanup(durable.Close)
	_, _, err = durable.Next()
	require.ErrorIs(t, err, walfs.ErrNoNewData)

	require.NoError(t, wl.Sync())
	got, err := readAll(t, durable)
	require.ErrorIs(t, err, walfs.ErrNoNewData)
	require.Equal(t, [][]byte{{2}, {3}}, got)
}

func TestWALog_SyncNotifyWakesWaiter(t *testing.T) {
	wl, err := walfs.NewWALog(t.TempDir(), ".wal")
	require.NoError(t, err)
	t.Cleanup(func() { _ = wl.Close() })

	notify := wl.SyncNotify()
	_, err = wl.Write([]byte{1}, 1)
	require.NoError(t, err)

	go func() { _ = wl.Sync() }()
	select {
	case <-notify:
	case <-time.After(5 * time.Second):
		t.Fatal("sync did not wake the waiter")
	}

	// A sync that makes nothing new durable does not notify.
	notify = wl.SyncNotify()
	require.NoError(t, wl.Sync())
	select {
	case <-notify:
		t.Fatal("a sync with nothing new must not notify")
	default:
	}
}
