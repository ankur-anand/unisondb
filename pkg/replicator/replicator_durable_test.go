package replicator

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/ankur-anand/unisondb/dbkernel"
	"github.com/ankur-anand/unisondb/schemas/logrecord"
	v1 "github.com/ankur-anand/unisondb/schemas/proto/gen/go/unisondb/streamer/v1"
	"github.com/stretchr/testify/require"
)

// newDurableEngine returns an engine whose interval sync never fires during a
// test, so only on-demand syncs make records durable.
func newDurableEngine(t *testing.T, namespace string) *dbkernel.Engine {
	t.Helper()
	cfg := dbkernel.NewDefaultEngineConfig()
	cfg.WalConfig.SyncInterval = time.Hour
	engine, err := dbkernel.NewStorageEngine(t.TempDir(), namespace, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, engine.Close(context.Background())) })
	return engine
}

// newSyncOnWriteEngine returns an engine that syncs every write, so each record
// is durable, and ready to ship, as soon as PutKV returns.
func newSyncOnWriteEngine(t *testing.T, namespace string) *dbkernel.Engine {
	t.Helper()
	cfg := dbkernel.NewDefaultEngineConfig()
	cfg.WalConfig.FSync = true
	engine, err := dbkernel.NewStorageEngine(t.TempDir(), namespace, cfg)
	require.NoError(t, err)
	t.Cleanup(func() { _ = engine.Close(context.Background()) })
	return engine
}

func TestReplicator_DurableOnlyDoesNotShipUnsynced(t *testing.T) {
	engine := newDurableEngine(t, "durable_unsynced")
	require.NoError(t, engine.PutKV([]byte("key"), []byte("value")))

	rep := NewReplicator(engine, 10, time.Second, 0, "durable-unsynced")
	t.Cleanup(func() {
		if rep.reader != nil {
			rep.reader.Close()
		}
	})

	recordsChan := make(chan []*v1.WALRecord, 1)
	require.ErrorIs(t, rep.replicateFromReader(context.Background(), recordsChan), dbkernel.ErrNoNewData)
	require.Empty(t, recordsChan, "an unsynced record must not be shipped")

	// Unsynced data exists, so the wait asks for a sync. The wait can return
	// before the sync lands (after durableRetryInterval), so loop as Replicate
	// does: snapshot the wait, read, and wait only if nothing shipped. Taking
	// the snapshot before the read means a sync landing in between is not
	// missed.
	deadline := make(chan struct{})
	timer := time.AfterFunc(10*time.Second, func() { close(deadline) })
	defer timer.Stop()
	for {
		wait := engine.PrepareDurableWait()
		require.ErrorIs(t, rep.replicateFromReader(context.Background(), recordsChan), dbkernel.ErrNoNewData)
		if len(recordsChan) > 0 {
			break
		}
		require.NoError(t, engine.WaitForDurableOrDone(deadline, wait), "synced record was never shipped")
	}
	require.Len(t, recordsChan, 1)
	batch := <-recordsChan
	defer ReleaseRecords(batch)
	require.Len(t, batch, 1)
	require.Equal(t, uint64(1), logrecord.GetRootAsLogRecord(batch[0].Record, 0).Lsn())
}

func TestReplicator_DurableOnlyRequestsSync(t *testing.T) {
	engine := newDurableEngine(t, "durable_request_sync")

	rep := NewReplicator(engine, 1, 10*time.Millisecond, 0, "durable-request-sync")
	ctx, cancel := context.WithCancel(context.Background())
	recordsChan := make(chan []*v1.WALRecord, 16)
	done := make(chan error, 1)
	go func() { done <- rep.Replicate(ctx, recordsChan) }()
	t.Cleanup(func() {
		cancel()
		err := <-done
		require.True(t, err == nil || errors.Is(err, context.Canceled), "unexpected error: %v", err)
	})

	const n = 5
	for i := 0; i < n; i++ {
		require.NoError(t, engine.PutKV([]byte{byte('a' + i)}, []byte("value")))
	}

	var lsns []uint64
	deadline := time.After(5 * time.Second)
	for len(lsns) < n {
		select {
		case batch := <-recordsChan:
			for _, rec := range batch {
				lsns = append(lsns, logrecord.GetRootAsLogRecord(rec.Record, 0).Lsn())
			}
			ReleaseRecords(batch)
		case <-deadline:
			t.Fatalf("got %d of %d records; the replicator did not request a sync", len(lsns), n)
		}
	}
	require.Equal(t, []uint64{1, 2, 3, 4, 5}, lsns)
}
