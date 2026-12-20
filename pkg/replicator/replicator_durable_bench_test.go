package replicator

import (
	"context"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ankur-anand/unisondb/dbkernel"
	"github.com/ankur-anand/unisondb/schemas/logrecord"
	v1 "github.com/ankur-anand/unisondb/schemas/proto/gen/go/unisondb/streamer/v1"
)

// BenchmarkReplicate_SyncedOnly measures replication, which ships only records
// synced to disk. Each op is one PutKV that every replicator must receive. Lag is measured from the start of the PutKV call to
// the replicator receiving the record. Write latency is the duration of each
// PutKV call, to show whether the syncs synced-only replicators request slow
// down writers.
//
//	go test ./pkg/replicator -run '^$' -bench SyncedOnly -benchtime 5000x
func BenchmarkReplicate_SyncedOnly(b *testing.B) {
	for _, pace := range []time.Duration{0, 200 * time.Microsecond} {
		for _, replicators := range []int{1, 4} {
			writer := "burst"
			if pace > 0 {
				writer = "paced" + pace.String()
			}
			name := fmt.Sprintf("writer=%s/replicators=%d", writer, replicators)
			b.Run(name, func(b *testing.B) {
				benchReplicate(b, pace, replicators)
			})
		}
	}
}

func benchReplicate(b *testing.B, pace time.Duration, replicators int) {
	cfg := dbkernel.NewDefaultEngineConfig()
	cfg.ArenaSize = 512 << 20
	cfg.WalConfig.AutoCleanup = false
	// The default interval; replicators also request syncs.
	cfg.WalConfig.SyncInterval = time.Second
	engine, err := dbkernel.NewStorageEngine(b.TempDir(), "bench_synced_only", cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer func() { _ = engine.Close(context.Background()) }()

	n := b.N
	// writeStart[lsn-1] is when the PutKV that produced lsn began. LSNs are
	// assigned in order by the single writer, starting at 1.
	writeStart := make([]atomic.Int64, n)
	writeLat := make([]time.Duration, n)
	lags := make([][]time.Duration, replicators)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var received sync.WaitGroup
	var stopped sync.WaitGroup
	for r := 0; r < replicators; r++ {
		lags[r] = make([]time.Duration, 0, n)
		rep := NewReplicator(engine, 32, 10*time.Millisecond, 0, fmt.Sprintf("bench-%d", r))
		ch := make(chan []*v1.WALRecord, 64)
		stopped.Add(1)
		go func() {
			defer stopped.Done()
			_ = rep.Replicate(ctx, ch)
		}()
		received.Add(1)
		go func(r int) {
			defer received.Done()
			for len(lags[r]) < n {
				select {
				case batch := <-ch:
					now := time.Now().UnixNano()
					for _, rec := range batch {
						lsn := logrecord.GetRootAsLogRecord(rec.Record, 0).Lsn()
						if lsn == 0 || lsn > uint64(n) {
							continue
						}
						lags[r] = append(lags[r], time.Duration(now-writeStart[lsn-1].Load()))
					}
					ReleaseRecords(batch)
				case <-ctx.Done():
					return
				}
			}
		}(r)
	}

	value := make([]byte, 256)
	b.ReportAllocs()
	b.ResetTimer()
	start := time.Now()
	next := start
	for i := 0; i < n; i++ {
		if pace > 0 {
			next = next.Add(pace)
			for time.Now().Before(next) {
			}
		}
		key := fmt.Appendf(nil, "key-%d", i)
		ws := time.Now()
		writeStart[i].Store(ws.UnixNano())
		if err := engine.PutKV(key, value); err != nil {
			b.Fatal(err)
		}
		writeLat[i] = time.Since(ws)
	}
	writeElapsed := time.Since(start)

	done := make(chan struct{})
	go func() { received.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(30 * time.Second):
		b.Fatal("replicators did not receive every record")
	}
	totalElapsed := time.Since(start)
	b.StopTimer()
	cancel()
	stopped.Wait()

	var all []time.Duration
	for _, l := range lags {
		all = append(all, l...)
	}
	slices.Sort(all)
	pct := func(p float64) float64 {
		return float64(all[int(float64(len(all)-1)*p)].Microseconds())
	}
	slices.Sort(writeLat)
	wpct := func(p float64) float64 {
		return float64(writeLat[int(float64(len(writeLat)-1)*p)].Nanoseconds())
	}
	b.ReportMetric(wpct(0.50), "write_p50_ns")
	b.ReportMetric(wpct(0.99), "write_p99_ns")
	b.ReportMetric(wpct(0.999), "write_p999_ns")
	b.ReportMetric(float64(writeLat[len(writeLat)-1].Microseconds()), "write_max_us")
	b.ReportMetric(pct(0.50), "lag_p50_us")
	b.ReportMetric(pct(0.99), "lag_p99_us")
	b.ReportMetric(float64(all[len(all)-1].Microseconds()), "lag_max_us")
	b.ReportMetric(float64(n)/writeElapsed.Seconds(), "writes/s")
	b.ReportMetric(float64(n)/totalElapsed.Seconds(), "replicated/s")
}
