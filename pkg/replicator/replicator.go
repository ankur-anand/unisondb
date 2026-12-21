package replicator

import (
	"context"
	"errors"
	"io"
	"sync"
	"time"

	"github.com/ankur-anand/unisondb/dbkernel"
	"github.com/ankur-anand/unisondb/schemas/logrecord"
	v1 "github.com/ankur-anand/unisondb/schemas/proto/gen/go/unisondb/streamer/v1"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	mKeyActiveReplicator = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Namespace: "unisondb",
		Subsystem: "replicator",
		Name:      "active",
	},
		[]string{"namespace", "replicator_engine"})

	mKeyReplicatorRecordsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Namespace: "unisondb",
		Subsystem: "replicator",
		Name:      "records_total",
		Help:      "Total number of WAL records processed",
	}, []string{"namespace", "replicator_engine"})
)

// Replicator replicates from the engine and send batched wal records,
// as configured or if timeout expires.
type Replicator struct {
	engine           *dbkernel.Engine
	batchSize        int
	batchDuration    time.Duration
	lastOffset       dbkernel.Offset
	lastLSN          uint64
	replicatorEngine string
	reader           *dbkernel.Reader
	ctxDone          chan struct{}
	namespace        string
}

// NewReplicator returns an initialized Replicator that uses LSN-based replication.
func NewReplicator(e *dbkernel.Engine, batchSize int,
	batchDuration time.Duration,
	startLSN uint64, replicatorEngine string) *Replicator {
	return &Replicator{
		engine:           e,
		batchSize:        batchSize,
		batchDuration:    batchDuration,
		lastLSN:          startLSN,
		replicatorEngine: replicatorEngine,
		ctxDone:          make(chan struct{}),
		namespace:        e.Namespace(),
	}
}

// Replicate reads wal record from the underlying engine,
// and sends the WalRecords when batchSize/maxBatchDuration is reached.
func (r *Replicator) Replicate(ctx context.Context, recordsChan chan<- []*v1.WALRecord) error {
	namespace := r.engine.Namespace()
	mKeyActiveReplicator.WithLabelValues(namespace, r.replicatorEngine).Inc()
	defer mKeyActiveReplicator.WithLabelValues(namespace, r.replicatorEngine).Dec()

	// Start A Goroutine that will monitor the ctx check
	// If it happens it will close the reader first if any.
	once := sync.Once{}
	closeChannel := func() {
		once.Do(func() {
			close(r.ctxDone)
		})
	}
	go func() {
		<-ctx.Done()
		closeChannel()
	}()

	// just being safe.
	defer func() {
		closeChannel()
		if r.reader != nil {
			r.reader.Close()
		}
	}()

	for {
		if ctx.Err() != nil {
			closeChannel()
			if r.reader != nil {
				r.reader.Close()
			}
			return ctx.Err()
		}

		// Taken before reading, so a sync that lands while reading still wakes the wait.
		durableWait := r.engine.PrepareDurableWait()

		err := r.replicateFromReader(ctx, recordsChan)
		if err != nil && !errors.Is(err, io.EOF) && !errors.Is(err, dbkernel.ErrNoNewData) {
			return err
		}

		err = r.engine.WaitForDurableOrDone(r.ctxDone, durableWait)
		if err != nil && !errors.Is(err, dbkernel.ErrWaitTimeoutExceeded) {
			if r.reader != nil {
				r.reader.Close()
			}
			return err
		}
	}
}

// replicateFromReader reads the underlying wal until an err is encountered.
func (r *Replicator) replicateFromReader(_ context.Context, recordsChan chan<- []*v1.WALRecord) error {
	batch := make([]*v1.WALRecord, 0, r.batchSize)
	sendFunc := func() error {
		if len(batch) > 0 {
			out := batch
			select {
			case recordsChan <- out:
				mKeyReplicatorRecordsTotal.WithLabelValues(r.namespace, r.replicatorEngine).Add(float64(len(out)))
				batch = make([]*v1.WALRecord, 0, r.batchSize)
			case <-r.ctxDone:
				ReleaseRecords(out)
				batch = nil
				if r.reader != nil {
					r.reader.Close()
					r.reader = nil
				}
				return context.Canceled
			}
		}
		return nil
	}

	reader, err := r.getReader()
	if err != nil {
		return err
	}

	r.reader = reader
	for {
		value, pos, err := reader.Next()
		if err != nil {
			// irrespective of the error clear the batch
			if sendErr := sendFunc(); sendErr != nil {
				return sendErr
			}
			if errors.Is(err, io.EOF) {
				reader.Close()
				r.reader = nil
				break
			}

			return err
		}

		walRecord := acquireWalRecord()
		// Create a copy of the data. The original 'value' points to memory-mapped file content.
		// If the reader closes and unmaps the file before the async streamer sends this,
		// accessing 'value' would cause a SIGSEGV.
		dataCopy := make([]byte, len(value))
		copy(dataCopy, value)
		walRecord.Record = dataCopy
		decoded := logrecord.GetRootAsLogRecord(value, 0)
		r.lastLSN = decoded.Lsn()

		batch = append(batch, walRecord)
		r.lastOffset = pos
		if len(batch) >= r.batchSize {
			if err := sendFunc(); err != nil {
				return err
			}
		}
	}

	return nil
}

func (r *Replicator) getReader() (*dbkernel.Reader, error) {
	if r.reader != nil {
		return r.reader, nil
	}

	// Ship only records synced to disk: a replica must never hold a record a
	// crash of this node could lose, or the two histories fork. Not optional.
	reader, err := r.engine.NewReaderFromLSN(r.lastLSN, true, dbkernel.WithDurableOnly())
	if err != nil {
		return nil, err
	}

	if r.lastLSN != 0 {
		_, pos, err := reader.Next()
		if err != nil {
			reader.Close()
			return nil, err
		}
		// The skipped resume record still advances the position used to wait for appends.
		r.lastOffset = pos
	}
	return reader, nil
}
