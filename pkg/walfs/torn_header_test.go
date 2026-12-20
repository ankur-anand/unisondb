package walfs

import (
	"encoding/binary"
	"hash/crc32"
	"io"
	"os"
	"testing"

	"github.com/stretchr/testify/require"
)

// tamperHeader rewrites a closed segment file's header with fn, leaving the
// stored CRC as it was, as a flush that caught a header update half-done would.
func tamperHeader(t *testing.T, dir, ext string, id uint32, fn func(header []byte)) {
	t.Helper()
	path := SegmentFileName(dir, ext, id)
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	fn(data[:segmentHeaderSize])
	require.NoError(t, os.WriteFile(path, data, 0o644))
}

func requireHeaderValid(t *testing.T, seg *Segment) *SegmentHeader {
	t.Helper()
	meta, err := decodeSegmentHeader(seg.mmapData[:segmentHeaderSize])
	require.NoError(t, err, "header must be rebuilt with a valid CRC")
	return meta
}

func readSegmentRecords(t *testing.T, seg *Segment) []string {
	t.Helper()
	r := seg.NewReader()
	require.NotNil(t, r)
	defer r.Close()
	var out []string
	for {
		data, _, err := r.Next()
		if err == io.EOF || err == ErrNoNewData {
			return out
		}
		require.NoError(t, err)
		out = append(out, string(data))
	}
}

// An append's header update torn by a concurrent flush leaves new fields under
// the old CRC. The segment must still open, with every record, and a rebuilt
// header.
func TestOpenSegment_TornHeaderUnsealedRecovers(t *testing.T) {
	dir := t.TempDir()
	seg, err := OpenSegmentFile(dir, ".wal", 1)
	require.NoError(t, err)
	want := []string{"one", "two", "three"}
	for i, rec := range want {
		_, err := seg.Write([]byte(rec), uint64(i+1))
		require.NoError(t, err)
	}
	end := seg.WriteOffset()
	require.NoError(t, seg.Close())

	// Offset and count of a fourth append stored; CRC not yet.
	tamperHeader(t, dir, ".wal", 1, func(h []byte) {
		binary.LittleEndian.PutUint64(h[24:32], uint64(end+64))
		binary.LittleEndian.PutUint64(h[32:40], 4)
	})

	seg, err = OpenSegmentFile(dir, ".wal", 1)
	require.NoError(t, err)
	defer seg.Close()

	require.False(t, seg.IsSealed())
	require.Equal(t, end, seg.WriteOffset())
	require.Equal(t, want, readSegmentRecords(t, seg))
	meta := requireHeaderValid(t, seg)
	require.Equal(t, end, meta.WriteOffset)
	require.EqualValues(t, 3, meta.EntryCount)
	require.EqualValues(t, 1, meta.FirstLogIndex)

	// It accepts appends again.
	_, err = seg.Write([]byte("four"), 4)
	require.NoError(t, err)
}

// A seal whose header write is torn after the footer was synced must reopen as
// an unsealed segment: the same as a sealed header that never reached disk.
func TestOpenSegment_TornSealHeaderReopensUnsealed(t *testing.T) {
	dir := t.TempDir()
	seg, err := OpenSegmentFile(dir, ".wal", 1)
	require.NoError(t, err)
	want := []string{"one", "two"}
	for i, rec := range want {
		_, err := seg.Write([]byte(rec), uint64(i+1))
		require.NoError(t, err)
	}
	end := seg.WriteOffset()
	require.NoError(t, seg.SealSegment())
	require.NoError(t, seg.Close())

	// Sealed flag stored; CRC not yet.
	tamperHeader(t, dir, ".wal", 1, func(h []byte) {
		h[56] ^= 0xff
	})

	seg, err = OpenSegmentFile(dir, ".wal", 1)
	require.NoError(t, err)
	defer seg.Close()

	require.False(t, seg.IsSealed())
	require.Equal(t, end, seg.WriteOffset())
	require.Equal(t, want, readSegmentRecords(t, seg))
	meta := requireHeaderValid(t, seg)
	require.False(t, IsSealed(meta.Flags))
	require.True(t, meta.Flags&FlagActive != 0)

	_, err = seg.Write([]byte("three"), 3)
	require.NoError(t, err)
}

// Fields written only at creation are not part of a torn update: if they are
// wrong as well, the file is corrupt or not a segment, and opening must fail.
func TestOpenSegment_HeaderCRCMismatchStillChecksStableFields(t *testing.T) {
	for name, corrupt := range map[string]func(h []byte){
		"magic":   func(h []byte) { h[0] ^= 0xff },
		"version": func(h []byte) { binary.LittleEndian.PutUint32(h[4:8], 999) },
	} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			seg, err := OpenSegmentFile(dir, ".wal", 1)
			require.NoError(t, err)
			_, err = seg.Write([]byte("one"), 1)
			require.NoError(t, err)
			require.NoError(t, seg.Close())

			tamperHeader(t, dir, ".wal", 1, corrupt)

			_, err = OpenSegmentFile(dir, ".wal", 1)
			require.Error(t, err)
		})
	}
}

// writeSegments writes indexed records to a WAL until it has at least three
// segments, and returns the records in order.
func writeSegments(t *testing.T, dir string) []string {
	t.Helper()
	wl, err := NewWALog(dir, ".wal", WithMaxSegmentSize(1024))
	require.NoError(t, err)
	var want []string
	payload := make([]byte, 100)
	for i := uint64(1); len(wl.Segments()) < 3; i++ {
		payload[0] = byte(i)
		_, err := wl.Write(payload, i)
		require.NoError(t, err)
		want = append(want, string(payload))
	}
	require.NoError(t, wl.Close())
	return want
}

func readWAL(t *testing.T, wl *WALog) []string {
	t.Helper()
	r := wl.NewReader()
	defer r.Close()
	var out []string
	for {
		data, _, err := r.Next()
		// The active segment ends with ErrNoNewData rather than EOF.
		if err == io.EOF || err == ErrNoNewData {
			return out
		}
		require.NoError(t, err)
		out = append(out, string(data))
	}
}

// A sealed middle segment with a torn header reopens unsealed, is sealed again
// by recovery, and the WAL keeps every record.
func TestWALog_TornHeaderMiddleSegmentRecovers(t *testing.T) {
	dir := t.TempDir()
	want := writeSegments(t, dir)

	tamperHeader(t, dir, ".wal", 2, func(h []byte) { h[56] ^= 0xff })

	wl, err := NewWALog(dir, ".wal", WithMaxSegmentSize(1024))
	require.NoError(t, err)
	defer wl.Close()

	require.Equal(t, want, readWAL(t, wl))
	first, last := wl.GetBounds()
	require.EqualValues(t, 1, first)
	require.EqualValues(t, len(want), last)
	require.True(t, wl.Segments()[2].IsSealed(), "recovery must seal it again")
	requireHeaderValid(t, wl.Segments()[2])
}

// When the header CRC no longer vouches for the first log index, it must
// continue the previous segment's indexes, and a mismatch must fail before the
// header is rebuilt.
func TestWALog_TornHeaderWrongFirstIndexFails(t *testing.T) {
	dir := t.TempDir()
	writeSegments(t, dir)

	path := SegmentFileName(dir, ".wal", 2)
	tamperHeader(t, dir, ".wal", 2, func(h []byte) {
		binary.LittleEndian.PutUint64(h[44:52], binary.LittleEndian.Uint64(h[44:52])+7)
	})
	before, err := os.ReadFile(path)
	require.NoError(t, err)

	_, err = NewWALog(dir, ".wal", WithMaxSegmentSize(1024))
	require.ErrorContains(t, err, "first log index")

	after, err := os.ReadFile(path)
	require.NoError(t, err)
	require.Equal(t, crc32.ChecksumIEEE(before[:segmentHeaderSize]), crc32.ChecksumIEEE(after[:segmentHeaderSize]),
		"the header must not be rebuilt when the first index does not match")
}
