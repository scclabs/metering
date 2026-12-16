/*
Copyright 2026 Taizeng Wu.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package sinks

import (
	"bytes"
	"compress/gzip"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/scclabs/metering/pkg/exporter"
)

const (
	spillMagic       = "MWAL"
	spillFileExt     = ".wal"
	spillDirPerm     = 0o700
	spillFilePerm    = 0o600
	spillHeaderLen   = 12 // 4-byte magic + 4-byte entry count + 4-byte CRC32
	maxSpillSegments = 1024
)

// SpillEntry is one durable record persisted in the local spillover WAL.
// Done records sink names that already acknowledged this record so multi-sink replays never
// re-deliver to healthy sinks (ROB-03).
type SpillEntry struct {
	Meter  string                `json:"meter"`
	Record exporter.ExportRecord `json:"record"`
	Done   []string              `json:"done,omitempty"`
}

// SpillBatch pairs one WAL segment filename with its decoded entries for two-phase Peek/Ack replay.
type SpillBatch struct {
	Segment string
	Entries []SpillEntry
}

type spillSegMeta struct {
	name  string
	size  int64
	count int
}

// SpilloverWAL is a bounded, crash-safe, os.Root-sandboxed FIFO disk buffer for export batches
// with two-phase PeekOldest + Ack durability semantics (ADD-03, ROB-03).
type SpilloverWAL struct {
	dir      string
	maxBytes int64
	onDrop   func(count int)

	mu       sync.Mutex
	seq      atomic.Uint64
	bytes    atomic.Int64
	dropped  atomic.Int64
	segments []spillSegMeta
}

// NewSpilloverWAL initializes a bounded spillover WAL inside dir.
// When maxBytes <= 0 or dir is empty, nil is returned (spillover disabled).
func NewSpilloverWAL(dir string, maxBytes int64, onDrop func(count int)) (*SpilloverWAL, error) {
	dir = strings.TrimSpace(dir)
	if dir == "" || maxBytes <= 0 {
		return nil, nil
	}
	// SEC-02: Refuse pre-existing symlink paths before creating or opening the WAL directory.
	if st, err := os.Lstat(dir); err == nil {
		if st.Mode()&os.ModeSymlink != 0 {
			return nil, errors.New("spillover WAL directory must not be a symlink")
		}
		if !st.IsDir() {
			return nil, errors.New("spillover WAL path is not a directory")
		}
	}
	if err := os.MkdirAll(dir, spillDirPerm); err != nil {
		return nil, fmt.Errorf("create spillover dir: %w", err)
	}
	w := &SpilloverWAL{dir: dir, maxBytes: maxBytes, onDrop: onDrop}
	if err := w.scanInitial(); err != nil {
		return nil, err
	}
	return w, nil
}

// Bytes returns the approximate disk bytes currently occupied by pending WAL segments.
func (w *SpilloverWAL) Bytes() int64 {
	if w == nil {
		return 0
	}
	return w.bytes.Load()
}

// Dropped returns the cumulative count of dropped entries due to maxBytes/maxSpillSegments enforcement.
func (w *SpilloverWAL) Dropped() int64 {
	if w == nil {
		return 0
	}
	return w.dropped.Load()
}

// Append writes a batch of SpillEntries as one atomic, CRC32-verified, gzip-compressed WAL segment.
// Encoding and compression run outside w.mu so writers do not block readers.
func (w *SpilloverWAL) Append(entries []SpillEntry) error {
	if w == nil || len(entries) == 0 {
		return nil
	}
	raw, err := encodeSpillSegment(entries)
	if err != nil {
		return err
	}

	w.mu.Lock()
	defer w.mu.Unlock()

	if int64(len(raw)) > w.maxBytes {
		w.recordDrop(len(entries))
		return errors.New("spill segment exceeds max spillover bytes")
	}

	root, err := os.OpenRoot(w.dir)
	if err != nil {
		return fmt.Errorf("open spill root: %w", err)
	}
	defer func() { _ = root.Close() }()

	// Evict oldest segments until both byte cap and inode cap are satisfied.
	for len(w.segments) > 0 && (w.bytes.Load()+int64(len(raw)) > w.maxBytes || len(w.segments) >= maxSpillSegments) {
		oldest := w.segments[0]
		if rmErr := root.Remove(oldest.name); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			return fmt.Errorf("evict spill segment %q: %w", oldest.name, rmErr)
		}
		w.segments = w.segments[1:]
		w.subBytes(oldest.size)
		w.recordDrop(max(oldest.count, 1))
	}

	seq := w.seq.Add(1)
	// Sequence-first naming guarantees strict FIFO ordering even if NTP steps the wall clock backwards.
	name := fmt.Sprintf("%016d-%020d%s", seq, time.Now().UTC().UnixNano(), spillFileExt)
	if err := writeFileAtomicallyPerm(root, name, raw, spillFilePerm); err != nil {
		return fmt.Errorf("write spill segment: %w", err)
	}
	size := int64(len(raw))
	w.segments = append(w.segments, spillSegMeta{name: name, size: size, count: len(entries)})
	w.bytes.Add(size)
	return nil
}

// PeekOldest reads up to maxSegments oldest valid WAL segments WITHOUT deleting them (two-phase
// durability: call Ack once downstream export succeeds). Unreadable or corrupt poison-pill segments
// are removed and skipped so replay never deadlocks (ROB-03).
func (w *SpilloverWAL) PeekOldest(maxSegments int) ([]SpillBatch, error) {
	if w == nil || maxSegments <= 0 {
		return nil, nil
	}
	type rawSeg struct {
		name string
		data []byte
	}

	w.mu.Lock()
	if len(w.segments) == 0 {
		w.mu.Unlock()
		return nil, nil
	}
	root, err := os.OpenRoot(w.dir)
	if err != nil {
		w.mu.Unlock()
		return nil, fmt.Errorf("open spill root: %w", err)
	}

	var fetched []rawSeg
	var dropNames []string
	limit := min(len(w.segments), maxSegments)
	for i := 0; i < len(w.segments) && len(fetched) < limit; i++ {
		seg := w.segments[i]
		f, openErr := root.Open(seg.name)
		if openErr != nil {
			// Remove unopenable poison-pill entry from disk & metadata so replay never stalls.
			_ = root.Remove(seg.name)
			dropNames = append(dropNames, seg.name)
			continue
		}
		data, readErr := io.ReadAll(f)
		_ = f.Close()
		if readErr != nil {
			_ = root.Remove(seg.name)
			dropNames = append(dropNames, seg.name)
			continue
		}
		fetched = append(fetched, rawSeg{name: seg.name, data: data})
	}
	w.removeMetaLocked(dropNames)
	_ = root.Close()
	w.mu.Unlock()

	if len(fetched) == 0 {
		return nil, nil
	}

	// Decode gzip + JSON outside w.mu.
	out := make([]SpillBatch, 0, len(fetched))
	var corrupt []string
	for _, r := range fetched {
		entries, decErr := decodeSpillSegment(r.data)
		if decErr != nil {
			corrupt = append(corrupt, r.name)
			continue
		}
		out = append(out, SpillBatch{Segment: r.name, Entries: entries})
	}
	if len(corrupt) > 0 {
		_ = w.Ack(corrupt)
	}
	return out, nil
}

// Ack durably deletes the named segments after downstream export has succeeded (ROB-03).
func (w *SpilloverWAL) Ack(segmentNames []string) error {
	if w == nil || len(segmentNames) == 0 {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	root, err := os.OpenRoot(w.dir)
	if err != nil {
		return fmt.Errorf("open spill root: %w", err)
	}
	defer func() { _ = root.Close() }()

	var removed []string
	var firstErr error
	for _, name := range segmentNames {
		if rmErr := root.Remove(name); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
			if firstErr == nil {
				firstErr = fmt.Errorf("remove spill segment %q: %w", name, rmErr)
			}
			continue
		}
		removed = append(removed, name)
	}
	w.removeMetaLocked(removed)
	return firstErr
}

func (w *SpilloverWAL) removeMetaLocked(names []string) {
	if len(names) == 0 {
		return
	}
	set := make(map[string]struct{}, len(names))
	for _, n := range names {
		set[n] = struct{}{}
	}
	kept := w.segments[:0]
	for _, seg := range w.segments {
		if _, rm := set[seg.name]; rm {
			w.subBytes(seg.size)
			continue
		}
		kept = append(kept, seg)
	}
	w.segments = kept
}

func (w *SpilloverWAL) subBytes(delta int64) {
	for {
		cur := w.bytes.Load()
		next := max(0, cur-delta)
		if w.bytes.CompareAndSwap(cur, next) {
			return
		}
	}
}

func (w *SpilloverWAL) recordDrop(n int) {
	if n <= 0 {
		return
	}
	w.dropped.Add(int64(n))
	if w.onDrop != nil {
		w.onDrop(n)
	}
}

func (w *SpilloverWAL) scanInitial() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	root, err := os.OpenRoot(w.dir)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()

	dirFile, err := root.Open(".")
	if err != nil {
		return err
	}
	entries, err := dirFile.ReadDir(-1)
	_ = dirFile.Close()
	if err != nil {
		return err
	}

	var names []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		n := e.Name()
		if strings.HasSuffix(n, ".tmp") {
			// Clean up orphan temp files from interrupted crashes.
			_ = root.Remove(n)
			continue
		}
		if strings.HasSuffix(n, spillFileExt) {
			names = append(names, n)
		}
	}
	slices.Sort(names)

	var total int64
	var maxSeq uint64
	segs := make([]spillSegMeta, 0, len(names))
	for _, name := range names {
		st, statErr := root.Stat(name)
		if statErr != nil {
			continue
		}
		count := readSegmentEntryCount(root, name)
		segs = append(segs, spillSegMeta{name: name, size: st.Size(), count: max(count, 1)})
		total += st.Size()
		if s := parseSegmentSeq(name); s > maxSeq {
			maxSeq = s
		}
	}
	w.segments = segs
	w.bytes.Store(total)
	w.seq.Store(maxSeq)
	return nil
}

func parseSegmentSeq(name string) uint64 {
	prefix, _, ok := strings.Cut(name, "-")
	if !ok {
		return 0
	}
	v, err := strconv.ParseUint(prefix, 10, 64)
	if err != nil {
		return 0
	}
	return v
}

func readSegmentEntryCount(root *os.Root, name string) int {
	f, err := root.Open(name)
	if err != nil {
		return 1
	}
	defer func() { _ = f.Close() }()
	var hdr [spillHeaderLen]byte
	if _, err := io.ReadFull(f, hdr[:]); err != nil {
		return 1
	}
	if string(hdr[:4]) != spillMagic {
		return 1
	}
	return int(binary.BigEndian.Uint32(hdr[4:8]))
}

func encodeSpillSegment(entries []SpillEntry) ([]byte, error) {
	gzBuf := exporter.GetChunkBuffer()
	defer exporter.PutChunkBuffer(gzBuf)

	zw := borrowGzipWriter(gzBuf)
	var scratch []byte
	for i := range entries {
		scratch = appendSpillEntryJSON(scratch[:0], entries[i])
		scratch = append(scratch, '\n')
		if _, err := zw.Write(scratch); err != nil {
			releaseGzipWriter(zw)
			return nil, fmt.Errorf("encode spill entry: %w", err)
		}
	}
	if err := zw.Close(); err != nil {
		releaseGzipWriter(zw)
		return nil, fmt.Errorf("close spill gzip: %w", err)
	}
	releaseGzipWriter(zw)

	payload := gzBuf.Bytes()
	out := make([]byte, spillHeaderLen+len(payload))
	copy(out[:4], spillMagic)
	binary.BigEndian.PutUint32(out[4:8], uint32(len(entries)))
	binary.BigEndian.PutUint32(out[8:12], crc32.ChecksumIEEE(payload))
	copy(out[12:], payload)
	return out, nil
}

func appendSpillEntryJSON(dst []byte, e SpillEntry) []byte {
	dst = append(dst, `{"meter":`...)
	dst = exporter.AppendJSONString(dst, e.Meter)
	dst = append(dst, `,"record":`...)
	dst = e.Record.AppendJSON(dst)
	if len(e.Done) > 0 {
		dst = append(dst, `,"done":[`...)
		for i, s := range e.Done {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = exporter.AppendJSONString(dst, s)
		}
		dst = append(dst, ']')
	}
	dst = append(dst, '}')
	return dst
}

func decodeSpillSegment(raw []byte) ([]SpillEntry, error) {
	if len(raw) < spillHeaderLen || string(raw[:4]) != spillMagic {
		return nil, errors.New("invalid spill segment header")
	}
	expectedCount := int(binary.BigEndian.Uint32(raw[4:8]))
	wantCRC := binary.BigEndian.Uint32(raw[8:12])
	payload := raw[12:]
	if crc32.ChecksumIEEE(payload) != wantCRC {
		return nil, errors.New("spill segment CRC mismatch")
	}
	gr, err := gzip.NewReader(bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	defer func() { _ = gr.Close() }()
	entries := make([]SpillEntry, 0, min(expectedCount, 1024))
	dec := json.NewDecoder(gr)
	for {
		var e SpillEntry
		if err := dec.Decode(&e); err != nil {
			if errors.Is(err, io.EOF) {
				break
			}
			return nil, err
		}
		entries = append(entries, e)
	}
	return entries, nil
}
