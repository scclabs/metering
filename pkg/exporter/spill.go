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

package exporter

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
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	spillMagic       = "MWAL"
	spillFileExt     = ".wal"
	spillDirPerm     = 0o700
	spillFilePerm    = 0o600
	spillHeaderLen   = 8 // 4-byte magic + 4-byte CRC32
	maxSpillSegments = 1024
)

// SpillEntry is one durable record persisted in the local spillover WAL.
type SpillEntry struct {
	Meter  string       `json:"meter"`
	Record ExportRecord `json:"record"`
}

// SpilloverWAL is a bounded, crash-safe, os.Root-sandboxed FIFO disk buffer for export batches.
// It protects StreamOnly and high-throughput pipelines from losing sealed windows when external
// sinks suffer transient outages and the in-memory export queue fills up.
type SpilloverWAL struct {
	dir      string
	maxBytes int64
	onDrop   func(count int)

	mu      sync.Mutex
	seq     atomic.Uint64
	bytes   int64
	dropped int64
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
	if err := w.scanSize(); err != nil {
		return nil, err
	}
	return w, nil
}

// Bytes returns the approximate disk bytes currently occupied by pending WAL segments.
func (w *SpilloverWAL) Bytes() int64 {
	if w == nil {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.bytes
}

// Dropped returns the cumulative count of dropped segments/entries due to maxBytes enforcement.
func (w *SpilloverWAL) Dropped() int64 {
	if w == nil {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.dropped
}

// Append writes a batch of SpillEntries as one atomic, CRC32-verified, gzip-compressed WAL segment.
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

	root, err := os.OpenRoot(w.dir)
	if err != nil {
		return fmt.Errorf("open spill root: %w", err)
	}
	defer func() { _ = root.Close() }()

	if int64(len(raw)) > w.maxBytes {
		w.dropped += int64(len(entries))
		if w.onDrop != nil {
			w.onDrop(len(entries))
		}
		return errors.New("spill segment exceeds max spillover bytes")
	}

	// Evict oldest segments until both byte cap and max segment count (inode DoS cap) are satisfied.
	segs, _ := listSegmentsInRoot(root)
	for len(segs) > 0 && (w.bytes+int64(len(raw)) > w.maxBytes || len(segs) >= maxSpillSegments) {
		name := segs[0]
		segs = segs[1:]
		if st, err := root.Stat(name); err == nil {
			w.bytes = max(0, w.bytes-st.Size())
		}
		_ = root.Remove(name)
		w.dropped++
		if w.onDrop != nil {
			w.onDrop(1)
		}
	}

	seq := w.seq.Add(1)
	name := fmt.Sprintf("%020d-%08d%s", time.Now().UTC().UnixNano(), seq, spillFileExt)
	if err := writeFileAtomicallyPerm(root, name, raw, spillFilePerm); err != nil {
		return fmt.Errorf("write spill segment: %w", err)
	}
	w.bytes += int64(len(raw))
	return nil
}

// PopOldest reads and removes up to maxSegments oldest valid WAL segments in FIFO order.
// Corrupt segments are removed and skipped so replay never deadlocks.
func (w *SpilloverWAL) PopOldest(maxSegments int) ([]SpillEntry, error) {
	if w == nil || maxSegments <= 0 {
		return nil, nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()

	root, err := os.OpenRoot(w.dir)
	if err != nil {
		return nil, fmt.Errorf("open spill root: %w", err)
	}
	defer func() { _ = root.Close() }()

	segs, err := listSegmentsInRoot(root)
	if err != nil || len(segs) == 0 {
		return nil, err
	}

	var out []SpillEntry
	for _, name := range segs[:min(len(segs), maxSegments)] {
		f, err := root.Open(name)
		if err != nil {
			continue
		}
		data, readErr := io.ReadAll(f)
		_ = f.Close()
		if st, err := root.Stat(name); err == nil {
			w.bytes = max(0, w.bytes-st.Size())
		}
		_ = root.Remove(name)
		if readErr != nil {
			continue
		}
		entries, decErr := decodeSpillSegment(data)
		if decErr != nil {
			continue
		}
		out = append(out, entries...)
	}
	return out, nil
}

func (w *SpilloverWAL) scanSize() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	root, err := os.OpenRoot(w.dir)
	if err != nil {
		return err
	}
	defer func() { _ = root.Close() }()
	segs, err := listSegmentsInRoot(root)
	if err != nil {
		return err
	}
	var total int64
	for _, name := range segs {
		if st, err := root.Stat(name); err == nil {
			total += st.Size()
		}
	}
	w.bytes = total
	return nil
}

// listSegmentsInRoot lists WAL segments strictly inside the os.Root sandbox.
func listSegmentsInRoot(root *os.Root) ([]string, error) {
	dirFile, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	defer func() { _ = dirFile.Close() }()
	entries, err := dirFile.ReadDir(-1)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, e := range entries {
		if !e.IsDir() && strings.HasSuffix(e.Name(), spillFileExt) {
			names = append(names, e.Name())
		}
	}
	slices.Sort(names)
	return names, nil
}

func encodeSpillSegment(entries []SpillEntry) ([]byte, error) {
	var gzBuf bytes.Buffer
	gw := gzip.NewWriter(&gzBuf)
	enc := json.NewEncoder(gw)
	for _, e := range entries {
		if err := enc.Encode(e); err != nil {
			_ = gw.Close()
			return nil, fmt.Errorf("encode spill entry: %w", err)
		}
	}
	if err := gw.Close(); err != nil {
		return nil, fmt.Errorf("close spill gzip: %w", err)
	}
	payload := gzBuf.Bytes()
	out := make([]byte, spillHeaderLen+len(payload))
	copy(out[:4], spillMagic)
	binary.BigEndian.PutUint32(out[4:8], crc32.ChecksumIEEE(payload))
	copy(out[8:], payload)
	return out, nil
}

func decodeSpillSegment(raw []byte) ([]SpillEntry, error) {
	if len(raw) < spillHeaderLen || string(raw[:4]) != spillMagic {
		return nil, errors.New("invalid spill segment header")
	}
	wantCRC := binary.BigEndian.Uint32(raw[4:8])
	payload := raw[8:]
	if crc32.ChecksumIEEE(payload) != wantCRC {
		return nil, errors.New("spill segment CRC mismatch")
	}
	gr, err := gzip.NewReader(bytes.NewReader(payload))
	if err != nil {
		return nil, err
	}
	defer func() { _ = gr.Close() }()
	var entries []SpillEntry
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
