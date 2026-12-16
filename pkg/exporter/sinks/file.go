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
	"bufio"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/scclabs/metering/pkg/exporter"
)

const (
	fileDirPerm  = 0o750
	fileDataPerm = 0o640
)

// FileSink writes partitioned metering files inside the --export-file-root sandbox. Every filesystem
// operation goes through an *os.Root, so ".." components and symlinks resolving outside the root are
// rejected by the kernel-backed root API (immune to symlink/TOCTOU escapes).
type FileSink struct {
	name        string
	root        string
	directory   string
	format      string
	compression string
}

// Name returns the sink identifier.
func (f *FileSink) Name() string {
	if f.name != "" {
		return f.name
	}
	return SinkFile
}

// Export partitions records by (cluster, namespace, recordKind, windowStamp) and writes one atomic
// batch file per partition chunk (1 fsync per up to 10,000 records).
func (f *FileSink) Export(ctx context.Context, records []exporter.ExportRecord) error {
	if len(records) == 0 {
		return nil
	}
	root, err := os.OpenRoot(f.root)
	if err != nil {
		return &ExportError{Sink: f.Name(), Class: ClassIO, Detail: "open export root failed"}
	}
	defer func() { _ = root.Close() }()

	madeDirs := make(map[string]struct{})
	parts := partitionRecords(records, func(rec exporter.ExportRecord) string {
		return exporter.SanitizeKeyComponent(exporter.EffectiveClusterName(rec)) + "\x00" +
			exporter.SanitizeKeyComponent(rec.Namespace) + "\x00" +
			exporter.RecordKind(rec) + "\x00" + exporter.WindowStamp(rec)
	})
	for _, part := range parts {
		slices.SortFunc(part, exporter.CompareRecords)
		for chunk := range slices.Chunk(part, maxBatchRecords) {
			if err := ctx.Err(); err != nil {
				return &ExportError{Sink: f.Name(), Class: ClassifyError(err), Err: err}
			}
			if err := f.writeChunk(root, madeDirs, chunk); err != nil {
				return err
			}
		}
	}
	return nil
}

func (f *FileSink) writeChunk(root *os.Root, madeDirs map[string]struct{}, chunk []exporter.ExportRecord) error {
	useGzip := strings.EqualFold(f.compression, "gzip") && f.format != exporter.FormatParquet
	if f.format == exporter.FormatParquet {
		payload, err := exporter.EncodeParquet(chunk, f.compression)
		if err != nil {
			return &ExportError{Sink: f.Name(), Class: ClassEncode, Detail: err.Error()}
		}
		if len(payload) == 0 {
			return nil
		}
		dir, name := chunkFilePathWithFormat(f.directory, chunk, f.format, false)
		if err := ensureRootDir(root, madeDirs, dir, f.Name()); err != nil {
			return err
		}
		if err := writeFileAtomically(root, filepath.Join(dir, name), payload); err != nil {
			return &ExportError{Sink: f.Name(), Class: ClassIO, Detail: "write export file failed"}
		}
		return nil
	}

	if !chunkHasOutput(f.format, chunk) {
		return nil
	}
	dir, name := chunkFilePathWithFormat(f.directory, chunk, f.format, useGzip)
	if err := ensureRootDir(root, madeDirs, dir, f.Name()); err != nil {
		return err
	}
	err := writeStreamAtomicallyPerm(root, filepath.Join(dir, name), fileDataPerm, func(w io.Writer) error {
		bw := bufio.NewWriterSize(w, 64<<10)
		var out io.Writer = bw
		var zw *gzip.Writer
		if useGzip {
			zw = borrowGzipWriter(bw)
			defer releaseGzipWriter(zw)
			out = zw
		}
		if f.format == exporter.FormatCSV {
			sw := exporter.NewCSVStreamWriter(out)
			for i := range chunk {
				if err := sw.WriteRecord(chunk[i]); err != nil {
					return err
				}
			}
			if err := sw.Flush(); err != nil {
				return err
			}
		} else {
			var scratch []byte
			for i := range chunk {
				scratch = scratch[:0]
				var n int
				var err error
				scratch, n, err = exporter.AppendJSONL(scratch, f.format, chunk[i])
				if err != nil {
					return err
				}
				if n == 0 {
					continue
				}
				if _, err := out.Write(scratch); err != nil {
					return err
				}
			}
		}
		if zw != nil {
			if err := zw.Close(); err != nil {
				return err
			}
		}
		return bw.Flush()
	})
	if err != nil {
		return &ExportError{Sink: f.Name(), Class: ClassIO, Detail: "write export file failed"}
	}
	return nil
}

func chunkHasOutput(format string, chunk []exporter.ExportRecord) bool {
	if format != exporter.FormatCSV && format != exporter.FormatFOCUS {
		return len(chunk) > 0
	}
	var probe [8]exporter.UsageMetricEntry
	for i := range chunk {
		if len(exporter.AppendUsageEntries(probe[:0], chunk[i])) > 0 {
			return true
		}
	}
	return false
}

func ensureRootDir(root *os.Root, madeDirs map[string]struct{}, dir, sinkName string) error {
	if _, ok := madeDirs[dir]; ok {
		return nil
	}
	if err := root.MkdirAll(dir, fileDirPerm); err != nil {
		return &ExportError{Sink: sinkName, Class: ClassIO, Detail: "create export directory failed"}
	}
	madeDirs[dir] = struct{}{}
	return nil
}

// ExportManifest writes a per-shard UTC window reconciliation manifest JSON into the file sandbox.
func (f *FileSink) ExportManifest(ctx context.Context, manifest exporter.WindowManifest) error {
	if err := ctx.Err(); err != nil {
		return &ExportError{Sink: f.Name(), Class: ClassifyError(err), Err: err}
	}
	genAt := manifest.GeneratedAt.UTC()
	if genAt.IsZero() {
		genAt = time.Now().UTC()
	}
	buf := exporter.GetChunkBuffer()
	defer exporter.PutChunkBuffer(buf)
	_, _ = buf.Write(appendWindowManifestJSON(buf.AvailableBuffer(), manifest, genAt))

	root, err := os.OpenRoot(f.root)
	if err != nil {
		return &ExportError{Sink: f.Name(), Class: ClassIO, Detail: "open export root failed"}
	}
	defer func() { _ = root.Close() }()

	segs := append([]string{f.directory}, exporter.ManifestRelativeSegments(manifest)...)
	rel := filepath.Join(segs...)
	dir := filepath.Dir(rel)
	if err := root.MkdirAll(dir, fileDirPerm); err != nil {
		return &ExportError{Sink: f.Name(), Class: ClassIO, Detail: "create manifest dir failed"}
	}
	if err := writeFileAtomically(root, rel, buf.Bytes()); err != nil {
		return &ExportError{Sink: f.Name(), Class: ClassIO, Detail: "write manifest file failed"}
	}
	return nil
}

func chunkFilePathWithFormat(
	directory string, chunk []exporter.ExportRecord, format string, gzipped bool,
) (dir, name string) {
	first := chunk[0]
	dir = filepath.Join(
		directory,
		exporter.SanitizeKeyComponent(exporter.EffectiveClusterName(first)),
		exporter.SanitizeKeyComponent(first.Namespace),
		exporter.RecordKind(first),
		exporter.WindowStamp(first),
	)
	ext := jsonlExtension
	switch format {
	case exporter.FormatParquet:
		ext = parquetExtension
	case exporter.FormatCSV:
		ext = csvExtension
	}
	if gzipped {
		ext += gzipExtension
	}
	if len(chunk) == 1 {
		return dir, exporter.SanitizeKeyComponent(first.Name) + "-" + exporter.UID16(first) + ext
	}
	h := sha256.New()
	for i := range chunk {
		_, _ = h.Write([]byte(exporter.RecordIdentity(chunk[i])))
		_, _ = h.Write([]byte{'\n'})
	}
	return dir, "batch-" + hex.EncodeToString(h.Sum(nil)[:8]) + ext
}

// validateFileDirectory checks that dir is a non-empty local relative path (no absolute paths,
// no ".." components) and returns its cleaned form.
func validateFileDirectory(dir string) (string, error) {
	dir = strings.TrimSpace(dir)
	if dir == "" {
		return "", errors.New("file sink directory is required")
	}
	if filepath.IsAbs(dir) || strings.HasPrefix(dir, "/") || !filepath.IsLocal(dir) ||
		strings.ContainsRune(dir, 0) {
		return "", fmt.Errorf("file sink directory %q must be a relative path inside the export root", dir)
	}
	for part := range strings.SplitSeq(filepath.ToSlash(dir), "/") {
		if part == ".." {
			return "", fmt.Errorf("file sink directory %q must not contain '..'", dir)
		}
	}
	return filepath.Clean(dir), nil
}

func writeFileAtomically(root *os.Root, target string, payload []byte) error {
	return writeFileAtomicallyPerm(root, target, payload, fileDataPerm)
}

func writeFileAtomicallyPerm(root *os.Root, target string, payload []byte, perm os.FileMode) error {
	return writeStreamAtomicallyPerm(root, target, perm, func(w io.Writer) error {
		_, err := w.Write(payload)
		return err
	})
}

func writeStreamAtomicallyPerm(root *os.Root, target string, perm os.FileMode, writeFn func(io.Writer) error) error {
	var rnd [8]byte
	_, _ = rand.Read(rnd[:])
	dir := filepath.Dir(target)
	tmp := filepath.Join(dir, "."+filepath.Base(target)+"."+hex.EncodeToString(rnd[:])+".tmp")

	fh, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return err
	}
	if err := writeFn(fh); err != nil {
		_ = fh.Close()
		_ = root.Remove(tmp)
		return err
	}
	if err := fh.Sync(); err != nil {
		_ = fh.Close()
		_ = root.Remove(tmp)
		return err
	}
	if err := fh.Close(); err != nil {
		_ = root.Remove(tmp)
		return err
	}
	if err := root.Rename(tmp, target); err != nil {
		_ = root.Remove(tmp)
		return err
	}
	// Best-effort directory fsync to persist the rename across power loss.
	if df, err := root.Open(dir); err == nil {
		_ = df.Sync()
		_ = df.Close()
	}
	return nil
}
