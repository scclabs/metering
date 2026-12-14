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
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const (
	fileDirPerm  = 0o750
	fileDataPerm = 0o640
)

// FileSink writes partitioned metering files inside the --export-file-root sandbox. Every filesystem
// operation goes through an *os.Root, so ".." components and symlinks resolving outside the root are
// rejected by the kernel-backed root API (immune to symlink/TOCTOU escapes).
//
// Layout: partitioned by (cluster, tenant namespace, record kind, UTC window) in bounded chunks of
// up to maxBatchRecords records per atomic file write (1 fsync per partition chunk):
//
//	<directory>/<cluster>/<namespace>/<kind>/<windowStamp>/<name>-<uid16>.<ext>[.gz]         (1 record)
//	<directory>/<cluster>/<namespace>/<kind>/<windowStamp>/batch-<hash16>.<ext>[.gz]         (>1 records)
//
// Both forms are deterministic on the sorted record set so retries atomically overwrite the same file.
type FileSink struct {
	root        string
	directory   string
	format      string
	compression string
}

// Name returns the sink identifier.
func (f *FileSink) Name() string { return SinkFile }

// Export partitions records by (cluster, namespace, recordKind, windowStamp) and writes one atomic
// batch file per partition chunk (1 fsync per up to 10,000 records instead of 1 fsync per record).
func (f *FileSink) Export(ctx context.Context, records []ExportRecord) error {
	if len(records) == 0 {
		return nil
	}
	root, err := os.OpenRoot(f.root)
	if err != nil {
		return &ExportError{Sink: SinkFile, Class: ClassIO, Detail: "open export root failed", Err: err}
	}
	defer func() { _ = root.Close() }()

	madeDirs := make(map[string]struct{})
	parts := partitionRecords(records, func(rec ExportRecord) string {
		return sanitizeKeyComponent(effectiveClusterName(rec)) + "\x00" +
			sanitizeKeyComponent(rec.Namespace) + "\x00" +
			recordKind(rec) + "\x00" + windowStamp(rec)
	})
	for _, part := range parts {
		slices.SortFunc(part, func(a, b ExportRecord) int {
			return strings.Compare(a.UID+"/"+a.Namespace+"/"+a.Name, b.UID+"/"+b.Namespace+"/"+b.Name)
		})
		for chunk := range slices.Chunk(part, maxBatchRecords) {
			if err := ctx.Err(); err != nil {
				return &ExportError{Sink: SinkFile, Class: classifyError(err), Err: err}
			}
			if err := f.writeChunk(root, madeDirs, chunk); err != nil {
				return err
			}
		}
	}
	return nil
}

func (f *FileSink) writeChunk(root *os.Root, madeDirs map[string]struct{}, chunk []ExportRecord) error {
	var (
		payload []byte
		err     error
	)
	switch f.format {
	case FormatParquet:
		payload, err = EncodeParquet(chunk, f.compression)
	case FormatCSV:
		payload, err = EncodeCSV(chunk)
	default:
		payload, err = FormatJSONL(f.format, chunk)
	}
	if err != nil {
		return &ExportError{Sink: SinkFile, Class: ClassEncode, Detail: err.Error()}
	}
	if len(payload) == 0 {
		return nil
	}
	useGzip := strings.EqualFold(f.compression, "gzip") && f.format != FormatParquet
	if useGzip {
		if payload, err = gzipBytes(payload); err != nil {
			return &ExportError{Sink: SinkFile, Class: ClassEncode, Detail: err.Error()}
		}
	}
	dir, name := chunkFilePathWithFormat(f.directory, chunk, f.format, useGzip)
	if _, ok := madeDirs[dir]; !ok {
		if err := root.MkdirAll(dir, fileDirPerm); err != nil {
			return &ExportError{Sink: SinkFile, Class: ClassIO, Detail: "create export directory failed", Err: err}
		}
		madeDirs[dir] = struct{}{}
	}
	if err := writeFileAtomically(root, filepath.Join(dir, name), payload); err != nil {
		return &ExportError{Sink: SinkFile, Class: ClassIO, Detail: "write export file failed", Err: err}
	}
	return nil
}

// ExportManifest writes a per-shard UTC window reconciliation manifest JSON into the file sandbox.
func (f *FileSink) ExportManifest(ctx context.Context, manifest WindowManifest) error {
	if err := ctx.Err(); err != nil {
		return &ExportError{Sink: SinkFile, Class: classifyError(err), Err: err}
	}
	payload, err := json.Marshal(manifest)
	if err != nil {
		return &ExportError{Sink: SinkFile, Class: ClassEncode, Detail: err.Error()}
	}
	root, err := os.OpenRoot(f.root)
	if err != nil {
		return &ExportError{Sink: SinkFile, Class: ClassIO, Detail: "open export root failed", Err: err}
	}
	defer func() { _ = root.Close() }()

	segs := append([]string{f.directory}, manifestRelativeSegments(manifest)...)
	rel := filepath.Join(segs...)
	dir := filepath.Dir(rel)
	if err := root.MkdirAll(dir, fileDirPerm); err != nil {
		return &ExportError{Sink: SinkFile, Class: ClassIO, Detail: "create manifest dir failed", Err: err}
	}
	if err := writeFileAtomically(root, rel, payload); err != nil {
		return &ExportError{Sink: SinkFile, Class: ClassIO, Detail: "write manifest file failed", Err: err}
	}
	return nil
}

func chunkFilePathWithFormat(directory string, chunk []ExportRecord, format string, gzipped bool) (dir, name string) {
	first := chunk[0]
	dir = filepath.Join(
		directory,
		sanitizeKeyComponent(effectiveClusterName(first)),
		sanitizeKeyComponent(first.Namespace),
		recordKind(first),
		windowStamp(first),
	)
	ext := jsonlExtension
	switch format {
	case FormatParquet:
		ext = parquetExtension
	case FormatCSV:
		ext = csvExtension
	}
	if gzipped {
		ext += gzipExtension
	}
	if len(chunk) == 1 {
		return dir, sanitizeKeyComponent(first.Name) + "-" + uid16(first) + ext
	}
	h := sha256.New()
	for i := range chunk {
		_, _ = h.Write([]byte(uid16(chunk[i]) + "/" + chunk[i].Name + "\n"))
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
	var rnd [8]byte
	_, _ = rand.Read(rnd[:])
	tmp := filepath.Join(filepath.Dir(target), "."+filepath.Base(target)+"."+hex.EncodeToString(rnd[:])+".tmp")

	fh, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, perm)
	if err != nil {
		return err
	}
	if _, err := fh.Write(payload); err != nil {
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
	return nil
}
