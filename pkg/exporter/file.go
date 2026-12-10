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
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const (
	fileDirPerm  = 0o750
	fileDataPerm = 0o640
)

// FileSink writes JSONL files inside the --export-file-root sandbox. Every filesystem operation
// goes through an *os.Root, so ".." components and symlinks resolving outside the root are
// rejected by the kernel-backed root API (immune to symlink/TOCTOU escapes).
//
// Layout: one file per record (idempotent: retries atomically overwrite the same file):
//
//	<directory>/<cluster>/<namespace>/<kind>/<windowStamp>/<name>-<uid16>.jsonl
//
// Each component is sanitized; uid16 makes names collision-free across tenants
// (ns=team,name=a-foo and ns=team-a,name=foo land in different directories anyway).
// Records producing no lines (zero-usage FOCUS) are skipped.
type FileSink struct {
	root        string
	directory   string
	format      string
	compression string
}

// Name returns the sink identifier.
func (f *FileSink) Name() string { return SinkFile }

// Export atomically writes one file per record (JSONL, CSV, or Parquet).
func (f *FileSink) Export(ctx context.Context, records []ExportRecord) error {
	if len(records) == 0 {
		return nil
	}
	root, err := os.OpenRoot(f.root)
	if err != nil {
		return &ExportError{Sink: SinkFile, Class: ClassIO, Detail: "open export root: " + err.Error(), Err: err}
	}
	defer func() { _ = root.Close() }()

	madeDirs := make(map[string]struct{})
	for _, rec := range records {
		if err := ctx.Err(); err != nil {
			return &ExportError{Sink: SinkFile, Class: classifyError(err), Err: err}
		}
		var payload []byte
		switch f.format {
		case FormatParquet:
			payload, err = EncodeParquet([]ExportRecord{rec}, f.compression)
		case FormatCSV:
			payload, err = EncodeCSV([]ExportRecord{rec})
		default:
			payload, err = FormatJSONL(f.format, []ExportRecord{rec})
		}
		if err != nil {
			return &ExportError{Sink: SinkFile, Class: ClassEncode, Detail: err.Error()}
		}
		if len(payload) == 0 {
			continue
		}
		useGzip := strings.EqualFold(f.compression, "gzip") && f.format != FormatParquet
		if useGzip {
			if payload, err = gzipBytes(payload); err != nil {
				return &ExportError{Sink: SinkFile, Class: ClassEncode, Detail: err.Error()}
			}
		}
		dir, name := recordFilePathWithFormat(f.directory, rec, f.format, useGzip)
		if _, ok := madeDirs[dir]; !ok {
			if err := root.MkdirAll(dir, fileDirPerm); err != nil {
				return &ExportError{Sink: SinkFile, Class: ClassIO, Detail: "create export directory: " + err.Error(), Err: err}
			}
			madeDirs[dir] = struct{}{}
		}
		if err := writeFileAtomically(root, filepath.Join(dir, name), payload); err != nil {
			return &ExportError{Sink: SinkFile, Class: ClassIO, Detail: "write export file: " + err.Error(), Err: err}
		}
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
		return &ExportError{Sink: SinkFile, Class: ClassIO, Detail: "open export root: " + err.Error(), Err: err}
	}
	defer func() { _ = root.Close() }()

	segs := append([]string{f.directory}, manifestRelativeSegments(manifest)...)
	rel := filepath.Join(segs...)
	dir := filepath.Dir(rel)
	if err := root.MkdirAll(dir, fileDirPerm); err != nil {
		return &ExportError{Sink: SinkFile, Class: ClassIO, Detail: "create manifest dir: " + err.Error(), Err: err}
	}
	if err := writeFileAtomically(root, rel, payload); err != nil {
		return &ExportError{Sink: SinkFile, Class: ClassIO, Detail: "write manifest file: " + err.Error(), Err: err}
	}
	return nil
}

func recordFilePathWithFormat(directory string, rec ExportRecord, format string, gzipped bool) (dir, name string) {
	dir = filepath.Join(
		directory,
		sanitizeKeyComponent(effectiveClusterName(rec)),
		sanitizeKeyComponent(rec.Namespace),
		recordKind(rec),
		windowStamp(rec),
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
	return dir, sanitizeKeyComponent(rec.Name) + "-" + uid16(rec) + ext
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
	var rnd [8]byte
	_, _ = rand.Read(rnd[:])
	tmp := filepath.Join(filepath.Dir(target), "."+filepath.Base(target)+"."+hex.EncodeToString(rnd[:])+".tmp")

	fh, err := root.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, fileDataPerm)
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
