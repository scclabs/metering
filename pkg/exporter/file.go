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

// FileSink exports metering records as atomic JSONL files partitioned by YYYYMMDDHH.
type FileSink struct {
	Directory string
	Format    ExportFormat
}

// Name returns the sink identifier.
func (f *FileSink) Name() string {
	return "file"
}

// Export partitions records by UTC hour and writes each partition atomically under Directory.
func (f *FileSink) Export(ctx context.Context, records []ExportRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(records) == 0 {
		return nil
	}

	rawDir := strings.TrimSpace(f.Directory)
	if rawDir == "" {
		return errors.New("file sink directory is required")
	}
	if _, err := NormalizeFormat(f.Format); err != nil {
		return err
	}

	for _, rec := range records {
		if err := validateRecordPathSafety(rec); err != nil {
			return err
		}
	}

	cleanBase := filepath.Clean(rawDir)
	groups := groupRecordsBy(records, func(rec ExportRecord) string {
		return effectiveRecordTimestamp(rec).Format("2006010215")
	})

	for _, g := range groups {
		if err := ctx.Err(); err != nil {
			return err
		}
		payload, err := FormatJSONL(f.Format, g.records)
		if err != nil {
			return err
		}
		if len(payload) == 0 {
			continue
		}

		fileName := buildPartitionFileStem(g.records) + jsonlExtension
		targetPath, err := SafeFilePath(cleanBase, g.key, fileName)
		if err != nil {
			return err
		}

		if err := writeFileAtomically(cleanBase, targetPath, payload); err != nil {
			return err
		}
	}
	return nil
}

// SafeFilePath resolves and validates that baseDir/subDir/fileName remains strictly inside baseDir.
func SafeFilePath(baseDir, subDir, fileName string) (string, error) {
	trimmedBase := strings.TrimSpace(baseDir)
	if trimmedBase == "" {
		return "", errors.New("base directory is required")
	}
	cleanBase := filepath.Clean(trimmedBase)
	if subDir == "" || fileName == "" {
		return "", errors.New("partition subdirectory and filename are required")
	}
	if filepath.IsAbs(subDir) || filepath.IsAbs(fileName) {
		return "", fmt.Errorf("path traversal rejected: absolute path component %q/%q", subDir, fileName)
	}
	if hasUnsafePathComponent(subDir) || hasUnsafePathComponent(fileName) {
		return "", fmt.Errorf("path traversal rejected: unsafe component %q/%q", subDir, fileName)
	}

	joined := filepath.Clean(filepath.Join(cleanBase, subDir, fileName))
	if err := ensureContainedPath(cleanBase, joined); err != nil {
		return "", err
	}
	return joined, nil
}

func validateRecordPathSafety(rec ExportRecord) error {
	for _, field := range []struct {
		label string
		val   string
	}{
		{label: "name", val: rec.Name},
		{label: "namespace", val: rec.Namespace},
		{label: "clusterName", val: rec.ClusterName},
	} {
		if hasUnsafePathComponent(field.val) {
			return fmt.Errorf("path traversal rejected: unsafe %s %q", field.label, field.val)
		}
	}
	return nil
}

func ensureContainedPath(baseDir, targetPath string) error {
	absBase, err := filepath.Abs(filepath.Clean(baseDir))
	if err != nil {
		return fmt.Errorf("resolve base directory: %w", err)
	}
	absTarget, err := filepath.Abs(filepath.Clean(targetPath))
	if err != nil {
		return fmt.Errorf("resolve target path: %w", err)
	}

	rel, err := filepath.Rel(absBase, absTarget)
	if err != nil {
		return fmt.Errorf("check path containment: %w", err)
	}
	if rel == "." || rel == ".." ||
		strings.HasPrefix(rel, ".."+string(filepath.Separator)) ||
		filepath.IsAbs(rel) {
		return fmt.Errorf("path traversal rejected: %q escapes %q", targetPath, baseDir)
	}
	return nil
}

func writeFileAtomically(baseDir, targetPath string, payload []byte) error {
	targetDir := filepath.Dir(targetPath)
	if err := ensureContainedPath(baseDir, targetDir); err != nil {
		return err
	}
	if err := os.MkdirAll(targetDir, fileDirPerm); err != nil {
		return fmt.Errorf("create export directory %s: %w", targetDir, err)
	}

	tmpFile, err := os.CreateTemp(targetDir, "."+filepath.Base(targetPath)+".*.tmp")
	if err != nil {
		return fmt.Errorf("create temp export file: %w", err)
	}
	tmpPath := tmpFile.Name()
	if err := ensureContainedPath(baseDir, tmpPath); err != nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
		return err
	}

	cleanupTmp := func() {
		_ = tmpFile.Close()
		_ = os.Remove(tmpPath)
	}

	if _, err := tmpFile.Write(payload); err != nil {
		cleanupTmp()
		return fmt.Errorf("write temp export file: %w", err)
	}
	if err := tmpFile.Chmod(fileDataPerm); err != nil {
		cleanupTmp()
		return fmt.Errorf("chmod temp export file: %w", err)
	}
	if err := tmpFile.Sync(); err != nil {
		cleanupTmp()
		return fmt.Errorf("sync temp export file: %w", err)
	}
	if err := tmpFile.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("close temp export file: %w", err)
	}
	if err := os.Rename(tmpPath, targetPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("rename export file: %w", err)
	}
	return nil
}
